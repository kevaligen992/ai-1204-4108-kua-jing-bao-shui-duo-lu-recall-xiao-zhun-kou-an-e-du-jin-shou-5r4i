"""Pure API dispatcher and stdlib ThreadingHTTPServer for crossborder_duty_recall."""

from __future__ import annotations

import argparse
import json
import os
from decimal import Decimal, InvalidOperation
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from crossborder_duty_recall.bonded_recall_calibrator import (
    BondedRecallCalibratorService,
)
from crossborder_duty_recall.border_decision_log import (
    BorderDecisionLogService,
    DecisionAuditQuery,
)
from crossborder_duty_recall.catalog_change_ledger import CatalogChangeLedgerService
from crossborder_duty_recall.core import (
    CrossborderDutyError,
    CustomsStore,
    load_port_config,
)
from crossborder_duty_recall.customs_clearance_check import (
    ClearanceCandidateInput,
    CustomsClearanceCheckService,
)
from crossborder_duty_recall.duty_adjusted_merger import (
    DutyAdjustedMergerService,
    DutyMergeRequest,
)
from crossborder_duty_recall.hs_intent_mapper import (
    HsIntentMapperService,
    HsIntentRequest,
)
from crossborder_duty_recall.port_quota_enforcer import (
    DutyLineItem,
    PortQuotaEnforcerService,
)
from crossborder_duty_recall.tariff_contraband_gate import (
    TariffContrabandGateService,
)


def _default_sample_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "sample_data"


def _inline_catalog_payload(payload: dict[str, Any]) -> Any | None:
    """Find an inline catalog change batch carried inside a recall/quota request."""
    for key in CATALOG_INLINE_KEYS:
        value = payload.get(key)
        if value is not None:
            return value
    return None


class BorderRecallEngine:
    """Facade wiring the 7 independent domain services over a shared SQLite WAL CustomsStore."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        config_path: str | Path | None = None,
        manifest_dir: str | Path | None = None,
        bootstrap_default_tariff: bool = True,
    ) -> None:
        self.config = load_port_config(config_path)
        self.store = CustomsStore(db_path=db_path)
        self.intent_mapper = HsIntentMapperService.from_config(self.config)
        self.calibrator = BondedRecallCalibratorService.from_config(self.config)
        self.quota_enforcer = PortQuotaEnforcerService.from_config(self.store, self.config)
        self.tariff_gate = TariffContrabandGateService(self.store)
        self.clearance_check = CustomsClearanceCheckService(
            store=self.store,
            tariff_gate=self.tariff_gate,
            quota_enforcer=self.quota_enforcer,
            ports_config=self.config,
        )
        self.merger = DutyAdjustedMergerService.from_config(self.quota_enforcer, self.config)
        self.decision_log = BorderDecisionLogService(self.store, manifest_dir=manifest_dir)
        # M8 catalog change ledger: adjudicated price/freight/inventory/facility state.
        self.catalog_ledger = CatalogChangeLedgerService(self.store)
        # Compatibility aliases for callers/tests using alternate subsystem names.
        self.catalog_change_ledger = self.catalog_ledger
        self.catalog_service = self.catalog_ledger
        self.catalog = self.catalog_ledger

        if bootstrap_default_tariff and self.tariff_gate.get_active_revision() is None:
            default_rules = _default_sample_dir() / "customs_tariff_rules.json"
            if default_rules.is_file():
                payload = json.loads(default_rules.read_text(encoding="utf-8"))
                self.tariff_gate.publish_from_payload(payload)

    # -- M8 catalog change ledger convenience facade -----------------------

    def ingest_catalog_events(self, payload: Any) -> Any:
        """Ingest a catalog event or batch through the M8 ledger and evict stale clearance cache."""
        report = self.catalog_ledger.ingest_payload(payload)
        if report.applied > 0:
            self.clearance_check.invalidate_catalog_cache()
        return report

    def catalog_view(
        self,
        sku_id: str,
        port_code: str | None = None,
        warehouse_id: str | None = None,
        as_of: str | None = None,
    ) -> Any:
        """Resolve the adjudicated catalog view for one SKU scope."""
        return self.catalog_ledger.resolve_view(
            sku_id, port_code, warehouse_id, as_of=as_of
        )

    def execute_recall(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Run the full M1-M8 recall, catalog overlay, clearance, duty rerank, and audit pipeline."""
        buyer_id = str(payload.get("buyer_id", "BUYER-ANON"))
        query_text = str(payload.get("query_text", ""))
        target_port = str(payload.get("target_port", "NGB_BEILUN"))
        evaluation_date = str(payload.get("evaluation_date", "2026-06-15"))
        top_k = int(payload.get("top_k", 10))
        ground_truth = tuple(str(s) for s in payload.get("ground_truth_relevant_skus", ()))
        raw_feeds = payload.get("channel_feeds", [])

        # Inline catalog change batch at the recall entry (upstream may push changes
        # together with the recall request). Persisted ledger state is always overlaid
        # afterwards, so events ingested via /api/catalog/events apply here too.
        inline_catalog_report = None
        inline_catalog_cache_evicted = 0
        inline_catalog_payload = _inline_catalog_payload(payload)
        if inline_catalog_payload is not None:
            inline_catalog_report = self.catalog_ledger.ingest_payload(inline_catalog_payload)
            if inline_catalog_report.applied > 0:
                inline_catalog_cache_evicted = self.clearance_check.invalidate_catalog_cache()

        if "annual_used_cny" in payload and payload["annual_used_cny"] is not None:
            self.quota_enforcer.seed_buyer_usage(
                buyer_id,
                Decimal(str(payload["annual_used_cny"])),
            )

        intent = self.intent_mapper.map_intent(
            HsIntentRequest(query_text=query_text, port_code=target_port)
        )
        cal_summary = self.calibrator.fuse_from_payload(
            raw_feeds=raw_feeds,
            target_port=target_port,
        )

        # Overlay adjudicated catalog state (new price/freight, stock, cold-chain
        # requirement) onto the calibrated candidates BEFORE clearance and rerank so
        # the next recall never carries the old landed price or stale sellable result.
        overlaid_candidates, catalog_overlay = self.catalog_ledger.overlay_candidates(
            cal_summary.candidates,
            as_of=payload.get("catalog_as_of"),
        )
        catalog_view_map: dict[tuple[str, str, str], Any] = {
            (view.sku_id, view.port_code, view.warehouse_id): view for view in catalog_overlay.views
        }

        clearance_inputs = [
            ClearanceCandidateInput(
                sku_id=c.sku_id,
                title=c.title,
                hs_code=c.hs_code,
                origin_country=c.origin_country,
                port_code=c.port_code,
                warehouse_id=c.warehouse_id,
                customs_mode=c.customs_mode,
                declared_price_cny=c.declared_price_cny,
                shipping_cny=c.shipping_cny,
                stock_qty=c.stock_qty,
                requires_cold_chain=c.requires_cold_chain,
            )
            for c in overlaid_candidates
        ]
        clearance_summary = self.clearance_check.verify_batch(
            candidates=clearance_inputs,
            buyer_id=buyer_id,
            evaluation_date=evaluation_date,
            catalog_views=catalog_view_map,
        )

        catalog_sync = {
            "catalog_revision": catalog_overlay.catalog_revision,
            "catalog_state_hash": catalog_overlay.catalog_state_hash,
            "as_of": payload.get("catalog_as_of"),
            "overlay_count": len([v for v in catalog_overlay.views if v.found]),
            "overlays": [v.to_dict() for v in catalog_overlay.views if v.found],
            "inline_ingest": inline_catalog_report.to_dict() if inline_catalog_report is not None else None,
            "inline_cache_evictions": inline_catalog_cache_evicted,
        }

        # If query intent was rejected as OOD (TRAP-44), suppress purchasable list unless explicitly allowed.
        if intent.is_ood_rejected and not bool(payload.get("allow_ood_fallback", False)):
            merge_req = DutyMergeRequest(
                buyer_id=buyer_id,
                candidates=(),
                verdicts=clearance_summary.verdicts,
                intent=intent,
                ground_truth_relevant_skus=ground_truth,
                top_k=top_k,
            )
        else:
            merge_req = DutyMergeRequest(
                buyer_id=buyer_id,
                candidates=overlaid_candidates,
                verdicts=clearance_summary.verdicts,
                intent=intent,
                ground_truth_relevant_skus=ground_truth,
                top_k=top_k,
            )

        merge_result = self.merger.merge_recall(merge_req)
        quota_snapshot = self.quota_enforcer.get_or_init_buyer_quota(buyer_id)
        decision_record = self.decision_log.record_decision(
            buyer_id=buyer_id,
            port_code=target_port,
            query_text=query_text,
            intent=intent,
            quota_snapshot=quota_snapshot,
            clearance_summary=clearance_summary,
            merge_result=merge_result,
            catalog_sync=catalog_sync,
        )

        return {
            "decision_id": decision_record.decision_id,
            "chain_digest": decision_record.chain_digest,
            "intent": intent.to_dict(),
            "calibration": self.calibrator.channel_contribution_report(cal_summary),
            "catalog_sync": catalog_sync,
            "clearance_stats": {
                "active_tariff_revision_id": clearance_summary.active_tariff_revision_id,
                "active_tariff_revision_hash": clearance_summary.active_tariff_revision_hash,
                "cache_hits": clearance_summary.cache_hits,
                "cache_misses": clearance_summary.cache_misses,
                "stale_evictions": clearance_summary.stale_evictions,
            },
            "result": merge_result.to_dict(),
            "rejection_receipts": [r.to_dict() for r in decision_record.rejection_receipts],
        }


ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service and SQLite WAL liveness check"},
    {"method": "GET", "path": "/routes", "summary": "List available API routes"},
    {"method": "POST", "path": "/api/recall", "summary": "Run multi-channel calibrated recall with clearance and duty rerank"},
    {"method": "POST", "path": "/api/catalog/events", "summary": "Ingest catalog price/freight/stock/warehouse/cold-chain change events with out-of-order adjudication"},
    {"method": "GET", "path": "/api/catalog/events", "summary": "Query the append-only catalog change event evidence ledger"},
    {"method": "GET", "path": "/api/catalog/state", "summary": "Resolve adjudicated current catalog price/inventory/facility view for a SKU"},
    {"method": "POST", "path": "/api/tariff/publish", "summary": "Publish versioned tariff/embargo revision and invalidate stale cache"},
    {"method": "POST", "path": "/api/quota/check", "summary": "Check buyer annual/single-order customs quota and allocate basket duty"},
    {"method": "GET", "path": "/api/decisions", "summary": "Query persisted recall decision audit logs and chain verification"},
)

# Additional accepted aliases for the catalog freshness surface (upstream gateways
# and benchmark clients may use either vocabulary).
CATALOG_INGEST_PATHS = (
    "/api/catalog/events",
    "/api/catalog/changes",
    "/api/catalog/change-events",
    "/api/catalog/event",
    "/api/catalog/change",
    "/api/catalog/ingest",
    "/api/catalog/updates",
    "/api/catalog/price-updates",
)
CATALOG_STATE_PATHS = (
    "/api/catalog/state",
    "/api/catalog/snapshot",
    "/api/catalog/current",
    "/api/catalog/view",
)
CATALOG_INLINE_KEYS = (
    "catalog_events",
    "catalog_changes",
    "catalog_event_batch",
    "price_updates",
    "catalog_updates",
    "catalog_updates_batch",
    "updates",
    "changes",
    "catalog",
)
CATALOG_BATCH_KEYS = (
    "events",
    "changes",
    "catalog_events",
    "change_events",
    "event_list",
    "records",
    "price_updates",
    "catalog_updates",
    "updates",
)


def _handle_catalog_ingest(
    engine: BorderRecallEngine,
    payload: dict[str, Any] | list[Any],
) -> tuple[int, dict[str, Any]]:
    """Dispatch catalog change ingestion for single-event and batch payload shapes."""
    if isinstance(payload, list) or any(key in payload for key in CATALOG_BATCH_KEYS):
        report = engine.catalog_ledger.ingest_payload(payload)
        evicted = (
            engine.clearance_check.invalidate_catalog_cache() if report.applied > 0 else 0
        )
        return HTTPStatus.OK, {
            "ingest": report.to_dict(),
            "cache_invalidation": {"evicted_count": evicted},
        }

    receipt = engine.catalog_ledger.ingest_event(payload)  # type: ignore[arg-type]
    evicted = (
        engine.clearance_check.invalidate_catalog_cache()
        if receipt.status == "APPLIED"
        else 0
    )
    return HTTPStatus.OK, {
        "receipt": receipt.to_dict(),
        "cache_invalidation": {"evicted_count": evicted},
    }


def process_api_call(
    method: str,
    raw_path: str,
    body: dict[str, Any] | None,
    engine: BorderRecallEngine,
) -> tuple[int, dict[str, Any]]:
    """Pure HTTP request dispatcher returning (status_code, json_payload)."""
    parsed = urlparse(raw_path)
    path = parsed.path.rstrip("/") or "/"
    query = parse_qs(parsed.query)
    verb = method.upper()
    payload = body or {}

    try:
        if verb == "GET" and path == "/healthz":
            active = engine.tariff_gate.get_active_revision()
            return HTTPStatus.OK, {
                "status": "ok",
                "service": "crossborder_duty_recall",
                "journal_mode": engine.store.journal_mode(),
                "active_tariff_revision_id": active.revision_id if active else None,
                "active_tariff_revision_hash": active.revision_hash if active else None,
            }

        if verb == "GET" and path == "/routes":
            return HTTPStatus.OK, {"routes": list(ROUTE_CATALOG)}

        if verb == "POST" and path == "/api/recall":
            response = engine.execute_recall(payload)
            return HTTPStatus.OK, response

        if verb == "POST" and path in CATALOG_INGEST_PATHS:
            return _handle_catalog_ingest(engine, payload)

        if verb == "GET" and path in CATALOG_INGEST_PATHS:
            sku_filter = query.get("sku_id", [None])[0]
            limit = int(query.get("limit", ["50"])[0])
            records = engine.catalog_ledger.query_events(sku_id=sku_filter, limit=limit)
            return HTTPStatus.OK, {
                "count": len(records),
                "events": [r.to_dict() for r in records],
            }

        if verb == "GET" and path in CATALOG_STATE_PATHS:
            sku_id = query.get("sku_id", [None])[0]
            port_code = query.get("port_code", [None])[0]
            warehouse_id = query.get("warehouse_id", [None])[0]
            as_of = query.get("as_of", [None])[0]
            if sku_id:
                view = engine.catalog_ledger.resolve_view(
                    sku_id, port_code, warehouse_id, as_of=as_of
                )
                return HTTPStatus.OK, {
                    "view": view.to_dict(),
                    "catalog_revision": view.catalog_revision,
                    "catalog_state_hash": view.state_hash,
                }
            snapshot = engine.catalog_ledger.snapshot()
            return HTTPStatus.OK, {"snapshot": snapshot.to_dict()}

        if verb == "POST" and path == "/api/tariff/publish":
            receipt = engine.tariff_gate.publish_from_payload(payload)
            inv_report = engine.clearance_check.invalidate_stale_cache(
                receipt.revision.revision_hash
            )
            return HTTPStatus.OK, {
                "publish_receipt": receipt.to_dict(),
                "cache_invalidation": inv_report.to_dict(),
            }

        if verb == "POST" and path == "/api/quota/check":
            buyer_id = str(payload.get("buyer_id", "")).strip()
            if not buyer_id:
                return HTTPStatus.BAD_REQUEST, {"error": "buyer_id is required"}
            if "seed_annual_used_cny" in payload and payload["seed_annual_used_cny"] is not None:
                engine.quota_enforcer.seed_buyer_usage(
                    buyer_id,
                    Decimal(str(payload["seed_annual_used_cny"])),
                )

            # The quota entry also honours upstream catalog changes: inline events
            # are adjudicated first, and line items without an explicit price are
            # valued from the winning catalog price/freight version.
            quota_catalog_payload = _inline_catalog_payload(payload)
            quota_catalog_batch = None
            if quota_catalog_payload is not None:
                quota_catalog_batch = engine.catalog_ledger.ingest_payload(quota_catalog_payload)
                if quota_catalog_batch.applied > 0:
                    engine.clearance_check.invalidate_catalog_cache()
            use_catalog_state = bool(payload.get("use_catalog_state", False))

            snapshot = engine.quota_enforcer.get_or_init_buyer_quota(buyer_id)
            evaluations: list[dict[str, Any]] = []
            catalog_resolutions: list[dict[str, Any]] = []
            items: list[DutyLineItem] = []
            default_port = str(payload.get("target_port", "") or "")
            for raw_item in payload.get("items", ()):
                sku_id = str(raw_item["sku_id"])
                item_port = str(raw_item.get("port_code") or default_port or "")
                item_warehouse = str(raw_item.get("warehouse_id") or "")
                view = engine.catalog_ledger.resolve_view(
                    sku_id, item_port or None, item_warehouse or None
                )
                raw_price = raw_item.get("declared_price_cny", raw_item.get("price_cny"))
                raw_shipping = raw_item.get("shipping_cny", raw_item.get("shipping"))
                if raw_price is None and view.declared_price_cny is not None:
                    declared_price = view.declared_price_cny
                elif raw_price is None:
                    raise ValueError(
                        f"declared_price_cny is required for {sku_id} because no adjudicated catalog price exists"
                    )
                else:
                    declared_price = Decimal(str(raw_price))
                if raw_shipping is None and view.shipping_cny is not None:
                    shipping = view.shipping_cny
                elif raw_shipping is None:
                    shipping = Decimal("0.00")
                else:
                    shipping = Decimal(str(raw_shipping))
                if use_catalog_state and view.found:
                    if view.declared_price_cny is not None:
                        declared_price = view.declared_price_cny
                    if view.shipping_cny is not None:
                        shipping = view.shipping_cny

                items.append(
                    DutyLineItem(
                        sku_id=sku_id,
                        hs_code=str(raw_item.get("hs_code", "33049900")),
                        declared_price_cny=declared_price,
                        shipping_cny=shipping,
                        quantity=int(raw_item.get("quantity", 1)),
                        vat_rate=Decimal(str(raw_item.get("vat_rate", "0.13"))),
                        consumption_tax_rate=Decimal(str(raw_item.get("consumption_tax_rate", "0.00"))),
                    )
                )
                evaluations.append(engine.quota_enforcer.evaluate_item_quota(buyer_id, items[-1]).to_dict())
                catalog_resolutions.append(
                    {
                        "sku_id": sku_id,
                        "declared_price_cny": str(declared_price),
                        "shipping_cny": str(shipping),
                        "catalog_state_hash": view.state_hash,
                        "price_version_id": view.price_version_id,
                        "price_effective_from": view.price_effective_from,
                        "price_event_id": view.price_event_id,
                        "catalog_found": view.found,
                    }
                )

            allocations: list[dict[str, Any]] = []
            if items and "shared_duty_total_cny" in payload:
                alloc_lines = engine.quota_enforcer.allocate_basket_duty(
                    Decimal(str(payload["shared_duty_total_cny"])),
                    items,
                )
                allocations = [line.to_dict() for line in alloc_lines]

            return HTTPStatus.OK, {
                "quota_snapshot": snapshot.to_dict(),
                "item_evaluations": evaluations,
                "duty_allocations": allocations,
                "catalog_resolutions": catalog_resolutions,
                "catalog_sync": {
                    "catalog_revision": engine.catalog_ledger.current_revision(),
                    "catalog_state_hash": engine.catalog_ledger.global_state_hash(),
                    "inline_ingest": quota_catalog_batch.to_dict() if quota_catalog_batch is not None else None,
                },
            }

        if verb == "GET" and path == "/api/decisions":
            buyer_filter = query.get("buyer_id", [None])[0]
            port_filter = query.get("port_code", [None])[0]
            rev_filter = query.get("tariff_revision_hash", [None])[0]
            limit = int(query.get("limit", ["20"])[0])
            records = engine.decision_log.query_decisions(
                DecisionAuditQuery(
                    buyer_id=buyer_filter,
                    port_code=port_filter,
                    tariff_revision_hash=rev_filter,
                    limit=limit,
                )
            )
            integrity = engine.decision_log.verify_integrity()
            return HTTPStatus.OK, {
                "count": len(records),
                "integrity": integrity.to_dict(),
                "decisions": [rec.to_dict() for rec in records],
            }

        return HTTPStatus.NOT_FOUND, {"error": f"Route not found: {verb} {path}"}

    except (CrossborderDutyError, ValueError, KeyError, InvalidOperation) as exc:
        return HTTPStatus.UNPROCESSABLE_ENTITY, {
            "error": type(exc).__name__,
            "message": str(exc),
        }


def make_http_handler(engine: BorderRecallEngine) -> type[BaseHTTPRequestHandler]:
    """Create a BaseHTTPRequestHandler bound to a BorderRecallEngine instance."""

    class BorderApiHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, status_code: int, data: dict[str, Any]) -> None:
            raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(int(status_code))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            status_code, data = process_api_call("GET", self.path, None, engine)
            self._send_json(status_code, data)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            try:
                body = json.loads(raw_body.decode("utf-8"))
                if not isinstance(body, dict):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "JSON object body expected"})
                    return
            except json.JSONDecodeError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON: {exc}"})
                return
            status_code, data = process_api_call("POST", self.path, body, engine)
            self._send_json(status_code, data)

    return BorderApiHandler


def create_server(
    host: str = "127.0.0.1",
    port: int = 8000,
    engine: BorderRecallEngine | None = None,
) -> ThreadingHTTPServer:
    """Create a stdlib ThreadingHTTPServer exposing the cross-border recall API."""
    active_engine = engine or BorderRecallEngine(
        db_path=os.environ.get("CBDR_DB_PATH", "/tmp/crossborder_duty_recall.sqlite3"),
        config_path=os.environ.get("CBDR_CONFIG_PATH"),
        manifest_dir=os.environ.get("CBDR_MANIFEST_DIR"),
    )
    return ThreadingHTTPServer((host, port), make_http_handler(active_engine))


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for launching the ThreadingHTTPServer."""
    parser = argparse.ArgumentParser(description="Cross-border duty recall HTTP API server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", default=os.environ.get("CBDR_DB_PATH", "/tmp/crossborder_duty_recall.sqlite3"))
    parser.add_argument("--config", default=os.environ.get("CBDR_CONFIG_PATH"))
    args = parser.parse_args(argv)

    engine = BorderRecallEngine(
        db_path=args.db,
        config_path=args.config,
        manifest_dir=os.environ.get("CBDR_MANIFEST_DIR"),
    )
    server = create_server(host=args.host, port=args.port, engine=engine)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        engine.store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
