"""SQLite WAL catalog change ledger service.

Responsibilities:

* persist every raw change event in an append-only evidence table (idempotent by
  ``event_id``);
* adjudicate per-field ordering under out-of-order arrival so late old records
  cannot roll newer price/inventory/facility state back;
* maintain effective-dated ``catalog_price_versions`` with the winning event as
  the auditable basis for every landed price;
* project a deterministic ``CatalogSkuView`` for the recall / quota entries and
  overlay it onto calibrated recall candidates.
"""

from __future__ import annotations

import dataclasses
import json
from decimal import Decimal
from typing import Any, Sequence

from crossborder_duty_recall.bonded_recall_calibrator.contracts import CalibratedCandidate
from crossborder_duty_recall.core import CatalogChangeValidationError, CustomsStore, canonical_sha256
from crossborder_duty_recall.catalog_change_ledger.adjudicator import (
    extract_event_list,
    normalize_catalog_event,
    normalize_instant,
    ordering_is_newer,
    utc_now_iso,
)
from crossborder_duty_recall.catalog_change_ledger.contracts import (
    CatalogEventIngestReceipt,
    CatalogEventRecord,
    CatalogIngestBatchReport,
    CatalogSkuView,
    CatalogSnapshotReport,
    DECISION_APPLIED,
    DECISION_DUPLICATE,
    DECISION_FIRST_WRITE,
    DECISION_STALE_ORDERING,
    INGEST_APPLIED,
    INGEST_DUPLICATE,
    INGEST_REJECTED,
    INGEST_STALE_SKIPPED,
    FieldAdjudicationDecision,
    NormalizedCatalogEvent,
)

WILDCARD = "*"
REVISION_KEY = "catalog_revision"

# SKU-state slots: marker name -> (patch keys, state column).
_SKU_SLOT_PATCHES: dict[str, tuple[str, ...]] = {
    "price": ("price",),
    "shipping": ("shipping",),
    "stock": ("stock_qty", "stock_delta"),
    "cold_requirement": ("requires_cold_chain",),
}
_FACILITY_SLOT_PATCHES: dict[str, tuple[str, ...]] = {
    "warehouse_active": ("warehouse_active",),
    "cold_chain_ready": ("cold_chain_ready",),
}


@dataclasses.dataclass(frozen=True)
class CatalogOverlayReport:
    """Result of overlaying adjudicated catalog state onto a recall candidate batch."""

    views: tuple[CatalogSkuView, ...]
    catalog_revision: int
    catalog_state_hash: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "catalog_revision": self.catalog_revision,
            "catalog_state_hash": self.catalog_state_hash,
            "overlays": [v.to_dict() for v in self.views if v.found],
        }


class CatalogChangeLedgerService:
    """Ingest catalog change events and resolve the adjudicated current catalog view."""

    def __init__(self, store: CustomsStore) -> None:
        self._store = store

    # ------------------------------------------------------------------ meta

    def current_revision(self) -> int:
        with self._store.transaction() as conn:
            return self._read_revision(conn)

    @staticmethod
    def _read_revision(conn: Any) -> int:
        row = conn.execute(
            "SELECT meta_value FROM catalog_ledger_meta WHERE meta_key = ?",
            (REVISION_KEY,),
        ).fetchone()
        return int(row["meta_value"]) if row is not None else 0

    @staticmethod
    def _bump_revision(conn: Any) -> int:
        conn.execute(
            """
            INSERT INTO catalog_ledger_meta (meta_key, meta_value) VALUES (?, '1')
            ON CONFLICT(meta_key) DO UPDATE SET
                meta_value = CAST(CAST(meta_value AS INTEGER) + 1 AS TEXT)
            """,
            (REVISION_KEY,),
        )
        return CatalogChangeLedgerService._read_revision(conn)

    def global_state_hash(self) -> str:
        with self._store.transaction() as conn:
            return self._global_hash(conn, self._read_revision(conn))

    @staticmethod
    def _global_hash(conn: Any, revision: int) -> str:
        sku_rows = conn.execute(
            """
            SELECT sku_id, scope_port, scope_warehouse, price_cny, shipping_cny,
                   price_version_id, price_effective_from, price_event_id,
                   stock_qty, stock_effective_from, stock_event_id,
                   requires_cold_chain, cold_requirement_event_id, state_hash
            FROM catalog_sku_state ORDER BY sku_id, scope_port, scope_warehouse
            """
        ).fetchall()
        facility_rows = conn.execute(
            """
            SELECT facility_type, facility_code, port_code, active, cold_chain_ready,
                   origin_event_id, effective_from, state_hash
            FROM catalog_facility_state ORDER BY facility_type, facility_code
            """
        ).fetchall()
        return canonical_sha256(
            {
                "catalog_revision": revision,
                "sku_states": [dict(r) for r in sku_rows],
                "facility_states": [dict(r) for r in facility_rows],
            }
        )

    # -------------------------------------------------------------- ingestion

    def ingest_event(self, raw_event: dict[str, Any]) -> CatalogEventIngestReceipt:
        """Validate, adjudicate, and persist one catalog change event.

        Raises :class:`CatalogChangeValidationError` for malformed payloads so the
        HTTP layer can return 422; batch ingestion uses :meth:`ingest_payload`
        which captures per-event rejections as receipts.
        """
        event = normalize_catalog_event(raw_event)

        with self._store.transaction() as conn:
            duplicate = conn.execute(
                "SELECT event_id FROM catalog_change_events WHERE event_id = ?",
                (event.event_id,),
            ).fetchone()
            if duplicate is not None:
                revision = self._read_revision(conn)
                return CatalogEventIngestReceipt(
                    event_id=event.event_id,
                    event_type=event.event_type,
                    sku_id=event.sku_id,
                    status=INGEST_DUPLICATE,
                    decisions=(
                        FieldAdjudicationDecision(
                            target="ledger",
                            field="event_id",
                            applied=False,
                            reason_code=DECISION_DUPLICATE,
                            detail="Event id already ingested; replaying the same record is idempotent",
                            incoming_ordering_key=event.ordering_key,
                        ),
                    ),
                    effective_from=event.effective_from,
                    effective_basis=event.effective_basis,
                    ordering_key=event.ordering_key,
                    catalog_revision=revision,
                    catalog_state_hash=self._global_hash(conn, revision),
                )

            decisions: list[FieldAdjudicationDecision] = []
            applied_fields: list[str] = []
            price_version_id: str | None = None
            applied_any = False

            sku_patch = {
                key: value
                for key, value in event.patch.items()
                if key in {p for slots in _SKU_SLOT_PATCHES.values() for p in slots}
            }
            if sku_patch:
                applied_any, price_version_id, slot_decisions, applied_slot_fields = (
                    self._apply_sku_event(conn, event)
                )
                decisions.extend(slot_decisions)
                applied_fields.extend(applied_slot_fields)

            facility_patch = {
                key: value
                for key, value in event.patch.items()
                if key in _FACILITY_SLOT_PATCHES
            }
            if facility_patch and event.facility_type and event.facility_code:
                fac_applied, fac_decisions, fac_fields = self._apply_facility_event(conn, event)
                applied_any = applied_any or fac_applied
                decisions.extend(fac_decisions)
                applied_fields.extend(fac_fields)

            status = INGEST_APPLIED if applied_any else INGEST_STALE_SKIPPED
            ledger_row = event.to_ledger_row()
            conn.execute(
                """
                INSERT INTO catalog_change_events (
                    event_id, event_type, sku_id, scope_port, scope_warehouse,
                    facility_type, facility_code, source, source_seq, event_time,
                    effective_from, effective_basis, received_at, ordering_key,
                    payload_json, event_hash, ingest_status
                ) VALUES (
                    :event_id, :event_type, :sku_id, :scope_port, :scope_warehouse,
                    :facility_type, :facility_code, :source, :source_seq, :event_time,
                    :effective_from, :effective_basis, :received_at, :ordering_key,
                    :payload_json, :event_hash, :ingest_status
                )
                """,
                {**ledger_row, "ingest_status": status},
            )

            revision = self._bump_revision(conn) if applied_any else self._read_revision(conn)
            state_hash = self._global_hash(conn, revision)

        return CatalogEventIngestReceipt(
            event_id=event.event_id,
            event_type=event.event_type,
            sku_id=event.sku_id,
            status=status,
            applied_fields=tuple(applied_fields),
            decisions=tuple(decisions),
            effective_from=event.effective_from,
            effective_basis=event.effective_basis,
            ordering_key=event.ordering_key,
            price_version_id=price_version_id,
            catalog_revision=revision,
            catalog_state_hash=state_hash,
        )

    def ingest_payload(self, payload: Any) -> CatalogIngestBatchReport:
        """Ingest a list/dict/bare-event payload, isolating per-event validation failures."""
        raw_events = extract_event_list(payload)
        receipts: list[CatalogEventIngestReceipt] = []
        for raw in raw_events:
            try:
                receipts.append(self.ingest_event(raw))
            except CatalogChangeValidationError as exc:
                receipts.append(
                    CatalogEventIngestReceipt(
                        event_id=str(raw.get("event_id") or raw.get("change_id") or "UNKNOWN"),
                        event_type=str(
                            raw.get("event_type") or raw.get("change_type") or raw.get("type") or "UNKNOWN"
                        ),
                        sku_id=str(raw.get("sku_id") or raw.get("sku") or ""),
                        status=INGEST_REJECTED,
                        error=str(exc),
                    )
                )

        revision = self.current_revision()
        state_hash = self.global_state_hash()
        return CatalogIngestBatchReport(
            total=len(receipts),
            applied=sum(1 for r in receipts if r.status == INGEST_APPLIED),
            duplicates=sum(1 for r in receipts if r.status == INGEST_DUPLICATE),
            stale_skipped=sum(1 for r in receipts if r.status == INGEST_STALE_SKIPPED),
            rejected=sum(1 for r in receipts if r.status == INGEST_REJECTED),
            applied_field_count=sum(len(r.applied_fields) for r in receipts),
            catalog_revision=revision,
            catalog_state_hash=state_hash,
            receipts=tuple(receipts),
        )

    # ------------------------------------------------------------- sku state

    def _load_sku_state_row(self, conn: Any, sku_id: str, port: str, warehouse: str) -> dict[str, Any] | None:
        row = conn.execute(
            "SELECT * FROM catalog_sku_state WHERE sku_id = ? AND scope_port = ? AND scope_warehouse = ?",
            (sku_id, port, warehouse),
        ).fetchone()
        return dict(row) if row is not None else None

    @staticmethod
    def _state_row_hash(merged: dict[str, Any]) -> str:
        return canonical_sha256(
            {
                "sku_id": merged["sku_id"],
                "scope_port": merged["scope_port"],
                "scope_warehouse": merged["scope_warehouse"],
                "price_cny": str(merged.get("price_cny")) if merged.get("price_cny") is not None else None,
                "shipping_cny": str(merged.get("shipping_cny")) if merged.get("shipping_cny") is not None else None,
                "price_version_id": merged.get("price_version_id"),
                "price_effective_from": merged.get("price_effective_from"),
                "price_event_id": merged.get("price_event_id"),
                "stock_qty": merged.get("stock_qty"),
                "stock_effective_from": merged.get("stock_effective_from"),
                "stock_event_id": merged.get("stock_event_id"),
                "requires_cold_chain": merged.get("requires_cold_chain"),
                "cold_requirement_event_id": merged.get("cold_requirement_event_id"),
                "slot_markers": merged.get("slot_markers"),
            }
        )

    def _apply_sku_event(
        self, conn: Any, event: NormalizedCatalogEvent
    ) -> tuple[bool, str | None, list[FieldAdjudicationDecision], list[str]]:
        sku_id = event.sku_id
        port = event.scope_port
        warehouse = event.scope_warehouse
        target = f"sku:{sku_id}@{port}/{warehouse}"
        current = self._load_sku_state_row(conn, sku_id, port, warehouse)
        markers = json.loads(current["slot_markers_json"]) if current and current.get("slot_markers_json") else {}

        merged: dict[str, Any] = {
            "sku_id": sku_id,
            "scope_port": port,
            "scope_warehouse": warehouse,
            "price_cny": Decimal(current["price_cny"]) if current and current["price_cny"] is not None else None,
            "shipping_cny": Decimal(current["shipping_cny"]) if current and current["shipping_cny"] is not None else None,
            "price_version_id": current["price_version_id"] if current else None,
            "price_effective_from": current["price_effective_from"] if current else None,
            "price_event_id": current["price_event_id"] if current else None,
            "stock_qty": current["stock_qty"] if current else None,
            "stock_effective_from": current["stock_effective_from"] if current else None,
            "stock_event_id": current["stock_event_id"] if current else None,
            "requires_cold_chain": (
                bool(current["requires_cold_chain"]) if current and current["requires_cold_chain"] is not None else None
            ),
            "cold_requirement_event_id": current["cold_requirement_event_id"] if current else None,
        }

        decisions: list[FieldAdjudicationDecision] = []
        applied_fields: list[str] = []
        applied_any = False
        cost_slot_applied = False

        for slot, patch_keys in _SKU_SLOT_PATCHES.items():
            present_keys = [key for key in patch_keys if key in event.patch]
            if not present_keys:
                continue
            previous_key = markers.get(slot)
            newer = ordering_is_newer(event.ordering_key, previous_key)
            if not newer:
                for key in present_keys:
                    decisions.append(
                        FieldAdjudicationDecision(
                            target=target,
                            field=key,
                            applied=False,
                            reason_code=DECISION_STALE_ORDERING,
                            detail=(
                                f"Late/old {event.event_type} record {event.event_id} ordering "
                                f"{event.ordering_key} is older than current {slot} marker {previous_key}; "
                                "newer catalog state must not be rolled back"
                            ),
                            incoming_ordering_key=event.ordering_key,
                            previous_ordering_key=previous_key,
                        )
                    )
                continue

            is_first = previous_key is None
            markers[slot] = event.ordering_key
            applied_any = True
            applied_fields.append(slot)
            reason = DECISION_FIRST_WRITE if is_first else DECISION_APPLIED
            decisions.append(
                FieldAdjudicationDecision(
                    target=target,
                    field=",".join(present_keys),
                    applied=True,
                    reason_code=reason,
                    detail=(
                        f"{slot} adjudicated to event {event.event_id} "
                        f"(effective_from={event.effective_from}, basis={event.effective_basis})"
                    ),
                    incoming_ordering_key=event.ordering_key,
                    previous_ordering_key=previous_key,
                )
            )

            if slot == "price":
                merged["price_cny"] = event.patch["price"]
                cost_slot_applied = True
                merged["price_event_id"] = event.event_id
                merged["price_effective_from"] = event.effective_from
            elif slot == "shipping":
                merged["shipping_cny"] = event.patch["shipping"]
                cost_slot_applied = True
                merged["price_event_id"] = event.event_id
                merged["price_effective_from"] = event.effective_from
            elif slot == "stock":
                if "stock_qty" in event.patch:
                    merged["stock_qty"] = int(event.patch["stock_qty"])
                else:
                    delta = int(event.patch.get("stock_delta", 0))
                    base = int(merged["stock_qty"] or 0)
                    merged["stock_qty"] = max(0, base + delta)
                merged["stock_event_id"] = event.event_id
                merged["stock_effective_from"] = event.effective_from
            elif slot == "cold_requirement":
                merged["requires_cold_chain"] = bool(event.patch["requires_cold_chain"])
                merged["cold_requirement_event_id"] = event.event_id

        price_version_id: str | None = None
        if cost_slot_applied:
            price = merged["price_cny"] or Decimal("0.00")
            shipping = merged["shipping_cny"] or Decimal("0.00")
            price_version_id = self._insert_price_version(
                conn=conn,
                event=event,
                sku_id=sku_id,
                port=port,
                warehouse=warehouse,
                price=price,
                shipping=shipping,
            )
            merged["price_version_id"] = price_version_id

        now = utc_now_iso()
        state_hash = self._state_row_hash({**merged, "slot_markers": markers})
        self._upsert_sku_state(conn, merged, markers, state_hash, now)
        return applied_any, price_version_id, decisions, applied_fields

    @staticmethod
    def _upsert_sku_state(
        conn: Any,
        merged: dict[str, Any],
        markers: dict[str, Any],
        state_hash: str,
        now: str,
    ) -> None:
        conn.execute(
            """
            INSERT INTO catalog_sku_state (
                sku_id, scope_port, scope_warehouse,
                price_cny, shipping_cny, price_version_id, price_effective_from, price_event_id,
                stock_qty, stock_effective_from, stock_event_id,
                requires_cold_chain, cold_requirement_event_id,
                slot_markers_json, state_revision, state_hash, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
            ON CONFLICT(sku_id, scope_port, scope_warehouse) DO UPDATE SET
                price_cny = excluded.price_cny,
                shipping_cny = excluded.shipping_cny,
                price_version_id = excluded.price_version_id,
                price_effective_from = excluded.price_effective_from,
                price_event_id = excluded.price_event_id,
                stock_qty = excluded.stock_qty,
                stock_effective_from = excluded.stock_effective_from,
                stock_event_id = excluded.stock_event_id,
                requires_cold_chain = excluded.requires_cold_chain,
                cold_requirement_event_id = excluded.cold_requirement_event_id,
                slot_markers_json = excluded.slot_markers_json,
                state_hash = excluded.state_hash,
                updated_at = excluded.updated_at
            """,
            (
                merged["sku_id"],
                merged["scope_port"],
                merged["scope_warehouse"],
                str(merged["price_cny"]) if merged["price_cny"] is not None else None,
                str(merged["shipping_cny"]) if merged["shipping_cny"] is not None else None,
                merged["price_version_id"],
                merged["price_effective_from"],
                merged["price_event_id"],
                merged["stock_qty"],
                merged["stock_effective_from"],
                merged["stock_event_id"],
                None if merged["requires_cold_chain"] is None else (1 if merged["requires_cold_chain"] else 0),
                merged["cold_requirement_event_id"],
                json.dumps(markers, ensure_ascii=False, sort_keys=True),
                state_hash,
                now,
            ),
        )

    def _insert_price_version(
        self,
        conn: Any,
        event: NormalizedCatalogEvent,
        sku_id: str,
        port: str,
        warehouse: str,
        price: Decimal,
        shipping: Decimal,
    ) -> str:
        version_hash = canonical_sha256(
            {
                "sku_id": sku_id,
                "scope_port": port,
                "scope_warehouse": warehouse,
                "price": str(price),
                "shipping": str(shipping),
                "effective_from": event.effective_from,
                "origin_event_id": event.event_id,
                "ordering_key": event.ordering_key,
            }
        )
        version_id = f"CPV-{version_hash[:16].upper()}"
        now = utc_now_iso()
        # Close the previously open version of this scope; adjudication guarantees
        # the new effective point is not earlier than the winner it supersedes.
        conn.execute(
            """
            UPDATE catalog_price_versions
               SET effective_to = ?
             WHERE sku_id = ? AND scope_port = ? AND scope_warehouse = ?
               AND effective_to IS NULL
               AND effective_from <= ?
            """,
            (event.effective_from, sku_id, port, warehouse, event.effective_from),
        )
        conn.execute(
            """
            INSERT OR IGNORE INTO catalog_price_versions (
                price_version_id, sku_id, scope_port, scope_warehouse,
                price_cny, shipping_cny, effective_from, effective_to,
                origin_event_id, ordering_key, version_hash, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?)
            """,
            (
                version_id,
                sku_id,
                port,
                warehouse,
                str(price.quantize(Decimal("0.01"))),
                str(shipping.quantize(Decimal("0.01"))),
                event.effective_from,
                event.event_id,
                event.ordering_key,
                version_hash,
                now,
            ),
        )
        return version_id

    # ------------------------------------------------------------- facility

    def _apply_facility_event(
        self, conn: Any, event: NormalizedCatalogEvent
    ) -> tuple[bool, list[FieldAdjudicationDecision], list[str]]:
        facility_type = str(event.facility_type)
        facility_code = str(event.facility_code)
        target = f"facility:{facility_type}:{facility_code}"
        row = conn.execute(
            "SELECT * FROM catalog_facility_state WHERE facility_type = ? AND facility_code = ?",
            (facility_type, facility_code),
        ).fetchone()
        current = dict(row) if row is not None else None
        markers = json.loads(current["slot_markers_json"]) if current and current.get("slot_markers_json") else {}

        active = current["active"] if current and current["active"] is not None else None
        cold_ready = (
            current["cold_chain_ready"] if current and current["cold_chain_ready"] is not None else None
        )
        port_code = current["port_code"] if current and current.get("port_code") else (
            event.scope_port if event.scope_port != WILDCARD else None
        )

        decisions: list[FieldAdjudicationDecision] = []
        applied_fields: list[str] = []
        applied_any = False

        for slot, patch_keys in _FACILITY_SLOT_PATCHES.items():
            present = [key for key in patch_keys if key in event.patch]
            if not present:
                continue
            previous_key = markers.get(slot)
            if not ordering_is_newer(event.ordering_key, previous_key):
                decisions.append(
                    FieldAdjudicationDecision(
                        target=target,
                        field=",".join(present),
                        applied=False,
                        reason_code=DECISION_STALE_ORDERING,
                        detail=(
                            f"Late/old facility record {event.event_id} loses ordering against "
                            f"{slot} marker {previous_key}; facility state stays at the newer change"
                        ),
                        incoming_ordering_key=event.ordering_key,
                        previous_ordering_key=previous_key,
                    )
                )
                continue
            markers[slot] = event.ordering_key
            applied_any = True
            applied_fields.append(slot)
            decisions.append(
                FieldAdjudicationDecision(
                    target=target,
                    field=",".join(present),
                    applied=True,
                    reason_code=DECISION_FIRST_WRITE if previous_key is None else DECISION_APPLIED,
                    detail=f"{slot} adjudicated to event {event.event_id} (effective_from={event.effective_from})",
                    incoming_ordering_key=event.ordering_key,
                    previous_ordering_key=previous_key,
                )
            )
            if slot == "warehouse_active":
                active = 1 if bool(event.patch["warehouse_active"]) else 0
            elif slot == "cold_chain_ready":
                cold_ready = 1 if bool(event.patch["cold_chain_ready"]) else 0

        state_hash = canonical_sha256(
            {
                "facility_type": facility_type,
                "facility_code": facility_code,
                "active": active,
                "cold_chain_ready": cold_ready,
                "markers": markers,
            }
        )
        now = utc_now_iso()
        conn.execute(
            """
            INSERT INTO catalog_facility_state (
                facility_type, facility_code, port_code, active, cold_chain_ready,
                ordering_key, origin_event_id, effective_from, slot_markers_json,
                state_hash, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(facility_type, facility_code) DO UPDATE SET
                port_code = COALESCE(excluded.port_code, catalog_facility_state.port_code),
                active = excluded.active,
                cold_chain_ready = excluded.cold_chain_ready,
                ordering_key = excluded.ordering_key,
                origin_event_id = excluded.origin_event_id,
                effective_from = excluded.effective_from,
                slot_markers_json = excluded.slot_markers_json,
                state_hash = excluded.state_hash,
                updated_at = excluded.updated_at
            """,
            (
                facility_type,
                facility_code,
                port_code,
                active,
                cold_ready,
                event.ordering_key,
                event.event_id,
                event.effective_from,
                json.dumps(markers, ensure_ascii=False, sort_keys=True),
                state_hash,
                now,
            ),
        )
        return applied_any, decisions, applied_fields

    # ------------------------------------------------------------- reads

    def resolve_view(
        self,
        sku_id: str,
        port_code: str | None = None,
        warehouse_id: str | None = None,
        *,
        as_of: str | None = None,
    ) -> CatalogSkuView:
        """Resolve the adjudicated view for a candidate, layering exact scope over wildcards."""
        port = port_code or WILDCARD
        warehouse = warehouse_id or WILDCARD

        with self._store.transaction() as conn:
            scope_rows: dict[tuple[str, str], dict[str, Any]] = {}
            for scope_port, scope_wh in (
                (port, warehouse),
                (port, WILDCARD),
                (WILDCARD, WILDCARD),
            ):
                row = self._load_sku_state_row(conn, sku_id, scope_port, scope_wh)
                if row is not None:
                    scope_rows[(scope_port, scope_wh)] = row

            fac_wh = None
            if warehouse != WILDCARD:
                r = conn.execute(
                    "SELECT * FROM catalog_facility_state WHERE facility_type = 'WAREHOUSE' AND facility_code = ?",
                    (warehouse,),
                ).fetchone()
                fac_wh = dict(r) if r is not None else None
            fac_port = None
            if port != WILDCARD:
                r = conn.execute(
                    "SELECT * FROM catalog_facility_state WHERE facility_type = 'PORT' AND facility_code = ?",
                    (port,),
                ).fetchone()
                fac_port = dict(r) if r is not None else None

            revision = self._read_revision(conn)
            as_of_version = None
            if as_of is not None:
                asof_iso = normalize_instant(as_of, field_name="as_of") or utc_now_iso()
                pv = conn.execute(
                    """
                    SELECT * FROM catalog_price_versions
                     WHERE sku_id = ?
                       AND effective_from <= ?
                       AND (effective_to IS NULL OR effective_to > ?)
                     ORDER BY effective_from DESC, rowid DESC LIMIT 1
                    """,
                    (sku_id, asof_iso, asof_iso),
                ).fetchone()
                as_of_version = dict(pv) if pv is not None else None

        def pick(column: str) -> tuple[Any, dict[str, Any] | None]:
            for scope in ((port, warehouse), (port, WILDCARD), (WILDCARD, WILDCARD)):
                row = scope_rows.get(scope)
                if row is not None and row[column] is not None:
                    return row[column], row
            return None, None

        price_raw, price_row = pick("price_cny")
        shipping_raw, shipping_row = pick("shipping_cny")
        stock_raw, stock_row = pick("stock_qty")
        cold_req_raw, cold_req_row = pick("requires_cold_chain")
        pv_id, pv_row = pick("price_version_id")
        price_eff, price_eff_row = pick("price_effective_from")
        price_evt, price_evt_row = pick("price_event_id")
        stock_eff = stock_row["stock_effective_from"] if stock_row else None
        stock_evt = stock_row["stock_event_id"] if stock_row else None
        cold_req_evt = cold_req_row["cold_requirement_event_id"] if cold_req_row else None

        declared_price = Decimal(str(price_raw)) if price_raw is not None else None
        shipping = Decimal(str(shipping_raw)) if shipping_raw is not None else None
        price_version_id = pv_id
        price_effective_from = price_eff
        price_event_id = price_evt

        if as_of_version is not None:
            declared_price = Decimal(str(as_of_version["price_cny"]))
            shipping = Decimal(str(as_of_version["shipping_cny"]))
            price_version_id = as_of_version["price_version_id"]
            price_effective_from = as_of_version["effective_from"]
            price_event_id = as_of_version["origin_event_id"]

        warehouse_active: bool | None = None
        warehouse_event_id: str | None = None
        cold_ready: bool | None = None
        cold_event_id: str | None = None
        for fac in (fac_wh, fac_port):
            if fac is None:
                continue
            markers = json.loads(fac.get("slot_markers_json") or "{}")
            if warehouse_active is None and fac["active"] is not None:
                warehouse_active = bool(fac["active"])
                warehouse_event_id = self._marker_event_id(markers, "warehouse_active") or fac.get("origin_event_id")
            if cold_ready is None and fac["cold_chain_ready"] is not None:
                cold_ready = bool(fac["cold_chain_ready"])
                cold_event_id = self._marker_event_id(markers, "cold_chain_ready") or fac.get("origin_event_id")

        found = bool(scope_rows) or fac_wh is not None or fac_port is not None or as_of_version is not None
        basis = {
            "price": {
                "price_version_id": price_version_id,
                "effective_from": price_effective_from,
                "origin_event_id": price_event_id,
            } if declared_price is not None else None,
            "stock": {
                "effective_from": stock_eff,
                "origin_event_id": stock_evt,
                "stock_qty": int(stock_raw) if stock_raw is not None else None,
            } if stock_raw is not None else None,
            "warehouse_facility": {
                "warehouse_id": warehouse if warehouse != WILDCARD else None,
                "active": warehouse_active,
                "origin_event_id": warehouse_event_id,
            } if (fac_wh is not None or fac_port is not None) else None,
            "cold_chain_facility": {
                "cold_chain_ready": cold_ready,
                "origin_event_id": cold_event_id,
            } if cold_ready is not None else None,
            "cold_requirement": {
                "requires_cold_chain": bool(cold_req_raw) if cold_req_raw is not None else None,
                "origin_event_id": cold_req_evt,
            } if cold_req_raw is not None else None,
        }
        state_hash = canonical_sha256(
            {
                "sku_id": sku_id,
                "port_code": port,
                "warehouse_id": warehouse,
                "declared_price_cny": str(declared_price) if declared_price is not None else None,
                "shipping_cny": str(shipping) if shipping is not None else None,
                "stock_qty": int(stock_raw) if stock_raw is not None else None,
                "requires_cold_chain": bool(cold_req_raw) if cold_req_raw is not None else None,
                "warehouse_active": warehouse_active,
                "cold_chain_ready": cold_ready,
                "price_event_id": price_event_id,
                "stock_event_id": stock_evt,
                "warehouse_event_id": warehouse_event_id,
                "cold_chain_event_id": cold_event_id,
            }
        )

        return CatalogSkuView(
            sku_id=sku_id,
            port_code=port,
            warehouse_id=warehouse,
            found=found,
            declared_price_cny=declared_price,
            shipping_cny=shipping,
            stock_qty=int(stock_raw) if stock_raw is not None else None,
            requires_cold_chain=bool(cold_req_raw) if cold_req_raw is not None else None,
            warehouse_active=warehouse_active,
            cold_chain_ready=cold_ready,
            price_version_id=price_version_id,
            price_effective_from=price_effective_from,
            price_event_id=price_event_id,
            stock_effective_from=stock_eff,
            stock_event_id=stock_evt,
            cold_requirement_event_id=cold_req_evt,
            warehouse_event_id=warehouse_event_id,
            cold_chain_event_id=cold_event_id,
            catalog_revision=revision,
            state_hash=state_hash,
            basis=basis,
        )

    @staticmethod
    def _marker_event_id(markers: dict[str, Any], slot: str) -> str | None:
        key = markers.get(slot)
        if not key:
            return None
        try:
            return str(json.loads(key)[3])
        except (TypeError, ValueError, IndexError, json.JSONDecodeError):
            return None

    def overlay_candidates(
        self,
        candidates: Sequence[CalibratedCandidate],
        *,
        as_of: str | None = None,
    ) -> tuple[tuple[CalibratedCandidate, ...], CatalogOverlayReport]:
        """Return candidates with adjudicated catalog values patched in, plus per-SKU views."""
        views: list[CatalogSkuView] = []
        overlaid: list[CalibratedCandidate] = []
        for candidate in candidates:
            view = self.resolve_view(
                candidate.sku_id,
                candidate.port_code,
                candidate.warehouse_id,
                as_of=as_of,
            )
            views.append(view)
            if not view.found:
                overlaid.append(candidate)
                continue
            changes: dict[str, Any] = {}
            if view.declared_price_cny is not None and view.declared_price_cny != candidate.declared_price_cny:
                changes["declared_price_cny"] = view.declared_price_cny
            if view.shipping_cny is not None and view.shipping_cny != candidate.shipping_cny:
                changes["shipping_cny"] = view.shipping_cny
            if view.stock_qty is not None and int(view.stock_qty) != int(candidate.stock_qty):
                changes["stock_qty"] = int(view.stock_qty)
            if view.requires_cold_chain is not None and bool(view.requires_cold_chain) != bool(
                candidate.requires_cold_chain
            ):
                changes["requires_cold_chain"] = bool(view.requires_cold_chain)
            overlaid.append(dataclasses.replace(candidate, **changes) if changes else candidate)

        revision = self.current_revision()
        return tuple(overlaid), CatalogOverlayReport(
            views=tuple(views),
            catalog_revision=revision,
            catalog_state_hash=self.global_state_hash() if revision else "",
        )

    def snapshot(self) -> CatalogSnapshotReport:
        """Return the full projected catalog state plus event counters."""
        with self._store.transaction() as conn:
            revision = self._read_revision(conn)
            state_hash = self._global_hash(conn, revision)
            state_rows = conn.execute(
                "SELECT sku_id, scope_port, scope_warehouse FROM catalog_sku_state ORDER BY sku_id"
            ).fetchall()
            facility_rows = conn.execute(
                "SELECT * FROM catalog_facility_state ORDER BY facility_type, facility_code"
            ).fetchall()
            counts = conn.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN ingest_status = 'APPLIED' THEN 1 ELSE 0 END) AS applied,
                    SUM(CASE WHEN ingest_status = 'STALE_SKIPPED' THEN 1 ELSE 0 END) AS stale
                FROM catalog_change_events
                """
            ).fetchone()

        views = tuple(
            self.resolve_view(
                str(r["sku_id"]),
                None if str(r["scope_port"]) == WILDCARD else str(r["scope_port"]),
                None if str(r["scope_warehouse"]) == WILDCARD else str(r["scope_warehouse"]),
            )
            for r in state_rows
        )
        facilities = tuple(dict(r) for r in facility_rows)
        return CatalogSnapshotReport(
            catalog_revision=revision,
            catalog_state_hash=state_hash,
            sku_views=views,
            facilities=facilities,
            event_count=int(counts["total"] or 0),
            applied_event_count=int(counts["applied"] or 0),
            stale_event_count=int(counts["stale"] or 0),
        )

    def query_events(
        self,
        *,
        sku_id: str | None = None,
        limit: int = 50,
    ) -> tuple[CatalogEventRecord, ...]:
        """Query the append-only event evidence trail, newest first."""
        clauses: list[str] = []
        params: list[Any] = []
        if sku_id:
            clauses.append("sku_id = ?")
            params.append(sku_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(int(limit), 1))
        with self._store.transaction() as conn:
            rows = conn.execute(
                f"SELECT * FROM catalog_change_events {where} ORDER BY rowid DESC LIMIT ?",
                tuple(params),
            ).fetchall()
            return tuple(
                CatalogEventRecord(
                    event_id=str(r["event_id"]),
                    event_type=str(r["event_type"]),
                    sku_id=str(r["sku_id"]),
                    scope_port=str(r["scope_port"]),
                    scope_warehouse=str(r["scope_warehouse"]),
                    facility_type=r["facility_type"],
                    facility_code=r["facility_code"],
                    source=str(r["source"]),
                    source_seq=int(r["source_seq"]) if r["source_seq"] is not None else None,
                    event_time=str(r["event_time"]) if r["event_time"] is not None else None,
                    effective_from=str(r["effective_from"]),
                    effective_basis=str(r["effective_basis"]),
                    received_at=str(r["received_at"]),
                    ordering_key=str(r["ordering_key"]),
                    payload=json.loads(str(r["payload_json"])),
                    event_hash=str(r["event_hash"]),
                    ingest_status=str(r["ingest_status"]),
                )
                for r in rows
            )


# Ergonomic aliases for alternate upstream naming conventions.
CatalogChangeLedgerService.record_event = CatalogChangeLedgerService.ingest_event  # type: ignore[attr-defined]
CatalogChangeLedgerService.apply_event = CatalogChangeLedgerService.ingest_event  # type: ignore[attr-defined]
CatalogChangeLedgerService.handle_event = CatalogChangeLedgerService.ingest_event  # type: ignore[attr-defined]
CatalogChangeLedgerService.record_change = CatalogChangeLedgerService.ingest_event  # type: ignore[attr-defined]
CatalogChangeLedgerService.ingest_events = CatalogChangeLedgerService.ingest_payload  # type: ignore[attr-defined]
CatalogChangeLedgerService.ingest_changes = CatalogChangeLedgerService.ingest_payload  # type: ignore[attr-defined]
