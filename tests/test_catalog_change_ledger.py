"""Unit and integration tests for M8 catalog change ledger (price adjudication, freshness, out-of-order guard).

Covers the issue requirements:
* price/freight changes propagate to the next recall with the adjudicated effective point and evidence;
* stale landed prices / cache verdicts cannot survive an upstream price or shipping update;
* zero stock, warehouse deactivation and cold-chain revocation produce blocking receipts;
* out-of-order old records (and duplicate replays) cannot roll newer price/inventory back;
* the recall and quota entries both consume the adjudicated catalog projection.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from crossborder_duty_recall.api import BorderRecallEngine, process_api_call
from crossborder_duty_recall.border_decision_log import DecisionAuditQuery
from crossborder_duty_recall.catalog_change_ledger import (
    CatalogChangeLedgerService,
)
from crossborder_duty_recall.catalog_change_ledger.adjudicator import (
    build_ordering_key,
    extract_event_list,
    normalize_catalog_event,
    ordering_is_newer,
)
from crossborder_duty_recall.catalog_change_ledger.contracts import (
    INGEST_APPLIED,
    INGEST_DUPLICATE,
    INGEST_REJECTED,
    INGEST_STALE_SKIPPED,
)
from crossborder_duty_recall.cli import main as cli_main
from crossborder_duty_recall.core import CatalogChangeValidationError, CustomsStore


def _sample_dir() -> Path:
    return Path(__file__).resolve().parents[1] / "sample_data"


def _feed_payload(
    sku_id: str,
    *,
    price: str = "300.00",
    shipping: str = "10.00",
    stock: int = 100,
    cold: bool = False,
    warehouse: str = "WH-NGB-01",
    port: str = "NGB_BEILUN",
    hs: str = "33049900",
    origin: str = "JP",
    query: str = "日本 敏感肌 玻尿酸 保湿精华液 50ml",
    buyer: str = "BUYER-CAT-TEST",
) -> dict:
    return {
        "buyer_id": buyer,
        "query_text": query,
        "target_port": port,
        "evaluation_date": "2026-12-05",
        "channel_feeds": [
            {
                "channel_name": "lexical_search",
                "score_scale": "bm25_raw",
                "hits": [
                    {
                        "sku_id": sku_id,
                        "title": f"测试商品 {sku_id} 玻尿酸精华",
                        "hs_code": hs,
                        "origin_country": origin,
                        "port_code": port,
                        "warehouse_id": warehouse,
                        "customs_mode": "1210",
                        "declared_price_cny": price,
                        "shipping_cny": shipping,
                        "stock_qty": stock,
                        "raw_score": 20.0,
                        "rank": 1,
                        "requires_cold_chain": cold,
                    }
                ],
            }
        ],
    }


def _ranked(run: dict, sku_id: str) -> dict | None:
    for item in run["result"]["ranked_items"]:
        if item["sku_id"] == sku_id:
            return item
    return None


def _blocked(run: dict, sku_id: str) -> dict | None:
    for item in run["result"]["blocked_items"]:
        if item["sku_id"] == sku_id:
            return item
    for receipt in run["rejection_receipts"]:
        if receipt["sku_id"] == sku_id:
            return receipt
    return None


class TestCatalogAdjudicator(unittest.TestCase):
    """Normalization, effective-time adjudication basis, and ordering coordinates."""

    def test_alias_tolerant_normalization_and_chinese_fields(self) -> None:
        event = normalize_catalog_event(
            {
                "change_id": "EVT-1",
                "change_type": "改价",
                "sku": "SKU-X",
                "价格": "199.50",
                "运费": "8.00",
                "occurred_at": "2026-12-01",
            }
        )
        self.assertEqual(event.event_id, "EVT-1")
        self.assertEqual(event.event_type, "PRICE_UPDATE")
        self.assertEqual(event.sku_id, "SKU-X")
        self.assertEqual(event.patch["price"], Decimal("199.50"))
        self.assertEqual(event.patch["shipping"], Decimal("8.00"))
        self.assertEqual(event.event_time, "2026-12-01T00:00:00Z")
        self.assertEqual(event.effective_from, "2026-12-01T00:00:00Z")
        self.assertEqual(event.effective_basis, "UPSTREAM_EVENT_TIME")
        self.assertIsNotNone(event.event_hash)

    def test_explicit_effective_from_takes_precedence_and_is_recorded(self) -> None:
        event = normalize_catalog_event(
            {
                "event_id": "EVT-2",
                "event_type": "PRICE_UPDATE",
                "sku_id": "SKU-X",
                "declared_price_cny": "100.00",
                "event_time": "2026-12-10T00:00:00Z",
                "effective_from": "2026-11-01T00:00:00Z",
            }
        )
        self.assertEqual(event.effective_from, "2026-11-01T00:00:00Z")
        self.assertEqual(event.effective_basis, "EXPLICIT_EFFECTIVE_FROM")

    def test_missing_business_time_falls_back_to_ingestion(self) -> None:
        event = normalize_catalog_event(
            {"event_id": "EVT-3", "event_type": "PRICE_UPDATE", "sku_id": "SKU-X", "price": "100.00"}
        )
        self.assertEqual(event.effective_basis, "INGESTION_TIME")
        self.assertEqual(event.effective_from, event.received_at)

    def test_ordering_coordinate_distinguishes_out_of_order_records(self) -> None:
        now = "2026-12-05T00:00:00Z"
        newer = build_ordering_key(source_seq=2, event_time="2026-12-04T10:00:00Z", received_at=now, event_id="NEW")
        older_late = build_ordering_key(source_seq=1, event_time="2026-11-28T00:00:00Z", received_at=now, event_id="OLD")
        self.assertTrue(ordering_is_newer(newer, older_late))
        self.assertFalse(ordering_is_newer(older_late, newer))
        self.assertTrue(ordering_is_newer(newer, None))

        t_new = build_ordering_key(source_seq=None, event_time="2026-12-04T10:00:00Z", received_at=now, event_id="N")
        t_old = build_ordering_key(source_seq=None, event_time="2026-11-28T00:00:00Z", received_at=now, event_id="O")
        self.assertTrue(ordering_is_newer(t_new, t_old))

    def test_extract_event_list_supports_all_payload_shapes(self) -> None:
        self.assertEqual(len(extract_event_list([{"event_id": "a"}])), 1)
        self.assertEqual(len(extract_event_list({"events": [{"event_id": "a"}, {"event_id": "b"}]})), 2)
        self.assertEqual(len(extract_event_list({"changes": [{"event_id": "a"}]})), 1)
        self.assertEqual(len(extract_event_list({"event": {"event_id": "a"}})), 1)
        self.assertEqual(len(extract_event_list({"event_id": "bare"})), 1)
        with self.assertRaises(CatalogChangeValidationError):
            extract_event_list({"unrelated": 1})

    def test_malformed_event_raises_validation_error(self) -> None:
        with self.assertRaises(CatalogChangeValidationError):
            normalize_catalog_event({"event_id": "BAD", "event_type": "NOT_A_TYPE"})
        with self.assertRaises(CatalogChangeValidationError):
            normalize_catalog_event({"event_id": "BAD", "event_type": "PRICE_UPDATE", "sku_id": "S", "price": "not-a-number"})
        with self.assertRaises(CatalogChangeValidationError):
            normalize_catalog_event({"event_id": "BAD", "event_type": "PRICE_UPDATE"})  # missing sku


class TestCatalogChangeLedgerService(unittest.TestCase):
    """Ledger adjudication, versioning, idempotency, and projection semantics."""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.store = CustomsStore(Path(self.tmpdir.name) / "catalog.sqlite3")
        self.service = CatalogChangeLedgerService(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def test_price_versions_are_effective_dated_with_event_basis(self) -> None:
        r1 = self.service.ingest_event(
            {
                "event_id": "P1",
                "event_type": "PRICE_UPDATE",
                "sku_id": "S1",
                "declared_price_cny": "100.00",
                "shipping_cny": "10.00",
                "effective_from": "2026-01-01T00:00:00Z",
                "source_seq": 1,
            }
        )
        r2 = self.service.ingest_event(
            {
                "event_id": "P2",
                "event_type": "PRICE_UPDATE",
                "sku_id": "S1",
                "declared_price_cny": "120.00",
                "shipping_cny": "12.00",
                "effective_from": "2026-02-01T00:00:00Z",
                "source_seq": 2,
            }
        )
        self.assertEqual(r1.status, INGEST_APPLIED)
        self.assertEqual(r2.status, INGEST_APPLIED)
        self.assertIsNotNone(r2.price_version_id)

        current = self.service.resolve_view("S1")
        self.assertEqual(current.declared_price_cny, Decimal("120.00"))
        self.assertEqual(current.shipping_cny, Decimal("12.00"))
        self.assertEqual(current.price_event_id, "P2")
        self.assertEqual(current.price_effective_from, "2026-02-01T00:00:00Z")

        historical = self.service.resolve_view("S1", as_of="2026-01-15")
        self.assertEqual(historical.declared_price_cny, Decimal("100.00"))
        self.assertEqual(historical.price_event_id, "P1")

        with self.store.transaction() as conn:
            rows = conn.execute(
                "SELECT origin_event_id, effective_from, effective_to FROM catalog_price_versions "
                "WHERE sku_id='S1' ORDER BY effective_from"
            ).fetchall()
        self.assertEqual([r["origin_event_id"] for r in rows], ["P1", "P2"])
        self.assertEqual(rows[0]["effective_to"], "2026-02-01T00:00:00Z")
        self.assertIsNone(rows[1]["effective_to"])

    def test_late_old_price_record_is_stale_and_cannot_roll_back(self) -> None:
        self.service.ingest_event(
            {
                "event_id": "NEW",
                "event_type": "PRICE_UPDATE",
                "sku_id": "S1",
                "price": "200.00",
                "shipping_cny": "20.00",
                "source_seq": 200,
            }
        )
        stale = self.service.ingest_event(
            {
                "event_id": "OLD-LATE",
                "event_type": "PRICE_CHANGE",
                "sku_id": "S1",
                "price": "100.00",
                "shipping_cny": "1.00",
                "source_seq": 100,
                "event_time": "2026-01-01T00:00:00Z",
            }
        )
        self.assertEqual(stale.status, INGEST_STALE_SKIPPED)
        self.assertEqual(stale.applied_fields, ())
        self.assertEqual(len(stale.decisions), 2)
        for decision in stale.decisions:
            self.assertFalse(decision.applied)
            self.assertEqual(decision.reason_code, "STALE_ORDERING")

        view = self.service.resolve_view("S1")
        self.assertEqual(view.declared_price_cny, Decimal("200.00"))
        self.assertEqual(view.shipping_cny, Decimal("20.00"))
        self.assertEqual(view.price_event_id, "NEW")

        records = self.service.query_events(sku_id="S1")
        statuses = {r.event_id: r.ingest_status for r in records}
        self.assertEqual(statuses["OLD-LATE"], "STALE_SKIPPED")
        self.assertEqual(statuses["NEW"], "APPLIED")

    def test_old_record_cannot_roll_back_new_price_even_when_it_carries_other_fields(self) -> None:
        # Newer price-only change wins the price slot; a late old full snapshot must
        # not overwrite the newer price (per-field monotonic adjudication).
        self.service.ingest_event(
            {"event_id": "NEW-PRICE", "event_type": "PRICE_UPDATE", "sku_id": "S11", "price": "200.00", "source_seq": 20}
        )
        late = self.service.ingest_event(
            {
                "event_id": "OLD-FULL",
                "event_type": "PRICE_UPDATE",
                "sku_id": "S11",
                "price": "100.00",
                "shipping_cny": "7.00",
                "source_seq": 10,
            }
        )
        price_decision = next(d for d in late.decisions if d.field == "price")
        self.assertFalse(price_decision.applied)
        view = self.service.resolve_view("S11")
        self.assertEqual(view.declared_price_cny, Decimal("200.00"))

    def test_late_old_stock_record_cannot_restore_zero_inventory(self) -> None:
        self.service.ingest_event(
            {"event_id": "ZERO", "event_type": "INVENTORY_ZERO", "sku_id": "S2", "source_seq": 5}
        )
        late_restore = self.service.ingest_event(
            {"event_id": "OLD-STOCK", "event_type": "STOCK_CHANGE", "sku_id": "S2", "stock_qty": 999, "source_seq": 4}
        )
        self.assertEqual(late_restore.status, INGEST_STALE_SKIPPED)
        view = self.service.resolve_view("S2")
        self.assertEqual(view.stock_qty, 0)
        self.assertEqual(view.stock_event_id, "ZERO")

    def test_duplicate_event_id_is_idempotent(self) -> None:
        payload = {"event_id": "DUP", "event_type": "PRICE_UPDATE", "sku_id": "S3", "price": "50.00"}
        first = self.service.ingest_event(payload)
        second = self.service.ingest_event(dict(payload))
        self.assertEqual(first.status, INGEST_APPLIED)
        self.assertEqual(second.status, INGEST_DUPLICATE)
        self.assertEqual(self.service.current_revision(), 1)
        self.assertEqual(len(self.service.query_events(sku_id="S3")), 1)

    def test_restock_delta_and_partial_shipping_patch_preserve_price(self) -> None:
        self.service.ingest_event(
            {"event_id": "P", "event_type": "PRICE_UPDATE", "sku_id": "S4", "price": "250.00", "shipping": "9.00", "source_seq": 1}
        )
        restock = self.service.ingest_event(
            {"event_id": "R", "event_type": "RESTOCK", "sku_id": "S4", "restock_qty": 120, "source_seq": 2}
        )
        self.assertEqual(restock.status, INGEST_APPLIED)
        view = self.service.resolve_view("S4")
        self.assertEqual(view.stock_qty, 120)
        self.assertEqual(view.declared_price_cny, Decimal("250.00"))
        self.assertEqual(view.shipping_cny, Decimal("9.00"))

        shipping_only = self.service.ingest_event(
            {"event_id": "SH", "event_type": "SHIPPING_UPDATE", "sku_id": "S4", "shipping_cny": "3.00", "source_seq": 3}
        )
        self.assertEqual(shipping_only.status, INGEST_APPLIED)
        view2 = self.service.resolve_view("S4")
        self.assertEqual(view2.shipping_cny, Decimal("3.00"))
        self.assertEqual(view2.declared_price_cny, Decimal("250.00"))

    def test_facility_deactivation_and_cold_revocation_adjudicated(self) -> None:
        off = self.service.ingest_event(
            {"event_id": "WH-OFF", "event_type": "WAREHOUSE_DEACTIVATE", "warehouse_id": "WH-1", "port_code": "P1", "source_seq": 1}
        )
        self.assertEqual(off.status, INGEST_APPLIED)
        late_on = self.service.ingest_event(
            {"event_id": "WH-ON-OLD", "event_type": "WAREHOUSE_ACTIVATE", "warehouse_id": "WH-1", "source_seq": 0}
        )
        self.assertEqual(late_on.status, INGEST_STALE_SKIPPED)
        view = self.service.resolve_view("S-ANY", "P1", "WH-1")
        self.assertFalse(view.warehouse_active)
        self.assertEqual(view.warehouse_event_id, "WH-OFF")

        cold = self.service.ingest_event(
            {"event_id": "COLD-OFF", "event_type": "COLD_CHAIN_STATUS", "warehouse_id": "WH-1", "cold_chain_ready": False, "source_seq": 2}
        )
        self.assertEqual(cold.status, INGEST_APPLIED)
        view2 = self.service.resolve_view("S-ANY", "P1", "WH-1")
        self.assertFalse(view2.cold_chain_ready)
        self.assertEqual(view2.cold_chain_event_id, "COLD-OFF")

    def test_scope_layering_exact_warehouse_overrides_port_over_sku_wildcard(self) -> None:
        self.service.ingest_event({"event_id": "W", "event_type": "PRICE_UPDATE", "sku_id": "S9", "price": "100.00"})
        self.service.ingest_event(
            {"event_id": "P", "event_type": "PRICE_UPDATE", "sku_id": "S9", "port_code": "P1", "price": "110.00"}
        )
        self.service.ingest_event(
            {"event_id": "H", "event_type": "PRICE_UPDATE", "sku_id": "S9", "port_code": "P1", "warehouse_id": "WH-X", "price": "120.00"}
        )
        self.assertEqual(self.service.resolve_view("S9", "P1", "WH-X").declared_price_cny, Decimal("120.00"))
        self.assertEqual(self.service.resolve_view("S9", "P1", "WH-OTHER").declared_price_cny, Decimal("110.00"))
        self.assertEqual(self.service.resolve_view("S9", "P2", "WH-Y").declared_price_cny, Decimal("100.00"))

    def test_batch_report_isolates_rejected_event(self) -> None:
        report = self.service.ingest_payload(
            {
                "events": [
                    {"event_id": "OK", "event_type": "PRICE_UPDATE", "sku_id": "S", "price": "1.00"},
                    {"event_id": "BAD", "event_type": "BOGUS"},
                ]
            }
        )
        self.assertEqual(report.total, 2)
        self.assertEqual(report.applied, 1)
        self.assertEqual(report.rejected, 1)
        rejected = [r for r in report.receipts if r.status == INGEST_REJECTED][0]
        self.assertIn("Unknown catalog event type", rejected.error)


class TestCatalogRecallFreshnessIntegration(unittest.TestCase):
    """Engine-level regression tests proving the recall/quota entries deliver adjudicated state."""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "catalog_e2e.sqlite3"
        self.engine = BorderRecallEngine(db_path=self.db_path, bootstrap_default_tariff=True)

    def tearDown(self) -> None:
        self.engine.store.close()
        self.tmpdir.cleanup()

    def test_price_change_after_warm_cache_replaces_old_landed_price(self) -> None:
        feed = json.loads((_sample_dir() / "bonded_catalog_feed.json").read_text(encoding="utf-8"))
        run1 = self.engine.execute_recall(feed)
        run_warm = self.engine.execute_recall(feed)
        before = _ranked(run1, "SKU-JP-SERUM-01")
        self.assertEqual(before["declared_price_cny"], "328.00")
        self.assertEqual(before["shipping_cny"], "12.00")
        self.assertEqual(before["landed_total_cny"], "370.94")
        self.assertGreater(run_warm["clearance_stats"]["cache_hits"], 0)

        # Upstream price + freight update arrives (via the ledger directly; the
        # cache key is bound to the catalog state hash so stale verdicts cannot hit).
        receipt = self.engine.catalog_ledger.ingest_event(
            {
                "event_id": "SERUM-NEW-PRICE",
                "event_type": "PRICE_UPDATE",
                "sku_id": "SKU-JP-SERUM-01",
                "port_code": "NGB_BEILUN",
                "warehouse_id": "WH-NGB-01",
                "source_seq": 102,
                "event_time": "2026-12-04T10:00:00Z",
                "effective_from": "2026-12-04T10:00:00Z",
                "declared_price_cny": "299.00",
                "shipping_cny": "10.00",
            }
        )
        self.assertEqual(receipt.status, INGEST_APPLIED)

        run_after = self.engine.execute_recall(feed)
        after = _ranked(run_after, "SKU-JP-SERUM-01")
        self.assertIsNotNone(after)
        self.assertEqual(after["declared_price_cny"], "299.00")
        self.assertEqual(after["shipping_cny"], "10.00")
        self.assertEqual(after["landed_total_cny"], "337.12")
        # Only the serum cache key rotated; the other six candidates stay warm.
        self.assertEqual(run_after["clearance_stats"]["cache_misses"], 1)
        self.assertEqual(run_after["clearance_stats"]["cache_hits"], 6)

        # Evidence basis is exposed in the response and persisted in the chain payload.
        overlay = next(
            v for v in run_after["catalog_sync"]["overlays"] if v["sku_id"] == "SKU-JP-SERUM-01"
        )
        self.assertEqual(overlay["price_event_id"], "SERUM-NEW-PRICE")
        self.assertEqual(overlay["price_effective_from"], "2026-12-04T10:00:00Z")
        latest = self.engine.decision_log.query_decisions(DecisionAuditQuery(limit=1))[0]
        self.assertIsNotNone(latest.payload.get("catalog_sync"))
        self.assertTrue(self.engine.decision_log.verify_integrity().is_intact)

        # Same buyer repeating the recall sees the same adjudicated price (no flapping).
        run_repeat = self.engine.execute_recall(feed)
        repeat = _ranked(run_repeat, "SKU-JP-SERUM-01")
        self.assertEqual(repeat["declared_price_cny"], "299.00")
        self.assertEqual(repeat["landed_total_cny"], "337.12")
        self.assertEqual(run_repeat["clearance_stats"]["cache_hits"], 7)

    def test_shipping_update_invalidates_old_landed_price(self) -> None:
        payload = _feed_payload("SKU-FREIGHT-1", price="300.00", shipping="20.00")
        run1 = self.engine.execute_recall(payload)
        item1 = _ranked(run1, "SKU-FREIGHT-1")
        self.assertEqual(item1["landed_total_cny"], "349.12")  # 320 * 0.091 + 320

        self.engine.catalog_ledger.ingest_event(
            {
                "event_id": "FREIGHT-LOWER",
                "event_type": "SHIPPING_UPDATE",
                "sku_id": "SKU-FREIGHT-1",
                "shipping_cny": "2.00",
                "source_seq": 9,
            }
        )
        run2 = self.engine.execute_recall(payload)
        item2 = _ranked(run2, "SKU-FREIGHT-1")
        self.assertEqual(item2["shipping_cny"], "2.00")
        self.assertEqual(item2["declared_price_cny"], "300.00")
        self.assertEqual(item2["landed_total_cny"], "329.48")  # 302 * 0.091 = 27.48
        self.assertNotEqual(item1["landed_total_cny"], item2["landed_total_cny"])

    def test_zero_stock_warehouse_deactivation_cold_chain_emit_receipts(self) -> None:
        payload = {
            "buyer_id": "BUYER-CAT-BLOCK",
            "query_text": "日本 敏感肌 玻尿酸 保湿精华液",
            "target_port": "NGB_BEILUN",
            "evaluation_date": "2026-12-05",
            "channel_feeds": [
                {
                    "channel_name": "lexical_search",
                    "score_scale": "bm25_raw",
                    "hits": [
                        {
                            "sku_id": "SKU-CAT-STOCK",
                            "title": "清零库存商品",
                            "hs_code": "33049900",
                            "origin_country": "JP",
                            "port_code": "NGB_BEILUN",
                            "warehouse_id": "WH-NGB-01",
                            "customs_mode": "1210",
                            "declared_price_cny": "200.00",
                            "shipping_cny": "5.00",
                            "stock_qty": 80,
                            "raw_score": 20.0,
                            "rank": 1,
                        },
                        {
                            "sku_id": "SKU-CAT-WH",
                            "title": "仓库停用商品",
                            "hs_code": "33049900",
                            "origin_country": "FR",
                            "port_code": "NGB_BEILUN",
                            "warehouse_id": "WH-NGB-02",
                            "customs_mode": "1210",
                            "declared_price_cny": "210.00",
                            "shipping_cny": "6.00",
                            "stock_qty": 40,
                            "raw_score": 19.0,
                            "rank": 2,
                        },
                        {
                            "sku_id": "SKU-CAT-COLD",
                            "title": "冷链商品",
                            "hs_code": "19011010",
                            "origin_country": "NZ",
                            "port_code": "NGB_BEILUN",
                            "warehouse_id": "WH-NGB-01",
                            "customs_mode": "1210",
                            "declared_price_cny": "328.00",
                            "shipping_cny": "12.00",
                            "stock_qty": 180,
                            "raw_score": 18.0,
                            "rank": 3,
                            "requires_cold_chain": True,
                        },
                    ],
                }
            ],
        }
        self.engine.catalog_ledger.ingest_event(
            {"event_id": "EV-ZERO", "event_type": "INVENTORY_ZERO", "sku_id": "SKU-CAT-STOCK"}
        )
        self.engine.catalog_ledger.ingest_event(
            {
                "event_id": "EV-WH-OFF",
                "event_type": "WAREHOUSE_DEACTIVATE",
                "warehouse_id": "WH-NGB-02",
                "port_code": "NGB_BEILUN",
            }
        )
        self.engine.catalog_ledger.ingest_event(
            {
                "event_id": "EV-COLD-OFF",
                "event_type": "COLD_CHAIN_STATUS",
                "warehouse_id": "WH-NGB-01",
                "cold_chain_ready": False,
            }
        )

        run = self.engine.execute_recall(payload)
        stock_block = _blocked(run, "SKU-CAT-STOCK")
        wh_block = _blocked(run, "SKU-CAT-WH")
        cold_block = _blocked(run, "SKU-CAT-COLD")
        self.assertIsNotNone(stock_block)
        self.assertEqual(stock_block["reason_code"], "OUT_OF_BONDED_STOCK")
        self.assertIn("EV-ZERO", stock_block["reason_detail"])
        self.assertIsNotNone(wh_block)
        self.assertEqual(wh_block["reason_code"], "WAREHOUSE_DEACTIVATED")
        self.assertIn("EV-WH-OFF", wh_block["reason_detail"])
        self.assertIsNotNone(cold_block)
        self.assertEqual(cold_block["reason_code"], "COLD_CHAIN_UNAVAILABLE")
        self.assertIn("EV-COLD-OFF", cold_block["reason_detail"])

        receipt_skus = {r["sku_id"]: r["reason_code"] for r in run["rejection_receipts"]}
        self.assertEqual(receipt_skus["SKU-CAT-STOCK"], "OUT_OF_BONDED_STOCK")
        self.assertEqual(receipt_skus["SKU-CAT-WH"], "WAREHOUSE_DEACTIVATED")
        self.assertEqual(receipt_skus["SKU-CAT-COLD"], "COLD_CHAIN_UNAVAILABLE")

        # Receipts are persisted in the tamper-evident decision ledger.
        decision = self.engine.decision_log.query_decisions(DecisionAuditQuery(limit=1))[0]
        persisted = {(r.sku_id, r.reason_code) for r in decision.rejection_receipts}
        self.assertIn(("SKU-CAT-STOCK", "OUT_OF_BONDED_STOCK"), persisted)
        self.assertIn(("SKU-CAT-WH", "WAREHOUSE_DEACTIVATED"), persisted)
        self.assertIn(("SKU-CAT-COLD", "COLD_CHAIN_UNAVAILABLE"), persisted)
        self.assertTrue(self.engine.decision_log.verify_integrity().is_intact)

    def test_inline_catalog_events_in_recall_payload_are_adjudicated(self) -> None:
        payload = _feed_payload("SKU-INLINE", price="100.00", shipping="0.00")
        payload["catalog_events"] = [
            {"event_id": "INLINE-PRICE", "event_type": "PRICE_UPDATE", "sku_id": "SKU-INLINE", "price": "156.00"}
        ]
        run = self.engine.execute_recall(payload)
        item = _ranked(run, "SKU-INLINE")
        self.assertIsNotNone(item)
        self.assertEqual(item["declared_price_cny"], "156.00")
        self.assertEqual(run["catalog_sync"]["inline_ingest"]["applied"], 1)

    def test_sample_drift_scenario_end_to_end(self) -> None:
        scenario = json.loads((_sample_dir() / "catalog_change_events.json").read_text(encoding="utf-8"))
        report = self.engine.catalog_ledger.ingest_payload(scenario["events"])
        by_id = {r.event_id: r.status for r in report.receipts}
        self.assertEqual(by_id["CAT-EVT-SERUM-PRICE-OLD-LATE-100"], INGEST_STALE_SKIPPED)
        self.assertEqual(by_id["CAT-EVT-AMPOULE-STOCK-OLD-LATE-200"], INGEST_STALE_SKIPPED)
        self.assertEqual(by_id["CAT-EVT-SERUM-PRICE-102"], INGEST_DUPLICATE)
        self.assertEqual(report.rejected, 0)

        feed = json.loads((_sample_dir() / "bonded_catalog_feed.json").read_text(encoding="utf-8"))
        run = self.engine.execute_recall(feed)
        serum = _ranked(run, "SKU-JP-SERUM-01")
        self.assertEqual(serum["declared_price_cny"], "299.00")
        self.assertEqual(serum["shipping_cny"], "10.00")
        self.assertEqual(serum["landed_total_cny"], "337.12")
        # No old price may surface anywhere for the serum.
        for item in run["result"]["ranked_items"]:
            if item["sku_id"] == "SKU-JP-SERUM-01":
                self.assertNotIn(item["declared_price_cny"], {"328.00", "309.00", "358.00"})

        ampoule = _blocked(run, "SKU-KR-AMPOULE-03")
        self.assertEqual(ampoule["reason_code"], "WAREHOUSE_DEACTIVATED")
        essence = _blocked(run, "SKU-FR-ESSENCE-02")
        self.assertEqual(essence["reason_code"], "WAREHOUSE_DEACTIVATED")

        cold_run = self.engine.execute_recall(scenario["cold_chain_recall_request"])
        cold = _blocked(cold_run, "SKU-NZ-COLD-FORMULA-08")
        self.assertEqual(cold["reason_code"], "COLD_CHAIN_UNAVAILABLE")
        self.assertTrue(self.engine.decision_log.verify_integrity().is_intact)

    def test_api_catalog_endpoints_and_quota_catalog_resolution(self) -> None:
        status, resp = process_api_call(
            "POST",
            "/api/catalog/events",
            {
                "events": [
                    {"event_id": "API-E1", "event_type": "PRICE_UPDATE", "sku_id": "API-S1", "price": "100.00", "shipping": "5.00", "source_seq": 1},
                    {"event_id": "API-E2", "event_type": "PRICE_UPDATE", "sku_id": "API-S1", "price": "120.00", "source_seq": 2},
                    {"event_id": "API-OLD", "event_type": "PRICE_CHANGE", "sku_id": "API-S1", "price": "90.00", "source_seq": 0},
                ]
            },
            self.engine,
        )
        self.assertEqual(status, 200)
        self.assertEqual(resp["ingest"]["applied"], 2)
        self.assertEqual(resp["ingest"]["stale_skipped"], 1)

        status, state = process_api_call("GET", "/api/catalog/state?sku_id=API-S1", None, self.engine)
        self.assertEqual(status, 200)
        self.assertEqual(state["view"]["declared_price_cny"], "120.00")
        self.assertEqual(state["view"]["price_event_id"], "API-E2")

        # Alias route + single-event shape.
        status, resp = process_api_call(
            "POST", "/api/catalog/changes", {"event_id": "API-WH", "type": "WAREHOUSE_DEACTIVATE", "warehouse_id": "WH-API"}, self.engine
        )
        self.assertEqual(status, 200)
        self.assertEqual(resp["receipt"]["status"], INGEST_APPLIED)

        # Malformed single event -> 422.
        status, bad = process_api_call(
            "POST", "/api/catalog/events", {"event_id": "BAD", "event_type": "NOPE"}, self.engine
        )
        self.assertEqual(status, 422)
        self.assertEqual(bad["error"], "CatalogChangeValidationError")

        # Quota entry values an item without explicit price from the catalog.
        status, quota = process_api_call(
            "POST",
            "/api/quota/check",
            {"buyer_id": "BUYER-API-CAT", "items": [{"sku_id": "API-S1"}]},
            self.engine,
        )
        self.assertEqual(status, 200)
        resolution = quota["catalog_resolutions"][0]
        self.assertEqual(resolution["declared_price_cny"], "120.00")
        self.assertEqual(resolution["shipping_cny"], "5.00")
        self.assertEqual(quota["item_evaluations"][0]["dutiable_value_cny"], "125.00")

        status, events = process_api_call("GET", "/api/catalog/events?sku_id=API-S1", None, self.engine)
        self.assertEqual(status, 200)
        self.assertEqual(events["count"], 3)

    def test_cli_catalog_drift_command_returns_valid_json(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["catalog-drift"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["mode"], "catalog-drift")
        self.assertTrue(payload["serum_price_stable_across_repeats"])
        self.assertEqual(payload["serum_after"]["declared_price_cny"], "299.00")
        self.assertEqual(payload["cold_chain_sku_block"]["reason_code"], "COLD_CHAIN_UNAVAILABLE")
        self.assertTrue(payload["ledger_integrity"]["is_intact"])

    def test_engine_facade_and_alternate_inline_price_updates_key(self) -> None:
        report = self.engine.ingest_catalog_events(
            {"price_updates": [{"event_id": "FAC-1", "sku_id": "SKU-FAC", "price": "410.00"}]}
        )
        self.assertEqual(report.applied, 1)
        view = self.engine.catalog_view("SKU-FAC")
        self.assertEqual(view.declared_price_cny, Decimal("410.00"))

        payload = _feed_payload("SKU-FAC", price="300.00")
        payload["price_updates"] = [
            {"event_id": "FAC-2", "event_type": "PRICE_UPDATE", "sku_id": "SKU-FAC", "price": "415.00"}
        ]
        run = self.engine.execute_recall(payload)
        item = _ranked(run, "SKU-FAC")
        self.assertEqual(item["declared_price_cny"], "415.00")

        status, snapshot = process_api_call("GET", "/api/catalog/snapshot", None, self.engine)
        self.assertEqual(status, 200)
        self.assertGreaterEqual(snapshot["snapshot"]["event_count"], 2)


class TestCatalogSchemaMigration(unittest.TestCase):
    """New catalog tables and the clearance_cache catalog hash column must appear on legacy DBs."""

    def test_legacy_clearance_cache_table_gets_catalog_hash_column(self) -> None:
        import sqlite3

        tmpdir = tempfile.TemporaryDirectory()
        db_path = Path(tmpdir.name) / "legacy.sqlite3"
        legacy = sqlite3.connect(db_path)
        legacy.execute(
            """
            CREATE TABLE clearance_cache (
                cache_key TEXT PRIMARY KEY,
                port_code TEXT NOT NULL,
                sku_id TEXT NOT NULL,
                hs_code TEXT NOT NULL,
                tariff_revision_hash TEXT NOT NULL,
                buyer_quota_epoch INTEGER NOT NULL,
                verdict_json TEXT NOT NULL,
                cached_at TEXT NOT NULL
            )
            """
        )
        legacy.commit()
        legacy.close()

        store = CustomsStore(db_path=db_path)
        try:
            with store.transaction() as conn:
                cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(clearance_cache)")}
                self.assertIn("catalog_state_hash", cols)
                conn.execute(
                    """
                    INSERT INTO clearance_cache (
                        cache_key, port_code, sku_id, hs_code, tariff_revision_hash,
                        buyer_quota_epoch, catalog_state_hash, verdict_json, cached_at
                    ) VALUES ('k', 'P', 'S', 'H', 'rev', 1, 'hash', '{}', '2026-12-05T00:00:00Z')
                    """
                )
                catalog_tables = {
                    str(r[0])
                    for r in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'catalog_%'"
                    )
                }
            self.assertIn("catalog_change_events", catalog_tables)
            self.assertIn("catalog_price_versions", catalog_tables)
            self.assertIn("catalog_sku_state", catalog_tables)
            self.assertIn("catalog_facility_state", catalog_tables)
        finally:
            store.close()
            tmpdir.cleanup()


if __name__ == "__main__":
    unittest.main()
