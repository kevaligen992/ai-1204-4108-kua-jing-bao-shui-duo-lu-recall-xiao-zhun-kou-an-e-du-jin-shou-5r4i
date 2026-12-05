"""Public contracts for the catalog change ledger (M8).

The catalog change ledger is the system of record for upstream price / freight /
inventory / warehouse-facility / cold-chain change events.  It keeps an
append-only event trail, adjudicates the effective point of every change under
out-of-order arrival, and projects the deterministic current catalog view that
the recall and quota entries must consume.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any


# Canonical event types after alias normalization.
EVENT_PRICE_UPDATE = "PRICE_UPDATE"
EVENT_SHIPPING_UPDATE = "SHIPPING_UPDATE"
EVENT_STOCK_UPDATE = "STOCK_UPDATE"
EVENT_RESTOCK = "RESTOCK"
EVENT_WAREHOUSE_STATUS = "WAREHOUSE_STATUS"
EVENT_COLD_CHAIN_STATUS = "COLD_CHAIN_STATUS"
EVENT_CATALOG_SNAPSHOT = "CATALOG_SNAPSHOT"

INGEST_APPLIED = "APPLIED"
INGEST_DUPLICATE = "DUPLICATE"
INGEST_STALE_SKIPPED = "STALE_SKIPPED"
INGEST_REJECTED = "REJECTED"

EFFECTIVE_BASIS_EXPLICIT = "EXPLICIT_EFFECTIVE_FROM"
EFFECTIVE_BASIS_EVENT_TIME = "UPSTREAM_EVENT_TIME"
EFFECTIVE_BASIS_INGESTION = "INGESTION_TIME"

# Adjudication decision reason codes.
DECISION_FIRST_WRITE = "FIRST_WRITE"
DECISION_APPLIED = "APPLIED"
DECISION_STALE_ORDERING = "STALE_ORDERING"
DECISION_DUPLICATE = "DUPLICATE"


@dataclass(frozen=True)
class NormalizedCatalogEvent:
    """A validated, timestamp-normalized catalog change event ready for adjudication."""

    event_id: str
    event_type: str
    sku_id: str
    scope_port: str
    scope_warehouse: str
    facility_type: str | None
    facility_code: str | None
    source: str
    source_seq: int | None
    event_time: str | None
    effective_from: str
    effective_basis: str
    received_at: str
    ordering_key: str
    patch: dict[str, Any]
    event_hash: str

    def to_ledger_row(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "sku_id": self.sku_id,
            "scope_port": self.scope_port,
            "scope_warehouse": self.scope_warehouse,
            "facility_type": self.facility_type,
            "facility_code": self.facility_code,
            "source": self.source,
            "source_seq": self.source_seq,
            "event_time": self.event_time,
            "effective_from": self.effective_from,
            "effective_basis": self.effective_basis,
            "received_at": self.received_at,
            "ordering_key": self.ordering_key,
            "payload_json": json.dumps(
                self.patch, ensure_ascii=False, sort_keys=True, default=str
            ),
            "event_hash": self.event_hash,
        }


@dataclass(frozen=True)
class FieldAdjudicationDecision:
    """Per-field verdict explaining why one patch field was applied or rejected."""

    target: str
    field: str
    applied: bool
    reason_code: str
    detail: str
    incoming_ordering_key: str
    previous_ordering_key: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "target": self.target,
            "field": self.field,
            "applied": self.applied,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "incoming_ordering_key": self.incoming_ordering_key,
            "previous_ordering_key": self.previous_ordering_key,
        }


@dataclass(frozen=True)
class CatalogEventIngestReceipt:
    """Adjudication receipt for one catalog change event (the evidence handed to callers)."""

    event_id: str
    event_type: str
    sku_id: str
    status: str
    applied_fields: tuple[str, ...] = ()
    decisions: tuple[FieldAdjudicationDecision, ...] = ()
    effective_from: str | None = None
    effective_basis: str | None = None
    ordering_key: str | None = None
    price_version_id: str | None = None
    catalog_revision: int = 0
    catalog_state_hash: str = ""
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "sku_id": self.sku_id,
            "status": self.status,
            "applied_fields": list(self.applied_fields),
            "decisions": [d.to_dict() for d in self.decisions],
            "effective_from": self.effective_from,
            "effective_basis": self.effective_basis,
            "ordering_key": self.ordering_key,
            "price_version_id": self.price_version_id,
            "catalog_revision": self.catalog_revision,
            "catalog_state_hash": self.catalog_state_hash,
            "error": self.error,
        }


@dataclass(frozen=True)
class CatalogIngestBatchReport:
    """Aggregate result of ingesting one payload containing zero or more events."""

    total: int
    applied: int
    duplicates: int
    stale_skipped: int
    rejected: int
    applied_field_count: int
    catalog_revision: int
    catalog_state_hash: str
    receipts: tuple[CatalogEventIngestReceipt, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total": self.total,
            "applied": self.applied,
            "duplicates": self.duplicates,
            "stale_skipped": self.stale_skipped,
            "rejected": self.rejected,
            "applied_field_count": self.applied_field_count,
            "catalog_revision": self.catalog_revision,
            "catalog_state_hash": self.catalog_state_hash,
            "receipts": [r.to_dict() for r in self.receipts],
        }


@dataclass(frozen=True)
class CatalogPriceVersion:
    """An effective-dated price+freight version with its originating event as evidence."""

    price_version_id: str
    sku_id: str
    scope_port: str
    scope_warehouse: str
    declared_price_cny: Decimal
    shipping_cny: Decimal
    effective_from: str
    effective_to: str | None
    origin_event_id: str
    ordering_key: str
    version_hash: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "price_version_id": self.price_version_id,
            "sku_id": self.sku_id,
            "scope_port": self.scope_port,
            "scope_warehouse": self.scope_warehouse,
            "declared_price_cny": str(self.declared_price_cny),
            "shipping_cny": str(self.shipping_cny),
            "effective_from": self.effective_from,
            "effective_to": self.effective_to,
            "origin_event_id": self.origin_event_id,
            "ordering_key": self.ordering_key,
            "version_hash": self.version_hash,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class CatalogSkuView:
    """Resolved adjudicated catalog state for one candidate (sku + port + warehouse).

    Every non-None value carries the event basis that won adjudication, so the
    recall response and audit log can prove exactly which change set the price
    and sellable result came from.
    """

    sku_id: str
    port_code: str
    warehouse_id: str
    found: bool
    declared_price_cny: Decimal | None
    shipping_cny: Decimal | None
    stock_qty: int | None
    requires_cold_chain: bool | None
    warehouse_active: bool | None
    cold_chain_ready: bool | None
    price_version_id: str | None
    price_effective_from: str | None
    price_event_id: str | None
    stock_effective_from: str | None
    stock_event_id: str | None
    cold_requirement_event_id: str | None
    warehouse_event_id: str | None
    cold_chain_event_id: str | None
    catalog_revision: int
    state_hash: str
    basis: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_id": self.sku_id,
            "port_code": self.port_code,
            "warehouse_id": self.warehouse_id,
            "found": self.found,
            "declared_price_cny": (
                str(self.declared_price_cny) if self.declared_price_cny is not None else None
            ),
            "shipping_cny": str(self.shipping_cny) if self.shipping_cny is not None else None,
            "stock_qty": self.stock_qty,
            "requires_cold_chain": self.requires_cold_chain,
            "warehouse_active": self.warehouse_active,
            "cold_chain_ready": self.cold_chain_ready,
            "price_version_id": self.price_version_id,
            "price_effective_from": self.price_effective_from,
            "price_event_id": self.price_event_id,
            "stock_effective_from": self.stock_effective_from,
            "stock_event_id": self.stock_event_id,
            "cold_requirement_event_id": self.cold_requirement_event_id,
            "warehouse_event_id": self.warehouse_event_id,
            "cold_chain_event_id": self.cold_chain_event_id,
            "catalog_revision": self.catalog_revision,
            "catalog_state_hash": self.state_hash,
            "basis": self.basis,
        }


@dataclass(frozen=True)
class CatalogEventRecord:
    """Hydrated append-only catalog change event for evidence queries."""

    event_id: str
    event_type: str
    sku_id: str
    scope_port: str
    scope_warehouse: str
    facility_type: str | None
    facility_code: str | None
    source: str
    source_seq: int | None
    event_time: str | None
    effective_from: str
    effective_basis: str
    received_at: str
    ordering_key: str
    payload: dict[str, Any]
    event_hash: str
    ingest_status: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "sku_id": self.sku_id,
            "scope_port": self.scope_port,
            "scope_warehouse": self.scope_warehouse,
            "facility_type": self.facility_type,
            "facility_code": self.facility_code,
            "source": self.source,
            "source_seq": self.source_seq,
            "event_time": self.event_time,
            "effective_from": self.effective_from,
            "effective_basis": self.effective_basis,
            "received_at": self.received_at,
            "ordering_key": self.ordering_key,
            "payload": self.payload,
            "event_hash": self.event_hash,
            "ingest_status": self.ingest_status,
        }


@dataclass(frozen=True)
class CatalogSnapshotReport:
    """Full current catalog projection for diagnostics and API snapshot queries."""

    catalog_revision: int
    catalog_state_hash: str
    sku_views: tuple[CatalogSkuView, ...] = ()
    facilities: tuple[dict[str, Any], ...] = ()
    event_count: int = 0
    applied_event_count: int = 0
    stale_event_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "catalog_revision": self.catalog_revision,
            "catalog_state_hash": self.catalog_state_hash,
            "event_count": self.event_count,
            "applied_event_count": self.applied_event_count,
            "stale_event_count": self.stale_event_count,
            "sku_views": [v.to_dict() for v in self.sku_views],
            "facilities": list(self.facilities),
        }
