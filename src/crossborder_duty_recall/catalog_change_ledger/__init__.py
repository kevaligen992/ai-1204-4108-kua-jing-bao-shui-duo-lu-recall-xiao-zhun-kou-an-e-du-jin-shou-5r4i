"""M8 catalog change ledger: versioned price/freight/inventory/facility change adjudication."""

from crossborder_duty_recall.catalog_change_ledger.adjudicator import (
    extract_event_list,
    normalize_catalog_event,
    normalize_instant,
    ordering_is_newer,
)
from crossborder_duty_recall.catalog_change_ledger.contracts import (
    CatalogEventIngestReceipt,
    CatalogEventRecord,
    CatalogIngestBatchReport,
    CatalogPriceVersion,
    CatalogSkuView,
    CatalogSnapshotReport,
    FieldAdjudicationDecision,
    NormalizedCatalogEvent,
)
from crossborder_duty_recall.catalog_change_ledger.service import (
    CatalogChangeLedgerService,
    CatalogOverlayReport,
)

# Descriptive aliases for callers that prefer the "catalog freshness" vocabulary.
CatalogChangeService = CatalogChangeLedgerService
CatalogFreshnessService = CatalogChangeLedgerService

__all__ = [
    "CatalogChangeLedgerService",
    "CatalogChangeService",
    "CatalogFreshnessService",
    "CatalogOverlayReport",
    "CatalogEventIngestReceipt",
    "CatalogEventRecord",
    "CatalogIngestBatchReport",
    "CatalogPriceVersion",
    "CatalogSkuView",
    "CatalogSnapshotReport",
    "FieldAdjudicationDecision",
    "NormalizedCatalogEvent",
    "extract_event_list",
    "normalize_catalog_event",
    "normalize_instant",
    "ordering_is_newer",
]
