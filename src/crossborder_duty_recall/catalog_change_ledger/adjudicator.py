"""Deterministic normalization and ordering adjudication for catalog change events.

The adjudicator implements the core freshness guarantee:

* every incoming record is normalized to canonical fields and UTC instants;
* the effective point of a price/freight change is adjudicated with an explicit
  precedence rule (explicit ``effective_from`` > upstream event time > server
  ingestion time) and the basis is retained on the persisted version;
* each field slot carries a monotonic ordering coordinate
  ``[source_seq, event_time_ms, received_ms, event_id]``; an older record arriving
  late loses adjudication against the current slot marker and can never roll
  newer price/inventory/facility state back.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from crossborder_duty_recall.core import CatalogChangeValidationError, canonical_sha256
from crossborder_duty_recall.catalog_change_ledger.contracts import (
    EFFECTIVE_BASIS_EVENT_TIME,
    EFFECTIVE_BASIS_EXPLICIT,
    EFFECTIVE_BASIS_INGESTION,
    EVENT_COLD_CHAIN_STATUS,
    EVENT_PRICE_UPDATE,
    EVENT_RESTOCK,
    EVENT_SHIPPING_UPDATE,
    EVENT_STOCK_UPDATE,
    EVENT_WAREHOUSE_STATUS,
    NormalizedCatalogEvent,
)

WILDCARD = "*"

_EVENT_ID_ALIASES = ("event_id", "change_id", "catalog_event_id", "eventId", "id")
_EVENT_TYPE_ALIASES = ("event_type", "change_type", "event", "type", "kind", "action")
_SKU_ALIASES = ("sku_id", "sku", "skuId", "product_id", "item_id")
_PORT_ALIASES = ("port_code", "port", "portCode", "target_port")
_WAREHOUSE_ALIASES = ("warehouse_id", "warehouse", "warehouseId", "wh_id", "wh")
_SOURCE_ALIASES = ("source", "upstream", "channel", "origin_source", "source_system")
_SEQ_ALIASES = ("source_seq", "sequence", "seq", "version", "change_seq", "revision_seq", "event_seq", "offset", "change_version")
_EVENT_TIME_ALIASES = (
    "event_time",
    "occurred_at",
    "occurredAt",
    "changed_at",
    "change_time",
    "event_at",
    "timestamp",
    "ts",
    "upstream_time",
    "business_time",
)
_EFFECTIVE_ALIASES = ("effective_from", "effective_at", "effective_time", "valid_from", "effectiveDate", "effective_date", "effective")
_PRICE_ALIASES = (
    "declared_price_cny",
    "price_cny",
    "unit_price_cny",
    "new_price",
    "price",
    "sale_price_cny",
    "list_price_cny",
    "价格",
    "售价",
    "新价格",
    "商品价格",
    "改后价格",
)
_SHIPPING_ALIASES = (
    "shipping_cny",
    "shipping_fee_cny",
    "freight_cny",
    "shipping",
    "freight",
    "shipping_fee",
    "logistics_fee_cny",
    "运费",
    "物流费",
    "物流费用",
)
_STOCK_ALIASES = (
    "stock_qty",
    "stock_quantity",
    "available_qty",
    "inventory_qty",
    "stock",
    "qty",
    "quantity",
    "库存",
    "库存数量",
    "可用库存",
    "现货库存",
    "库存量",
)
_STOCK_DELTA_ALIASES = ("stock_delta", "restock_qty", "add_stock", "quantity_delta", "delta_qty", "stock_add", "补货数量", "入库数量")
_WAREHOUSE_ACTIVE_ALIASES = (
    "warehouse_active",
    "warehouse_enabled",
    "active",
    "enabled",
    "is_active",
    "warehouse_status",
    "仓库状态",
    "仓库启用状态",
)
_COLD_READY_ALIASES = (
    "cold_chain_ready",
    "cold_chain_enabled",
    "cold_chain_capable",
    "supports_cold_chain",
    "cold_chain",
    "冷链状态",
    "冷链能力",
    "冷链可用",
)
_COLD_REQUIRED_ALIASES = (
    "requires_cold_chain",
    "need_cold_chain",
    "cold_chain_required",
    "cold_chain_needed",
    "需要冷链",
    "需冷链",
    "冷链要求",
)
_FACILITY_TYPE_ALIASES = ("facility_type", "facility_kind")
_FACILITY_CODE_ALIASES = ("facility_code", "facility_id")

# Canonical event-type vocabulary and the aliases accepted from upstream feeds.
_EVENT_TYPE_ALIASES_MAP: dict[str, str] = {
    "price_update": EVENT_PRICE_UPDATE,
    "price_change": EVENT_PRICE_UPDATE,
    "price_changed": EVENT_PRICE_UPDATE,
    "price": EVENT_PRICE_UPDATE,
    "pricechange": EVENT_PRICE_UPDATE,
    "catalog_price_change": EVENT_PRICE_UPDATE,
    "改价": EVENT_PRICE_UPDATE,
    "价格变更": EVENT_PRICE_UPDATE,
    "价格更新": EVENT_PRICE_UPDATE,
    "shipping_update": EVENT_SHIPPING_UPDATE,
    "shipping_change": EVENT_SHIPPING_UPDATE,
    "freight_update": EVENT_SHIPPING_UPDATE,
    "freight_change": EVENT_SHIPPING_UPDATE,
    "shipping_fee_update": EVENT_SHIPPING_UPDATE,
    "运费更新": EVENT_SHIPPING_UPDATE,
    "运费变更": EVENT_SHIPPING_UPDATE,
    "stock_update": EVENT_STOCK_UPDATE,
    "stock_change": EVENT_STOCK_UPDATE,
    "inventory_update": EVENT_STOCK_UPDATE,
    "inventory_change": EVENT_STOCK_UPDATE,
    "stock": EVENT_STOCK_UPDATE,
    "库存更新": EVENT_STOCK_UPDATE,
    "库存变更": EVENT_STOCK_UPDATE,
    "restock": EVENT_RESTOCK,
    "restock_update": EVENT_RESTOCK,
    "stock_replenish": EVENT_RESTOCK,
    "replenish": EVENT_RESTOCK,
    "补货": EVENT_RESTOCK,
    "补货入库": EVENT_RESTOCK,
    "inventory_zero": EVENT_STOCK_UPDATE,
    "stock_zero": EVENT_STOCK_UPDATE,
    "zero_stock": EVENT_STOCK_UPDATE,
    "out_of_stock": EVENT_STOCK_UPDATE,
    "sold_out": EVENT_STOCK_UPDATE,
    "oos": EVENT_STOCK_UPDATE,
    "库存清零": EVENT_STOCK_UPDATE,
    "清零": EVENT_STOCK_UPDATE,
    "warehouse_status": EVENT_WAREHOUSE_STATUS,
    "warehouse_change": EVENT_WAREHOUSE_STATUS,
    "warehouse_deactivate": EVENT_WAREHOUSE_STATUS,
    "warehouse_deactivated": EVENT_WAREHOUSE_STATUS,
    "warehouse_disable": EVENT_WAREHOUSE_STATUS,
    "warehouse_disabled": EVENT_WAREHOUSE_STATUS,
    "warehouse_close": EVENT_WAREHOUSE_STATUS,
    "warehouse_closed": EVENT_WAREHOUSE_STATUS,
    "warehouse_activate": EVENT_WAREHOUSE_STATUS,
    "warehouse_enable": EVENT_WAREHOUSE_STATUS,
    "仓库停用": EVENT_WAREHOUSE_STATUS,
    "仓库关闭": EVENT_WAREHOUSE_STATUS,
    "仓库启用": EVENT_WAREHOUSE_STATUS,
    "cold_chain_status": EVENT_COLD_CHAIN_STATUS,
    "cold_chain_update": EVENT_COLD_CHAIN_STATUS,
    "cold_chain_change": EVENT_COLD_CHAIN_STATUS,
    "cold_chain_suspend": EVENT_COLD_CHAIN_STATUS,
    "cold_chain_disable": EVENT_COLD_CHAIN_STATUS,
    "cold_chain_revoke": EVENT_COLD_CHAIN_STATUS,
    "cold_chain_resume": EVENT_COLD_CHAIN_STATUS,
    "冷链停用": EVENT_COLD_CHAIN_STATUS,
    "冷链故障": EVENT_COLD_CHAIN_STATUS,
    "冷链恢复": EVENT_COLD_CHAIN_STATUS,
    "catalog_snapshot": "CATALOG_SNAPSHOT",
    "catalog_state": "CATALOG_SNAPSHOT",
    "full_snapshot": "CATALOG_SNAPSHOT",
}

_WAREHOUSE_INACTIVE_WORDS = {"deactivated", "deactivate", "disabled", "disable", "closed", "close", "suspended", "suspend", "inactive", "off", "0", "false", "停用", "关闭", "停运", "故障"}
_WAREHOUSE_ACTIVE_WORDS = {"active", "activated", "enabled", "enable", "open", "opened", "resumed", "resume", "on", "1", "true", "启用", "恢复", "正常"}
_COLD_INACTIVE_WORDS = {"false", "0", "disabled", "disable", "suspended", "suspend", "revoked", "off", "unavailable", "fail", "failed", "故障", "停用", "中断"}
_COLD_ACTIVE_WORDS = {"true", "1", "enabled", "enable", "ready", "available", "resumed", "恢复", "正常", "可用"}


def utc_now_iso() -> str:
    """Return current UTC instant formatted as second-precision ISO-8601 with Z."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_instant(value: Any, *, field_name: str = "timestamp") -> str | None:
    """Normalize date-only / ISO-8601 / epoch inputs to UTC ``YYYY-MM-DDTHH:MM:SSZ``."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise CatalogChangeValidationError(f"{field_name} must be a timestamp, got boolean")
    if isinstance(value, (int, float)):
        number = float(value)
        if number > 1e12:  # milliseconds since epoch
            number /= 1000.0
        return datetime.fromtimestamp(number, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    text = str(value).strip()
    if not text:
        return None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return f"{text}T00:00:00Z"
    candidate = text
    if candidate.endswith("Z"):
        candidate = candidate[:-1] + "+00:00"
    elif re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2})?", candidate):
        candidate = candidate.replace(" ", "T") + "+00:00"
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError as exc:
        raise CatalogChangeValidationError(
            f"Unparseable {field_name}: {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def instant_epoch_ms(iso_instant: str) -> int:
    """Convert a normalized ISO instant to epoch milliseconds for ordering."""
    text = iso_instant.replace("Z", "+00:00")
    return int(datetime.fromisoformat(text).timestamp() * 1000)


def _first_present(raw: dict[str, Any], aliases: tuple[str, ...]) -> tuple[str | None, Any]:
    for alias in aliases:
        if alias in raw and raw[alias] is not None and raw[alias] != "":
            return alias, raw[alias]
    return None, None


def _as_decimal(value: Any, field_name: str) -> Decimal:
    if isinstance(value, Decimal):
        result = value
    else:
        try:
            result = Decimal(str(value).strip())
        except (InvalidOperation, ValueError) as exc:
            raise CatalogChangeValidationError(f"{field_name} is not a valid decimal: {value!r}") from exc
    if not result.is_finite():
        raise CatalogChangeValidationError(f"{field_name} must be finite, got {value!r}")
    if result < Decimal("0"):
        raise CatalogChangeValidationError(f"{field_name} must be non-negative, got {result}")
    return result.quantize(Decimal("0.01"))


def _as_nonneg_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool):
        raise CatalogChangeValidationError(f"{field_name} must be an integer, got boolean")
    try:
        result = int(str(value).strip())
    except (TypeError, ValueError) as exc:
        raise CatalogChangeValidationError(f"{field_name} must be an integer, got {value!r}") from exc
    if result < 0:
        raise CatalogChangeValidationError(f"{field_name} must be non-negative, got {result}")
    return result


def _as_bool_word(value: Any, *, inactive_words: set[str], active_words: set[str], field_name: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return value != 0
    text = str(value).strip().lower()
    if text in active_words:
        return True
    if text in inactive_words:
        return False
    raise CatalogChangeValidationError(f"{field_name} cannot be interpreted as a boolean status: {value!r}")


def _normalize_event_type(raw: dict[str, Any], patch: dict[str, Any]) -> str:
    _, raw_type = _first_present(raw, _EVENT_TYPE_ALIASES)
    if raw_type is not None:
        key = str(raw_type).strip().lower().replace(" ", "_").replace("-", "_")
        canonical = _EVENT_TYPE_ALIASES_MAP.get(key)
        if canonical is None:
            # Allow canonical constants / unknown explicit types to pass through only
            # when they look like the documented vocabulary.
            upper = str(raw_type).strip().upper()
            if upper in {
                EVENT_PRICE_UPDATE,
                EVENT_SHIPPING_UPDATE,
                EVENT_STOCK_UPDATE,
                EVENT_RESTOCK,
                EVENT_WAREHOUSE_STATUS,
                EVENT_COLD_CHAIN_STATUS,
                "CATALOG_SNAPSHOT",
            }:
                return upper
            raise CatalogChangeValidationError(f"Unknown catalog event type: {raw_type!r}")
        return canonical

    # Infer the type from the carried patch fields.
    if "warehouse_active" in patch:
        return EVENT_WAREHOUSE_STATUS
    if "cold_chain_ready" in patch:
        return EVENT_COLD_CHAIN_STATUS
    if "stock_qty" in patch or "stock_delta" in patch:
        return EVENT_RESTOCK if "stock_delta" in patch else EVENT_STOCK_UPDATE
    if "price" in patch or "shipping" in patch:
        return EVENT_PRICE_UPDATE if "price" in patch else EVENT_SHIPPING_UPDATE
    if "requires_cold_chain" in patch:
        return EVENT_COLD_CHAIN_STATUS
    raise CatalogChangeValidationError("Catalog event must declare event_type or carry recognizable change fields")


def build_ordering_key(
    *,
    source_seq: int | None,
    event_time: str | None,
    received_at: str,
    event_id: str,
) -> str:
    """Build the canonical monotonic ordering coordinate persisted with every event.

    The coordinate is a JSON array ``[source_seq, event_time_ms, received_ms, event_id]``.
    Comparison (see :func:`ordering_sort_key`) gives explicit upstream sequence
    precedence within a sequence-coordinate stream, then business event time, then
    server ingestion time, with ``event_id`` as the deterministic tie-breaker.
    """
    time_ms = instant_epoch_ms(event_time) if event_time else None
    received_ms = instant_epoch_ms(received_at)
    return json.dumps([source_seq, time_ms, received_ms, event_id], separators=(",", ":"))


def ordering_sort_key(ordering_key: str) -> tuple[Any, ...]:
    """Convert a persisted ordering key into a comparable tuple (newer sorts greater)."""
    try:
        seq, time_ms, received_ms, event_id = json.loads(ordering_key)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise CatalogChangeValidationError(f"Corrupt ordering key: {ordering_key!r}") from exc
    if seq is not None:
        return (1, int(seq), int(time_ms or 0), int(received_ms), str(event_id))
    if time_ms is not None:
        return (0, 0, int(time_ms), int(received_ms), str(event_id))
    return (0, 0, 0, int(received_ms), str(event_id))


def ordering_is_newer(incoming_key: str, current_key: str | None) -> bool:
    """Return True when the incoming event coordinates are strictly newer than the marker."""
    if current_key is None:
        return True
    return ordering_sort_key(incoming_key) > ordering_sort_key(current_key)


def adjudicate_effective_from(
    *,
    explicit_effective: Any,
    event_time: str | None,
    received_at: str,
) -> tuple[str, str]:
    """Adjudicate the instant from which a change is effective and return (instant, basis)."""
    explicit = normalize_instant(explicit_effective, field_name="effective_from")
    if explicit is not None:
        return explicit, EFFECTIVE_BASIS_EXPLICIT
    if event_time is not None:
        return event_time, EFFECTIVE_BASIS_EVENT_TIME
    return received_at, EFFECTIVE_BASIS_INGESTION


def normalize_catalog_event(raw: dict[str, Any], *, received_at: str | None = None) -> NormalizedCatalogEvent:
    """Validate and normalize one raw catalog change event (alias-tolerant)."""
    if not isinstance(raw, dict):
        raise CatalogChangeValidationError("Catalog event must be a JSON object")
    received = received_at or utc_now_iso()

    _, raw_event_id = _first_present(raw, _EVENT_ID_ALIASES)
    event_id = str(raw_event_id).strip() if raw_event_id is not None else ""
    if not event_id:
        # Deterministic synthetic id keeps identical payloads idempotent even when
        # upstream omits an event id.
        event_id = "CAT-EVT-" + canonical_sha256(raw)[:12].upper()

    _, raw_sku = _first_present(raw, _SKU_ALIASES)
    sku_id = str(raw_sku).strip() if raw_sku is not None else ""

    _, raw_port = _first_present(raw, _PORT_ALIASES)
    scope_port = str(raw_port).strip() if raw_port is not None and str(raw_port).strip() else WILDCARD
    _, raw_wh = _first_present(raw, _WAREHOUSE_ALIASES)
    scope_warehouse = str(raw_wh).strip() if raw_wh is not None and str(raw_wh).strip() else WILDCARD

    _, raw_source = _first_present(raw, _SOURCE_ALIASES)
    source = str(raw_source).strip() if raw_source is not None else "upstream"

    _, raw_seq = _first_present(raw, _SEQ_ALIASES)
    source_seq = _as_nonneg_int(raw_seq, "source_seq") if raw_seq is not None else None
    # Sequence numbers are monotonic versions, not quantities; allow large ints but
    # reject negative via the shared helper semantics (it enforces non-negative).

    _, raw_event_time = _first_present(raw, _EVENT_TIME_ALIASES)
    event_time = normalize_instant(raw_event_time, field_name="event_time")

    _, raw_effective = _first_present(raw, _EFFECTIVE_ALIASES)
    effective_from, effective_basis = adjudicate_effective_from(
        explicit_effective=raw_effective,
        event_time=event_time,
        received_at=received,
    )

    patch: dict[str, Any] = {}

    _, raw_price = _first_present(raw, _PRICE_ALIASES)
    if raw_price is not None:
        patch["price"] = _as_decimal(raw_price, "declared_price_cny")

    _, raw_shipping = _first_present(raw, _SHIPPING_ALIASES)
    if raw_shipping is not None:
        patch["shipping"] = _as_decimal(raw_shipping, "shipping_cny")

    _, raw_stock = _first_present(raw, _STOCK_ALIASES)
    if raw_stock is not None:
        # Status-word stock values such as "OUT" are handled by dedicated zero events.
        if isinstance(raw_stock, str) and raw_stock.strip().lower() in {"out", "oos", "zero", "sold_out"}:
            patch["stock_qty"] = 0
        else:
            patch["stock_qty"] = _as_nonneg_int(raw_stock, "stock_qty")

    _, raw_delta = _first_present(raw, _STOCK_DELTA_ALIASES)
    if raw_delta is not None:
        delta = int(str(raw_delta).strip())
        if delta == 0 and "stock_qty" not in patch:
            patch["stock_qty"] = 0
        else:
            patch["stock_delta"] = delta

    _, raw_wh_active = _first_present(raw, _WAREHOUSE_ACTIVE_ALIASES)
    if raw_wh_active is not None:
        patch["warehouse_active"] = _as_bool_word(
            raw_wh_active,
            inactive_words=_WAREHOUSE_INACTIVE_WORDS,
            active_words=_WAREHOUSE_ACTIVE_WORDS,
            field_name="warehouse_active",
        )

    _, raw_cold_ready = _first_present(raw, _COLD_READY_ALIASES)
    if raw_cold_ready is not None:
        patch["cold_chain_ready"] = _as_bool_word(
            raw_cold_ready,
            inactive_words=_COLD_INACTIVE_WORDS,
            active_words=_COLD_ACTIVE_WORDS,
            field_name="cold_chain_ready",
        )

    _, raw_cold_required = _first_present(raw, _COLD_REQUIRED_ALIASES)
    if raw_cold_required is not None:
        if isinstance(raw_cold_required, bool):
            patch["requires_cold_chain"] = raw_cold_required
        else:
            patch["requires_cold_chain"] = _as_bool_word(
                raw_cold_required,
                inactive_words={"false", "0", "no", "否"},
                active_words={"true", "1", "yes", "是"},
                field_name="requires_cold_chain",
            )

    event_type = _normalize_event_type(raw, patch)

    # Type-driven implied patches (explicit zero/deactivate event names).
    type_key = str(raw.get("event_type") or raw.get("change_type") or raw.get("type") or "").strip().lower().replace(" ", "_").replace("-", "_")
    if event_type == EVENT_STOCK_UPDATE and (
        type_key in {"inventory_zero", "stock_zero", "zero_stock", "out_of_stock", "sold_out", "oos", "库存清零", "清零"}
    ):
        patch["stock_qty"] = 0
        patch.pop("stock_delta", None)
    if event_type == EVENT_RESTOCK and "stock_qty" not in patch and "stock_delta" not in patch:
        raise CatalogChangeValidationError("RESTOCK event must carry stock_qty or restock_qty/delta")
    if event_type == EVENT_WAREHOUSE_STATUS and "warehouse_active" not in patch:
        if type_key in {"warehouse_deactivate", "warehouse_deactivated", "warehouse_disable", "warehouse_disabled", "warehouse_close", "warehouse_closed", "仓库停用", "仓库关闭"}:
            patch["warehouse_active"] = False
        elif type_key in {"warehouse_activate", "warehouse_enable", "仓库启用"}:
            patch["warehouse_active"] = True
        else:
            raise CatalogChangeValidationError("WAREHOUSE_STATUS event must carry warehouse_active/enabled status")
    if event_type == EVENT_COLD_CHAIN_STATUS and "cold_chain_ready" not in patch and "requires_cold_chain" not in patch:
        if type_key in {"cold_chain_suspend", "cold_chain_disable", "cold_chain_revoke", "冷链停用", "冷链故障"}:
            patch["cold_chain_ready"] = False
        elif type_key in {"cold_chain_resume", "冷链恢复"}:
            patch["cold_chain_ready"] = True
        else:
            raise CatalogChangeValidationError("COLD_CHAIN_STATUS event must carry cold_chain_ready or requires_cold_chain")

    # Determine facility target (warehouse/port dimension) for facility capability patches.
    facility_type: str | None = None
    facility_code: str | None = None
    if "warehouse_active" in patch or "cold_chain_ready" in patch:
        _, raw_ftype = _first_present(raw, _FACILITY_TYPE_ALIASES)
        _, raw_fcode = _first_present(raw, _FACILITY_CODE_ALIASES)
        if raw_fcode is not None:
            facility_type = str(raw_ftype).strip().upper() if raw_ftype is not None else (
                "WAREHOUSE" if raw_fcode and str(raw_fcode).upper().startswith("WH") else "PORT"
            )
            facility_code = str(raw_fcode).strip()
        elif scope_warehouse != WILDCARD:
            facility_type = "WAREHOUSE"
            facility_code = scope_warehouse
        elif scope_port != WILDCARD:
            facility_type = "PORT"
            facility_code = scope_port
        else:
            raise CatalogChangeValidationError(
                "Warehouse/cold-chain status event must target warehouse_id or port_code"
            )

    sku_patch_fields = {"price", "shipping", "stock_qty", "stock_delta", "requires_cold_chain"}
    has_sku_patch = bool(sku_patch_fields & set(patch))
    if not sku_id and has_sku_patch:
        raise CatalogChangeValidationError(f"Event {event_id} with price/stock fields requires sku_id")
    if not sku_id and not has_sku_patch and facility_type is None:
        raise CatalogChangeValidationError(f"Event {event_id} must target a sku or a warehouse/port facility")

    ordering_key = build_ordering_key(
        source_seq=source_seq,
        event_time=event_time,
        received_at=received,
        event_id=event_id,
    )
    event_hash = canonical_sha256(
        {
            "event_id": event_id,
            "event_type": event_type,
            "sku_id": sku_id,
            "scope_port": scope_port,
            "scope_warehouse": scope_warehouse,
            "facility_type": facility_type,
            "facility_code": facility_code,
            "source_seq": source_seq,
            "event_time": event_time,
            "effective_from": effective_from,
            "patch": {k: (str(v) if isinstance(v, Decimal) else v) for k, v in patch.items()},
        }
    )

    return NormalizedCatalogEvent(
        event_id=event_id,
        event_type=event_type,
        sku_id=sku_id,
        scope_port=scope_port,
        scope_warehouse=scope_warehouse,
        facility_type=facility_type,
        facility_code=facility_code,
        source=source,
        source_seq=source_seq,
        event_time=event_time,
        effective_from=effective_from,
        effective_basis=effective_basis,
        received_at=received,
        ordering_key=ordering_key,
        patch=patch,
        event_hash=event_hash,
    )


def extract_event_list(payload: Any) -> list[dict[str, Any]]:
    """Extract a list of raw event dicts from the many payload shapes callers may send."""
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if not isinstance(payload, dict):
        raise CatalogChangeValidationError("Catalog ingest payload must be an object or a list of events")
    for key in (
        "events",
        "changes",
        "catalog_events",
        "change_events",
        "event_list",
        "records",
        "price_updates",
        "catalog_updates",
        "updates",
    ):
        value = payload.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
    for key in ("event", "change", "catalog_event"):
        value = payload.get(key)
        if isinstance(value, dict):
            return [value]
    # A bare single event object.
    if any(alias in payload for alias in _EVENT_ID_ALIASES + _EVENT_TYPE_ALIASES + _SKU_ALIASES):
        return [payload]
    raise CatalogChangeValidationError(
        "Catalog ingest payload must contain 'events'/'changes' list or a single event object"
    )
