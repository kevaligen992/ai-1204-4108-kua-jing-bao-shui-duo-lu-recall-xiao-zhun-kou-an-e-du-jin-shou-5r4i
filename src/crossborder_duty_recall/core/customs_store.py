"""SQLite WAL storage engine, schema bootstrapper, and atomic manifest IO."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator


class CrossborderDutyError(Exception):
    """Base exception for cross-border bonded recall and customs clearance failures."""


class TariffWindowOverlapError(CrossborderDutyError):
    """Raised when tariff or embargo rules have overlapping effective date windows."""


class OodCommodityRejectedError(CrossborderDutyError):
    """Raised when an input commodity query falls outside known HS taxonomy bounds."""


class CustomsQuotaExceededError(CrossborderDutyError):
    """Raised when a buyer order exceeds single-order or annual statutory quota."""


class ContrabandConflictError(CrossborderDutyError):
    """Raised when conflicting embargo rules cannot be reconciled cleanly."""


class ClearanceCacheStaleError(CrossborderDutyError):
    """Raised when a cached clearance verdict belongs to a superseded tariff revision."""


class CatalogChangeValidationError(CrossborderDutyError):
    """Raised when a catalog price/inventory/facility change event is malformed or unsupported."""


class InvalidPortConfigError(CrossborderDutyError):
    """Raised when port configuration is malformed or references an unknown port."""


SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS tariff_revisions (
    revision_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    revision_id TEXT NOT NULL UNIQUE,
    revision_hash TEXT NOT NULL,
    published_by TEXT NOT NULL,
    notes TEXT NOT NULL DEFAULT '',
    is_active INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tariff_rules (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    revision_id TEXT NOT NULL,
    rule_id TEXT NOT NULL,
    port_code TEXT NOT NULL,
    hs_code TEXT NOT NULL,
    origin_country TEXT NOT NULL,
    sku_id TEXT,
    rule_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    vat_rate TEXT NOT NULL,
    consumption_tax_rate TEXT NOT NULL,
    effective_from TEXT NOT NULL,
    effective_to TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    FOREIGN KEY (revision_id) REFERENCES tariff_revisions(revision_id)
);

CREATE INDEX IF NOT EXISTS idx_tariff_rules_rev_hs
    ON tariff_rules(revision_id, hs_code, port_code);

CREATE TABLE IF NOT EXISTS buyer_quota_ledger (
    buyer_id TEXT PRIMARY KEY,
    annual_year INTEGER NOT NULL,
    annual_limit_cny TEXT NOT NULL,
    annual_used_cny TEXT NOT NULL,
    single_order_limit_cny TEXT NOT NULL,
    quota_epoch INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS quota_reservations (
    reservation_id TEXT PRIMARY KEY,
    buyer_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    order_value_cny TEXT NOT NULL,
    duty_total_cny TEXT NOT NULL,
    tariff_revision_hash TEXT NOT NULL,
    allocation_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (buyer_id) REFERENCES buyer_quota_ledger(buyer_id)
);

CREATE TABLE IF NOT EXISTS clearance_cache (
    cache_key TEXT PRIMARY KEY,
    port_code TEXT NOT NULL,
    sku_id TEXT NOT NULL,
    hs_code TEXT NOT NULL,
    tariff_revision_hash TEXT NOT NULL,
    buyer_quota_epoch INTEGER NOT NULL,
    catalog_state_hash TEXT NOT NULL DEFAULT '',
    verdict_json TEXT NOT NULL,
    cached_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_clearance_cache_rev
    ON clearance_cache(tariff_revision_hash);

CREATE TABLE IF NOT EXISTS catalog_change_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    sku_id TEXT NOT NULL DEFAULT '',
    scope_port TEXT NOT NULL DEFAULT '*',
    scope_warehouse TEXT NOT NULL DEFAULT '*',
    facility_type TEXT,
    facility_code TEXT,
    source TEXT NOT NULL DEFAULT 'upstream',
    source_seq INTEGER,
    event_time TEXT,
    effective_from TEXT NOT NULL,
    effective_basis TEXT NOT NULL,
    received_at TEXT NOT NULL,
    ordering_key TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    event_hash TEXT NOT NULL,
    ingest_status TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_catalog_events_sku
    ON catalog_change_events(sku_id, received_at);

CREATE INDEX IF NOT EXISTS idx_catalog_events_facility
    ON catalog_change_events(facility_type, facility_code);

CREATE TABLE IF NOT EXISTS catalog_price_versions (
    price_version_id TEXT PRIMARY KEY,
    sku_id TEXT NOT NULL,
    scope_port TEXT NOT NULL DEFAULT '*',
    scope_warehouse TEXT NOT NULL DEFAULT '*',
    price_cny TEXT NOT NULL,
    shipping_cny TEXT NOT NULL,
    effective_from TEXT NOT NULL,
    effective_to TEXT,
    origin_event_id TEXT NOT NULL,
    ordering_key TEXT NOT NULL,
    version_hash TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_catalog_price_versions_sku
    ON catalog_price_versions(sku_id, effective_from);

CREATE TABLE IF NOT EXISTS catalog_sku_state (
    sku_id TEXT NOT NULL,
    scope_port TEXT NOT NULL DEFAULT '*',
    scope_warehouse TEXT NOT NULL DEFAULT '*',
    price_cny TEXT,
    shipping_cny TEXT,
    price_version_id TEXT,
    price_effective_from TEXT,
    price_event_id TEXT,
    stock_qty INTEGER,
    stock_effective_from TEXT,
    stock_event_id TEXT,
    requires_cold_chain INTEGER,
    cold_requirement_event_id TEXT,
    slot_markers_json TEXT NOT NULL DEFAULT '{}',
    state_revision INTEGER NOT NULL DEFAULT 0,
    state_hash TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (sku_id, scope_port, scope_warehouse)
);

CREATE TABLE IF NOT EXISTS catalog_facility_state (
    facility_type TEXT NOT NULL,
    facility_code TEXT NOT NULL,
    port_code TEXT,
    active INTEGER,
    cold_chain_ready INTEGER,
    ordering_key TEXT,
    origin_event_id TEXT,
    effective_from TEXT,
    slot_markers_json TEXT NOT NULL DEFAULT '{}',
    state_hash TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (facility_type, facility_code)
);

CREATE TABLE IF NOT EXISTS catalog_ledger_meta (
    meta_key TEXT PRIMARY KEY,
    meta_value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS border_decision_logs (
    decision_id TEXT PRIMARY KEY,
    buyer_id TEXT NOT NULL,
    port_code TEXT NOT NULL,
    query_text TEXT NOT NULL,
    tariff_revision_id TEXT NOT NULL,
    tariff_revision_hash TEXT NOT NULL,
    buyer_quota_epoch INTEGER NOT NULL,
    eligible_count INTEGER NOT NULL,
    blocked_count INTEGER NOT NULL,
    ood_rejected INTEGER NOT NULL,
    chain_digest TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS decision_rejection_receipts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    decision_id TEXT NOT NULL,
    sku_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    detail TEXT NOT NULL,
    tariff_revision_hash TEXT NOT NULL,
    FOREIGN KEY (decision_id) REFERENCES border_decision_logs(decision_id)
);

CREATE INDEX IF NOT EXISTS idx_rejection_receipts_decision
    ON decision_rejection_receipts(decision_id);
"""


def canonical_sha256(payload: Any) -> str:
    """Compute a deterministic SHA-256 hex digest over JSON-serializable payloads."""
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def write_atomic_json(target_path: str | Path, payload: Any) -> Path:
    """Atomically write JSON to disk via sibling temporary file, fsync, and os.replace."""
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.name}.", suffix=".tmp", dir=str(dest.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return dest


def load_port_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Load bonded port configuration JSON from explicit path, env var, or default config."""
    candidates: list[Path] = []
    if config_path is not None:
        candidates.append(Path(config_path))
    env_path = os.environ.get("CBDR_CONFIG_PATH")
    if env_path:
        candidates.append(Path(env_path))
    project_root = Path(__file__).resolve().parents[3]
    candidates.append(project_root / "configs" / "bonded_ports.json")
    candidates.append(Path.cwd() / "configs" / "bonded_ports.json")

    for candidate in candidates:
        if candidate.is_file():
            data = json.loads(candidate.read_text(encoding="utf-8"))
            if "ports" not in data or "statutory_limits" not in data:
                raise InvalidPortConfigError(f"Missing required keys in {candidate}")
            return data
    raise InvalidPortConfigError("Unable to locate bonded_ports.json configuration")


class CustomsStore:
    """SQLite WAL storage gateway shared across stateful customs domain services."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._raw_path = str(db_path)
        self._is_memory = self._raw_path == ":memory:"
        if not self._is_memory:
            Path(self._raw_path).parent.mkdir(parents=True, exist_ok=True)
        self._shared_conn: sqlite3.Connection | None = None
        if self._is_memory:
            self._shared_conn = self._open_connection()
        self.initialize_schema()

    @property
    def db_path(self) -> str:
        """Return configured SQLite database path."""
        return self._raw_path

    def _open_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._raw_path, timeout=10.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON;")
        if not self._is_memory:
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA busy_timeout = 5000;")
        return conn

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Yield a SQLite connection wrapped in an atomic commit/rollback transaction."""
        if self._is_memory:
            assert self._shared_conn is not None
            conn = self._shared_conn
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            return

        conn = self._open_connection()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def initialize_schema(self) -> None:
        """Create all tables and indices idempotently, applying lightweight column migrations."""
        with self.transaction() as conn:
            conn.executescript(SCHEMA_DDL)
            self._migrate_schema(conn)

    @staticmethod
    def _migrate_schema(conn: sqlite3.Connection) -> None:
        """Add columns introduced after the initial snapshot to pre-existing SQLite databases."""
        cache_cols = {str(row["name"]) for row in conn.execute("PRAGMA table_info(clearance_cache)")}
        if "catalog_state_hash" not in cache_cols:
            conn.execute(
                "ALTER TABLE clearance_cache ADD COLUMN catalog_state_hash TEXT NOT NULL DEFAULT ''"
            )

    def journal_mode(self) -> str:
        """Inspect active SQLite journal mode for diagnostics and tests."""
        with self.transaction() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"

    def close(self) -> None:
        """Close persistent in-memory connection when present."""
        if self._shared_conn is not None:
            self._shared_conn.close()
            self._shared_conn = None
