"""SQLite WAL ledger, atomic JSON snapshot writer, and policy loader."""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import json
import os
import sqlite3
import tempfile
from pathlib import Path
from typing import Any, Iterator


class RailIndexError(Exception):
    """Base error for rail parcel index operations."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class StaleGenerationConflict(RailIndexError):
    """Raised when an optimistic CAS generation update fails."""


class WindowOverlapViolation(RailIndexError):
    """Raised when two active index generations have overlapping effective intervals."""


class LeakageHorizonViolation(RailIndexError):
    """Raised when a capacity delta timestamp exceeds the observation cutoff."""


@dataclasses.dataclass(frozen=True)
class RailPolicyConfig:
    policy_id: str
    capacity_buckets_kg: tuple[int, ...]
    tombstone_compaction_threshold: float
    softmax_temperature: float
    scoring_weights: dict[str, float]
    default_horizon_lead_sec: int
    rollback_grace_window_sec: int


def load_rail_policy(config_path: str | Path | None = None) -> RailPolicyConfig:
    if config_path is None:
        env_path = os.environ.get("RAIL_INDEX_CONFIG")
        if env_path:
            config_path = Path(env_path)
        else:
            config_path = Path(__file__).resolve().parents[3] / "configs" / "rail_index_config.json"
    raw = json.loads(Path(config_path).read_text(encoding="utf-8"))
    return RailPolicyConfig(
        policy_id=str(raw["policy_id"]),
        capacity_buckets_kg=tuple(int(v) for v in raw["capacity_buckets_kg"]),
        tombstone_compaction_threshold=float(raw["tombstone_compaction_threshold"]),
        softmax_temperature=float(raw["softmax_temperature"]),
        scoring_weights={str(k): float(v) for k, v in raw["scoring_weights"].items()},
        default_horizon_lead_sec=int(raw["default_horizon_lead_sec"]),
        rollback_grace_window_sec=int(raw["rollback_grace_window_sec"]),
    )


def compute_payload_sha256(payload: Any) -> str:
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def atomic_write_json(target_path: str | Path, data: Any) -> Path:
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.name}.", suffix=".tmp", dir=str(dest.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, dest)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise
    return dest


class RailWalLedger:
    """Persistent SQLite WAL storage for rail index generations, tombstones, and audits."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), isolation_level=None, timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    @contextlib.contextmanager
    def _tx(self, immediate: bool = False) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;" if immediate else "BEGIN;")
            yield conn
            conn.execute("COMMIT;")
        except Exception:
            with contextlib.suppress(sqlite3.Error):
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS rail_generations (
                    gen_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    version_tag TEXT NOT NULL UNIQUE,
                    config_hash TEXT NOT NULL,
                    effective_start INTEGER NOT NULL,
                    effective_end INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    parent_gen_id INTEGER,
                    segment_count INTEGER NOT NULL DEFAULT 0,
                    created_ts INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS generation_pointer (
                    slot_name TEXT PRIMARY KEY,
                    active_gen_id INTEGER NOT NULL,
                    version_tag TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    cas_version INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS car_slot_deltas (
                    seq_id INTEGER PRIMARY KEY,
                    car_key TEXT NOT NULL,
                    train_no TEXT NOT NULL,
                    op TEXT NOT NULL,
                    reported_ts INTEGER NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS tombstone_registry (
                    car_key TEXT PRIMARY KEY,
                    deleted_seq INTEGER NOT NULL,
                    reason_code TEXT NOT NULL,
                    compacted_gen_id INTEGER
                );
                CREATE TABLE IF NOT EXISTS rollback_vouchers (
                    voucher_id TEXT PRIMARY KEY,
                    from_gen_id INTEGER NOT NULL,
                    to_gen_id INTEGER NOT NULL,
                    reason_code TEXT NOT NULL,
                    affected_cars_json TEXT NOT NULL,
                    new_config_hash TEXT NOT NULL,
                    created_ts INTEGER NOT NULL,
                    scenario_id TEXT NOT NULL DEFAULT '',
                    voucher_kind TEXT NOT NULL DEFAULT 'ROLLBACK',
                    cas_version INTEGER NOT NULL DEFAULT 0,
                    detail_json TEXT NOT NULL DEFAULT '{}'
                );
                CREATE TABLE IF NOT EXISTS audit_journal (
                    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    gen_id INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    detail_json TEXT NOT NULL,
                    recorded_ts INTEGER NOT NULL
                );
                """
            )
            voucher_cols = {
                str(row["name"]) for row in conn.execute("PRAGMA table_info(rollback_vouchers)").fetchall()
            }
            for col_name, col_ddl in (
                ("scenario_id", "scenario_id TEXT NOT NULL DEFAULT ''"),
                ("voucher_kind", "voucher_kind TEXT NOT NULL DEFAULT 'ROLLBACK'"),
                ("cas_version", "cas_version INTEGER NOT NULL DEFAULT 0"),
                ("detail_json", "detail_json TEXT NOT NULL DEFAULT '{}'"),
            ):
                if col_name not in voucher_cols:
                    conn.execute(f"ALTER TABLE rollback_vouchers ADD COLUMN {col_ddl}")
        finally:
            conn.close()

    def read_pointer(self, slot_name: str = "primary") -> dict[str, Any] | None:
        with self._tx(immediate=False) as conn:
            row = conn.execute(
                "SELECT slot_name, active_gen_id, version_tag, config_hash, cas_version "
                "FROM generation_pointer WHERE slot_name = ?",
                (slot_name,),
            ).fetchone()
            return dict(row) if row is not None else None

    def list_generations(self) -> list[dict[str, Any]]:
        with self._tx(immediate=False) as conn:
            rows = conn.execute(
                "SELECT gen_id, version_tag, config_hash, effective_start, effective_end, "
                "status, parent_gen_id, segment_count, created_ts "
                "FROM rail_generations ORDER BY gen_id ASC"
            ).fetchall()
            return [dict(r) for r in rows]

    def get_generation(self, gen_id: int) -> dict[str, Any] | None:
        with self._tx(immediate=False) as conn:
            row = conn.execute(
                "SELECT gen_id, version_tag, config_hash, effective_start, effective_end, "
                "status, parent_gen_id, segment_count, created_ts "
                "FROM rail_generations WHERE gen_id = ?",
                (gen_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    def upsert_deltas(self, rows: list[tuple[int, str, str, str, int, str]]) -> int:
        with self._tx(immediate=True) as conn:
            conn.executemany(
                "INSERT OR REPLACE INTO car_slot_deltas "
                "(seq_id, car_key, train_no, op, reported_ts, payload_json) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                rows,
            )
            return len(rows)

    def fetch_all_deltas(self) -> list[dict[str, Any]]:
        with self._tx(immediate=False) as conn:
            rows = conn.execute(
                "SELECT seq_id, car_key, train_no, op, reported_ts, payload_json "
                "FROM car_slot_deltas ORDER BY seq_id ASC"
            ).fetchall()
            return [dict(r) for r in rows]

    def record_tombstones(self, items: list[tuple[str, int, str, int | None]]) -> None:
        with self._tx(immediate=True) as conn:
            conn.executemany(
                "INSERT OR REPLACE INTO tombstone_registry "
                "(car_key, deleted_seq, reason_code, compacted_gen_id) VALUES (?, ?, ?, ?)",
                items,
            )

    def fetch_tombstones(self) -> list[dict[str, Any]]:
        with self._tx(immediate=False) as conn:
            rows = conn.execute(
                "SELECT car_key, deleted_seq, reason_code, compacted_gen_id "
                "FROM tombstone_registry ORDER BY deleted_seq ASC"
            ).fetchall()
            return [dict(r) for r in rows]

    def append_audit(self, gen_id: int, config_hash: str, event_type: str, detail: dict[str, Any], ts: int) -> int:
        with self._tx(immediate=True) as conn:
            cur = conn.execute(
                "INSERT INTO audit_journal (gen_id, config_hash, event_type, detail_json, recorded_ts) "
                "VALUES (?, ?, ?, ?, ?)",
                (gen_id, config_hash, event_type, json.dumps(detail, sort_keys=True, ensure_ascii=False), ts),
            )
            return int(cur.lastrowid)

    def fetch_audits(self) -> list[dict[str, Any]]:
        with self._tx(immediate=False) as conn:
            rows = conn.execute(
                "SELECT audit_id, gen_id, config_hash, event_type, detail_json, recorded_ts "
                "FROM audit_journal ORDER BY audit_id ASC"
            ).fetchall()
            return [dict(r) for r in rows]

    def insert_rollback_voucher(
        self,
        voucher_id: str,
        from_gen_id: int,
        to_gen_id: int,
        reason_code: str,
        affected_cars: list[str],
        new_config_hash: str,
        created_ts: int,
        scenario_id: str = "",
        voucher_kind: str = "ROLLBACK",
        cas_version: int = 0,
        detail: dict[str, Any] | None = None,
    ) -> None:
        with self._tx(immediate=True) as conn:
            conn.execute(
                "INSERT INTO rollback_vouchers "
                "(voucher_id, from_gen_id, to_gen_id, reason_code, affected_cars_json, new_config_hash, "
                "created_ts, scenario_id, voucher_kind, cas_version, detail_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    voucher_id,
                    from_gen_id,
                    to_gen_id,
                    reason_code,
                    json.dumps(affected_cars, ensure_ascii=False),
                    new_config_hash,
                    created_ts,
                    scenario_id,
                    voucher_kind,
                    cas_version,
                    json.dumps(detail or {}, sort_keys=True, ensure_ascii=False),
                ),
            )

    def fetch_voucher_by_scenario(
        self,
        scenario_id: str,
        voucher_kind: str | None = None,
    ) -> dict[str, Any] | None:
        """Return the first voucher recorded for a scenario (idempotent retry lookup)."""
        sql = (
            "SELECT voucher_id, from_gen_id, to_gen_id, reason_code, affected_cars_json, new_config_hash, "
            "created_ts, scenario_id, voucher_kind, cas_version, detail_json "
            "FROM rollback_vouchers WHERE scenario_id = ?"
        )
        params: list[Any] = [scenario_id]
        if voucher_kind is not None:
            sql += " AND voucher_kind = ?"
            params.append(voucher_kind)
        sql += " ORDER BY created_ts ASC, voucher_id ASC LIMIT 1"
        with self._tx(immediate=False) as conn:
            row = conn.execute(sql, params).fetchone()
            return dict(row) if row is not None else None

    def fetch_rollbacks(self) -> list[dict[str, Any]]:
        with self._tx(immediate=False) as conn:
            rows = conn.execute(
                "SELECT voucher_id, from_gen_id, to_gen_id, reason_code, affected_cars_json, new_config_hash, "
                "created_ts, scenario_id, voucher_kind, cas_version, detail_json "
                "FROM rollback_vouchers ORDER BY created_ts ASC"
            ).fetchall()
            return [dict(r) for r in rows]
