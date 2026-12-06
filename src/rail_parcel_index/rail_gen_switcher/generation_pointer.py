"""Atomic SQLite WAL generation pointer switching with CAS and interval validation."""

from __future__ import annotations

import sqlite3
from typing import Any

from rail_parcel_index.core import (
    RailWalLedger,
    StaleGenerationConflict,
    WindowOverlapViolation,
    compute_payload_sha256,
)
from rail_parcel_index.rail_gen_switcher.contracts import GenerationRecord


def build_generation_config_hash(
    version_tag: str,
    policy_id: str,
    segment_digest: str,
    tombstone_keys: tuple[str, ...],
    extra_params: dict[str, Any] | None = None,
) -> str:
    payload = {
        "version_tag": version_tag,
        "policy_id": policy_id,
        "segment_digest": segment_digest,
        "tombstone_keys": sorted(tombstone_keys),
        "extra_params": extra_params or {},
    }
    return compute_payload_sha256(payload)


def _intervals_overlap(start_a: int, end_a: int, start_b: int, end_b: int) -> bool:
    return max(start_a, start_b) < min(end_a, end_b)


def publish_generation_cas(
    ledger: RailWalLedger,
    version_tag: str,
    config_hash: str,
    effective_start: int,
    effective_end: int,
    segment_count: int,
    created_ts: int,
    expected_cas_version: int | None = None,
    slot_name: str = "primary",
) -> tuple[GenerationRecord, int | None, int]:
    """Atomically publish a new active index generation under SQLite BEGIN IMMEDIATE."""
    if effective_start >= effective_end:
        raise WindowOverlapViolation(
            "EMPTY_EFFECTIVE_WINDOW",
            f"[{effective_start}, {effective_end}) is empty or inverted",
        )

    with ledger._tx(immediate=True) as conn:
        ptr = conn.execute(
            "SELECT active_gen_id, version_tag, config_hash, cas_version "
            "FROM generation_pointer WHERE slot_name = ?",
            (slot_name,),
        ).fetchone()

        current_cas = int(ptr["cas_version"]) if ptr is not None else 0
        previous_gen_id = int(ptr["active_gen_id"]) if ptr is not None else None

        if expected_cas_version is not None and expected_cas_version != current_cas:
            raise StaleGenerationConflict(
                "STALE_CAS_GENERATION",
                f"expected cas_version={expected_cas_version}, actual={current_cas}",
            )

        active_rows = conn.execute(
            "SELECT gen_id, version_tag, effective_start, effective_end "
            "FROM rail_generations WHERE status = 'ACTIVE'"
        ).fetchall()
        for row in active_rows:
            if int(row["gen_id"]) == previous_gen_id:
                continue
            if _intervals_overlap(
                effective_start,
                effective_end,
                int(row["effective_start"]),
                int(row["effective_end"]),
            ):
                raise WindowOverlapViolation(
                    "EFFECTIVE_WINDOW_OVERLAP",
                    f"new [{effective_start}, {effective_end}) overlaps gen {row['version_tag']} "
                    f"[{row['effective_start']}, {row['effective_end']})",
                )

        if previous_gen_id is not None:
            prev_row = conn.execute(
                "SELECT effective_start, effective_end, version_tag FROM rail_generations WHERE gen_id = ?",
                (previous_gen_id,),
            ).fetchone()
            if prev_row is not None and _intervals_overlap(
                effective_start,
                effective_end,
                int(prev_row["effective_start"]),
                int(prev_row["effective_end"]),
            ):
                # Close out previous generation at effective_start when advancing forward cleanly
                if int(prev_row["effective_start"]) < effective_start:
                    conn.execute(
                        "UPDATE rail_generations SET effective_end = ?, status = 'SUPERSEDED' WHERE gen_id = ?",
                        (effective_start, previous_gen_id),
                    )
                else:
                    raise WindowOverlapViolation(
                        "EFFECTIVE_WINDOW_OVERLAP",
                        f"new [{effective_start}, {effective_end}) overlaps active {prev_row['version_tag']} "
                        f"[{prev_row['effective_start']}, {prev_row['effective_end']})",
                    )
            else:
                conn.execute(
                    "UPDATE rail_generations SET status = 'SUPERSEDED' WHERE gen_id = ?",
                    (previous_gen_id,),
                )

        try:
            cur = conn.execute(
                "INSERT INTO rail_generations "
                "(version_tag, config_hash, effective_start, effective_end, status, parent_gen_id, segment_count, created_ts) "
                "VALUES (?, ?, ?, ?, 'ACTIVE', ?, ?, ?)",
                (
                    version_tag,
                    config_hash,
                    effective_start,
                    effective_end,
                    previous_gen_id,
                    segment_count,
                    created_ts,
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise StaleGenerationConflict("DUPLICATE_VERSION_TAG", f"version_tag={version_tag} exists") from exc

        new_gen_id = int(cur.lastrowid)
        new_cas = current_cas + 1
        conn.execute(
            "INSERT INTO generation_pointer (slot_name, active_gen_id, version_tag, config_hash, cas_version) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(slot_name) DO UPDATE SET "
            "active_gen_id=excluded.active_gen_id, version_tag=excluded.version_tag, "
            "config_hash=excluded.config_hash, cas_version=excluded.cas_version",
            (slot_name, new_gen_id, version_tag, config_hash, new_cas),
        )
        record = GenerationRecord(
            gen_id=new_gen_id,
            version_tag=version_tag,
            config_hash=config_hash,
            effective_start=effective_start,
            effective_end=effective_end,
            status="ACTIVE",
            parent_gen_id=previous_gen_id,
            segment_count=segment_count,
            created_ts=created_ts,
        )
        return record, previous_gen_id, new_cas


def restore_generation_cas(
    ledger: RailWalLedger,
    restore_base_gen_id: int,
    version_tag: str,
    config_hash: str,
    segment_count: int,
    created_ts: int,
    expected_cas_version: int,
    lift_tombstone_keys: tuple[str, ...] = (),
    slot_name: str = "primary",
) -> tuple[GenerationRecord, int, int]:
    """Atomically publish a mistaken-rollback restore generation under BEGIN IMMEDIATE.

    The restored generation rejoins the truncated window of the pre-withdrawal
    (restore base) generation with the windows of every generation displaced by
    the restore. If the displaced chain is not contiguous the rejoin is refused
    and no state changes (fail-closed for search release).
    """
    with ledger._tx(immediate=True) as conn:
        ptr = conn.execute(
            "SELECT active_gen_id, cas_version FROM generation_pointer WHERE slot_name = ?",
            (slot_name,),
        ).fetchone()
        if ptr is None:
            raise StaleGenerationConflict("NO_ACTIVE_GENERATION", "generation pointer is uninitialized")
        current_cas = int(ptr["cas_version"])
        from_gen_id = int(ptr["active_gen_id"])
        if expected_cas_version != current_cas:
            raise StaleGenerationConflict(
                "STALE_CAS_GENERATION",
                f"expected cas_version={expected_cas_version}, actual={current_cas}",
            )

        base_row = conn.execute(
            "SELECT gen_id, version_tag, effective_start, effective_end FROM rail_generations WHERE gen_id = ?",
            (restore_base_gen_id,),
        ).fetchone()
        if base_row is None:
            raise StaleGenerationConflict(
                "RESTORE_BASE_MISSING", f"restore base gen_id={restore_base_gen_id} not found"
            )

        chain = conn.execute(
            "SELECT gen_id, effective_start, effective_end FROM rail_generations "
            "WHERE gen_id > ? ORDER BY gen_id ASC",
            (restore_base_gen_id,),
        ).fetchall()
        if not chain or int(chain[-1]["gen_id"]) != from_gen_id:
            raise StaleGenerationConflict(
                "RESTORE_CHAIN_BROKEN",
                f"active gen_id={from_gen_id} is not a descendant of restore base gen_id={restore_base_gen_id}",
            )

        # Rejoin the truncated base window with the displaced chain; every link
        # must continue exactly where the previous one ended, otherwise the
        # rejoined window would span a period no displaced generation covered.
        expected_start = int(base_row["effective_end"])
        for row in chain:
            if int(row["effective_start"]) != expected_start:
                raise WindowOverlapViolation(
                    "RESTORE_WINDOW_UNJOINABLE",
                    f"gen_id={row['gen_id']} window [{row['effective_start']}, {row['effective_end']}) "
                    f"does not continue truncated window end {expected_start}; refusing restore",
                )
            expected_start = int(row["effective_end"])
        restored_start = int(base_row["effective_start"])
        restored_end = expected_start
        if restored_start >= restored_end:
            raise WindowOverlapViolation(
                "RESTORE_WINDOW_UNJOINABLE",
                f"rejoined window [{restored_start}, {restored_end}) is empty or inverted",
            )

        conn.execute(
            "UPDATE rail_generations SET status = 'ROLLED_BACK' WHERE gen_id > ?",
            (restore_base_gen_id,),
        )
        try:
            cur = conn.execute(
                "INSERT INTO rail_generations "
                "(version_tag, config_hash, effective_start, effective_end, status, parent_gen_id, segment_count, created_ts) "
                "VALUES (?, ?, ?, ?, 'ACTIVE', ?, ?, ?)",
                (
                    version_tag,
                    config_hash,
                    restored_start,
                    restored_end,
                    from_gen_id,
                    segment_count,
                    created_ts,
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise StaleGenerationConflict("DUPLICATE_VERSION_TAG", f"version_tag={version_tag} exists") from exc

        new_gen_id = int(cur.lastrowid)
        new_cas = current_cas + 1
        conn.execute(
            "INSERT INTO generation_pointer (slot_name, active_gen_id, version_tag, config_hash, cas_version) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(slot_name) DO UPDATE SET "
            "active_gen_id=excluded.active_gen_id, version_tag=excluded.version_tag, "
            "config_hash=excluded.config_hash, cas_version=excluded.cas_version",
            (slot_name, new_gen_id, version_tag, config_hash, new_cas),
        )
        if lift_tombstone_keys:
            conn.executemany(
                "DELETE FROM tombstone_registry WHERE car_key = ?",
                [(key,) for key in lift_tombstone_keys],
            )
        record = GenerationRecord(
            gen_id=new_gen_id,
            version_tag=version_tag,
            config_hash=config_hash,
            effective_start=restored_start,
            effective_end=restored_end,
            status="ACTIVE",
            parent_gen_id=from_gen_id,
            segment_count=segment_count,
            created_ts=created_ts,
        )
        return record, from_gen_id, new_cas


def switch_pointer_to_existing_cas(
    ledger: RailWalLedger,
    target_gen_id: int,
    expected_cas_version: int,
    new_status_for_old: str = "ROLLED_BACK",
    slot_name: str = "primary",
) -> tuple[GenerationRecord, int, int]:
    """Atomically revert or switch generation pointer to an existing generation via CAS."""
    with ledger._tx(immediate=True) as conn:
        ptr = conn.execute(
            "SELECT active_gen_id, cas_version FROM generation_pointer WHERE slot_name = ?",
            (slot_name,),
        ).fetchone()
        if ptr is None:
            raise StaleGenerationConflict("NO_ACTIVE_GENERATION", "generation pointer is uninitialized")
        current_cas = int(ptr["cas_version"])
        from_gen_id = int(ptr["active_gen_id"])
        if expected_cas_version != current_cas:
            raise StaleGenerationConflict(
                "STALE_CAS_GENERATION",
                f"expected cas_version={expected_cas_version}, actual={current_cas}",
            )
        target_row = conn.execute(
            "SELECT gen_id, version_tag, config_hash, effective_start, effective_end, "
            "status, parent_gen_id, segment_count, created_ts "
            "FROM rail_generations WHERE gen_id = ?",
            (target_gen_id,),
        ).fetchone()
        if target_row is None:
            raise StaleGenerationConflict("TARGET_GEN_MISSING", f"gen_id={target_gen_id} not found")

        conn.execute("UPDATE rail_generations SET status = ? WHERE gen_id = ?", (new_status_for_old, from_gen_id))
        conn.execute("UPDATE rail_generations SET status = 'ACTIVE' WHERE gen_id = ?", (target_gen_id,))
        new_cas = current_cas + 1
        conn.execute(
            "UPDATE generation_pointer SET active_gen_id = ?, version_tag = ?, config_hash = ?, cas_version = ? "
            "WHERE slot_name = ?",
            (
                target_gen_id,
                str(target_row["version_tag"]),
                str(target_row["config_hash"]),
                new_cas,
                slot_name,
            ),
        )
        rec = GenerationRecord(
            gen_id=int(target_row["gen_id"]),
            version_tag=str(target_row["version_tag"]),
            config_hash=str(target_row["config_hash"]),
            effective_start=int(target_row["effective_start"]),
            effective_end=int(target_row["effective_end"]),
            status="ACTIVE",
            parent_gen_id=target_row["parent_gen_id"],
            segment_count=int(target_row["segment_count"]),
            created_ts=int(target_row["created_ts"]),
        )
        return rec, from_gen_id, new_cas
