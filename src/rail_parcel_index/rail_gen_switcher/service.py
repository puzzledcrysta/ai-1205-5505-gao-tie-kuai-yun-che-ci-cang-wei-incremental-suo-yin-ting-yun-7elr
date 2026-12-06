"""Public service facade for atomic generation switching and snapshot publishing."""

from __future__ import annotations

import json
from pathlib import Path

from rail_parcel_index.cargo_delete_compactor.contracts import TombstoneEntry
from rail_parcel_index.core import RailPolicyConfig, RailWalLedger, atomic_write_json, load_rail_policy
from rail_parcel_index.rail_gen_switcher.contracts import GenerationRecord, GenerationSwitchResult
from rail_parcel_index.rail_gen_switcher.generation_pointer import (
    build_generation_config_hash,
    publish_generation_cas,
    restore_generation_cas,
    switch_pointer_to_existing_cas,
)
from rail_parcel_index.station_dual_index.contracts import CarPosting, DualIndexSegment


class RailGenSwitcherService:
    """Manages versioned index generation pointers, optimistic locking, and snapshots."""

    def __init__(
        self,
        ledger: RailWalLedger,
        policy: RailPolicyConfig | None = None,
        snapshot_dir: str | Path | None = None,
    ) -> None:
        self._ledger = ledger
        self._policy = policy or load_rail_policy()
        self._snapshot_dir = Path(snapshot_dir) if snapshot_dir is not None else None

    def current_pointer(self) -> dict | None:
        return self._ledger.read_pointer("primary")

    def publish_generation(
        self,
        version_tag: str,
        segment: DualIndexSegment,
        tombstones: list[TombstoneEntry],
        effective_start: int,
        effective_end: int,
        created_ts: int,
        expected_cas_version: int | None = None,
        extra_params: dict | None = None,
    ) -> GenerationSwitchResult:
        tomb_keys = tuple(sorted(t.car_key for t in tombstones))
        config_hash = build_generation_config_hash(
            version_tag=version_tag,
            policy_id=self._policy.policy_id,
            segment_digest=segment.segment_digest,
            tombstone_keys=tomb_keys,
            extra_params=extra_params,
        )
        record, prev_id, new_cas = publish_generation_cas(
            ledger=self._ledger,
            version_tag=version_tag,
            config_hash=config_hash,
            effective_start=effective_start,
            effective_end=effective_end,
            segment_count=len(segment.postings),
            created_ts=created_ts,
            expected_cas_version=expected_cas_version,
        )
        self._ledger.append_audit(
            gen_id=record.gen_id,
            config_hash=record.config_hash,
            event_type="PUBLISH_GENERATION",
            detail={
                "version_tag": version_tag,
                "previous_gen_id": prev_id,
                "cas_version": new_cas,
                "segment_count": record.segment_count,
                "tombstones": list(tomb_keys),
            },
            ts=created_ts,
        )
        snap_path: str | None = None
        if self._snapshot_dir is not None:
            target = self._snapshot_dir / f"gen_{record.gen_id}_{version_tag}.json"
            atomic_write_json(
                target,
                {
                    "generation": record.to_dict(),
                    "cas_version": new_cas,
                    "postings": {k: v.to_dict() for k, v in sorted(segment.postings.items())},
                    "tombstones": list(tomb_keys),
                },
            )
            snap_path = str(target)
        return GenerationSwitchResult(
            active_generation=record,
            previous_gen_id=prev_id,
            cas_version=new_cas,
            snapshot_path=snap_path,
        )

    def revert_to_generation(
        self,
        target_gen_id: int,
        expected_cas_version: int,
        reason_code: str,
        recorded_ts: int,
    ) -> GenerationSwitchResult:
        record, from_id, new_cas = switch_pointer_to_existing_cas(
            ledger=self._ledger,
            target_gen_id=target_gen_id,
            expected_cas_version=expected_cas_version,
        )
        self._ledger.append_audit(
            gen_id=record.gen_id,
            config_hash=record.config_hash,
            event_type="REVERT_GENERATION",
            detail={
                "from_gen_id": from_id,
                "to_gen_id": record.gen_id,
                "reason_code": reason_code,
                "cas_version": new_cas,
            },
            ts=recorded_ts,
        )
        return GenerationSwitchResult(
            active_generation=record,
            previous_gen_id=from_id,
            cas_version=new_cas,
            snapshot_path=None,
        )

    def restore_generation(
        self,
        restore_base_gen_id: int,
        version_tag: str,
        segment: DualIndexSegment,
        tombstones: list[TombstoneEntry],
        lift_tombstone_keys: tuple[str, ...],
        created_ts: int,
        expected_cas_version: int,
        reason_code: str,
        extra_params: dict | None = None,
    ) -> GenerationSwitchResult:
        """Publish a mistaken-rollback restore generation and switch the pointer atomically."""
        tomb_keys = tuple(sorted(t.car_key for t in tombstones))
        config_hash = build_generation_config_hash(
            version_tag=version_tag,
            policy_id=self._policy.policy_id,
            segment_digest=segment.segment_digest,
            tombstone_keys=tomb_keys,
            extra_params=extra_params,
        )
        record, prev_id, new_cas = restore_generation_cas(
            ledger=self._ledger,
            restore_base_gen_id=restore_base_gen_id,
            version_tag=version_tag,
            config_hash=config_hash,
            segment_count=len(segment.postings),
            created_ts=created_ts,
            expected_cas_version=expected_cas_version,
            lift_tombstone_keys=lift_tombstone_keys,
        )
        self._ledger.append_audit(
            gen_id=record.gen_id,
            config_hash=record.config_hash,
            event_type="RESTORE_GENERATION",
            detail={
                "version_tag": version_tag,
                "restore_base_gen_id": restore_base_gen_id,
                "previous_gen_id": prev_id,
                "cas_version": new_cas,
                "segment_count": record.segment_count,
                "rejoined_window": [record.effective_start, record.effective_end],
                "lifted_tombstones": sorted(lift_tombstone_keys),
                "reason_code": reason_code,
            },
            ts=created_ts,
        )
        snap_path: str | None = None
        if self._snapshot_dir is not None:
            target = self._snapshot_dir / f"gen_{record.gen_id}_{version_tag}.json"
            atomic_write_json(
                target,
                {
                    "generation": record.to_dict(),
                    "cas_version": new_cas,
                    "postings": {k: v.to_dict() for k, v in sorted(segment.postings.items())},
                    "tombstones": list(tomb_keys),
                },
            )
            snap_path = str(target)
        return GenerationSwitchResult(
            active_generation=record,
            previous_gen_id=prev_id,
            cas_version=new_cas,
            snapshot_path=snap_path,
        )

    def load_generation_postings(self, gen_id: int) -> dict[str, CarPosting] | None:
        """Load a generation's persisted car pool from its atomic JSON snapshot."""
        if self._snapshot_dir is None:
            return None
        gen = self._ledger.get_generation(gen_id)
        if gen is None:
            return None
        path = self._snapshot_dir / f"gen_{gen_id}_{gen['version_tag']}.json"
        if not path.exists():
            return None
        raw = json.loads(path.read_text(encoding="utf-8"))
        return {key: CarPosting.from_dict(p) for key, p in raw.get("postings", {}).items()}

    def list_generations(self) -> list[GenerationRecord]:
        return [
            GenerationRecord(
                gen_id=int(r["gen_id"]),
                version_tag=str(r["version_tag"]),
                config_hash=str(r["config_hash"]),
                effective_start=int(r["effective_start"]),
                effective_end=int(r["effective_end"]),
                status=str(r["status"]),
                parent_gen_id=r["parent_gen_id"],
                segment_count=int(r["segment_count"]),
                created_ts=int(r["created_ts"]),
            )
            for r in self._ledger.list_generations()
        ]
