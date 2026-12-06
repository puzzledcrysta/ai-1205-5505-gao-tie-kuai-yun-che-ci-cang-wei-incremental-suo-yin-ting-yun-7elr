"""Public service facade for weather/delay suspension withdrawal and atomic rollback."""

from __future__ import annotations

import json

from rail_parcel_index.cargo_delete_compactor.service import CargoDeleteCompactorService
from rail_parcel_index.core import RailIndexError, RailWalLedger, StaleGenerationConflict
from rail_parcel_index.delay_abort_rollback.contracts import (
    RestoreDecision,
    RestoreExecution,
    RestoreRequest,
    RollbackRequest,
    RollbackVoucher,
)
from rail_parcel_index.delay_abort_rollback.suspension_rollback import (
    RESTORE_DECIDED_BY,
    RESTORE_FULL_REJECTED_REASON,
    RESTORE_MASK_ONLY_REJECTED_REASON,
    RESTORE_SCOPE_RULE,
    adjudicate_restore_scope,
    build_voucher_id,
    collect_affected_cars,
)
from rail_parcel_index.rail_gen_switcher.service import RailGenSwitcherService
from rail_parcel_index.station_dual_index.contracts import CarPosting, DualIndexSegment
from rail_parcel_index.station_dual_index.dual_segment import build_segment_from_postings


class DelayAbortRollbackService:
    """Executes atomic train suspension withdrawals and WAL-backed generation rollbacks."""

    def __init__(
        self,
        ledger: RailWalLedger,
        gen_switcher: RailGenSwitcherService,
        compactor: CargoDeleteCompactorService,
    ) -> None:
        self._ledger = ledger
        self._gen_switcher = gen_switcher
        self._compactor = compactor

    def execute_suspension_rollback(
        self,
        active_segment: DualIndexSegment,
        request: RollbackRequest,
        effective_start: int,
        effective_end: int,
    ) -> tuple[DualIndexSegment, RollbackVoucher]:
        ptr = self._gen_switcher.current_pointer()
        if ptr is None:
            raise StaleGenerationConflict("NO_ACTIVE_POINTER", "cannot rollback uninitialized index")
        from_gen_id = int(ptr["active_gen_id"])

        affected_cars = collect_affected_cars(active_segment, request.affected_trains)

        if request.rollback_mode == "REVERT_TO_PARENT":
            current_gen = self._ledger.get_generation(from_gen_id)
            if current_gen is None or current_gen["parent_gen_id"] is None:
                raise StaleGenerationConflict("NO_PARENT_GENERATION", "active generation has no parent to revert to")
            parent_id = int(current_gen["parent_gen_id"])
            switch_res = self._gen_switcher.revert_to_generation(
                target_gen_id=parent_id,
                expected_cas_version=request.expected_cas_version,
                reason_code=request.reason_code,
                recorded_ts=request.triggered_ts,
            )
            voucher_id = build_voucher_id(
                request.scenario_id, from_gen_id, switch_res.active_generation.gen_id, request.triggered_ts
            )
            self._ledger.insert_rollback_voucher(
                voucher_id=voucher_id,
                from_gen_id=from_gen_id,
                to_gen_id=switch_res.active_generation.gen_id,
                reason_code=request.reason_code,
                affected_cars=list(affected_cars),
                new_config_hash=switch_res.active_generation.config_hash,
                created_ts=request.triggered_ts,
                scenario_id=request.scenario_id,
                voucher_kind="ROLLBACK",
                cas_version=switch_res.cas_version,
                detail={"rollback_mode": request.rollback_mode},
            )
            voucher = RollbackVoucher(
                voucher_id=voucher_id,
                scenario_id=request.scenario_id,
                from_gen_id=from_gen_id,
                to_gen_id=switch_res.active_generation.gen_id,
                reason_code=request.reason_code,
                affected_cars=affected_cars,
                new_config_hash=switch_res.active_generation.config_hash,
                cas_version=switch_res.cas_version,
                created_ts=request.triggered_ts,
                snapshot_path=switch_res.snapshot_path,
            )
            return active_segment, voucher

        # Default mode: register suspension tombstones, compact dead cars, and atomically publish new generation
        tombstones = self._compactor.collect_and_register(
            latest_by_car={},
            extra_revoked_cars=set(affected_cars),
            reason_code=request.reason_code,
            compacted_gen_id=from_gen_id,
        )
        all_tombstones = self._compactor.list_registered_tombstones() or tombstones
        compacted_seg, _ = self._compactor.compact_segment(active_segment, tombstones=all_tombstones, force=True)

        rollback_tag = f"{active_segment.generation_tag}-rb-{request.triggered_ts}"
        switch_res = self._gen_switcher.publish_generation(
            version_tag=rollback_tag,
            segment=compacted_seg,
            tombstones=all_tombstones,
            effective_start=effective_start,
            effective_end=effective_end,
            created_ts=request.triggered_ts,
            expected_cas_version=request.expected_cas_version,
            extra_params={"rollback_from": from_gen_id, "reason": request.reason_code},
        )
        rebased_seg = DualIndexSegment(
            segment_id=compacted_seg.segment_id,
            generation_tag=switch_res.active_generation.version_tag,
            config_hash=switch_res.active_generation.config_hash,
            postings=compacted_seg.postings,
            corridor_inverted=compacted_seg.corridor_inverted,
            tag_inverted=compacted_seg.tag_inverted,
            capacity_buckets=compacted_seg.capacity_buckets,
            tombstones=compacted_seg.tombstones,
            total_spare_kg=compacted_seg.total_spare_kg,
            segment_digest=compacted_seg.segment_digest,
        )
        voucher_id = build_voucher_id(
            request.scenario_id, from_gen_id, switch_res.active_generation.gen_id, request.triggered_ts
        )
        self._ledger.insert_rollback_voucher(
            voucher_id=voucher_id,
            from_gen_id=from_gen_id,
            to_gen_id=switch_res.active_generation.gen_id,
            reason_code=request.reason_code,
            affected_cars=list(affected_cars),
            new_config_hash=switch_res.active_generation.config_hash,
            created_ts=request.triggered_ts,
            scenario_id=request.scenario_id,
            voucher_kind="ROLLBACK",
            cas_version=switch_res.cas_version,
            detail={"rollback_mode": request.rollback_mode},
        )
        voucher = RollbackVoucher(
            voucher_id=voucher_id,
            scenario_id=request.scenario_id,
            from_gen_id=from_gen_id,
            to_gen_id=switch_res.active_generation.gen_id,
            reason_code=request.reason_code,
            affected_cars=affected_cars,
            new_config_hash=switch_res.active_generation.config_hash,
            cas_version=switch_res.cas_version,
            created_ts=request.triggered_ts,
            snapshot_path=switch_res.snapshot_path,
        )
        return rebased_seg, voucher

    def restore_mistaken_rollback(
        self,
        active_segment: DualIndexSegment,
        request: RestoreRequest,
        parent_postings: dict[str, CarPosting] | None = None,
    ) -> RestoreExecution:
        """Restore the pre-withdrawal state of a mistaken rollback scenario.

        The restore scope is system-adjudicated (parent pool minus period
        suspensions), published as a new generation whose rejoined window,
        pointer switch, and tombstone lifts commit in one WAL transaction.
        Retrying the same scenario returns the first voucher without creating
        a second restore voucher.
        """
        ptr = self._gen_switcher.current_pointer()
        if ptr is None:
            raise StaleGenerationConflict("NO_ACTIVE_POINTER", "cannot restore uninitialized index")
        from_gen_id = int(ptr["active_gen_id"])

        existing = self._ledger.fetch_voucher_by_scenario(request.scenario_id, voucher_kind="RESTORE")
        if existing is not None:
            voucher = RollbackVoucher(
                voucher_id=str(existing["voucher_id"]),
                scenario_id=request.scenario_id,
                from_gen_id=int(existing["from_gen_id"]),
                to_gen_id=int(existing["to_gen_id"]),
                reason_code=str(existing["reason_code"]),
                affected_cars=tuple(json.loads(existing["affected_cars_json"])),
                new_config_hash=str(existing["new_config_hash"]),
                cas_version=int(existing["cas_version"]),
                created_ts=int(existing["created_ts"]),
                snapshot_path=None,
                voucher_kind="RESTORE",
            )
            decision = RestoreDecision.from_dict(json.loads(existing["detail_json"]))
            return RestoreExecution(segment=None, voucher=voucher, decision=decision, replayed=True)

        mistaken = self._ledger.fetch_voucher_by_scenario(request.mistaken_scenario_id, voucher_kind="ROLLBACK")
        if mistaken is None:
            raise RailIndexError(
                "MISTAKEN_ROLLBACK_NOT_FOUND",
                f"no rollback voucher recorded for scenario {request.mistaken_scenario_id}",
            )
        if parent_postings is None:
            raise RailIndexError(
                "RESTORE_PARENT_POOL_MISSING",
                "pre-withdrawal generation car pool is required for restore adjudication",
            )
        base_gen_id = int(mistaken["from_gen_id"])
        mistaken_affected = set(json.loads(mistaken["affected_cars_json"]))

        registered = self._compactor.list_registered_tombstones()
        pool, readmitted, kept_suspended = adjudicate_restore_scope(
            parent_postings=parent_postings,
            registered_tombstones=registered,
            mistaken_affected_cars=mistaken_affected,
            mistaken_reason_code=str(mistaken["reason_code"]),
            mistaken_from_gen_id=base_gen_id,
        )
        readmitted_set = set(readmitted)
        remaining_tombstones = [t for t in registered if t.car_key not in readmitted_set]
        remaining_keys = {t.car_key for t in remaining_tombstones}

        displaced_gen_ids = tuple(
            int(g["gen_id"]) for g in self._ledger.list_generations() if int(g["gen_id"]) > base_gen_id
        )

        restore_tag = f"{active_segment.generation_tag}-restore-{request.triggered_ts}"
        provisional_seg = build_segment_from_postings(
            segment_id=f"seg-restore-{request.scenario_id}",
            generation_tag=restore_tag,
            config_hash="",
            postings=pool,
            tombstones=remaining_keys,
        )
        switch_res = self._gen_switcher.restore_generation(
            restore_base_gen_id=base_gen_id,
            version_tag=restore_tag,
            segment=provisional_seg,
            tombstones=remaining_tombstones,
            lift_tombstone_keys=readmitted,
            created_ts=request.triggered_ts,
            expected_cas_version=request.expected_cas_version,
            reason_code=request.reason_code,
            extra_params={
                "restore_of": base_gen_id,
                "mistaken_voucher_id": str(mistaken["voucher_id"]),
                "restore_scenario_id": request.scenario_id,
                "scope_rule": RESTORE_SCOPE_RULE,
                "readmitted_cars": list(readmitted),
                "kept_suspended_cars": list(kept_suspended),
            },
        )
        record = switch_res.active_generation
        restored_seg = DualIndexSegment(
            segment_id=provisional_seg.segment_id,
            generation_tag=record.version_tag,
            config_hash=record.config_hash,
            postings=provisional_seg.postings,
            corridor_inverted=provisional_seg.corridor_inverted,
            tag_inverted=provisional_seg.tag_inverted,
            capacity_buckets=provisional_seg.capacity_buckets,
            tombstones=provisional_seg.tombstones,
            total_spare_kg=provisional_seg.total_spare_kg,
            segment_digest=provisional_seg.segment_digest,
        )
        decision = RestoreDecision(
            scenario_id=request.scenario_id,
            mistaken_voucher_id=str(mistaken["voucher_id"]),
            restore_base_gen_id=base_gen_id,
            restored_gen_id=record.gen_id,
            displaced_gen_ids=displaced_gen_ids,
            readmitted_cars=readmitted,
            kept_suspended_cars=kept_suspended,
            scope_rule=RESTORE_SCOPE_RULE,
            full_restore_rejected_reason=RESTORE_FULL_REJECTED_REASON,
            mask_only_rejected_reason=RESTORE_MASK_ONLY_REJECTED_REASON,
            window_start=record.effective_start,
            window_end=record.effective_end,
            window_rejoined=True,
            decided_by=RESTORE_DECIDED_BY,
        )
        voucher_id = build_voucher_id(request.scenario_id, from_gen_id, record.gen_id, request.triggered_ts)
        self._ledger.insert_rollback_voucher(
            voucher_id=voucher_id,
            from_gen_id=from_gen_id,
            to_gen_id=record.gen_id,
            reason_code=request.reason_code,
            affected_cars=list(readmitted),
            new_config_hash=record.config_hash,
            created_ts=request.triggered_ts,
            scenario_id=request.scenario_id,
            voucher_kind="RESTORE",
            cas_version=switch_res.cas_version,
            detail=decision.to_dict(),
        )
        voucher = RollbackVoucher(
            voucher_id=voucher_id,
            scenario_id=request.scenario_id,
            from_gen_id=from_gen_id,
            to_gen_id=record.gen_id,
            reason_code=request.reason_code,
            affected_cars=readmitted,
            new_config_hash=record.config_hash,
            cas_version=switch_res.cas_version,
            created_ts=request.triggered_ts,
            snapshot_path=switch_res.snapshot_path,
            voucher_kind="RESTORE",
        )
        return RestoreExecution(segment=restored_seg, voucher=voucher, decision=decision, replayed=False)

    def find_rollback_voucher(self, scenario_id: str) -> dict | None:
        return self._ledger.fetch_voucher_by_scenario(scenario_id, voucher_kind="ROLLBACK")

    def find_restore_voucher(self, scenario_id: str) -> dict | None:
        return self._ledger.fetch_voucher_by_scenario(scenario_id, voucher_kind="RESTORE")

    def list_vouchers(self) -> list[dict]:
        return self._ledger.fetch_rollbacks()
