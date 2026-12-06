"""Public service facade for weather/delay suspension withdrawal and atomic rollback."""

from __future__ import annotations

from rail_parcel_index.cargo_delete_compactor.service import CargoDeleteCompactorService
from rail_parcel_index.core import RailWalLedger, StaleGenerationConflict
from rail_parcel_index.delay_abort_rollback.contracts import RollbackRequest, RollbackVoucher
from rail_parcel_index.delay_abort_rollback.suspension_rollback import (
    build_voucher_id,
    collect_affected_cars,
)
from rail_parcel_index.rail_gen_switcher.service import RailGenSwitcherService
from rail_parcel_index.station_dual_index.contracts import DualIndexSegment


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

    def list_vouchers(self) -> list[dict]:
        return self._ledger.fetch_rollbacks()
