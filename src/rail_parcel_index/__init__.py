"""Top-level facade and orchestration pipeline for rail_parcel_index."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from rail_parcel_index.cargo_delete_compactor import CargoDeleteCompactorService, CompactionReport
from rail_parcel_index.core import (
    RailIndexError,
    RailPolicyConfig,
    RailWalLedger,
    compute_payload_sha256,
    load_rail_policy,
)
from rail_parcel_index.delay_abort_rollback import (
    DelayAbortRollbackService,
    RestoreRequest,
    RollbackRequest,
    RollbackVoucher,
)
from rail_parcel_index.parcel_route_search import ParcelRouteSearchService, ParcelSearchQuery, ParcelSearchResult
from rail_parcel_index.rail_gen_switcher import GenerationSwitchResult, RailGenSwitcherService
from rail_parcel_index.rail_index_auditor import (
    ParityAuditReport,
    RailIndexAuditorService,
    RestoreAuditReport,
)
from rail_parcel_index.station_dual_index import DualIndexSegment, StationDualIndexService
from rail_parcel_index.train_delta_stream import DeltaBatchSummary, TrainDeltaStreamService


class RailParcelIndexEngine:
    """Orchestrates incremental capacity ingestion, index generation switching, rollback, and audit."""

    def __init__(
        self,
        db_path: str | Path,
        snapshot_dir: str | Path | None = None,
        config_path: str | Path | None = None,
    ) -> None:
        self.policy: RailPolicyConfig = load_rail_policy(config_path)
        self.ledger = RailWalLedger(db_path)
        self.delta_stream = TrainDeltaStreamService(ledger=self.ledger)
        self.dual_index = StationDualIndexService(policy=self.policy)
        self.compactor = CargoDeleteCompactorService(ledger=self.ledger, policy=self.policy)
        self.gen_switcher = RailGenSwitcherService(
            ledger=self.ledger,
            policy=self.policy,
            snapshot_dir=snapshot_dir,
        )
        self.route_search = ParcelRouteSearchService(
            index_service=self.dual_index,
            policy=self.policy,
        )
        self.rollback_ctrl = DelayAbortRollbackService(
            ledger=self.ledger,
            gen_switcher=self.gen_switcher,
            compactor=self.compactor,
        )
        self.auditor = RailIndexAuditorService(ledger=self.ledger)
        self._active_segment: DualIndexSegment | None = None
        self._latest_batch: DeltaBatchSummary | None = None

    @property
    def active_segment(self) -> DualIndexSegment | None:
        return self._active_segment

    def ingest_and_publish(
        self,
        raw_deltas: list[dict[str, Any]],
        observation_ts: int,
        version_tag: str,
        effective_start: int,
        effective_end: int,
        expected_cas_version: int | None = None,
        strict_leakage: bool = False,
    ) -> tuple[DeltaBatchSummary, GenerationSwitchResult, CompactionReport]:
        batch = self.delta_stream.ingest_raw_batch(
            raw_deltas=raw_deltas,
            observation_ts=observation_ts,
            strict_leakage=strict_leakage,
            persist=True,
        )
        tombstones = self.compactor.collect_and_register(batch.latest_by_car)
        all_tombstones = self.compactor.list_registered_tombstones() or tombstones
        tomb_keys = {t.car_key for t in all_tombstones}

        provisional_hash = compute_payload_sha256(
            {
                "version_tag": version_tag,
                "stream_digest": batch.stream_digest,
                "tombstones": sorted(tomb_keys),
            }
        )
        raw_seg, _ = self.dual_index.build_or_get_segment(
            segment_id=f"seg-{version_tag}",
            generation_tag=version_tag,
            config_hash=provisional_hash,
            latest_by_car=batch.latest_by_car,
            tombstones=tomb_keys,
        )
        compacted_seg, compact_report = self.compactor.compact_segment(raw_seg, tombstones=all_tombstones, force=True)
        switch_res = self.gen_switcher.publish_generation(
            version_tag=version_tag,
            segment=compacted_seg,
            tombstones=all_tombstones,
            effective_start=effective_start,
            effective_end=effective_end,
            created_ts=observation_ts,
            expected_cas_version=expected_cas_version,
        )
        final_seg = DualIndexSegment(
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
        self._latest_batch = batch
        self._active_segment = final_seg
        return batch, switch_res, compact_report

    def search_queries(self, raw_queries: list[dict[str, Any]], use_cache: bool = True) -> list[ParcelSearchResult]:
        if self._active_segment is None:
            raise RailIndexError("INDEX_NOT_PUBLISHED", "no active segment available")
        queries = [
            ParcelSearchQuery(
                query_id=str(q["query_id"]),
                origin_station=str(q["origin_station"]),
                dest_station=str(q["dest_station"]),
                min_kg=float(q["min_kg"]),
                request_ts=int(q["request_ts"]),
                require_temp_control=bool(q.get("require_temp_control", False)),
                required_tags=tuple(q.get("required_tags", ())),
                relevant_cars=tuple(q.get("relevant_cars", ())),
            )
            for q in raw_queries
        ]
        return self.route_search.search_batch(self._active_segment, queries, use_cache=use_cache)

    def rollback_delay(
        self,
        scenario_id: str,
        reason_code: str,
        affected_trains: list[str],
        triggered_ts: int,
        expected_cas_version: int,
        effective_start: int,
        effective_end: int,
        rollback_mode: str = "REVOKE_CARS_AND_REPUBLISH",
    ) -> RollbackVoucher:
        if self._active_segment is None:
            raise RailIndexError("INDEX_NOT_PUBLISHED", "no active segment to rollback")
        req = RollbackRequest(
            scenario_id=scenario_id,
            reason_code=reason_code,
            affected_trains=tuple(affected_trains),
            triggered_ts=triggered_ts,
            expected_cas_version=expected_cas_version,
            rollback_mode=rollback_mode,
        )
        new_seg, voucher = self.rollback_ctrl.execute_suspension_rollback(
            active_segment=self._active_segment,
            request=req,
            effective_start=effective_start,
            effective_end=effective_end,
        )
        self._active_segment = new_seg
        return voucher

    def restore_mistaken_rollback(
        self,
        scenario_id: str,
        mistaken_scenario_id: str,
        reason_code: str,
        triggered_ts: int,
        expected_cas_version: int,
    ) -> tuple[RollbackVoucher, RestoreAuditReport]:
        """Restore the pre-withdrawal generation of a mistaken rollback scenario.

        The restored segment and the generation pointer switch in one shot; the
        truncated effective window is rejoined atomically, and the audit report
        records the system-adjudicated restore scope. Retrying the same
        scenario returns the first restore voucher without persisting a second.
        """
        if self._active_segment is None:
            raise RailIndexError("INDEX_NOT_PUBLISHED", "no active segment to restore")
        req = RestoreRequest(
            scenario_id=scenario_id,
            mistaken_scenario_id=mistaken_scenario_id,
            reason_code=reason_code,
            triggered_ts=triggered_ts,
            expected_cas_version=expected_cas_version,
        )
        parent_postings = None
        if self.rollback_ctrl.find_restore_voucher(scenario_id) is None:
            mistaken = self.rollback_ctrl.find_rollback_voucher(mistaken_scenario_id)
            if mistaken is None:
                raise RailIndexError(
                    "MISTAKEN_ROLLBACK_NOT_FOUND",
                    f"no rollback voucher recorded for scenario {mistaken_scenario_id}",
                )
            parent_postings = self.gen_switcher.load_generation_postings(int(mistaken["from_gen_id"]))
            if parent_postings is None:
                raise RailIndexError(
                    "RESTORE_SNAPSHOT_MISSING",
                    "pre-withdrawal generation snapshot is required for restore adjudication",
                )
        execution = self.rollback_ctrl.restore_mistaken_rollback(
            active_segment=self._active_segment,
            request=req,
            parent_postings=parent_postings,
        )
        if execution.segment is not None:
            self._active_segment = execution.segment
        tomb_keys = {t.car_key for t in self.compactor.list_registered_tombstones()}
        report = self.auditor.run_restore_audit(
            decision=execution.decision,
            segment=self._active_segment,
            tombstoned_keys=tomb_keys,
            pointer_snapshot=self.gen_switcher.current_pointer(),
            search_results=[],
            recorded_ts=triggered_ts,
            persist=not execution.replayed,
        )
        return execution.voucher, report

    def audit_current_state(
        self,
        search_results: list[ParcelSearchResult],
        recorded_ts: int,
    ) -> ParityAuditReport:
        if self._active_segment is None:
            raise RailIndexError("INDEX_NOT_PUBLISHED", "no active segment to audit")
        latest = self._latest_batch.latest_by_car if self._latest_batch else {}
        tomb_keys = {t.car_key for t in self.compactor.list_registered_tombstones()}
        ptr = self.gen_switcher.current_pointer()
        return self.auditor.run_parity_audit(
            latest_by_car=latest,
            segment=self._active_segment,
            tombstoned_keys=tomb_keys,
            pointer_snapshot=ptr,
            search_results=search_results,
            recorded_ts=recorded_ts,
        )

    @staticmethod
    def load_sample_json(sample_name: str) -> dict[str, Any]:
        sample_dir = Path(__file__).resolve().parents[2] / "sample_data"
        return json.loads((sample_dir / sample_name).read_text(encoding="utf-8"))


__all__ = ["RailParcelIndexEngine"]
