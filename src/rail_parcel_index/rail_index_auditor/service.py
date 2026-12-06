"""Public service facade for cross-module rail index parity verification."""

from __future__ import annotations

import json

from rail_parcel_index.core import RailWalLedger
from rail_parcel_index.delay_abort_rollback.contracts import RestoreDecision
from rail_parcel_index.parcel_route_search.contracts import ParcelSearchResult
from rail_parcel_index.rail_index_auditor.contracts import ParityAuditReport, RestoreAuditReport
from rail_parcel_index.rail_index_auditor.parity_verifier import (
    verify_index_parity,
    verify_restore_consistency,
)
from rail_parcel_index.station_dual_index.contracts import DualIndexSegment
from rail_parcel_index.train_delta_stream.contracts import CarDeltaEvent


class RailIndexAuditorService:
    """Verifies index-to-stream parity and persists audit records to SQLite WAL."""

    def __init__(self, ledger: RailWalLedger | None = None) -> None:
        self._ledger = ledger

    def run_parity_audit(
        self,
        latest_by_car: dict[str, CarDeltaEvent],
        segment: DualIndexSegment,
        tombstoned_keys: set[str],
        pointer_snapshot: dict | None,
        search_results: list[ParcelSearchResult],
        recorded_ts: int,
        gen_id: int | None = None,
    ) -> ParityAuditReport:
        report = verify_index_parity(
            latest_by_car=latest_by_car,
            segment=segment,
            tombstoned_keys=tombstoned_keys,
            pointer_snapshot=pointer_snapshot,
            search_results=search_results,
            recorded_ts=recorded_ts,
        )
        if self._ledger is not None:
            resolved_gen = gen_id if gen_id is not None else int((pointer_snapshot or {}).get("active_gen_id", 0))
            self._ledger.append_audit(
                gen_id=resolved_gen,
                config_hash=report.config_hash,
                event_type="PARITY_AUDIT",
                detail=report.to_dict(),
                ts=recorded_ts,
            )
        return report

    def run_restore_audit(
        self,
        decision: RestoreDecision,
        segment: DualIndexSegment,
        tombstoned_keys: set[str],
        pointer_snapshot: dict | None,
        search_results: list[ParcelSearchResult],
        recorded_ts: int,
        persist: bool = True,
    ) -> RestoreAuditReport:
        """Audit a mistaken-rollback restore and record the adjudication basis."""
        report = verify_restore_consistency(
            decision=decision,
            segment=segment,
            tombstoned_keys=tombstoned_keys,
            pointer_snapshot=pointer_snapshot,
            search_results=search_results,
            recorded_ts=recorded_ts,
        )
        if persist and self._ledger is not None:
            resolved_gen = int((pointer_snapshot or {}).get("active_gen_id", decision.restored_gen_id))
            self._ledger.append_audit(
                gen_id=resolved_gen,
                config_hash=segment.config_hash,
                event_type="RESTORE_AUDIT",
                detail=report.to_dict(),
                ts=recorded_ts,
            )
        return report

    def list_audit_history(self) -> list[dict]:
        if self._ledger is None:
            return []
        return self._ledger.fetch_audits()

    def list_restore_audits(self) -> list[dict]:
        if self._ledger is None:
            return []
        return [
            json.loads(row["detail_json"])
            for row in self._ledger.fetch_audits()
            if row["event_type"] == "RESTORE_AUDIT"
        ]
