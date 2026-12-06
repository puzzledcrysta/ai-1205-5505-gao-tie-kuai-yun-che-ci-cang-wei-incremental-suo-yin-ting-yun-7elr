"""Public service facade for cross-module rail index parity verification."""

from __future__ import annotations

from rail_parcel_index.core import RailWalLedger
from rail_parcel_index.parcel_route_search.contracts import ParcelSearchResult
from rail_parcel_index.rail_index_auditor.contracts import ParityAuditReport
from rail_parcel_index.rail_index_auditor.parity_verifier import verify_index_parity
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

    def list_audit_history(self) -> list[dict]:
        if self._ledger is None:
            return []
        return self._ledger.fetch_audits()
