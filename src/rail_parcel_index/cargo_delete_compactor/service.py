"""Public service facade for deleted-car tombstone registration and segment compaction."""

from __future__ import annotations

from rail_parcel_index.cargo_delete_compactor.contracts import CompactionReport, TombstoneEntry
from rail_parcel_index.cargo_delete_compactor.tombstone_compactor import (
    apply_tombstones_to_segment,
    extract_tombstones_from_events,
)
from rail_parcel_index.core import RailPolicyConfig, RailWalLedger, load_rail_policy
from rail_parcel_index.station_dual_index.contracts import DualIndexSegment
from rail_parcel_index.train_delta_stream.contracts import CarDeltaEvent


class CargoDeleteCompactorService:
    """Maintains persistent car tombstones and compacts dead postings out of segments."""

    def __init__(
        self,
        ledger: RailWalLedger | None = None,
        policy: RailPolicyConfig | None = None,
    ) -> None:
        self._ledger = ledger
        self._policy = policy or load_rail_policy()

    def collect_and_register(
        self,
        latest_by_car: dict[str, CarDeltaEvent],
        extra_revoked_cars: set[str] | frozenset[str] = frozenset(),
        reason_code: str = "CAR_CANCELLED",
        compacted_gen_id: int | None = None,
    ) -> list[TombstoneEntry]:
        entries = extract_tombstones_from_events(
            latest_by_car=latest_by_car,
            extra_revoked_cars=extra_revoked_cars,
            reason_code=reason_code,
        )
        stamped = [
            TombstoneEntry(
                car_key=e.car_key,
                deleted_seq=e.deleted_seq,
                reason_code=e.reason_code,
                compacted_gen_id=compacted_gen_id,
            )
            for e in entries
        ]
        if self._ledger is not None and stamped:
            self._ledger.record_tombstones(
                [(t.car_key, t.deleted_seq, t.reason_code, t.compacted_gen_id) for t in stamped]
            )
        return stamped

    def list_registered_tombstones(self) -> list[TombstoneEntry]:
        if self._ledger is None:
            return []
        rows = self._ledger.fetch_tombstones()
        return [
            TombstoneEntry(
                car_key=r["car_key"],
                deleted_seq=int(r["deleted_seq"]),
                reason_code=r["reason_code"],
                compacted_gen_id=r["compacted_gen_id"],
            )
            for r in rows
        ]

    def compact_segment(
        self,
        segment: DualIndexSegment,
        tombstones: list[TombstoneEntry] | None = None,
        force: bool = False,
    ) -> tuple[DualIndexSegment, CompactionReport]:
        active_tombstones = tombstones if tombstones is not None else self.list_registered_tombstones()
        return apply_tombstones_to_segment(
            segment=segment,
            tombstones=active_tombstones,
            threshold=self._policy.tombstone_compaction_threshold,
            force=force,
        )
