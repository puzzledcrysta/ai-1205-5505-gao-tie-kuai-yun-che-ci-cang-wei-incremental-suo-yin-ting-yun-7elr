"""Suspension car identification, rollback voucher construction, and generation revert helpers."""

from __future__ import annotations

from rail_parcel_index.cargo_delete_compactor.contracts import TombstoneEntry
from rail_parcel_index.core import compute_payload_sha256
from rail_parcel_index.station_dual_index.contracts import CarPosting, DualIndexSegment

RESTORE_SCOPE_RULE = "PARENT_POOL_MINUS_PERIOD_SUSPENSIONS"
RESTORE_FULL_REJECTED_REASON = (
    "full parent pool restore would re-release cars suspended during the rollback period"
)
RESTORE_MASK_ONLY_REJECTED_REASON = (
    "masking period suspensions without republishing diverges from the parent generation ledger record"
)
RESTORE_DECIDED_BY = "SYSTEM_ADJUDICATED"


def collect_affected_cars(
    segment: DualIndexSegment,
    affected_trains: tuple[str, ...],
) -> tuple[str, ...]:
    train_set = {t.strip().upper() for t in affected_trains if t.strip()}
    matched = [
        car_key
        for car_key, posting in sorted(segment.postings.items())
        if posting.train_no in train_set
    ]
    return tuple(matched)


def build_voucher_id(
    scenario_id: str,
    from_gen_id: int,
    to_gen_id: int,
    triggered_ts: int,
) -> str:
    digest = compute_payload_sha256(
        {
            "scenario_id": scenario_id,
            "from_gen_id": from_gen_id,
            "to_gen_id": to_gen_id,
            "triggered_ts": triggered_ts,
        }
    )[:12]
    return f"RV-{from_gen_id}-TO-{to_gen_id}-{digest}"


def adjudicate_restore_scope(
    parent_postings: dict[str, CarPosting],
    registered_tombstones: list[TombstoneEntry],
    mistaken_affected_cars: set[str],
    mistaken_reason_code: str,
    mistaken_from_gen_id: int,
) -> tuple[dict[str, CarPosting], tuple[str, ...], tuple[str, ...]]:
    """System-adjudicated restore scope: parent pool minus period suspensions.

    A car from the pre-withdrawal pool is readmitted only when its tombstone is
    still exactly the one registered by the mistaken rollback (same reason code
    and same compacted generation). Cars tombstoned by the delta stream or by
    any other rollback scenario during the rollback period stay suspended, so
    the restored generation neither re-releases period suspensions (full
    restore) nor diverges from the ledger (mask-only view).
    """
    tomb_by_car = {t.car_key: t for t in registered_tombstones}
    pool: dict[str, CarPosting] = {}
    readmitted: list[str] = []
    kept_suspended: list[str] = []
    for car_key in sorted(parent_postings):
        tomb = tomb_by_car.get(car_key)
        if tomb is None:
            pool[car_key] = parent_postings[car_key]
            continue
        attributable_to_mistaken = (
            car_key in mistaken_affected_cars
            and tomb.reason_code == mistaken_reason_code
            and tomb.compacted_gen_id == mistaken_from_gen_id
        )
        if attributable_to_mistaken:
            pool[car_key] = parent_postings[car_key]
            readmitted.append(car_key)
        else:
            kept_suspended.append(car_key)
    return pool, tuple(readmitted), tuple(kept_suspended)
