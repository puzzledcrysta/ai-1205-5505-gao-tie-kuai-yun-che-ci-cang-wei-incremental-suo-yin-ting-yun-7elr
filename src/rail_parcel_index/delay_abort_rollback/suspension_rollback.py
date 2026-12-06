"""Suspension car identification, rollback voucher construction, and generation revert helpers."""

from __future__ import annotations

from rail_parcel_index.core import compute_payload_sha256
from rail_parcel_index.station_dual_index.contracts import DualIndexSegment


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
