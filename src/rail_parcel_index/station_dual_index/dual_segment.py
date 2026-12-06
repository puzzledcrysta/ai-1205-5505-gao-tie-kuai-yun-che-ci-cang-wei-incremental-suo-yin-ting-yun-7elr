"""Dual-mode inverted corridor + capacity-range segment builder and matcher."""

from __future__ import annotations

import bisect
from collections import defaultdict

from rail_parcel_index.core import compute_payload_sha256
from rail_parcel_index.station_dual_index.contracts import CarPosting, DualIndexSegment, SegmentQueryPlan
from rail_parcel_index.train_delta_stream.contracts import CarDeltaEvent


def assign_capacity_bucket(spare_kg: float, boundaries: tuple[int, ...]) -> int:
    if not boundaries:
        return 0
    idx = bisect.bisect_right(boundaries, spare_kg) - 1
    return max(0, idx)


def build_dual_segment(
    segment_id: str,
    generation_tag: str,
    config_hash: str,
    latest_by_car: dict[str, CarDeltaEvent],
    bucket_bounds: tuple[int, ...],
    tombstones: set[str] | frozenset[str] = frozenset(),
) -> DualIndexSegment:
    """Build ordered corridor inverted lists, tag inverted lists, and capacity buckets."""
    postings: dict[str, CarPosting] = {}
    corridor_map: dict[str, list[str]] = defaultdict(list)
    tag_map: dict[str, list[str]] = defaultdict(list)
    bucket_map: dict[int, list[str]] = defaultdict(list)
    total_spare = 0.0

    for car_key in sorted(latest_by_car):
        ev = latest_by_car[car_key]
        if ev.op in {"DELETE", "SUSPEND"} or ev.spare_kg <= 0.0:
            continue
        if car_key in tombstones:
            continue
        bucket_idx = assign_capacity_bucket(ev.spare_kg, bucket_bounds)
        chain = ev.station_chain
        posting = CarPosting(
            car_key=car_key,
            train_no=ev.train_no,
            origin_station=ev.origin_station,
            dest_station=ev.dest_station,
            station_chain=chain,
            open_ts=ev.open_ts,
            cutoff_ts=ev.cutoff_ts,
            depart_ts=ev.depart_ts,
            arrive_ts=ev.arrive_ts,
            spare_kg=ev.spare_kg,
            max_kg=ev.max_kg,
            temp_controlled=ev.temp_controlled,
            cargo_tags=ev.cargo_tags,
            seq_id=ev.seq_id,
            capacity_bucket=bucket_idx,
        )
        postings[car_key] = posting
        total_spare += ev.spare_kg

        # Index every directed pair (chain[i] -> chain[j]) for i < j along the train route
        for i in range(len(chain)):
            for j in range(i + 1, len(chain)):
                corridor_key = f"{chain[i]}->{chain[j]}"
                corridor_map[corridor_key].append(car_key)
        for tag in ev.cargo_tags:
            tag_map[tag].append(car_key)
        bucket_map[bucket_idx].append(car_key)

    corridor_frozen = {k: tuple(sorted(v)) for k, v in corridor_map.items()}
    tag_frozen = {k: tuple(sorted(v)) for k, v in tag_map.items()}
    bucket_frozen = {k: tuple(sorted(v)) for k, v in bucket_map.items()}
    digest = compute_payload_sha256(
        {
            "segment_id": segment_id,
            "generation_tag": generation_tag,
            "config_hash": config_hash,
            "car_keys": sorted(postings),
            "tombstones": sorted(tombstones),
            "total_spare_kg": round(total_spare, 4),
        }
    )
    return DualIndexSegment(
        segment_id=segment_id,
        generation_tag=generation_tag,
        config_hash=config_hash,
        postings=postings,
        corridor_inverted=corridor_frozen,
        tag_inverted=tag_frozen,
        capacity_buckets=bucket_frozen,
        tombstones=frozenset(tombstones),
        total_spare_kg=round(total_spare, 4),
        segment_digest=digest,
    )


def build_segment_from_postings(
    segment_id: str,
    generation_tag: str,
    config_hash: str,
    postings: dict[str, CarPosting],
    tombstones: set[str] | frozenset[str] = frozenset(),
) -> DualIndexSegment:
    """Rebuild corridor/tag/bucket inverted lists directly from an adjudicated car pool."""
    live: dict[str, CarPosting] = {}
    corridor_map: dict[str, list[str]] = defaultdict(list)
    tag_map: dict[str, list[str]] = defaultdict(list)
    bucket_map: dict[int, list[str]] = defaultdict(list)
    total_spare = 0.0

    for car_key in sorted(postings):
        if car_key in tombstones:
            continue
        posting = postings[car_key]
        live[car_key] = posting
        total_spare += posting.spare_kg
        chain = posting.station_chain
        for i in range(len(chain)):
            for j in range(i + 1, len(chain)):
                corridor_map[f"{chain[i]}->{chain[j]}"].append(car_key)
        for tag in posting.cargo_tags:
            tag_map[tag].append(car_key)
        bucket_map[posting.capacity_bucket].append(car_key)

    corridor_frozen = {k: tuple(sorted(v)) for k, v in corridor_map.items()}
    tag_frozen = {k: tuple(sorted(v)) for k, v in tag_map.items()}
    bucket_frozen = {k: tuple(sorted(v)) for k, v in bucket_map.items()}
    digest = compute_payload_sha256(
        {
            "segment_id": segment_id,
            "generation_tag": generation_tag,
            "config_hash": config_hash,
            "car_keys": sorted(live),
            "tombstones": sorted(tombstones),
            "total_spare_kg": round(total_spare, 4),
        }
    )
    return DualIndexSegment(
        segment_id=segment_id,
        generation_tag=generation_tag,
        config_hash=config_hash,
        postings=live,
        corridor_inverted=corridor_frozen,
        tag_inverted=tag_frozen,
        capacity_buckets=bucket_frozen,
        tombstones=frozenset(tombstones),
        total_spare_kg=round(total_spare, 4),
        segment_digest=digest,
    )


def intersect_segment_candidates(
    segment: DualIndexSegment,
    plan: SegmentQueryPlan,
    bucket_bounds: tuple[int, ...],
) -> list[CarPosting]:
    """Intersect corridor posting list, capacity range buckets, tags, and half-open accept window."""
    corridor_key = f"{plan.origin_station.upper()}->{plan.dest_station.upper()}"
    corridor_hits = set(segment.corridor_inverted.get(corridor_key, ()))
    if not corridor_hits:
        return []

    min_bucket = assign_capacity_bucket(plan.min_kg, bucket_bounds)
    cap_candidates: set[str] = set()
    for b_idx, keys in segment.capacity_buckets.items():
        if b_idx >= min_bucket:
            cap_candidates.update(keys)

    candidates = corridor_hits & cap_candidates
    for tag in plan.required_tags:
        tag_hits = set(segment.tag_inverted.get(tag.lower(), ()))
        candidates &= tag_hits
        if not candidates:
            return []

    matched: list[CarPosting] = []
    for key in sorted(candidates):
        if key in segment.tombstones:
            continue
        posting = segment.postings.get(key)
        if posting is None:
            continue
        if posting.spare_kg < plan.min_kg:
            continue
        if plan.require_temp_control and not posting.temp_controlled:
            continue
        # Half-open booking window [open_ts, cutoff_ts)
        if not (posting.open_ts <= plan.request_ts < posting.cutoff_ts):
            continue
        matched.append(posting)
    return matched
