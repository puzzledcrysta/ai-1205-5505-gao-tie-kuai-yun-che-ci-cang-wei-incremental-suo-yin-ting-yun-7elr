"""Tombstone collection, dead-posting ratio computation, and segment compaction."""

from __future__ import annotations

from rail_parcel_index.cargo_delete_compactor.contracts import CompactionReport, TombstoneEntry
from rail_parcel_index.core import compute_payload_sha256
from rail_parcel_index.station_dual_index.contracts import CarPosting, DualIndexSegment
from rail_parcel_index.train_delta_stream.contracts import CarDeltaEvent


def extract_tombstones_from_events(
    latest_by_car: dict[str, CarDeltaEvent],
    extra_revoked_cars: set[str] | frozenset[str] = frozenset(),
    reason_code: str = "CAR_CANCELLED",
) -> list[TombstoneEntry]:
    entries: dict[str, TombstoneEntry] = {}
    for car_key, ev in sorted(latest_by_car.items()):
        if ev.op in {"DELETE", "SUSPEND"} or ev.spare_kg <= 0.0:
            entries[car_key] = TombstoneEntry(
                car_key=car_key,
                deleted_seq=ev.seq_id,
                reason_code="ZERO_OR_DELETED_CAR" if ev.op == "UPSERT" else f"STREAM_{ev.op}",
            )
    for car_key in sorted(extra_revoked_cars):
        seq = latest_by_car[car_key].seq_id if car_key in latest_by_car else 0
        entries[car_key] = TombstoneEntry(
            car_key=car_key,
            deleted_seq=seq,
            reason_code=reason_code,
        )
    return [entries[k] for k in sorted(entries)]


def compact_segment_postings(
    postings: dict[str, CarPosting],
    tombstones: list[TombstoneEntry],
    threshold: float,
    force: bool = False,
) -> tuple[dict[str, CarPosting], CompactionReport]:
    """Purge tombstoned postings when dead ratio exceeds threshold or force=True."""
    tombstone_keys = {entry.car_key for entry in tombstones}
    before_count = len(postings)
    dead_hits = sorted(k for k in postings if k in tombstone_keys)
    dead_ratio = (len(dead_hits) / before_count) if before_count > 0 else 0.0
    should_compact = force or (dead_ratio >= threshold and len(dead_hits) > 0) or len(dead_hits) > 0

    if not should_compact:
        retained_kg = round(sum(p.spare_kg for p in postings.values()), 4)
        digest = compute_payload_sha256({"postings": sorted(postings), "purged": []})
        return dict(postings), CompactionReport(
            before_postings=before_count,
            after_postings=before_count,
            purged_keys=(),
            dead_ratio=round(dead_ratio, 6),
            compaction_triggered=False,
            retained_spare_kg=retained_kg,
            compacted_digest=digest,
        )

    cleaned: dict[str, CarPosting] = {}
    for key in sorted(postings):
        if key not in tombstone_keys:
            cleaned[key] = postings[key]

    retained_kg = round(sum(p.spare_kg for p in cleaned.values()), 4)
    digest = compute_payload_sha256({"postings": sorted(cleaned), "purged": dead_hits})
    report = CompactionReport(
        before_postings=before_count,
        after_postings=len(cleaned),
        purged_keys=tuple(dead_hits),
        dead_ratio=round(dead_ratio, 6),
        compaction_triggered=True,
        retained_spare_kg=retained_kg,
        compacted_digest=digest,
    )
    return cleaned, report


def apply_tombstones_to_segment(
    segment: DualIndexSegment,
    tombstones: list[TombstoneEntry],
    threshold: float,
    force: bool = False,
) -> tuple[DualIndexSegment, CompactionReport]:
    cleaned_postings, report = compact_segment_postings(
        segment.postings,
        tombstones=tombstones,
        threshold=threshold,
        force=force,
    )
    tomb_set = segment.tombstones | {t.car_key for t in tombstones}
    new_corridor = {
        corridor: tuple(k for k in keys if k in cleaned_postings)
        for corridor, keys in segment.corridor_inverted.items()
    }
    new_corridor = {k: v for k, v in new_corridor.items() if v}
    new_tags = {
        tag: tuple(k for k in keys if k in cleaned_postings)
        for tag, keys in segment.tag_inverted.items()
    }
    new_tags = {k: v for k, v in new_tags.items() if v}
    new_buckets = {
        b: tuple(k for k in keys if k in cleaned_postings)
        for b, keys in segment.capacity_buckets.items()
    }
    new_buckets = {k: v for k, v in new_buckets.items() if v}
    compacted_seg = DualIndexSegment(
        segment_id=f"{segment.segment_id}:compacted",
        generation_tag=segment.generation_tag,
        config_hash=segment.config_hash,
        postings=cleaned_postings,
        corridor_inverted=new_corridor,
        tag_inverted=new_tags,
        capacity_buckets=new_buckets,
        tombstones=tomb_set,
        total_spare_kg=report.retained_spare_kg,
        segment_digest=report.compacted_digest,
    )
    return compacted_seg, report
