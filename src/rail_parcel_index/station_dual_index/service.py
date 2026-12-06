"""Public service facade for building and querying dual-mode station segments."""

from __future__ import annotations

from rail_parcel_index.core import RailPolicyConfig, load_rail_policy
from rail_parcel_index.station_dual_index.contracts import CarPosting, DualIndexSegment, SegmentQueryPlan
from rail_parcel_index.station_dual_index.dual_segment import build_dual_segment, intersect_segment_candidates
from rail_parcel_index.train_delta_stream.contracts import CarDeltaEvent


class StationDualIndexService:
    """Manages immutable dual-mode index segments keyed by generation and config_hash."""

    def __init__(self, policy: RailPolicyConfig | None = None) -> None:
        self._policy = policy or load_rail_policy()
        self._segment_cache: dict[str, DualIndexSegment] = {}

    def build_or_get_segment(
        self,
        segment_id: str,
        generation_tag: str,
        config_hash: str,
        latest_by_car: dict[str, CarDeltaEvent],
        tombstones: set[str] | frozenset[str] = frozenset(),
    ) -> tuple[DualIndexSegment, bool]:
        cache_key = f"{generation_tag}:{config_hash}:{segment_id}"
        cached = self._segment_cache.get(cache_key)
        if cached is not None:
            return cached, True

        # Evict stale entries belonging to older config_hash
        stale_keys = [k for k in self._segment_cache if f":{config_hash}:" not in k]
        for k in stale_keys:
            self._segment_cache.pop(k, None)

        seg = build_dual_segment(
            segment_id=segment_id,
            generation_tag=generation_tag,
            config_hash=config_hash,
            latest_by_car=latest_by_car,
            bucket_bounds=self._policy.capacity_buckets_kg,
            tombstones=tombstones,
        )
        self._segment_cache[cache_key] = seg
        return seg, False

    def query_segment(self, segment: DualIndexSegment, plan: SegmentQueryPlan) -> list[CarPosting]:
        return intersect_segment_candidates(
            segment=segment,
            plan=plan,
            bucket_bounds=self._policy.capacity_buckets_kg,
        )

    def invalidate_cache(self) -> int:
        cleared = len(self._segment_cache)
        self._segment_cache.clear()
        return cleared
