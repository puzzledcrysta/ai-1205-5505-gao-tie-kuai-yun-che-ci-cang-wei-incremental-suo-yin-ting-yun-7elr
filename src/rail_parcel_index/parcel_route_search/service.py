"""Public service facade for corridor parcel search with config_hash cache invalidation."""

from __future__ import annotations

from rail_parcel_index.core import RailPolicyConfig, load_rail_policy
from rail_parcel_index.parcel_route_search.contracts import (
    ParcelSearchQuery,
    ParcelSearchResult,
    RouteEvalMetrics,
)
from rail_parcel_index.parcel_route_search.route_ranker import (
    evaluate_route_metrics,
    rank_candidate_postings,
    stable_softmax,
)
from rail_parcel_index.station_dual_index.contracts import DualIndexSegment, SegmentQueryPlan
from rail_parcel_index.station_dual_index.service import StationDualIndexService


class ParcelRouteSearchService:
    """Executes single and batch corridor searches with generation config_hash cache keys."""

    def __init__(
        self,
        index_service: StationDualIndexService | None = None,
        policy: RailPolicyConfig | None = None,
    ) -> None:
        self._policy = policy or load_rail_policy()
        self._index_service = index_service or StationDualIndexService(policy=self._policy)
        self._query_cache: dict[str, ParcelSearchResult] = {}
        self._active_config_hash: str | None = None

    def _invalidate_if_config_changed(self, config_hash: str) -> None:
        if self._active_config_hash != config_hash:
            self._query_cache.clear()
            self._active_config_hash = config_hash

    @staticmethod
    def _cache_key(segment: DualIndexSegment, query: ParcelSearchQuery) -> str:
        tags = ",".join(sorted(query.required_tags))
        return (
            f"{segment.config_hash}:{segment.generation_tag}:"
            f"{query.origin_station}->{query.dest_station}:{query.min_kg}:"
            f"{query.request_ts}:{int(query.require_temp_control)}:{tags}"
        )

    def search_single(
        self,
        segment: DualIndexSegment,
        query: ParcelSearchQuery,
        use_cache: bool = True,
    ) -> ParcelSearchResult:
        self._invalidate_if_config_changed(segment.config_hash)
        key = self._cache_key(segment, query)
        if use_cache and key in self._query_cache:
            cached = self._query_cache[key]
            return ParcelSearchResult(
                query_id=query.query_id,
                generation_tag=cached.generation_tag,
                config_hash=cached.config_hash,
                status_code=cached.status_code,
                cache_hit=True,
                ranked_cars=cached.ranked_cars,
            )

        plan = SegmentQueryPlan(
            origin_station=query.origin_station,
            dest_station=query.dest_station,
            min_kg=query.min_kg,
            request_ts=query.request_ts,
            require_temp_control=query.require_temp_control,
            required_tags=query.required_tags,
        )
        postings = self._index_service.query_segment(segment, plan)
        ranked = rank_candidate_postings(postings, query=query, policy=self._policy)
        status = "OK" if ranked else "EMPTY_HITS"
        result = ParcelSearchResult(
            query_id=query.query_id,
            generation_tag=segment.generation_tag,
            config_hash=segment.config_hash,
            status_code=status,
            cache_hit=False,
            ranked_cars=tuple(ranked),
        )
        if use_cache:
            self._query_cache[key] = result
        return result

    def search_batch(
        self,
        segment: DualIndexSegment,
        queries: list[ParcelSearchQuery],
        use_cache: bool = True,
    ) -> list[ParcelSearchResult]:
        """Batch inference invokes isolated per-query evaluation ( batch invariance)."""
        return [self.search_single(segment, q, use_cache=use_cache) for q in queries]

    def evaluate_batch(
        self,
        results: list[ParcelSearchResult],
        queries: list[ParcelSearchQuery],
        k: int = 5,
    ) -> RouteEvalMetrics:
        q_map = {q.query_id: q for q in queries}
        pairs = [
            (list(res.ranked_cars), q_map[res.query_id].relevant_cars if res.query_id in q_map else ())
            for res in results
        ]
        return evaluate_route_metrics(pairs, k=k)

    def cache_size(self) -> int:
        return len(self._query_cache)

    @staticmethod
    def compute_softmax(logits: list[float], temperature: float = 1.0) -> list[float]:
        return stable_softmax(logits, temperature=temperature)
