"""Data contracts for parcel route search queries, ranked results, and offline metrics."""

from __future__ import annotations

import dataclasses
from typing import Any


@dataclasses.dataclass(frozen=True)
class ParcelSearchQuery:
    query_id: str
    origin_station: str
    dest_station: str
    min_kg: float
    request_ts: int
    require_temp_control: bool = False
    required_tags: tuple[str, ...] = ()
    relevant_cars: tuple[str, ...] = ()


@dataclasses.dataclass(frozen=True)
class RankedTrainCar:
    car_key: str
    train_no: str
    spare_kg: float
    depart_ts: int
    arrive_ts: int
    cutoff_ts: int
    raw_logit: float
    probability: float
    rank: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "car_key": self.car_key,
            "train_no": self.train_no,
            "spare_kg": self.spare_kg,
            "depart_ts": self.depart_ts,
            "arrive_ts": self.arrive_ts,
            "cutoff_ts": self.cutoff_ts,
            "raw_logit": self.raw_logit,
            "probability": self.probability,
            "rank": self.rank,
        }


@dataclasses.dataclass(frozen=True)
class ParcelSearchResult:
    query_id: str
    generation_tag: str
    config_hash: str
    status_code: str
    cache_hit: bool
    ranked_cars: tuple[RankedTrainCar, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "generation_tag": self.generation_tag,
            "config_hash": self.config_hash,
            "status_code": self.status_code,
            "cache_hit": self.cache_hit,
            "ranked_cars": [item.to_dict() for item in self.ranked_cars],
        }


@dataclasses.dataclass(frozen=True)
class RouteEvalMetrics:
    ndcg_at_k: float
    mrr: float
    status_code: str
    empty_query_count: int
    evaluated_count: int
