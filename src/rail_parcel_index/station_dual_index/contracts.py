"""Contracts for dual-mode station inverted index and capacity range buckets."""

from __future__ import annotations

import dataclasses
from typing import Any


@dataclasses.dataclass(frozen=True)
class CarPosting:
    car_key: str
    train_no: str
    origin_station: str
    dest_station: str
    station_chain: tuple[str, ...]
    open_ts: int
    cutoff_ts: int
    depart_ts: int
    arrive_ts: int
    spare_kg: float
    max_kg: float
    temp_controlled: bool
    cargo_tags: tuple[str, ...]
    seq_id: int
    capacity_bucket: int

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "CarPosting":
        return cls(
            car_key=str(raw["car_key"]),
            train_no=str(raw["train_no"]),
            origin_station=str(raw["origin_station"]),
            dest_station=str(raw["dest_station"]),
            station_chain=tuple(str(s) for s in raw["station_chain"]),
            open_ts=int(raw["open_ts"]),
            cutoff_ts=int(raw["cutoff_ts"]),
            depart_ts=int(raw["depart_ts"]),
            arrive_ts=int(raw["arrive_ts"]),
            spare_kg=float(raw["spare_kg"]),
            max_kg=float(raw["max_kg"]),
            temp_controlled=bool(raw["temp_controlled"]),
            cargo_tags=tuple(str(t) for t in raw["cargo_tags"]),
            seq_id=int(raw["seq_id"]),
            capacity_bucket=int(raw["capacity_bucket"]),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "car_key": self.car_key,
            "train_no": self.train_no,
            "origin_station": self.origin_station,
            "dest_station": self.dest_station,
            "station_chain": list(self.station_chain),
            "open_ts": self.open_ts,
            "cutoff_ts": self.cutoff_ts,
            "depart_ts": self.depart_ts,
            "arrive_ts": self.arrive_ts,
            "spare_kg": self.spare_kg,
            "max_kg": self.max_kg,
            "temp_controlled": self.temp_controlled,
            "cargo_tags": list(self.cargo_tags),
            "seq_id": self.seq_id,
            "capacity_bucket": self.capacity_bucket,
        }


@dataclasses.dataclass(frozen=True)
class DualIndexSegment:
    segment_id: str
    generation_tag: str
    config_hash: str
    postings: dict[str, CarPosting]
    corridor_inverted: dict[str, tuple[str, ...]]
    tag_inverted: dict[str, tuple[str, ...]]
    capacity_buckets: dict[int, tuple[str, ...]]
    tombstones: frozenset[str]
    total_spare_kg: float
    segment_digest: str


@dataclasses.dataclass(frozen=True)
class SegmentQueryPlan:
    origin_station: str
    dest_station: str
    min_kg: float
    request_ts: int
    require_temp_control: bool = False
    required_tags: tuple[str, ...] = ()
