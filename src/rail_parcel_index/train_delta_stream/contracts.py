"""Data contracts for train-car capacity delta events."""

from __future__ import annotations

import dataclasses
from typing import Any


@dataclasses.dataclass(frozen=True)
class CarDeltaEvent:
    seq_id: int
    train_no: str
    car_no: str
    origin_station: str
    dest_station: str
    intermediate_stops: tuple[str, ...]
    open_ts: int
    cutoff_ts: int
    depart_ts: int
    arrive_ts: int
    reported_ts: int
    spare_kg: float
    max_kg: float
    temp_controlled: bool
    cargo_tags: tuple[str, ...]
    op: str = "UPSERT"

    @property
    def car_key(self) -> str:
        return f"{self.train_no}#{self.car_no}"

    @property
    def station_chain(self) -> tuple[str, ...]:
        chain = [self.origin_station]
        for stop in self.intermediate_stops:
            if stop not in chain and stop != self.dest_station:
                chain.append(stop)
        chain.append(self.dest_station)
        return tuple(chain)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq_id": self.seq_id,
            "train_no": self.train_no,
            "car_no": self.car_no,
            "car_key": self.car_key,
            "origin_station": self.origin_station,
            "dest_station": self.dest_station,
            "intermediate_stops": list(self.intermediate_stops),
            "open_ts": self.open_ts,
            "cutoff_ts": self.cutoff_ts,
            "depart_ts": self.depart_ts,
            "arrive_ts": self.arrive_ts,
            "reported_ts": self.reported_ts,
            "spare_kg": self.spare_kg,
            "max_kg": self.max_kg,
            "temp_controlled": self.temp_controlled,
            "cargo_tags": list(self.cargo_tags),
            "op": self.op,
        }


@dataclasses.dataclass(frozen=True)
class RejectedDeltaRecord:
    seq_id: int
    car_key: str
    reason_code: str
    detail: str


@dataclasses.dataclass(frozen=True)
class DeltaBatchSummary:
    observation_ts: int
    accepted_events: tuple[CarDeltaEvent, ...]
    rejected_records: tuple[RejectedDeltaRecord, ...]
    latest_by_car: dict[str, CarDeltaEvent]
    deleted_cars: tuple[str, ...]
    stream_digest: str
