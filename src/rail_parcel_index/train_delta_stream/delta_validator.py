"""Validation, half-open window checks, and point-in-time cutoff guards."""

from __future__ import annotations

from typing import Any

from rail_parcel_index.core import LeakageHorizonViolation
from rail_parcel_index.train_delta_stream.contracts import CarDeltaEvent, RejectedDeltaRecord


VALID_OPS = {"UPSERT", "DELETE", "SUSPEND"}


def is_in_half_open_window(query_ts: int, open_ts: int, cutoff_ts: int) -> bool:
    """Half-open interval [open_ts, cutoff_ts): open inclusive, cutoff exclusive."""
    return open_ts <= query_ts < cutoff_ts


def windows_overlap_half_open(start_a: int, end_a: int, start_b: int, end_b: int) -> bool:
    """Two half-open windows [start_a, end_a) and [start_b, end_b) overlap iff max(starts) < min(ends)."""
    return max(start_a, start_b) < min(end_a, end_b)


def parse_raw_delta(raw: dict[str, Any]) -> CarDeltaEvent:
    stops = tuple(str(s).strip().upper() for s in raw.get("intermediate_stops", ()) if str(s).strip())
    tags = tuple(sorted({str(t).strip().lower() for t in raw.get("cargo_tags", ()) if str(t).strip()}))
    op = str(raw.get("op", "UPSERT")).strip().upper()
    return CarDeltaEvent(
        seq_id=int(raw["seq_id"]),
        train_no=str(raw["train_no"]).strip().upper(),
        car_no=str(raw["car_no"]).strip().upper(),
        origin_station=str(raw["origin_station"]).strip().upper(),
        dest_station=str(raw["dest_station"]).strip().upper(),
        intermediate_stops=stops,
        open_ts=int(raw["open_ts"]),
        cutoff_ts=int(raw["cutoff_ts"]),
        depart_ts=int(raw["depart_ts"]),
        arrive_ts=int(raw["arrive_ts"]),
        reported_ts=int(raw["reported_ts"]),
        spare_kg=float(raw["spare_kg"]),
        max_kg=float(raw["max_kg"]),
        temp_controlled=bool(raw.get("temp_controlled", False)),
        cargo_tags=tags,
        op=op,
    )


def validate_delta_event(
    event: CarDeltaEvent,
    observation_ts: int,
    strict_leakage: bool = False,
) -> RejectedDeltaRecord | None:
    """Validate physical invariants, half-open windows, and future leakage cutoff."""
    if event.op not in VALID_OPS:
        return RejectedDeltaRecord(event.seq_id, event.car_key, "UNSUPPORTED_OP", f"op={event.op}")
    if not event.train_no or not event.car_no:
        return RejectedDeltaRecord(event.seq_id, event.car_key, "MISSING_CAR_ID", "empty train or car")
    if event.origin_station == event.dest_station:
        return RejectedDeltaRecord(event.seq_id, event.car_key, "DEGENERATE_ROUTE", "origin equals dest")
    if event.open_ts >= event.cutoff_ts:
        return RejectedDeltaRecord(
            event.seq_id,
            event.car_key,
            "INVALID_ACCEPT_WINDOW",
            f"[{event.open_ts}, {event.cutoff_ts}) is empty",
        )
    if event.cutoff_ts > event.depart_ts or event.depart_ts >= event.arrive_ts:
        return RejectedDeltaRecord(
            event.seq_id,
            event.car_key,
            "INVALID_SCHEDULE_ORDER",
            "cutoff <= depart < arrive violated",
        )
    if event.max_kg <= 0.0 or event.spare_kg < 0.0 or event.spare_kg > event.max_kg:
        return RejectedDeltaRecord(
            event.seq_id,
            event.car_key,
            "INVALID_WEIGHT_BOUNDS",
            f"spare={event.spare_kg}, max={event.max_kg}",
        )
    if event.reported_ts > observation_ts:
        if strict_leakage:
            raise LeakageHorizonViolation(
                "FUTURE_DELTA_LEAKAGE",
                f"seq={event.seq_id} reported_ts={event.reported_ts} > observation_ts={observation_ts}",
            )
        return RejectedDeltaRecord(
            event.seq_id,
            event.car_key,
            "FUTURE_DELTA_LEAKAGE",
            f"reported_ts={event.reported_ts} > observation_ts={observation_ts}",
        )
    return None


def fold_delta_stream(
    events: list[CarDeltaEvent],
    observation_ts: int,
    strict_leakage: bool = False,
) -> tuple[list[CarDeltaEvent], list[RejectedDeltaRecord], dict[str, CarDeltaEvent], list[str]]:
    """Order by seq_id, enforce anti-leakage cutoff, and fold latest state per car_key."""
    accepted: list[CarDeltaEvent] = []
    rejected: list[RejectedDeltaRecord] = []
    latest_by_car: dict[str, CarDeltaEvent] = {}
    seen_seq: set[int] = set()

    for ev in sorted(events, key=lambda item: (item.reported_ts, item.seq_id)):
        if ev.seq_id in seen_seq:
            rejected.append(RejectedDeltaRecord(ev.seq_id, ev.car_key, "DUPLICATE_SEQ", f"seq={ev.seq_id}"))
            continue
        seen_seq.add(ev.seq_id)
        issue = validate_delta_event(ev, observation_ts=observation_ts, strict_leakage=strict_leakage)
        if issue is not None:
            rejected.append(issue)
            continue
        accepted.append(ev)
        prev = latest_by_car.get(ev.car_key)
        if prev is None or ev.seq_id >= prev.seq_id:
            latest_by_car[ev.car_key] = ev

    deleted_cars = sorted(
        car_key for car_key, ev in latest_by_car.items() if ev.op in {"DELETE", "SUSPEND"} or ev.spare_kg <= 0.0
    )
    return accepted, rejected, latest_by_car, deleted_cars
