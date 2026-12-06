"""Public service facade for train-car cargo capacity delta stream."""

from __future__ import annotations

import json
from typing import Any

from rail_parcel_index.core import RailWalLedger, compute_payload_sha256
from rail_parcel_index.train_delta_stream.contracts import CarDeltaEvent, DeltaBatchSummary
from rail_parcel_index.train_delta_stream.delta_validator import (
    fold_delta_stream,
    is_in_half_open_window,
    parse_raw_delta,
    windows_overlap_half_open,
)


class TrainDeltaStreamService:
    """Ingests capacity deltas, filters future leakage, and persists WAL delta records."""

    def __init__(self, ledger: RailWalLedger | None = None) -> None:
        self._ledger = ledger

    def ingest_raw_batch(
        self,
        raw_deltas: list[dict[str, Any]],
        observation_ts: int,
        strict_leakage: bool = False,
        persist: bool = True,
    ) -> DeltaBatchSummary:
        parsed = [parse_raw_delta(item) for item in raw_deltas]
        return self.ingest_events(
            parsed,
            observation_ts=observation_ts,
            strict_leakage=strict_leakage,
            persist=persist,
        )

    def ingest_events(
        self,
        events: list[CarDeltaEvent],
        observation_ts: int,
        strict_leakage: bool = False,
        persist: bool = True,
    ) -> DeltaBatchSummary:
        accepted, rejected, latest_by_car, deleted_cars = fold_delta_stream(
            events,
            observation_ts=observation_ts,
            strict_leakage=strict_leakage,
        )
        if persist and self._ledger is not None and accepted:
            rows = [
                (
                    ev.seq_id,
                    ev.car_key,
                    ev.train_no,
                    ev.op,
                    ev.reported_ts,
                    json.dumps(ev.to_dict(), sort_keys=True, ensure_ascii=False),
                )
                for ev in accepted
            ]
            self._ledger.upsert_deltas(rows)

        digest = compute_payload_sha256(
            {
                "observation_ts": observation_ts,
                "accepted_seqs": [ev.seq_id for ev in accepted],
                "deleted_cars": deleted_cars,
            }
        )
        return DeltaBatchSummary(
            observation_ts=observation_ts,
            accepted_events=tuple(accepted),
            rejected_records=tuple(rejected),
            latest_by_car=latest_by_car,
            deleted_cars=tuple(deleted_cars),
            stream_digest=digest,
        )

    def replay_from_ledger(self, observation_ts: int) -> DeltaBatchSummary:
        if self._ledger is None:
            return DeltaBatchSummary(
                observation_ts=observation_ts,
                accepted_events=(),
                rejected_records=(),
                latest_by_car={},
                deleted_cars=(),
                stream_digest=compute_payload_sha256({"observation_ts": observation_ts, "empty": True}),
            )
        rows = self._ledger.fetch_all_deltas()
        events = [parse_raw_delta(json.loads(r["payload_json"])) for r in rows]
        return self.ingest_events(events, observation_ts=observation_ts, strict_leakage=False, persist=False)

    @staticmethod
    def check_accept_window(query_ts: int, open_ts: int, cutoff_ts: int) -> bool:
        return is_in_half_open_window(query_ts, open_ts, cutoff_ts)

    @staticmethod
    def check_window_overlap(start_a: int, end_a: int, start_b: int, end_b: int) -> bool:
        return windows_overlap_half_open(start_a, end_a, start_b, end_b)
