"""Unit tests for M1 train_delta_stream."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from rail_parcel_index.core import LeakageHorizonViolation, RailWalLedger
from rail_parcel_index.train_delta_stream import TrainDeltaStreamService


class TestTrainDeltaStream(unittest.TestCase):
    def _sample_event(self, seq_id: int = 1, reported_ts: int = 1000, op: str = "UPSERT") -> dict:
        return {
            "seq_id": seq_id,
            "train_no": "G102",
            "car_no": "C08",
            "origin_station": "SHH",
            "dest_station": "BJP",
            "intermediate_stops": ["NJH", "JNG"],
            "open_ts": 900,
            "cutoff_ts": 1200,
            "depart_ts": 1300,
            "arrive_ts": 2500,
            "reported_ts": reported_ts,
            "spare_kg": 1200.0,
            "max_kg": 2000.0,
            "temp_controlled": True,
            "cargo_tags": ["pharma_cold", "express_box"],
            "op": op,
        }

    def test_half_open_window_boundary(self) -> None:
        """Half-open acceptance window [open_ts, cutoff_ts) includes open and excludes cutoff."""
        self.assertTrue(TrainDeltaStreamService.check_accept_window(900, 900, 1200))
        self.assertTrue(TrainDeltaStreamService.check_accept_window(1199, 900, 1200))
        self.assertFalse(TrainDeltaStreamService.check_accept_window(1200, 900, 1200))
        self.assertFalse(TrainDeltaStreamService.check_accept_window(899, 900, 1200))

    def test_future_leakage_cutoff_rejected(self) -> None:
        """Future capacity delta beyond observation_ts is blocked and does not alter state."""
        svc = TrainDeltaStreamService()
        past_ev = self._sample_event(seq_id=10, reported_ts=950)
        future_ev = self._sample_event(seq_id=11, reported_ts=1500)
        future_ev["spare_kg"] = 1999.0

        summary = svc.ingest_raw_batch([past_ev, future_ev], observation_ts=1000, strict_leakage=False, persist=False)
        self.assertEqual(len(summary.accepted_events), 1)
        self.assertEqual(len(summary.rejected_records), 1)
        self.assertEqual(summary.rejected_records[0].reason_code, "FUTURE_DELTA_LEAKAGE")
        self.assertEqual(summary.latest_by_car["G102#C08"].spare_kg, 1200.0)

    def test_future_leakage_strict_raises(self) -> None:
        svc = TrainDeltaStreamService()
        future_ev = self._sample_event(seq_id=21, reported_ts=2000)
        with self.assertRaises(LeakageHorizonViolation):
            svc.ingest_raw_batch([future_ev], observation_ts=1000, strict_leakage=True, persist=False)

    def test_duplicate_seq_deduplicated(self) -> None:
        svc = TrainDeltaStreamService()
        ev1 = self._sample_event(seq_id=5, reported_ts=900)
        ev2 = self._sample_event(seq_id=5, reported_ts=950)
        summary = svc.ingest_raw_batch([ev1, ev2], observation_ts=1000, persist=False)
        self.assertEqual(len(summary.accepted_events), 1)
        self.assertEqual(summary.rejected_records[0].reason_code, "DUPLICATE_SEQ")

    def test_invalid_weight_and_schedule_rejected(self) -> None:
        svc = TrainDeltaStreamService()
        bad_weight = self._sample_event(seq_id=6, reported_ts=900)
        bad_weight["spare_kg"] = 2500.0
        bad_sched = self._sample_event(seq_id=7, reported_ts=900)
        bad_sched["depart_ts"] = 1100
        summary = svc.ingest_raw_batch([bad_weight, bad_sched], observation_ts=1000, persist=False)
        codes = {r.reason_code for r in summary.rejected_records}
        self.assertEqual(codes, {"INVALID_WEIGHT_BOUNDS", "INVALID_SCHEDULE_ORDER"})

    def test_wal_persist_and_replay_equivalence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = RailWalLedger(Path(tmp) / "m1.db")
            svc = TrainDeltaStreamService(ledger=ledger)
            ev1 = self._sample_event(seq_id=101, reported_ts=950)
            ev2 = self._sample_event(seq_id=102, reported_ts=980, op="DELETE")
            ev2["spare_kg"] = 0.0
            ev2["car_no"] = "C09"
            summary = svc.ingest_raw_batch([ev1, ev2], observation_ts=1000, persist=True)
            replayed = svc.replay_from_ledger(observation_ts=1000)
            self.assertEqual(summary.stream_digest, replayed.stream_digest)
            self.assertEqual(replayed.deleted_cars, ("G102#C09",))


if __name__ == "__main__":
    unittest.main()
