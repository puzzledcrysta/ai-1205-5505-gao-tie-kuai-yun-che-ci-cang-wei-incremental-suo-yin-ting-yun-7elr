"""Unit tests for M7 rail_index_auditor."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from rail_parcel_index.core import RailWalLedger
from rail_parcel_index.parcel_route_search.contracts import ParcelSearchResult, RankedTrainCar
from rail_parcel_index.rail_index_auditor import RailIndexAuditorService
from rail_parcel_index.station_dual_index.contracts import CarPosting, DualIndexSegment
from rail_parcel_index.train_delta_stream.contracts import CarDeltaEvent


class TestRailIndexAuditor(unittest.TestCase):
    def _event(self, car_no: str = "C08", spare: float = 1200.0) -> CarDeltaEvent:
        return CarDeltaEvent(1, "G102", car_no, "SHH", "BJP", (), 1000, 2000, 2100, 3000, 900, spare, 2000.0, True, (), "UPSERT")

    def _segment(self, spare: float = 1200.0, cfg: str = "hash-ok") -> DualIndexSegment:
        p = CarPosting("G102#C08", "G102", "SHH", "BJP", ("SHH", "BJP"), 1000, 2000, 2100, 3000, spare, 2000.0, True, (), 1, 1)
        return DualIndexSegment("seg", "g1", cfg, {"G102#C08": p}, {"SHH->BJP": ("G102#C08",)}, {}, {1: ("G102#C08",)}, frozenset(), spare, "d")

    def test_parity_audit_passes_when_consistent(self) -> None:
        auditor = RailIndexAuditorService()
        res = ParcelSearchResult(
            "Q1",
            "g1",
            "hash-ok",
            "OK",
            False,
            (RankedTrainCar("G102#C08", "G102", 1200.0, 2100, 3000, 2000, 8.0, 1.0, 1),),
        )
        rep = auditor.run_parity_audit(
            latest_by_car={"G102#C08": self._event()},
            segment=self._segment(),
            tombstoned_keys=set(),
            pointer_snapshot={"active_gen_id": 1, "config_hash": "hash-ok"},
            search_results=[res],
            recorded_ts=1500,
        )
        self.assertTrue(rep.passed)
        self.assertEqual(rep.total_spare_kg, 1200.0)

    def test_detects_tombstone_leaked_into_segment(self) -> None:
        auditor = RailIndexAuditorService()
        rep = auditor.run_parity_audit(
            latest_by_car={},
            segment=self._segment(),
            tombstoned_keys={"G102#C08"},
            pointer_snapshot={"active_gen_id": 1, "config_hash": "hash-ok"},
            search_results=[],
            recorded_ts=1500,
        )
        self.assertFalse(rep.passed)
        self.assertEqual(rep.issues[0].code, "TOMBSTONE_LEAKED_TO_SEGMENT")

    def test_detects_pointer_config_hash_mismatch(self) -> None:
        auditor = RailIndexAuditorService()
        rep = auditor.run_parity_audit(
            latest_by_car={"G102#C08": self._event()},
            segment=self._segment(cfg="hash-new"),
            tombstoned_keys=set(),
            pointer_snapshot={"active_gen_id": 1, "config_hash": "hash-old"},
            search_results=[],
            recorded_ts=1500,
        )
        self.assertFalse(rep.passed)
        self.assertEqual(rep.issues[0].code, "CONFIG_HASH_MISMATCH")

    def test_detects_stale_search_cache_hash(self) -> None:
        auditor = RailIndexAuditorService()
        stale_res = ParcelSearchResult("Q1", "g1", "hash-stale", "OK", True, ())
        rep = auditor.run_parity_audit(
            latest_by_car={"G102#C08": self._event()},
            segment=self._segment(cfg="hash-ok"),
            tombstoned_keys=set(),
            pointer_snapshot={"active_gen_id": 1, "config_hash": "hash-ok"},
            search_results=[stale_res],
            recorded_ts=1500,
        )
        self.assertFalse(rep.passed)
        self.assertEqual(rep.issues[0].code, "STALE_SEARCH_CACHE_HASH")

    def test_detects_spare_weight_drift(self) -> None:
        auditor = RailIndexAuditorService()
        rep = auditor.run_parity_audit(
            latest_by_car={"G102#C08": self._event(spare=1500.0)},
            segment=self._segment(spare=1200.0),
            tombstoned_keys=set(),
            pointer_snapshot=None,
            search_results=[],
            recorded_ts=1500,
        )
        self.assertFalse(rep.passed)
        self.assertEqual(rep.issues[0].code, "SPARE_WEIGHT_DRIFT")

    def test_audit_history_persists_to_sqlite_wal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = RailWalLedger(Path(tmp) / "audit.db")
            auditor = RailIndexAuditorService(ledger=ledger)
            auditor.run_parity_audit(
                latest_by_car={"G102#C08": self._event()},
                segment=self._segment(),
                tombstoned_keys=set(),
                pointer_snapshot={"active_gen_id": 1, "config_hash": "hash-ok"},
                search_results=[],
                recorded_ts=1500,
            )
            history = auditor.list_audit_history()
            self.assertEqual(len(history), 1)
            self.assertEqual(history[0]["event_type"], "PARITY_AUDIT")


if __name__ == "__main__":
    unittest.main()
