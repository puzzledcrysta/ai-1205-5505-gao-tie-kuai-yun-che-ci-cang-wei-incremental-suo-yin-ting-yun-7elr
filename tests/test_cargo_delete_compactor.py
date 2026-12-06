"""Unit tests for M3 cargo_delete_compactor."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from rail_parcel_index.cargo_delete_compactor import CargoDeleteCompactorService, TombstoneEntry
from rail_parcel_index.core import RailPolicyConfig, RailWalLedger
from rail_parcel_index.station_dual_index.contracts import CarPosting, DualIndexSegment
from rail_parcel_index.train_delta_stream.contracts import CarDeltaEvent


class TestCargoDeleteCompactor(unittest.TestCase):
    def _policy(self) -> RailPolicyConfig:
        return RailPolicyConfig(
            policy_id="test",
            capacity_buckets_kg=(0, 500, 1500),
            tombstone_compaction_threshold=0.2,
            softmax_temperature=1.0,
            scoring_weights={"spare_weight_ratio": 0.4, "transit_speed_score": 0.3, "cutoff_margin_score": 0.3},
            default_horizon_lead_sec=900,
            rollback_grace_window_sec=1800,
        )

    def _segment(self) -> DualIndexSegment:
        p1 = CarPosting("G102#C08", "G102", "SHH", "BJP", ("SHH", "BJP"), 100, 500, 600, 900, 1000.0, 2000.0, True, ("pharma",), 1, 1)
        p2 = CarPosting("G108#C03", "G108", "SHH", "BJP", ("SHH", "BJP"), 100, 500, 600, 900, 750.0, 1500.0, False, ("fresh",), 2, 1)
        return DualIndexSegment(
            segment_id="seg-base",
            generation_tag="g1",
            config_hash="h1",
            postings={"G102#C08": p1, "G108#C03": p2},
            corridor_inverted={"SHH->BJP": ("G102#C08", "G108#C03")},
            tag_inverted={"pharma": ("G102#C08",), "fresh": ("G108#C03",)},
            capacity_buckets={1: ("G102#C08", "G108#C03")},
            tombstones=frozenset(),
            total_spare_kg=1750.0,
            segment_digest="digest0",
        )

    def test_collect_tombstones_from_delete_and_zero_spare(self) -> None:
        svc = CargoDeleteCompactorService(policy=self._policy())
        events = {
            "G1#C1": CarDeltaEvent(1, "G1", "C1", "SHH", "BJP", (), 10, 20, 30, 40, 5, 0.0, 1000.0, False, (), "DELETE"),
            "G2#C2": CarDeltaEvent(2, "G2", "C2", "SHH", "BJP", (), 10, 20, 30, 40, 5, 0.0, 1000.0, False, (), "UPSERT"),
            "G3#C3": CarDeltaEvent(3, "G3", "C3", "SHH", "BJP", (), 10, 20, 30, 40, 5, 500.0, 1000.0, False, (), "UPSERT"),
        }
        tombs = svc.collect_and_register(events)
        self.assertEqual([t.car_key for t in tombs], ["G1#C1", "G2#C2"])

    def test_compact_removes_dead_posting_and_rebuilds_inverted_lists(self) -> None:
        svc = CargoDeleteCompactorService(policy=self._policy())
        seg = self._segment()
        compacted, report = svc.compact_segment(
            seg,
            tombstones=[TombstoneEntry("G108#C03", 9, "STORM_REVOKE")],
            force=True,
        )
        self.assertTrue(report.compaction_triggered)
        self.assertEqual(report.purged_keys, ("G108#C03",))
        self.assertEqual(report.retained_spare_kg, 1000.0)
        self.assertNotIn("fresh", compacted.tag_inverted)
        self.assertEqual(compacted.corridor_inverted["SHH->BJP"], ("G102#C08",))

    def test_compact_noop_when_no_matching_tombstone(self) -> None:
        svc = CargoDeleteCompactorService(policy=self._policy())
        seg = self._segment()
        compacted, report = svc.compact_segment(seg, tombstones=[TombstoneEntry("G999#C01", 1, "NONE")], force=False)
        self.assertFalse(report.compaction_triggered)
        self.assertEqual(report.after_postings, 2)
        self.assertEqual(compacted.total_spare_kg, 1750.0)

    def test_wal_tombstone_persistence_across_instances(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "tomb.db"
            svc1 = CargoDeleteCompactorService(ledger=RailWalLedger(db), policy=self._policy())
            svc1.collect_and_register({}, extra_revoked_cars={"G102#C08"}, reason_code="ICE_HOLD")
            svc2 = CargoDeleteCompactorService(ledger=RailWalLedger(db), policy=self._policy())
            loaded = svc2.list_registered_tombstones()
            self.assertEqual(len(loaded), 1)
            self.assertEqual(loaded[0].car_key, "G102#C08")
            self.assertEqual(loaded[0].reason_code, "ICE_HOLD")

    def test_dead_ratio_calculation_accuracy(self) -> None:
        svc = CargoDeleteCompactorService(policy=self._policy())
        seg = self._segment()
        _, report = svc.compact_segment(seg, tombstones=[TombstoneEntry("G102#C08", 5, "CANCEL")], force=True)
        self.assertAlmostEqual(report.dead_ratio, 0.5, places=5)

    def test_compaction_updates_segment_digest(self) -> None:
        svc = CargoDeleteCompactorService(policy=self._policy())
        seg = self._segment()
        compacted, _ = svc.compact_segment(seg, tombstones=[TombstoneEntry("G102#C08", 5, "CANCEL")], force=True)
        self.assertNotEqual(compacted.segment_digest, seg.segment_digest)


if __name__ == "__main__":
    unittest.main()
