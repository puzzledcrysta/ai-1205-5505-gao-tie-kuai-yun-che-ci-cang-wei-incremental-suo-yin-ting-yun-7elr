"""Unit tests for M4 rail_gen_switcher."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from rail_parcel_index.core import RailWalLedger, StaleGenerationConflict, WindowOverlapViolation
from rail_parcel_index.rail_gen_switcher import RailGenSwitcherService
from rail_parcel_index.station_dual_index.contracts import CarPosting, DualIndexSegment


class TestRailGenSwitcher(unittest.TestCase):
    def _dummy_segment(self, tag: str = "gen-1", spare: float = 1000.0) -> DualIndexSegment:
        p = CarPosting("G102#C08", "G102", "SHH", "BJP", ("SHH", "BJP"), 1000, 2000, 2100, 3000, spare, 2000.0, True, (), 1, 1)
        return DualIndexSegment(
            segment_id=f"seg-{tag}",
            generation_tag=tag,
            config_hash="prov",
            postings={"G102#C08": p},
            corridor_inverted={"SHH->BJP": ("G102#C08",)},
            tag_inverted={},
            capacity_buckets={1: ("G102#C08",)},
            tombstones=frozenset(),
            total_spare_kg=spare,
            segment_digest=f"digest-{tag}-{spare}",
        )

    def test_optimistic_cas_rejects_stale_version(self) -> None:
        """Stale CAS expected_cas_version must be rejected under SQLite WAL BEGIN IMMEDIATE."""
        with tempfile.TemporaryDirectory() as tmp:
            ledger = RailWalLedger(Path(tmp) / "gen.db")
            svc = RailGenSwitcherService(ledger=ledger)
            r1 = svc.publish_generation("gen-1", self._dummy_segment("gen-1"), [], 1000, 5000, 1000)
            self.assertEqual(r1.cas_version, 1)
            with self.assertRaises(StaleGenerationConflict):
                svc.publish_generation(
                    "gen-2",
                    self._dummy_segment("gen-2"),
                    [],
                    2000,
                    5000,
                    2000,
                    expected_cas_version=0,
                )

    def test_effective_window_overlap_rejected(self) -> None:
        """Overlapping effective window that tries to back-date active generation is rejected."""
        with tempfile.TemporaryDirectory() as tmp:
            ledger = RailWalLedger(Path(tmp) / "gen_ov.db")
            svc = RailGenSwitcherService(ledger=ledger)
            svc.publish_generation("gen-1", self._dummy_segment("gen-1"), [], 2000, 5000, 2000)
            with self.assertRaises(WindowOverlapViolation):
                svc.publish_generation(
                    "gen-overlap",
                    self._dummy_segment("gen-overlap"),
                    [],
                    1500,
                    4000,
                    1500,
                    expected_cas_version=1,
                )

    def test_forward_generation_closes_previous_window_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = RailWalLedger(Path(tmp) / "gen_fwd.db")
            svc = RailGenSwitcherService(ledger=ledger)
            svc.publish_generation("gen-1", self._dummy_segment("gen-1"), [], 1000, 5000, 1000)
            r2 = svc.publish_generation("gen-2", self._dummy_segment("gen-2"), [], 2000, 5000, 2000, expected_cas_version=1)
            self.assertEqual(r2.cas_version, 2)
            gens = svc.list_generations()
            self.assertEqual(gens[0].effective_end, 2000)
            self.assertEqual(gens[0].status, "SUPERSEDED")
            self.assertEqual(gens[1].status, "ACTIVE")

    def test_atomic_json_snapshot_persisted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            snap_dir = Path(tmp) / "snaps"
            svc = RailGenSwitcherService(ledger=RailWalLedger(Path(tmp) / "snap.db"), snapshot_dir=snap_dir)
            res = svc.publish_generation("gen-snap", self._dummy_segment("gen-snap"), [], 1000, 5000, 1000)
            self.assertIsNotNone(res.snapshot_path)
            loaded = json.loads(Path(res.snapshot_path).read_text(encoding="utf-8"))
            self.assertEqual(loaded["generation"]["config_hash"], res.active_generation.config_hash)

    def test_revert_to_parent_generation_updates_pointer(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            svc = RailGenSwitcherService(ledger=RailWalLedger(Path(tmp) / "rev.db"))
            r1 = svc.publish_generation("gen-1", self._dummy_segment("gen-1"), [], 1000, 5000, 1000)
            r2 = svc.publish_generation("gen-2", self._dummy_segment("gen-2"), [], 2000, 5000, 2000, expected_cas_version=1)
            rev = svc.revert_to_generation(r1.active_generation.gen_id, expected_cas_version=r2.cas_version, reason_code="TEST_REVERT", recorded_ts=2500)
            self.assertEqual(rev.active_generation.gen_id, r1.active_generation.gen_id)
            self.assertEqual(rev.cas_version, 3)

    def test_duplicate_version_tag_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            svc = RailGenSwitcherService(ledger=RailWalLedger(Path(tmp) / "dup.db"))
            svc.publish_generation("gen-same", self._dummy_segment("gen-same"), [], 1000, 5000, 1000)
            with self.assertRaises(StaleGenerationConflict):
                svc.publish_generation("gen-same", self._dummy_segment("gen-same"), [], 2000, 5000, 2000, expected_cas_version=1)


if __name__ == "__main__":
    unittest.main()
