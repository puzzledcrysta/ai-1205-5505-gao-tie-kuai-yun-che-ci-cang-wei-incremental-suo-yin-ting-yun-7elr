"""Unit tests for M2 station_dual_index."""

from __future__ import annotations

import unittest

from rail_parcel_index.core import RailPolicyConfig
from rail_parcel_index.station_dual_index import SegmentQueryPlan, StationDualIndexService
from rail_parcel_index.train_delta_stream.contracts import CarDeltaEvent


class TestStationDualIndex(unittest.TestCase):
    def _policy(self) -> RailPolicyConfig:
        return RailPolicyConfig(
            policy_id="test-policy",
            capacity_buckets_kg=(0, 200, 500, 1200, 3000),
            tombstone_compaction_threshold=0.25,
            softmax_temperature=1.0,
            scoring_weights={"spare_weight_ratio": 0.4, "transit_speed_score": 0.3, "cutoff_margin_score": 0.3},
            default_horizon_lead_sec=900,
            rollback_grace_window_sec=1800,
        )

    def _events(self) -> dict[str, CarDeltaEvent]:
        return {
            "G102#C08": CarDeltaEvent(
                seq_id=1,
                train_no="G102",
                car_no="C08",
                origin_station="SHH",
                dest_station="BJP",
                intermediate_stops=("NJH", "JNG"),
                open_ts=1000,
                cutoff_ts=2000,
                depart_ts=2100,
                arrive_ts=3500,
                reported_ts=900,
                spare_kg=1500.0,
                max_kg=2500.0,
                temp_controlled=True,
                cargo_tags=("pharma_cold", "express_box"),
                op="UPSERT",
            ),
            "G108#C03": CarDeltaEvent(
                seq_id=2,
                train_no="G108",
                car_no="C03",
                origin_station="SHH",
                dest_station="BJP",
                intermediate_stops=("WUH",),
                open_ts=1000,
                cutoff_ts=1800,
                depart_ts=1900,
                arrive_ts=3600,
                reported_ts=910,
                spare_kg=450.0,
                max_kg=1000.0,
                temp_controlled=False,
                cargo_tags=("express_box",),
                op="UPSERT",
            ),
        }

    def test_intermediate_corridor_inverted_lookup(self) -> None:
        svc = StationDualIndexService(policy=self._policy())
        seg, hit = svc.build_or_get_segment("seg1", "g1", "hash1", self._events())
        self.assertFalse(hit)
        hits = svc.query_segment(seg, SegmentQueryPlan("SHH", "NJH", 500.0, 1500))
        self.assertEqual([p.car_key for p in hits], ["G102#C08"])

    def test_capacity_bucket_range_filtering(self) -> None:
        svc = StationDualIndexService(policy=self._policy())
        seg, _ = svc.build_or_get_segment("seg1", "g1", "hash1", self._events())
        hits_small = svc.query_segment(seg, SegmentQueryPlan("SHH", "BJP", 300.0, 1500))
        self.assertEqual(len(hits_small), 2)
        hits_large = svc.query_segment(seg, SegmentQueryPlan("SHH", "BJP", 1000.0, 1500))
        self.assertEqual([p.car_key for p in hits_large], ["G102#C08"])

    def test_cutoff_boundary_excluded(self) -> None:
        """Query at exact cutoff_ts=1800 must exclude G108#C03 under half-open [1000, 1800)."""
        svc = StationDualIndexService(policy=self._policy())
        seg, _ = svc.build_or_get_segment("seg1", "g1", "hash1", self._events())
        hits = svc.query_segment(seg, SegmentQueryPlan("SHH", "BJP", 100.0, 1800))
        self.assertEqual([p.car_key for p in hits], ["G102#C08"])

    def test_tag_and_temp_control_intersection(self) -> None:
        svc = StationDualIndexService(policy=self._policy())
        seg, _ = svc.build_or_get_segment("seg1", "g1", "hash1", self._events())
        hits = svc.query_segment(
            seg,
            SegmentQueryPlan("SHH", "BJP", 100.0, 1500, require_temp_control=True, required_tags=("pharma_cold",)),
        )
        self.assertEqual([p.car_key for p in hits], ["G102#C08"])

    def test_tombstones_excluded_from_segment(self) -> None:
        svc = StationDualIndexService(policy=self._policy())
        seg, _ = svc.build_or_get_segment("seg1", "g1", "hash1", self._events(), tombstones={"G102#C08"})
        self.assertNotIn("G102#C08", seg.postings)
        self.assertEqual(seg.total_spare_kg, 450.0)

    def test_segment_cache_invalidation_on_config_hash_change(self) -> None:
        svc = StationDualIndexService(policy=self._policy())
        _, hit1 = svc.build_or_get_segment("seg1", "g1", "hash-a", self._events())
        _, hit2 = svc.build_or_get_segment("seg1", "g1", "hash-a", self._events())
        _, hit3 = svc.build_or_get_segment("seg1", "g2", "hash-b", self._events())
        self.assertFalse(hit1)
        self.assertTrue(hit2)
        self.assertFalse(hit3)


if __name__ == "__main__":
    unittest.main()
