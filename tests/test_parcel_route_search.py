"""Unit tests for M5 parcel_route_search."""

from __future__ import annotations

import decimal
import math
import unittest

from rail_parcel_index.core import RailPolicyConfig
from rail_parcel_index.parcel_route_search import ParcelRouteSearchService, ParcelSearchQuery
from rail_parcel_index.station_dual_index.contracts import CarPosting, DualIndexSegment


class TestParcelRouteSearch(unittest.TestCase):
    def _policy(self) -> RailPolicyConfig:
        return RailPolicyConfig(
            policy_id="search-test",
            capacity_buckets_kg=(0, 200, 500, 1200, 3000),
            tombstone_compaction_threshold=0.25,
            softmax_temperature=0.85,
            scoring_weights={"spare_weight_ratio": 0.42, "transit_speed_score": 0.33, "cutoff_margin_score": 0.25},
            default_horizon_lead_sec=900,
            rollback_grace_window_sec=1800,
        )

    def _segment(self, config_hash: str = "cfg-v1", gen_tag: str = "g1") -> DualIndexSegment:
        p1 = CarPosting("G102#C08", "G102", "SHH", "BJP", ("SHH", "NJH", "BJP"), 1000, 3000, 3200, 7200, 1800.0, 2500.0, True, ("pharma_cold",), 1, 3)
        p2 = CarPosting("G12#C04", "G12", "SHH", "BJP", ("SHH", "NJH", "BJP"), 1000, 2800, 3000, 6200, 2300.0, 2600.0, True, ("pharma_cold",), 2, 3)
        p3 = CarPosting("G356#C02", "G356", "GZQ", "WHN", ("GZQ", "WHN"), 1000, 2800, 3000, 6200, 600.0, 1800.0, False, ("fresh_fruit",), 3, 2)
        return DualIndexSegment(
            segment_id="seg-s",
            generation_tag=gen_tag,
            config_hash=config_hash,
            postings={"G102#C08": p1, "G12#C04": p2, "G356#C02": p3},
            corridor_inverted={
                "SHH->BJP": ("G102#C08", "G12#C04"),
                "SHH->NJH": ("G102#C08", "G12#C04"),
                "GZQ->WHN": ("G356#C02",),
            },
            tag_inverted={"pharma_cold": ("G102#C08", "G12#C04"), "fresh_fruit": ("G356#C02",)},
            capacity_buckets={2: ("G356#C02",), 3: ("G102#C08", "G12#C04")},
            tombstones=frozenset(),
            total_spare_kg=4700.0,
            segment_digest="d1",
        )

    def test_extreme_logits_softmax_against_decimal_oracle(self) -> None:
        """Softmax on extreme ±500 logits produces zero NaN/Inf and matches Decimal oracle < 1e-6."""
        logits = [500.0, 498.5, -500.0, 499.2]
        probs = ParcelRouteSearchService.compute_softmax(logits, temperature=1.0)
        self.assertTrue(all(math.isfinite(p) for p in probs))
        self.assertAlmostEqual(sum(probs), 1.0, places=6)

        with decimal.localcontext() as ctx:
            ctx.prec = 80
            d_logits = [decimal.Decimal(str(x)) for x in logits]
            m = max(d_logits)
            exps = [(x - m).exp() for x in d_logits]
            total = sum(exps)
            oracle = [float(e / total) for e in exps]

        for got, exp_val in zip(probs, oracle):
            self.assertLess(abs(got - exp_val), 1e-6)

    def test_empty_hits_zero_relevant_safe_metrics(self) -> None:
        """Zero-hit queries and empty relevant sets never divide by zero in NDCG/MRR."""
        svc = ParcelRouteSearchService(policy=self._policy())
        seg = self._segment()
        q_empty = ParcelSearchQuery("Q-ZERO", "XNN", "LHW", 100.0, 1500, relevant_cars=())
        res = svc.search_batch(seg, [q_empty])
        self.assertEqual(res[0].status_code, "EMPTY_HITS")
        metrics = svc.evaluate_batch(res, [q_empty], k=5)
        self.assertEqual(metrics.ndcg_at_k, 0.0)
        self.assertEqual(metrics.mrr, 0.0)
        self.assertEqual(metrics.status_code, "ALL_EMPTY_OR_UNLABELED")

    def test_batch_one_vs_batch_n_invariance(self) -> None:
        """Single-query inference and mixed-size batch inference yield identical logits and probs."""
        svc = ParcelRouteSearchService(policy=self._policy())
        seg = self._segment()
        queries = [
            ParcelSearchQuery("Q1", "SHH", "BJP", 500.0, 1500, require_temp_control=True),
            ParcelSearchQuery("Q2", "GZQ", "WHN", 200.0, 1500),
            ParcelSearchQuery("Q3", "XNN", "LHW", 100.0, 1500),
        ]
        single_results = [svc.search_single(seg, q, use_cache=False) for q in queries]
        batch_results = svc.search_batch(seg, queries, use_cache=False)
        for s_res, b_res in zip(single_results, batch_results):
            self.assertEqual(len(s_res.ranked_cars), len(b_res.ranked_cars))
            for sc, bc in zip(s_res.ranked_cars, b_res.ranked_cars):
                self.assertEqual(sc.car_key, bc.car_key)
                self.assertLess(abs(sc.raw_logit - bc.raw_logit), 1e-9)
                self.assertLess(abs(sc.probability - bc.probability), 1e-9)

    def test_config_hash_change_invalidates_query_cache(self) -> None:
        """Changing segment config_hash automatically evicts stale cached search entries."""
        svc = ParcelRouteSearchService(policy=self._policy())
        q = ParcelSearchQuery("Q1", "SHH", "BJP", 500.0, 1500)
        seg1 = self._segment(config_hash="hash-gen-1", gen_tag="g1")
        r1 = svc.search_single(seg1, q, use_cache=True)
        r1_hit = svc.search_single(seg1, q, use_cache=True)
        self.assertFalse(r1.cache_hit)
        self.assertTrue(r1_hit.cache_hit)

        seg2 = self._segment(config_hash="hash-gen-2", gen_tag="g2")
        r2 = svc.search_single(seg2, q, use_cache=True)
        self.assertFalse(r2.cache_hit)
        self.assertEqual(r2.config_hash, "hash-gen-2")
        self.assertEqual(svc.cache_size(), 1)

    def test_evaluate_batch_with_mixed_hits_and_empty(self) -> None:
        svc = ParcelRouteSearchService(policy=self._policy())
        seg = self._segment()
        queries = [
            ParcelSearchQuery("Q1", "SHH", "BJP", 500.0, 1500, relevant_cars=("G12#C04",)),
            ParcelSearchQuery("Q-NONE", "XNN", "LHW", 100.0, 1500, relevant_cars=()),
        ]
        res = svc.search_batch(seg, queries)
        metrics = svc.evaluate_batch(res, queries, k=3)
        self.assertEqual(metrics.status_code, "OK_WITH_EMPTY_SUBSET")
        self.assertEqual(metrics.empty_query_count, 1)
        self.assertEqual(metrics.evaluated_count, 1)
        self.assertGreater(metrics.ndcg_at_k, 0.5)

    def test_ranking_prefers_higher_spare_and_faster_transit(self) -> None:
        svc = ParcelRouteSearchService(policy=self._policy())
        seg = self._segment()
        q = ParcelSearchQuery("Q1", "SHH", "BJP", 500.0, 1500, require_temp_control=True)
        res = svc.search_single(seg, q)
        self.assertEqual(res.ranked_cars[0].car_key, "G12#C04")


if __name__ == "__main__":
    unittest.main()
