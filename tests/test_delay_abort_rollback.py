"""Unit tests for M6 delay_abort_rollback."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from rail_parcel_index.cargo_delete_compactor import CargoDeleteCompactorService
from rail_parcel_index.core import (
    RailIndexError,
    RailPolicyConfig,
    RailWalLedger,
    StaleGenerationConflict,
    WindowOverlapViolation,
)
from rail_parcel_index.delay_abort_rollback import (
    DelayAbortRollbackService,
    RestoreRequest,
    RollbackRequest,
)
from rail_parcel_index.rail_gen_switcher import RailGenSwitcherService
from rail_parcel_index.station_dual_index.contracts import CarPosting, DualIndexSegment


class TestDelayAbortRollback(unittest.TestCase):
    def _policy(self) -> RailPolicyConfig:
        return RailPolicyConfig(
            policy_id="rb-test",
            capacity_buckets_kg=(0, 500, 1500),
            tombstone_compaction_threshold=0.2,
            softmax_temperature=1.0,
            scoring_weights={"spare_weight_ratio": 0.4, "transit_speed_score": 0.3, "cutoff_margin_score": 0.3},
            default_horizon_lead_sec=900,
            rollback_grace_window_sec=1800,
        )

    def _segment(self) -> DualIndexSegment:
        p1 = CarPosting("G12#C04", "G12", "SHH", "BJP", ("SHH", "BJP"), 1000, 2000, 2100, 3000, 1200.0, 2000.0, True, ("pharma",), 1, 1)
        p2 = CarPosting("G102#C08", "G102", "SHH", "BJP", ("SHH", "BJP"), 1000, 2000, 2100, 3200, 900.0, 2000.0, True, ("pharma",), 2, 1)
        return DualIndexSegment(
            segment_id="seg-rb",
            generation_tag="gen-1",
            config_hash="h1",
            postings={"G12#C04": p1, "G102#C08": p2},
            corridor_inverted={"SHH->BJP": ("G102#C08", "G12#C04")},
            tag_inverted={"pharma": ("G102#C08", "G12#C04")},
            capacity_buckets={1: ("G102#C08", "G12#C04")},
            tombstones=frozenset(),
            total_spare_kg=2100.0,
            segment_digest="d-init",
        )

    def _build_services(self, tmp: str) -> tuple[RailWalLedger, RailGenSwitcherService, DelayAbortRollbackService]:
        ledger = RailWalLedger(Path(tmp) / "rb.db")
        policy = self._policy()
        switcher = RailGenSwitcherService(ledger=ledger, policy=policy, snapshot_dir=Path(tmp) / "snaps")
        compactor = CargoDeleteCompactorService(ledger=ledger, policy=policy)
        rb = DelayAbortRollbackService(ledger=ledger, gen_switcher=switcher, compactor=compactor)
        return ledger, switcher, rb

    def test_revoke_suspended_train_and_republish_generation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, switcher, rb = self._build_services(tmp)
            seg = self._segment()
            g1 = switcher.publish_generation("gen-1", seg, [], 1000, 5000, 1000)
            new_seg, voucher = rb.execute_suspension_rollback(
                active_segment=seg,
                request=RollbackRequest("SC-1", "WEATHER_SLEET", ("G12",), 1500, g1.cas_version),
                effective_start=1500,
                effective_end=5000,
            )
            self.assertEqual(voucher.affected_cars, ("G12#C04",))
            self.assertNotIn("G12#C04", new_seg.postings)
            self.assertIn("G102#C08", new_seg.postings)
            self.assertEqual(voucher.cas_version, 2)

    def test_rollback_stale_cas_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, switcher, rb = self._build_services(tmp)
            seg = self._segment()
            switcher.publish_generation("gen-1", seg, [], 1000, 5000, 1000)
            with self.assertRaises(StaleGenerationConflict):
                rb.execute_suspension_rollback(
                    active_segment=seg,
                    request=RollbackRequest("SC-2", "DELAY", ("G12",), 1500, expected_cas_version=99),
                    effective_start=1500,
                    effective_end=5000,
                )

    def test_revert_to_parent_generation_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, switcher, rb = self._build_services(tmp)
            seg = self._segment()
            g1 = switcher.publish_generation("gen-1", seg, [], 1000, 5000, 1000)
            g2 = switcher.publish_generation("gen-2", seg, [], 1200, 5000, 1200, expected_cas_version=g1.cas_version)
            _, voucher = rb.execute_suspension_rollback(
                active_segment=seg,
                request=RollbackRequest("SC-3", "REVERT_BAD_GEN", ("G12",), 1600, g2.cas_version, rollback_mode="REVERT_TO_PARENT"),
                effective_start=1600,
                effective_end=5000,
            )
            self.assertEqual(voucher.to_gen_id, g1.active_generation.gen_id)
            self.assertEqual(voucher.from_gen_id, g2.active_generation.gen_id)

    def test_rollback_voucher_persisted_in_wal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, switcher, rb = self._build_services(tmp)
            seg = self._segment()
            g1 = switcher.publish_generation("gen-1", seg, [], 1000, 5000, 1000)
            _, voucher = rb.execute_suspension_rollback(
                active_segment=seg,
                request=RollbackRequest("SC-4", "POWER_FAULT", ("G102",), 1500, g1.cas_version),
                effective_start=1500,
                effective_end=5000,
            )
            vouchers = rb.list_vouchers()
            self.assertEqual(len(vouchers), 1)
            self.assertEqual(vouchers[0]["voucher_id"], voucher.voucher_id)

    def test_uninitialized_pointer_raises_conflict(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, _, rb = self._build_services(tmp)
            with self.assertRaises(StaleGenerationConflict):
                rb.execute_suspension_rollback(
                    active_segment=self._segment(),
                    request=RollbackRequest("SC-5", "NO_PTR", ("G12",), 1500, 0),
                    effective_start=1500,
                    effective_end=5000,
                )

    def test_rollback_produces_distinct_config_hash(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, switcher, rb = self._build_services(tmp)
            seg = self._segment()
            g1 = switcher.publish_generation("gen-1", seg, [], 1000, 5000, 1000)
            new_seg, voucher = rb.execute_suspension_rollback(
                active_segment=seg,
                request=RollbackRequest("SC-6", "SIGNAL_DELAY", ("G12",), 1500, g1.cas_version),
                effective_start=1500,
                effective_end=5000,
            )
            self.assertNotEqual(voucher.new_config_hash, g1.active_generation.config_hash)
            self.assertEqual(new_seg.config_hash, voucher.new_config_hash)

    def test_restore_mistaken_rollback_readmits_cars_and_rejoins_window(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, switcher, rb = self._build_services(tmp)
            seg = self._segment()
            g1 = switcher.publish_generation("gen-1", seg, [], 1000, 5000, 1000)
            rb_seg, voucher = rb.execute_suspension_rollback(
                active_segment=seg,
                request=RollbackRequest("SC-10", "WEATHER_SLEET", ("G12",), 1500, g1.cas_version),
                effective_start=1500,
                effective_end=5000,
            )
            self.assertNotIn("G12#C04", rb_seg.postings)

            execution = rb.restore_mistaken_rollback(
                active_segment=rb_seg,
                request=RestoreRequest("RS-10", "SC-10", "MISTAKEN_ROLLBACK_RESTORE", 1600, voucher.cas_version),
                parent_postings=dict(seg.postings),
            )
            self.assertFalse(execution.replayed)
            self.assertIsNotNone(execution.segment)
            restored = execution.segment
            assert restored is not None
            self.assertIn("G12#C04", restored.postings)
            self.assertIn("G102#C08", restored.postings)
            self.assertEqual(execution.voucher.voucher_kind, "RESTORE")
            self.assertEqual(execution.voucher.affected_cars, ("G12#C04",))

            ptr = switcher.current_pointer()
            self.assertEqual(ptr["config_hash"], restored.config_hash)
            self.assertEqual(ptr["active_gen_id"], execution.decision.restored_gen_id)
            restored_gen = switcher.list_generations()[-1]
            self.assertEqual((restored_gen.effective_start, restored_gen.effective_end), (1000, 5000))
            self.assertTrue(execution.decision.window_rejoined)
            self.assertEqual(execution.decision.readmitted_cars, ("G12#C04",))
            self.assertEqual(execution.decision.kept_suspended_cars, ())
            # Mistaken rollback tombstone is lifted so dispatch can resume immediately
            tomb_keys = {t.car_key for t in rb._compactor.list_registered_tombstones()}
            self.assertNotIn("G12#C04", tomb_keys)

    def test_restore_keeps_period_suspensions_excluded(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, switcher, rb = self._build_services(tmp)
            seg = self._segment()
            g1 = switcher.publish_generation("gen-1", seg, [], 1000, 5000, 1000)
            rb_seg1, v1 = rb.execute_suspension_rollback(
                active_segment=seg,
                request=RollbackRequest("SC-A", "WEATHER_SLEET", ("G12",), 1500, g1.cas_version),
                effective_start=1500,
                effective_end=5000,
            )
            rb_seg2, v2 = rb.execute_suspension_rollback(
                active_segment=rb_seg1,
                request=RollbackRequest("SC-B", "STORM", ("G102",), 1550, v1.cas_version),
                effective_start=1550,
                effective_end=5000,
            )
            execution = rb.restore_mistaken_rollback(
                active_segment=rb_seg2,
                request=RestoreRequest("RS-A", "SC-A", "MISTAKEN_ROLLBACK_RESTORE", 1600, v2.cas_version),
                parent_postings=dict(seg.postings),
            )
            restored = execution.segment
            assert restored is not None
            # G12 readmitted (mistaken), G102 stays suspended (legit period suspension)
            self.assertIn("G12#C04", restored.postings)
            self.assertNotIn("G102#C08", restored.postings)
            self.assertEqual(execution.decision.readmitted_cars, ("G12#C04",))
            self.assertEqual(execution.decision.kept_suspended_cars, ("G102#C08",))
            self.assertEqual(execution.decision.scope_rule, "PARENT_POOL_MINUS_PERIOD_SUSPENSIONS")
            self.assertEqual(execution.decision.decided_by, "SYSTEM_ADJUDICATED")
            self.assertEqual(execution.decision.displaced_gen_ids, (v1.to_gen_id, v2.to_gen_id))
            tomb_keys = {t.car_key for t in rb._compactor.list_registered_tombstones()}
            self.assertIn("G102#C08", tomb_keys)
            self.assertNotIn("G12#C04", tomb_keys)
            restored_gen = switcher.list_generations()[-1]
            self.assertEqual((restored_gen.effective_start, restored_gen.effective_end), (1000, 5000))

    def test_restore_unjoinable_window_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, switcher, rb = self._build_services(tmp)
            seg = self._segment()
            g1 = switcher.publish_generation("gen-1", seg, [], 1000, 5000, 1000)
            rb_seg, voucher = rb.execute_suspension_rollback(
                active_segment=seg,
                request=RollbackRequest("SC-11", "WEATHER_SLEET", ("G12",), 1500, g1.cas_version),
                effective_start=1500,
                effective_end=5000,
            )
            # Disjoint later publish leaves a [5000, 6000) gap in the displaced chain
            g3 = switcher.publish_generation(
                "gen-3", seg, [], 6000, 9000, 1600, expected_cas_version=voucher.cas_version
            )
            with self.assertRaises(WindowOverlapViolation) as ctx:
                rb.restore_mistaken_rollback(
                    active_segment=rb_seg,
                    request=RestoreRequest("RS-11", "SC-11", "MISTAKEN_ROLLBACK_RESTORE", 1700, g3.cas_version),
                    parent_postings=dict(seg.postings),
                )
            self.assertEqual(ctx.exception.code, "RESTORE_WINDOW_UNJOINABLE")
            # Fail-closed: pointer untouched, no restore voucher persisted
            ptr = switcher.current_pointer()
            self.assertEqual(ptr["active_gen_id"], g3.active_generation.gen_id)
            self.assertEqual(ptr["cas_version"], g3.cas_version)
            kinds = [v["voucher_kind"] for v in rb.list_vouchers()]
            self.assertNotIn("RESTORE", kinds)

    def test_restore_retry_returns_first_voucher_without_duplicate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, switcher, rb = self._build_services(tmp)
            seg = self._segment()
            g1 = switcher.publish_generation("gen-1", seg, [], 1000, 5000, 1000)
            rb_seg, voucher = rb.execute_suspension_rollback(
                active_segment=seg,
                request=RollbackRequest("SC-12", "WEATHER_SLEET", ("G12",), 1500, g1.cas_version),
                effective_start=1500,
                effective_end=5000,
            )
            req = RestoreRequest("RS-12", "SC-12", "MISTAKEN_ROLLBACK_RESTORE", 1600, voucher.cas_version)
            first = rb.restore_mistaken_rollback(rb_seg, req, parent_postings=dict(seg.postings))
            cas_after_first = switcher.current_pointer()["cas_version"]

            retry = rb.restore_mistaken_rollback(rb_seg, req, parent_postings=None)
            self.assertTrue(retry.replayed)
            self.assertIsNone(retry.segment)
            self.assertEqual(retry.voucher.voucher_id, first.voucher.voucher_id)
            self.assertEqual(retry.voucher.cas_version, first.voucher.cas_version)
            self.assertEqual(retry.decision, first.decision)
            restore_vouchers = [v for v in rb.list_vouchers() if v["voucher_kind"] == "RESTORE"]
            self.assertEqual(len(restore_vouchers), 1)
            self.assertEqual(switcher.current_pointer()["cas_version"], cas_after_first)

    def test_restore_unknown_mistaken_scenario_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, switcher, rb = self._build_services(tmp)
            seg = self._segment()
            switcher.publish_generation("gen-1", seg, [], 1000, 5000, 1000)
            with self.assertRaises(RailIndexError) as ctx:
                rb.restore_mistaken_rollback(
                    active_segment=seg,
                    request=RestoreRequest("RS-X", "SC-MISSING", "MISTAKEN_ROLLBACK_RESTORE", 1600, 1),
                    parent_postings=dict(seg.postings),
                )
            self.assertEqual(ctx.exception.code, "MISTAKEN_ROLLBACK_NOT_FOUND")

    def test_restore_without_parent_pool_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, switcher, rb = self._build_services(tmp)
            seg = self._segment()
            g1 = switcher.publish_generation("gen-1", seg, [], 1000, 5000, 1000)
            rb_seg, voucher = rb.execute_suspension_rollback(
                active_segment=seg,
                request=RollbackRequest("SC-13", "WEATHER_SLEET", ("G12",), 1500, g1.cas_version),
                effective_start=1500,
                effective_end=5000,
            )
            with self.assertRaises(RailIndexError) as ctx:
                rb.restore_mistaken_rollback(
                    active_segment=rb_seg,
                    request=RestoreRequest("RS-13", "SC-13", "MISTAKEN_ROLLBACK_RESTORE", 1600, voucher.cas_version),
                    parent_postings=None,
                )
            self.assertEqual(ctx.exception.code, "RESTORE_PARENT_POOL_MISSING")


if __name__ == "__main__":
    unittest.main()
