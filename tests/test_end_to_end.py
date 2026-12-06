"""End-to-end integration tests for rail_parcel_index pipeline, CLI, and HTTP server."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from rail_parcel_index import RailParcelIndexEngine
from rail_parcel_index.cli import run_degraded, run_demo
from rail_parcel_index.server import create_server


class TestRailParcelEndToEnd(unittest.TestCase):
    def test_full_pipeline_publish_search_rollback_and_cache_invalidation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            engine = RailParcelIndexEngine(
                db_path=Path(tmp) / "rail.db",
                snapshot_dir=Path(tmp) / "snaps",
            )
            deltas_doc = engine.load_sample_json("train_capacity_deltas.json")
            queries_doc = engine.load_sample_json("corridor_queries.json")
            obs_ts = int(deltas_doc["observation_ts"])

            batch, gen1, _ = engine.ingest_and_publish(
                raw_deltas=deltas_doc["deltas"],
                observation_ts=obs_ts,
                version_tag="e2e-v1",
                effective_start=obs_ts,
                effective_end=obs_ts + 7200,
            )
            self.assertIn("G108#C08", batch.deleted_cars)
            self.assertNotIn("G108#C08", engine.active_segment.postings)

            res1 = engine.search_queries(queries_doc["queries"], use_cache=True)
            res1_hit = engine.search_queries(queries_doc["queries"], use_cache=True)
            self.assertTrue(all(r.cache_hit for r in res1_hit))
            self.assertIn("G12#C04", [c.car_key for c in res1[0].ranked_cars])

            voucher = engine.rollback_delay(
                scenario_id="E2E-SLEET",
                reason_code="WEATHER_SLEET_ABORT",
                affected_trains=["G12"],
                triggered_ts=obs_ts + 100,
                expected_cas_version=gen1.cas_version,
                effective_start=obs_ts + 100,
                effective_end=obs_ts + 7200,
            )
            self.assertEqual(voucher.affected_cars, ("G12#C04",))

            res2 = engine.search_queries(queries_doc["queries"], use_cache=True)
            self.assertTrue(all(not r.cache_hit for r in res2))
            self.assertNotIn("G12#C04", [c.car_key for c in res2[0].ranked_cars])

            audit = engine.audit_current_state(res2, recorded_ts=obs_ts + 120)
            self.assertTrue(audit.passed)

    def test_mistaken_rollback_restore_end_to_end(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            engine = RailParcelIndexEngine(
                db_path=Path(tmp) / "rail.db",
                snapshot_dir=Path(tmp) / "snaps",
            )
            deltas_doc = engine.load_sample_json("train_capacity_deltas.json")
            queries_doc = engine.load_sample_json("corridor_queries.json")
            obs_ts = int(deltas_doc["observation_ts"])

            _, gen1, _ = engine.ingest_and_publish(
                raw_deltas=deltas_doc["deltas"],
                observation_ts=obs_ts,
                version_tag="e2e-restore-v1",
                effective_start=obs_ts,
                effective_end=obs_ts + 7200,
            )
            res1 = engine.search_queries(queries_doc["queries"], use_cache=True)
            self.assertIn("G12#C04", [c.car_key for c in res1[0].ranked_cars])

            voucher = engine.rollback_delay(
                scenario_id="E2E-MISTAKEN-SLEET",
                reason_code="WEATHER_SLEET_ABORT",
                affected_trains=["G12"],
                triggered_ts=obs_ts + 100,
                expected_cas_version=gen1.cas_version,
                effective_start=obs_ts + 100,
                effective_end=obs_ts + 7200,
            )
            res2 = engine.search_queries(queries_doc["queries"], use_cache=True)
            self.assertNotIn("G12#C04", [c.car_key for c in res2[0].ranked_cars])

            restore_voucher, restore_audit = engine.restore_mistaken_rollback(
                scenario_id="E2E-RESTORE-SLEET",
                mistaken_scenario_id="E2E-MISTAKEN-SLEET",
                reason_code="MISTAKEN_ROLLBACK_RESTORE",
                triggered_ts=obs_ts + 200,
                expected_cas_version=voucher.cas_version,
            )
            self.assertEqual(restore_voucher.voucher_kind, "RESTORE")
            self.assertTrue(restore_audit.passed)
            self.assertEqual(restore_audit.basis["scope_rule"], "PARENT_POOL_MINUS_PERIOD_SUSPENSIONS")
            self.assertEqual(restore_audit.basis["readmitted_cars"], ["G12#C04"])
            self.assertEqual(
                (restore_audit.basis["window_start"], restore_audit.basis["window_end"]),
                (obs_ts, obs_ts + 7200),
            )

            # Search results and generation pointer switched consistently in one shot
            ptr = engine.gen_switcher.current_pointer()
            self.assertEqual(ptr["config_hash"], engine.active_segment.config_hash)
            self.assertEqual(ptr["active_gen_id"], restore_voucher.to_gen_id)
            res3 = engine.search_queries(queries_doc["queries"], use_cache=True)
            self.assertTrue(all(not r.cache_hit for r in res3))
            self.assertTrue(all(r.config_hash == ptr["config_hash"] for r in res3))
            self.assertIn("G12#C04", [c.car_key for c in res3[0].ranked_cars])

            # Parity audit of the restored state stays green (ledger matches segment)
            parity = engine.audit_current_state(res3, recorded_ts=obs_ts + 220)
            self.assertTrue(parity.passed)

            # Idempotent retry: same scenario returns the first voucher, no second restore voucher
            replay_voucher, replay_audit = engine.restore_mistaken_rollback(
                scenario_id="E2E-RESTORE-SLEET",
                mistaken_scenario_id="E2E-MISTAKEN-SLEET",
                reason_code="MISTAKEN_ROLLBACK_RESTORE",
                triggered_ts=obs_ts + 200,
                expected_cas_version=voucher.cas_version,
            )
            self.assertEqual(replay_voucher.voucher_id, restore_voucher.voucher_id)
            restore_vouchers = [
                v for v in engine.rollback_ctrl.list_vouchers() if v["voucher_kind"] == "RESTORE"
            ]
            self.assertEqual(len(restore_vouchers), 1)
            self.assertEqual(engine.gen_switcher.current_pointer()["cas_version"], restore_voucher.cas_version)
            self.assertEqual(len(engine.auditor.list_restore_audits()), 1)
            self.assertEqual(replay_audit.audit_id, restore_audit.audit_id)

    def test_http_restore_endpoint_and_audit_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            server = create_server(
                host="127.0.0.1",
                port=0,
                db_path=Path(tmp) / "srv-restore.db",
                snapshot_dir=Path(tmp) / "snaps",
            )
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
                    data = json.dumps(body).encode("utf-8") if body is not None else None
                    headers = {"Content-Type": "application/json"} if body is not None else {}
                    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, headers=headers, method=method)
                    try:
                        with urllib.request.urlopen(req, timeout=3) as resp:
                            return resp.status, json.loads(resp.read().decode("utf-8"))
                    except urllib.error.HTTPError as err:
                        return err.code, json.loads(err.read().decode("utf-8"))

                deltas_doc = RailParcelIndexEngine.load_sample_json("train_capacity_deltas.json")
                obs_ts = int(deltas_doc["observation_ts"])
                st, pub = call(
                    "POST",
                    "/api/v1/index/publish",
                    {"deltas": deltas_doc["deltas"], "observation_ts": obs_ts, "version_tag": "http-rs-v1"},
                )
                self.assertEqual(st, 200)
                st, rb = call(
                    "POST",
                    "/api/v1/index/rollback",
                    {
                        "scenario_id": "HTTP-MISTAKEN",
                        "reason_code": "WEATHER_ABORT",
                        "affected_trains": ["G12"],
                        "triggered_ts": obs_ts + 100,
                        "expected_cas_version": pub["cas_version"],
                    },
                )
                self.assertEqual(st, 200)

                st, rs = call(
                    "POST",
                    "/api/v1/index/restore",
                    {
                        "scenario_id": "HTTP-RESTORE",
                        "mistaken_scenario_id": "HTTP-MISTAKEN",
                        "reason_code": "MISTAKEN_ROLLBACK_RESTORE",
                        "triggered_ts": obs_ts + 200,
                        "expected_cas_version": rb["voucher"]["cas_version"],
                    },
                )
                self.assertEqual(st, 200)
                self.assertEqual(rs["voucher"]["voucher_kind"], "RESTORE")
                self.assertTrue(rs["restore_audit"]["passed"])
                self.assertEqual(rs["restore_audit"]["basis"]["decided_by"], "SYSTEM_ADJUDICATED")

                # Retry over HTTP returns the first voucher without a duplicate
                st, rs2 = call(
                    "POST",
                    "/api/v1/index/restore",
                    {
                        "scenario_id": "HTTP-RESTORE",
                        "mistaken_scenario_id": "HTTP-MISTAKEN",
                        "reason_code": "MISTAKEN_ROLLBACK_RESTORE",
                        "triggered_ts": obs_ts + 200,
                        "expected_cas_version": rb["voucher"]["cas_version"],
                    },
                )
                self.assertEqual(st, 200)
                self.assertEqual(rs2["voucher"]["voucher_id"], rs["voucher"]["voucher_id"])

                st, aud = call("GET", "/api/v1/audit/snapshot")
                self.assertEqual(st, 200)
                self.assertEqual(len(aud["restore_audits"]), 1)
                self.assertEqual(
                    aud["restore_audits"][0]["basis"]["scope_rule"],
                    "PARENT_POOL_MINUS_PERIOD_SUSPENSIONS",
                )
                restored_gens = [g for g in aud["generations"] if g["status"] == "ACTIVE"]
                self.assertEqual(len(restored_gens), 1)
                self.assertEqual(restored_gens[0]["gen_id"], rs["voucher"]["to_gen_id"])
            finally:
                server.shutdown()
                server.server_close()

    def test_cli_demo_and_degraded_functions(self) -> None:
        demo_out = run_demo()
        self.assertTrue(demo_out["v1_cache_hit_on_second_pass"])
        self.assertTrue(demo_out["v2_cache_invalidated"])
        self.assertTrue(demo_out["audit"]["passed"])

        deg_out = run_degraded()
        self.assertTrue(deg_out["stale_cas_rejected"])
        self.assertEqual(deg_out["empty_search_status"], "EMPTY_HITS")
        self.assertEqual(deg_out["rejected_deltas"][0]["reason_code"], "FUTURE_DELTA_LEAKAGE")

    def test_cli_subprocess_demo_and_degraded(self) -> None:
        proj_root = Path(__file__).resolve().parents[1]
        for cmd in ("demo", "degraded"):
            proc = subprocess.run(
                [sys.executable, "-m", "rail_parcel_index.cli", cmd],
                cwd=str(proj_root),
                env={"PYTHONPATH": str(proj_root / "src")},
                capture_output=True,
                text=True,
                check=True,
            )
            parsed = json.loads(proc.stdout)
            self.assertEqual(parsed["mode"], cmd)

    def test_live_http_server_endpoints(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            server = create_server(
                host="127.0.0.1",
                port=0,
                db_path=Path(tmp) / "srv.db",
                snapshot_dir=Path(tmp) / "snaps",
            )
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
                    data = json.dumps(body).encode("utf-8") if body is not None else None
                    headers = {"Content-Type": "application/json"} if body is not None else {}
                    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, headers=headers, method=method)
                    try:
                        with urllib.request.urlopen(req, timeout=3) as resp:
                            return resp.status, json.loads(resp.read().decode("utf-8"))
                    except urllib.error.HTTPError as err:
                        return err.code, json.loads(err.read().decode("utf-8"))

                st, health = call("GET", "/healthz")
                self.assertEqual(st, 200)
                self.assertEqual(health["status"], "ok")

                st, routes = call("GET", "/routes")
                self.assertEqual(st, 200)
                self.assertGreaterEqual(len(routes["routes"]), 8)

                deltas_doc = RailParcelIndexEngine.load_sample_json("train_capacity_deltas.json")
                queries_doc = RailParcelIndexEngine.load_sample_json("corridor_queries.json")

                st, pub = call(
                    "POST",
                    "/api/v1/index/publish",
                    {"deltas": deltas_doc["deltas"], "observation_ts": deltas_doc["observation_ts"], "version_tag": "http-v1"},
                )
                self.assertEqual(st, 200)
                self.assertEqual(pub["cas_version"], 1)

                st, sr = call("POST", "/api/v1/routes/search", {"queries": queries_doc["queries"]})
                self.assertEqual(st, 200)
                self.assertEqual(len(sr["results"]), 4)

                st, rb = call(
                    "POST",
                    "/api/v1/index/rollback",
                    {
                        "scenario_id": "HTTP-RB",
                        "reason_code": "WEATHER_ABORT",
                        "affected_trains": ["G12"],
                        "triggered_ts": int(deltas_doc["observation_ts"]) + 100,
                        "expected_cas_version": 1,
                    },
                )
                self.assertEqual(st, 200)
                self.assertEqual(rb["voucher"]["cas_version"], 2)

                st, stale_rb = call(
                    "POST",
                    "/api/v1/index/rollback",
                    {
                        "scenario_id": "HTTP-STALE",
                        "reason_code": "WEATHER_ABORT",
                        "affected_trains": ["G102"],
                        "triggered_ts": int(deltas_doc["observation_ts"]) + 200,
                        "expected_cas_version": 1,
                    },
                )
                self.assertEqual(st, 409)
                self.assertEqual(stale_rb["error"], "STALE_CAS_GENERATION")

                st, aud = call("GET", "/api/v1/audit/snapshot")
                self.assertEqual(st, 200)
                self.assertEqual(len(aud["generations"]), 2)
            finally:
                server.shutdown()
                server.server_close()

    def test_wal_state_persists_across_engine_restarts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "persist.db"
            eng1 = RailParcelIndexEngine(db_path=db, snapshot_dir=Path(tmp) / "snaps")
            deltas_doc = eng1.load_sample_json("train_capacity_deltas.json")
            obs_ts = int(deltas_doc["observation_ts"])
            _, gen1, _ = eng1.ingest_and_publish(deltas_doc["deltas"], obs_ts, "persist-v1", obs_ts, obs_ts + 7200)

            eng2 = RailParcelIndexEngine(db_path=db, snapshot_dir=Path(tmp) / "snaps")
            ptr = eng2.gen_switcher.current_pointer()
            self.assertEqual(ptr["config_hash"], gen1.active_generation.config_hash)
            replayed = eng2.delta_stream.replay_from_ledger(obs_ts)
            self.assertIn("G102#C08", replayed.latest_by_car)

    def test_compaction_and_deltas_apply_http_routes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            server = create_server(host="127.0.0.1", port=0, db_path=Path(tmp) / "srv2.db")
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                deltas_doc = RailParcelIndexEngine.load_sample_json("train_capacity_deltas.json")
                req1 = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/v1/deltas/apply",
                    data=json.dumps({"deltas": deltas_doc["deltas"], "observation_ts": deltas_doc["observation_ts"]}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req1, timeout=3) as resp1:
                    body1 = json.loads(resp1.read().decode("utf-8"))
                self.assertEqual(body1["accepted_count"], 6)
            finally:
                server.shutdown()
                server.server_close()


if __name__ == "__main__":
    unittest.main()
