"""Command-line interface for rail_parcel_index."""

from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path
from typing import Any

from rail_parcel_index import RailParcelIndexEngine
from rail_parcel_index.core import RailIndexError
from rail_parcel_index.parcel_route_search import ParcelSearchQuery


def _build_engine(db_path: str | None, snapshot_dir: str | None) -> tuple[RailParcelIndexEngine, tempfile.TemporaryDirectory[str] | None]:
    if db_path is not None:
        return RailParcelIndexEngine(db_path=db_path, snapshot_dir=snapshot_dir), None
    tmp_dir = tempfile.TemporaryDirectory(prefix="rail_parcel_cli_")
    tmp_root = Path(tmp_dir.name)
    engine = RailParcelIndexEngine(db_path=tmp_root / "rail.db", snapshot_dir=tmp_root / "snapshots")
    return engine, tmp_dir


def run_demo(db_path: str | None = None, snapshot_dir: str | None = None) -> dict[str, Any]:
    engine, tmp_dir = _build_engine(db_path, snapshot_dir)
    try:
        deltas_doc = engine.load_sample_json("train_capacity_deltas.json")
        queries_doc = engine.load_sample_json("corridor_queries.json")
        scenarios_doc = engine.load_sample_json("delay_abort_scenarios.json")

        obs_ts = int(deltas_doc["observation_ts"])
        batch, gen1, compact_r = engine.ingest_and_publish(
            raw_deltas=deltas_doc["deltas"],
            observation_ts=obs_ts,
            version_tag="gen-2026q4-v1",
            effective_start=obs_ts,
            effective_end=obs_ts + 7200,
        )
        res_v1 = engine.search_queries(queries_doc["queries"], use_cache=True)
        res_v1_cached = engine.search_queries(queries_doc["queries"], use_cache=True)

        parsed_queries = [
            ParcelSearchQuery(
                query_id=q["query_id"],
                origin_station=q["origin_station"],
                dest_station=q["dest_station"],
                min_kg=float(q["min_kg"]),
                request_ts=int(q["request_ts"]),
                require_temp_control=bool(q.get("require_temp_control", False)),
                required_tags=tuple(q.get("required_tags", ())),
                relevant_cars=tuple(q.get("relevant_cars", ())),
            )
            for q in queries_doc["queries"]
        ]
        metrics_v1 = engine.route_search.evaluate_batch(res_v1, parsed_queries, k=5)

        scen = scenarios_doc["scenarios"][0]
        voucher = engine.rollback_delay(
            scenario_id=scen["scenario_id"],
            reason_code=scen["reason_code"],
            affected_trains=scen["affected_trains"],
            triggered_ts=int(scen["triggered_ts"]),
            expected_cas_version=gen1.cas_version,
            effective_start=int(scen["triggered_ts"]),
            effective_end=obs_ts + 7200,
        )
        res_v2 = engine.search_queries(queries_doc["queries"], use_cache=True)
        audit_report = engine.audit_current_state(res_v2, recorded_ts=int(scen["triggered_ts"]) + 10)

        restore_voucher, restore_audit = engine.restore_mistaken_rollback(
            scenario_id=f"{scen['scenario_id']}-RESTORE",
            mistaken_scenario_id=scen["scenario_id"],
            reason_code="MISTAKEN_SLEET_ABORT_RESTORE",
            triggered_ts=int(scen["triggered_ts"]) + 20,
            expected_cas_version=voucher.cas_version,
        )
        res_v3 = engine.search_queries(queries_doc["queries"], use_cache=True)
        replay_voucher, _ = engine.restore_mistaken_rollback(
            scenario_id=f"{scen['scenario_id']}-RESTORE",
            mistaken_scenario_id=scen["scenario_id"],
            reason_code="MISTAKEN_SLEET_ABORT_RESTORE",
            triggered_ts=int(scen["triggered_ts"]) + 20,
            expected_cas_version=voucher.cas_version,
        )

        return {
            "mode": "demo",
            "accepted_delta_count": len(batch.accepted_events),
            "compaction_purged": list(compact_r.purged_keys),
            "initial_generation": gen1.active_generation.to_dict(),
            "v1_cache_hit_on_second_pass": all(r.cache_hit for r in res_v1_cached),
            "v1_metrics": {
                "ndcg_at_k": metrics_v1.ndcg_at_k,
                "mrr": metrics_v1.mrr,
                "status_code": metrics_v1.status_code,
                "empty_query_count": metrics_v1.empty_query_count,
            },
            "rollback_voucher": voucher.to_dict(),
            "v2_cache_invalidated": all(not r.cache_hit for r in res_v2),
            "v2_shh_bjp_cars": [c.car_key for c in res_v2[0].ranked_cars],
            "audit": audit_report.to_dict(),
            "restore_voucher": restore_voucher.to_dict(),
            "restore_audit": restore_audit.to_dict(),
            "restore_retry_same_voucher": replay_voucher.voucher_id == restore_voucher.voucher_id,
            "v3_cache_invalidated": all(not r.cache_hit for r in res_v3),
            "v3_shh_bjp_cars": [c.car_key for c in res_v3[0].ranked_cars],
        }
    finally:
        if tmp_dir is not None:
            tmp_dir.cleanup()


def run_degraded(db_path: str | None = None, snapshot_dir: str | None = None) -> dict[str, Any]:
    engine, tmp_dir = _build_engine(db_path, snapshot_dir)
    try:
        deltas_doc = engine.load_sample_json("train_capacity_deltas.json")
        scenarios_doc = engine.load_sample_json("delay_abort_scenarios.json")
        queries_doc = engine.load_sample_json("corridor_queries.json")

        obs_ts = int(deltas_doc["observation_ts"])
        leakage_probe = scenarios_doc["scenarios"][0]["future_leakage_probe"]
        dirty_deltas = list(deltas_doc["deltas"]) + [leakage_probe]

        batch, gen1, _ = engine.ingest_and_publish(
            raw_deltas=dirty_deltas,
            observation_ts=obs_ts,
            version_tag="gen-dirty-v1",
            effective_start=obs_ts,
            effective_end=obs_ts + 7200,
            strict_leakage=False,
        )

        stale_cas_rejected = False
        stale_cas_code = ""
        try:
            engine.rollback_delay(
                scenario_id="STALE-CAS-PROBE",
                reason_code="MANUAL_ABORT",
                affected_trains=["G102"],
                triggered_ts=obs_ts + 50,
                expected_cas_version=0,
                effective_start=obs_ts + 50,
                effective_end=obs_ts + 7200,
            )
        except RailIndexError as exc:
            stale_cas_rejected = True
            stale_cas_code = exc.code

        empty_query = [q for q in queries_doc["queries"] if q["query_id"] == "Q-EMPTY-04"]
        empty_res = engine.search_queries(empty_query, use_cache=False)
        empty_metrics = engine.route_search.evaluate_batch(
            empty_res,
            [
                ParcelSearchQuery(
                    query_id="Q-EMPTY-04",
                    origin_station="XNN",
                    dest_station="LHW",
                    min_kg=5000.0,
                    request_ts=obs_ts,
                    relevant_cars=(),
                )
            ],
        )

        return {
            "mode": "degraded",
            "rejected_deltas": [
                {"seq_id": r.seq_id, "car_key": r.car_key, "reason_code": r.reason_code}
                for r in batch.rejected_records
            ],
            "active_generation": gen1.active_generation.to_dict(),
            "stale_cas_rejected": stale_cas_rejected,
            "stale_cas_code": stale_cas_code,
            "empty_search_status": empty_res[0].status_code,
            "empty_metrics_status": empty_metrics.status_code,
        }
    finally:
        if tmp_dir is not None:
            tmp_dir.cleanup()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="rail-parcel-index", description="High-speed rail parcel index CLI")
    parser.add_argument("--db-path", default=None, help="Optional SQLite WAL database file")
    parser.add_argument("--snapshot-dir", default=None, help="Optional directory for atomic JSON snapshots")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run full incremental index, search, rollback, and audit demo")
    sub.add_parser("degraded", help="Run dirty-data future leakage, stale CAS, and empty-hit degradation checks")

    p_ingest = sub.add_parser("ingest-delta", help="Ingest a delta JSON file and publish generation")
    p_ingest.add_argument("--input", required=True, help="Path to delta batch JSON")
    p_ingest.add_argument("--version-tag", required=True, help="Generation version tag")

    p_search = sub.add_parser("search-routes", help="Search available rail cars along a station corridor")
    p_search.add_argument("--input", required=True, help="Path to delta batch JSON")
    p_search.add_argument("--origin", required=True)
    p_search.add_argument("--dest", required=True)
    p_search.add_argument("--min-kg", type=float, default=100.0)
    p_search.add_argument("--request-ts", type=int, default=1765008000)

    p_rb = sub.add_parser("rollback-delay", help="Rollback affected trains on an existing WAL database")
    p_rb.add_argument("--scenario-id", required=True)
    p_rb.add_argument("--reason-code", required=True)
    p_rb.add_argument("--trains", required=True, help="Comma-separated train numbers")
    p_rb.add_argument("--cas-version", type=int, required=True)
    p_rb.add_argument("--triggered-ts", type=int, required=True)

    p_rs = sub.add_parser("restore-rollback", help="Restore a mistakenly withdrawn generation on an existing WAL database")
    p_rs.add_argument("--scenario-id", required=True)
    p_rs.add_argument("--mistaken-scenario-id", required=True)
    p_rs.add_argument("--reason-code", default="MISTAKEN_ROLLBACK_RESTORE")
    p_rs.add_argument("--cas-version", type=int, required=True)
    p_rs.add_argument("--triggered-ts", type=int, required=True)

    args = parser.parse_args(argv)

    if args.command == "demo":
        payload = run_demo(args.db_path, args.snapshot_dir)
    elif args.command == "degraded":
        payload = run_degraded(args.db_path, args.snapshot_dir)
    elif args.command == "ingest-delta":
        engine, tmp_dir = _build_engine(args.db_path, args.snapshot_dir)
        try:
            doc = json.loads(Path(args.input).read_text(encoding="utf-8"))
            obs_ts = int(doc["observation_ts"])
            batch, gen, compact = engine.ingest_and_publish(
                raw_deltas=doc["deltas"],
                observation_ts=obs_ts,
                version_tag=args.version_tag,
                effective_start=obs_ts,
                effective_end=obs_ts + 7200,
            )
            payload = {
                "accepted": len(batch.accepted_events),
                "rejected": len(batch.rejected_records),
                "purged": list(compact.purged_keys),
                "generation": gen.active_generation.to_dict(),
                "cas_version": gen.cas_version,
            }
        finally:
            if tmp_dir is not None:
                tmp_dir.cleanup()
    elif args.command == "search-routes":
        engine, tmp_dir = _build_engine(args.db_path, args.snapshot_dir)
        try:
            doc = json.loads(Path(args.input).read_text(encoding="utf-8"))
            obs_ts = int(doc["observation_ts"])
            engine.ingest_and_publish(
                raw_deltas=doc["deltas"],
                observation_ts=obs_ts,
                version_tag="cli-search-gen",
                effective_start=obs_ts,
                effective_end=obs_ts + 7200,
            )
            results = engine.search_queries(
                [
                    {
                        "query_id": "CLI-Q1",
                        "origin_station": args.origin,
                        "dest_station": args.dest,
                        "min_kg": args.min_kg,
                        "request_ts": args.request_ts,
                    }
                ]
            )
            payload = results[0].to_dict()
        finally:
            if tmp_dir is not None:
                tmp_dir.cleanup()
    elif args.command == "rollback-delay":
        engine, tmp_dir = _build_engine(args.db_path, args.snapshot_dir)
        try:
            deltas_doc = engine.load_sample_json("train_capacity_deltas.json")
            obs_ts = int(deltas_doc["observation_ts"])
            if engine.gen_switcher.current_pointer() is None:
                engine.ingest_and_publish(
                    raw_deltas=deltas_doc["deltas"],
                    observation_ts=obs_ts,
                    version_tag="cli-init",
                    effective_start=obs_ts,
                    effective_end=obs_ts + 7200,
                )
            voucher = engine.rollback_delay(
                scenario_id=args.scenario_id,
                reason_code=args.reason_code,
                affected_trains=[t.strip() for t in args.trains.split(",") if t.strip()],
                triggered_ts=args.triggered_ts,
                expected_cas_version=args.cas_version,
                effective_start=args.triggered_ts,
                effective_end=obs_ts + 7200,
            )
            payload = voucher.to_dict()
        finally:
            if tmp_dir is not None:
                tmp_dir.cleanup()
    else:
        engine, tmp_dir = _build_engine(args.db_path, args.snapshot_dir)
        try:
            deltas_doc = engine.load_sample_json("train_capacity_deltas.json")
            obs_ts = int(deltas_doc["observation_ts"])
            if engine.gen_switcher.current_pointer() is None:
                engine.ingest_and_publish(
                    raw_deltas=deltas_doc["deltas"],
                    observation_ts=obs_ts,
                    version_tag="cli-init",
                    effective_start=obs_ts,
                    effective_end=obs_ts + 7200,
                )
            voucher, restore_audit = engine.restore_mistaken_rollback(
                scenario_id=args.scenario_id,
                mistaken_scenario_id=args.mistaken_scenario_id,
                reason_code=args.reason_code,
                triggered_ts=args.triggered_ts,
                expected_cas_version=args.cas_version,
            )
            payload = {"voucher": voucher.to_dict(), "restore_audit": restore_audit.to_dict()}
        finally:
            if tmp_dir is not None:
                tmp_dir.cleanup()

    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
