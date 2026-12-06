"""Standard-library HTTP JSON API server for rail_parcel_index."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable

from rail_parcel_index import RailParcelIndexEngine
from rail_parcel_index.core import RailIndexError


class RailApiContext:
    """Thread-safe container holding the shared index engine and route registry."""

    def __init__(self, engine: RailParcelIndexEngine) -> None:
        self.engine = engine
        self.last_search_results = []
        self.routes_catalog: list[dict[str, str]] = [
            {"method": "GET", "path": "/healthz", "summary": "Service liveness probe"},
            {"method": "GET", "path": "/routes", "summary": "Registered HTTP API routes"},
            {"method": "POST", "path": "/api/v1/deltas/apply", "summary": "Validate and ingest capacity deltas"},
            {"method": "POST", "path": "/api/v1/index/publish", "summary": "Ingest deltas and atomically publish generation"},
            {"method": "POST", "path": "/api/v1/index/rollback", "summary": "Withdraw suspended trains and publish rollback generation"},
            {"method": "POST", "path": "/api/v1/index/restore", "summary": "Restore the pre-withdrawal generation of a mistaken rollback"},
            {"method": "POST", "path": "/api/v1/routes/search", "summary": "Query active dual-mode corridor index"},
            {"method": "POST", "path": "/api/v1/compaction/sweep", "summary": "Purge deleted train-car tombstones"},
            {"method": "GET", "path": "/api/v1/audit/snapshot", "summary": "Run cross-module parity audit"},
        ]


def make_handler_class(ctx: RailApiContext) -> type[BaseHTTPRequestHandler]:
    class RailParcelHttpHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body, ensure_ascii=False, indent=2).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            return json.loads(raw.decode("utf-8")) if raw else {}

        def _dispatch(self, method: str) -> None:
            path = self.path.split("?", 1)[0]
            dispatch_table: dict[tuple[str, str], Callable[[], tuple[int, dict[str, Any]]]] = {
                ("GET", "/healthz"): self._get_healthz,
                ("GET", "/routes"): self._get_routes,
                ("POST", "/api/v1/deltas/apply"): self._post_deltas_apply,
                ("POST", "/api/v1/index/publish"): self._post_index_publish,
                ("POST", "/api/v1/index/rollback"): self._post_index_rollback,
                ("POST", "/api/v1/index/restore"): self._post_index_restore,
                ("POST", "/api/v1/routes/search"): self._post_routes_search,
                ("POST", "/api/v1/compaction/sweep"): self._post_compaction_sweep,
                ("GET", "/api/v1/audit/snapshot"): self._get_audit_snapshot,
            }
            handler = dispatch_table.get((method, path))
            if handler is None:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})
                return
            try:
                status, payload = handler()
                self._send_json(status, payload)
            except RailIndexError as exc:
                status = HTTPStatus.CONFLICT if "CAS" in exc.code or "OVERLAP" in exc.code else HTTPStatus.BAD_REQUEST
                self._send_json(status, {"error": exc.code, "message": exc.message})
            except (KeyError, ValueError, json.JSONDecodeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "BAD_REQUEST", "message": str(exc)})

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._dispatch("POST")

        def _get_healthz(self) -> tuple[int, dict[str, Any]]:
            ptr = ctx.engine.gen_switcher.current_pointer()
            return HTTPStatus.OK, {"status": "ok", "service": "rail_parcel_index", "pointer": ptr}

        def _get_routes(self) -> tuple[int, dict[str, Any]]:
            return HTTPStatus.OK, {"routes": ctx.routes_catalog}

        def _post_deltas_apply(self) -> tuple[int, dict[str, Any]]:
            body = self._read_json_body()
            obs_ts = int(body["observation_ts"])
            summary = ctx.engine.delta_stream.ingest_raw_batch(
                raw_deltas=body["deltas"],
                observation_ts=obs_ts,
                strict_leakage=bool(body.get("strict_leakage", False)),
                persist=True,
            )
            return HTTPStatus.OK, {
                "accepted_count": len(summary.accepted_events),
                "rejected": [
                    {"seq_id": r.seq_id, "car_key": r.car_key, "reason_code": r.reason_code}
                    for r in summary.rejected_records
                ],
                "deleted_cars": list(summary.deleted_cars),
                "stream_digest": summary.stream_digest,
            }

        def _post_index_publish(self) -> tuple[int, dict[str, Any]]:
            body = self._read_json_body()
            obs_ts = int(body["observation_ts"])
            batch, switch_res, compact_res = ctx.engine.ingest_and_publish(
                raw_deltas=body["deltas"],
                observation_ts=obs_ts,
                version_tag=str(body["version_tag"]),
                effective_start=int(body.get("effective_start", obs_ts)),
                effective_end=int(body.get("effective_end", obs_ts + 7200)),
                expected_cas_version=body.get("expected_cas_version"),
                strict_leakage=bool(body.get("strict_leakage", False)),
            )
            return HTTPStatus.OK, {
                "accepted_count": len(batch.accepted_events),
                "generation": switch_res.active_generation.to_dict(),
                "cas_version": switch_res.cas_version,
                "compacted_purged": list(compact_res.purged_keys),
            }

        def _post_index_rollback(self) -> tuple[int, dict[str, Any]]:
            body = self._read_json_body()
            triggered_ts = int(body["triggered_ts"])
            voucher = ctx.engine.rollback_delay(
                scenario_id=str(body["scenario_id"]),
                reason_code=str(body["reason_code"]),
                affected_trains=list(body["affected_trains"]),
                triggered_ts=triggered_ts,
                expected_cas_version=int(body["expected_cas_version"]),
                effective_start=int(body.get("effective_start", triggered_ts)),
                effective_end=int(body.get("effective_end", triggered_ts + 7200)),
                rollback_mode=str(body.get("rollback_mode", "REVOKE_CARS_AND_REPUBLISH")),
            )
            return HTTPStatus.OK, {"voucher": voucher.to_dict()}

        def _post_index_restore(self) -> tuple[int, dict[str, Any]]:
            body = self._read_json_body()
            voucher, restore_audit = ctx.engine.restore_mistaken_rollback(
                scenario_id=str(body["scenario_id"]),
                mistaken_scenario_id=str(body["mistaken_scenario_id"]),
                reason_code=str(body.get("reason_code", "MISTAKEN_ROLLBACK_RESTORE")),
                triggered_ts=int(body["triggered_ts"]),
                expected_cas_version=int(body["expected_cas_version"]),
            )
            return HTTPStatus.OK, {
                "voucher": voucher.to_dict(),
                "restore_audit": restore_audit.to_dict(),
            }

        def _post_routes_search(self) -> tuple[int, dict[str, Any]]:
            body = self._read_json_body()
            queries = body.get("queries") or [body]
            results = ctx.engine.search_queries(queries, use_cache=bool(body.get("use_cache", True)))
            ctx.last_search_results = results
            return HTTPStatus.OK, {"results": [r.to_dict() for r in results]}

        def _post_compaction_sweep(self) -> tuple[int, dict[str, Any]]:
            if ctx.engine.active_segment is None:
                raise RailIndexError("INDEX_NOT_PUBLISHED", "no active segment to compact")
            compacted, report = ctx.engine.compactor.compact_segment(ctx.engine.active_segment, force=True)
            return HTTPStatus.OK, {
                "before_postings": report.before_postings,
                "after_postings": report.after_postings,
                "purged_keys": list(report.purged_keys),
                "retained_spare_kg": report.retained_spare_kg,
                "segment_id": compacted.segment_id,
            }

        def _get_audit_snapshot(self) -> tuple[int, dict[str, Any]]:
            ptr = ctx.engine.gen_switcher.current_pointer()
            ts = int((ptr or {}).get("cas_version", 1)) * 1000
            report = ctx.engine.audit_current_state(ctx.last_search_results, recorded_ts=ts)
            return HTTPStatus.OK, {
                "audit": report.to_dict(),
                "generations": [g.to_dict() for g in ctx.engine.gen_switcher.list_generations()],
                "restore_audits": ctx.engine.auditor.list_restore_audits(),
            }

    return RailParcelHttpHandler


def create_server(
    host: str = "127.0.0.1",
    port: int = 8000,
    db_path: str | Path | None = None,
    snapshot_dir: str | Path | None = None,
) -> ThreadingHTTPServer:
    resolved_db = db_path or os.environ.get("RAIL_INDEX_DB")
    resolved_snap = snapshot_dir or os.environ.get("RAIL_INDEX_SNAPSHOT_DIR")
    if not resolved_db:
        tmp = tempfile.mkdtemp(prefix="rail_parcel_srv_")
        resolved_db = str(Path(tmp) / "rail_index.db")
        resolved_snap = resolved_snap or str(Path(tmp) / "snapshots")
    engine = RailParcelIndexEngine(db_path=resolved_db, snapshot_dir=resolved_snap)
    ctx = RailApiContext(engine)
    return ThreadingHTTPServer((host, port), make_handler_class(ctx))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run rail_parcel_index HTTP API server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8000")))
    parser.add_argument("--db-path", default=None)
    parser.add_argument("--snapshot-dir", default=None)
    args = parser.parse_args(argv)

    server = create_server(host=args.host, port=args.port, db_path=args.db_path, snapshot_dir=args.snapshot_dir)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
