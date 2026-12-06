"""Reconciliation rules verifying delta stream, dual index, pointer, and search results."""

from __future__ import annotations

from decimal import Decimal

from rail_parcel_index.core import compute_payload_sha256
from rail_parcel_index.delay_abort_rollback.contracts import RestoreDecision
from rail_parcel_index.parcel_route_search.contracts import ParcelSearchResult
from rail_parcel_index.rail_index_auditor.contracts import (
    ParityAuditIssue,
    ParityAuditReport,
    RestoreAuditReport,
)
from rail_parcel_index.station_dual_index.contracts import DualIndexSegment
from rail_parcel_index.train_delta_stream.contracts import CarDeltaEvent


def verify_index_parity(
    latest_by_car: dict[str, CarDeltaEvent],
    segment: DualIndexSegment,
    tombstoned_keys: set[str],
    pointer_snapshot: dict | None,
    search_results: list[ParcelSearchResult],
    recorded_ts: int,
) -> ParityAuditReport:
    """Audit conservation, tombstone exclusion, pointer hash parity, and search alignment."""
    issues: list[ParityAuditIssue] = []

    expected_active: dict[str, CarDeltaEvent] = {}
    for key, ev in latest_by_car.items():
        if ev.op in {"DELETE", "SUSPEND"} or ev.spare_kg <= 0.0 or key in tombstoned_keys:
            continue
        expected_active[key] = ev

    for key in sorted(tombstoned_keys):
        if key in segment.postings:
            issues.append(
                ParityAuditIssue("TOMBSTONE_LEAKED_TO_SEGMENT", key, "deleted car still present in segment")
            )

    for key, ev in sorted(expected_active.items()):
        posting = segment.postings.get(key)
        if posting is None:
            issues.append(
                ParityAuditIssue("MISSING_ACTIVE_CAR", key, "valid stream car missing from segment")
            )
            continue
        if abs(posting.spare_kg - ev.spare_kg) > 1e-6:
            issues.append(
                ParityAuditIssue(
                    "SPARE_WEIGHT_DRIFT",
                    key,
                    f"segment={posting.spare_kg} stream={ev.spare_kg}",
                )
            )

    if pointer_snapshot is not None:
        if pointer_snapshot.get("config_hash") != segment.config_hash:
            issues.append(
                ParityAuditIssue(
                    "CONFIG_HASH_MISMATCH",
                    "*",
                    f"pointer={pointer_snapshot.get('config_hash')} segment={segment.config_hash}",
                )
            )

    hits_checked = 0
    for res in search_results:
        if res.config_hash != segment.config_hash:
            issues.append(
                ParityAuditIssue(
                    "STALE_SEARCH_CACHE_HASH",
                    res.query_id,
                    f"result={res.config_hash} segment={segment.config_hash}",
                )
            )
        for item in res.ranked_cars:
            hits_checked += 1
            if item.car_key in tombstoned_keys:
                issues.append(
                    ParityAuditIssue(
                        "TOMBSTONE_IN_SEARCH_RESULT",
                        item.car_key,
                        f"query={res.query_id} returned deleted car",
                    )
                )

    total_spare = sum(Decimal(str(p.spare_kg)) for p in segment.postings.values())
    audit_digest = compute_payload_sha256(
        {
            "generation_tag": segment.generation_tag,
            "config_hash": segment.config_hash,
            "issue_count": len(issues),
            "recorded_ts": recorded_ts,
        }
    )[:14]
    return ParityAuditReport(
        audit_id=f"AUD-{audit_digest}",
        generation_tag=segment.generation_tag,
        config_hash=segment.config_hash,
        passed=len(issues) == 0,
        active_car_count=len(segment.postings),
        tombstone_count=len(tombstoned_keys),
        total_spare_kg=float(total_spare),
        search_hits_checked=hits_checked,
        issues=tuple(issues),
        recorded_ts=recorded_ts,
    )


def verify_restore_consistency(
    decision: RestoreDecision,
    segment: DualIndexSegment,
    tombstoned_keys: set[str],
    pointer_snapshot: dict | None,
    search_results: list[ParcelSearchResult],
    recorded_ts: int,
) -> RestoreAuditReport:
    """Verify a restored generation and attach the system-adjudicated basis.

    Checks that the pointer and segment switched consistently, that readmitted
    cars are live and untombstoned, that period suspensions stay excluded, and
    that the truncated effective window was rejoined.
    """
    issues: list[ParityAuditIssue] = []

    if pointer_snapshot is None:
        issues.append(ParityAuditIssue("POINTER_MISSING", "*", "no active generation pointer after restore"))
    else:
        if int(pointer_snapshot.get("active_gen_id", 0)) != decision.restored_gen_id:
            issues.append(
                ParityAuditIssue(
                    "RESTORE_POINTER_GEN_MISMATCH",
                    "*",
                    f"pointer={pointer_snapshot.get('active_gen_id')} restored={decision.restored_gen_id}",
                )
            )
        if pointer_snapshot.get("config_hash") != segment.config_hash:
            issues.append(
                ParityAuditIssue(
                    "CONFIG_HASH_MISMATCH",
                    "*",
                    f"pointer={pointer_snapshot.get('config_hash')} segment={segment.config_hash}",
                )
            )

    for car_key in decision.readmitted_cars:
        if car_key not in segment.postings:
            issues.append(
                ParityAuditIssue("RESTORE_READMIT_MISSING", car_key, "readmitted car absent from restored segment")
            )
        if car_key in tombstoned_keys:
            issues.append(
                ParityAuditIssue(
                    "RESTORE_READMIT_STILL_TOMBSTONED", car_key, "readmitted car still tombstoned in registry"
                )
            )

    for car_key in decision.kept_suspended_cars:
        if car_key in segment.postings:
            issues.append(
                ParityAuditIssue(
                    "RESTORE_SUSPENDED_RERELEASED",
                    car_key,
                    "car suspended during the rollback period was re-released",
                )
            )
        if car_key not in tombstoned_keys:
            issues.append(
                ParityAuditIssue(
                    "RESTORE_SUSPENDED_TOMBSTONE_LOST", car_key, "period suspension tombstone missing from registry"
                )
            )

    if not decision.window_rejoined:
        issues.append(
            ParityAuditIssue(
                "RESTORE_WINDOW_NOT_REJOINED", "*", "truncated effective window was not rejoined"
            )
        )

    for res in search_results:
        if res.config_hash != segment.config_hash:
            issues.append(
                ParityAuditIssue(
                    "STALE_SEARCH_CACHE_HASH",
                    res.query_id,
                    f"result={res.config_hash} segment={segment.config_hash}",
                )
            )

    audit_digest = compute_payload_sha256(
        {
            "scenario_id": decision.scenario_id,
            "restored_gen_id": decision.restored_gen_id,
            "issue_count": len(issues),
            "recorded_ts": recorded_ts,
        }
    )[:14]
    return RestoreAuditReport(
        audit_id=f"RAUD-{audit_digest}",
        scenario_id=decision.scenario_id,
        mistaken_voucher_id=decision.mistaken_voucher_id,
        restore_base_gen_id=decision.restore_base_gen_id,
        restored_gen_id=decision.restored_gen_id,
        passed=len(issues) == 0,
        basis=decision.to_dict(),
        issues=tuple(issues),
        recorded_ts=recorded_ts,
    )
