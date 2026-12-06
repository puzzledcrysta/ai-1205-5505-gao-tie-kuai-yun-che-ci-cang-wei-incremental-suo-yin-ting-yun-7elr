"""Data contracts for train suspension withdrawal and generation rollback vouchers."""

from __future__ import annotations

import dataclasses
from typing import Any

from rail_parcel_index.station_dual_index.contracts import DualIndexSegment


@dataclasses.dataclass(frozen=True)
class RollbackRequest:
    scenario_id: str
    reason_code: str
    affected_trains: tuple[str, ...]
    triggered_ts: int
    expected_cas_version: int
    rollback_mode: str = "REVOKE_CARS_AND_REPUBLISH"


@dataclasses.dataclass(frozen=True)
class RollbackVoucher:
    voucher_id: str
    scenario_id: str
    from_gen_id: int
    to_gen_id: int
    reason_code: str
    affected_cars: tuple[str, ...]
    new_config_hash: str
    cas_version: int
    created_ts: int
    snapshot_path: str | None = None
    voucher_kind: str = "ROLLBACK"

    def to_dict(self) -> dict[str, Any]:
        return {
            "voucher_id": self.voucher_id,
            "scenario_id": self.scenario_id,
            "from_gen_id": self.from_gen_id,
            "to_gen_id": self.to_gen_id,
            "reason_code": self.reason_code,
            "affected_cars": list(self.affected_cars),
            "new_config_hash": self.new_config_hash,
            "cas_version": self.cas_version,
            "created_ts": self.created_ts,
            "snapshot_path": self.snapshot_path,
            "voucher_kind": self.voucher_kind,
        }


@dataclasses.dataclass(frozen=True)
class RestoreRequest:
    """Request to restore the pre-withdrawal generation of a mistaken rollback."""

    scenario_id: str
    mistaken_scenario_id: str
    reason_code: str
    triggered_ts: int
    expected_cas_version: int


@dataclasses.dataclass(frozen=True)
class RestoreDecision:
    """System-adjudicated restore scope recorded as the auditable basis."""

    scenario_id: str
    mistaken_voucher_id: str
    restore_base_gen_id: int
    restored_gen_id: int
    displaced_gen_ids: tuple[int, ...]
    readmitted_cars: tuple[str, ...]
    kept_suspended_cars: tuple[str, ...]
    scope_rule: str
    full_restore_rejected_reason: str
    mask_only_rejected_reason: str
    window_start: int
    window_end: int
    window_rejoined: bool
    decided_by: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "scenario_id": self.scenario_id,
            "mistaken_voucher_id": self.mistaken_voucher_id,
            "restore_base_gen_id": self.restore_base_gen_id,
            "restored_gen_id": self.restored_gen_id,
            "displaced_gen_ids": list(self.displaced_gen_ids),
            "readmitted_cars": list(self.readmitted_cars),
            "kept_suspended_cars": list(self.kept_suspended_cars),
            "scope_rule": self.scope_rule,
            "full_restore_rejected_reason": self.full_restore_rejected_reason,
            "mask_only_rejected_reason": self.mask_only_rejected_reason,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "window_rejoined": self.window_rejoined,
            "decided_by": self.decided_by,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "RestoreDecision":
        return cls(
            scenario_id=str(raw["scenario_id"]),
            mistaken_voucher_id=str(raw["mistaken_voucher_id"]),
            restore_base_gen_id=int(raw["restore_base_gen_id"]),
            restored_gen_id=int(raw["restored_gen_id"]),
            displaced_gen_ids=tuple(int(g) for g in raw["displaced_gen_ids"]),
            readmitted_cars=tuple(str(c) for c in raw["readmitted_cars"]),
            kept_suspended_cars=tuple(str(c) for c in raw["kept_suspended_cars"]),
            scope_rule=str(raw["scope_rule"]),
            full_restore_rejected_reason=str(raw["full_restore_rejected_reason"]),
            mask_only_rejected_reason=str(raw["mask_only_rejected_reason"]),
            window_start=int(raw["window_start"]),
            window_end=int(raw["window_end"]),
            window_rejoined=bool(raw["window_rejoined"]),
            decided_by=str(raw["decided_by"]),
        )


@dataclasses.dataclass(frozen=True)
class RestoreExecution:
    """Outcome of a restore attempt; segment is None on idempotent replay."""

    segment: DualIndexSegment | None
    voucher: RollbackVoucher
    decision: RestoreDecision
    replayed: bool
