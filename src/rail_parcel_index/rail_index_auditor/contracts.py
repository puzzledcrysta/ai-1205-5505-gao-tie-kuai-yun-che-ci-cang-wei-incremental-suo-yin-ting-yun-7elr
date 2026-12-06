"""Data contracts for cross-module index parity audits."""

from __future__ import annotations

import dataclasses
from typing import Any


@dataclasses.dataclass(frozen=True)
class ParityAuditIssue:
    code: str
    car_key: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "car_key": self.car_key, "detail": self.detail}


@dataclasses.dataclass(frozen=True)
class ParityAuditReport:
    audit_id: str
    generation_tag: str
    config_hash: str
    passed: bool
    active_car_count: int
    tombstone_count: int
    total_spare_kg: float
    search_hits_checked: int
    issues: tuple[ParityAuditIssue, ...]
    recorded_ts: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "audit_id": self.audit_id,
            "generation_tag": self.generation_tag,
            "config_hash": self.config_hash,
            "passed": self.passed,
            "active_car_count": self.active_car_count,
            "tombstone_count": self.tombstone_count,
            "total_spare_kg": self.total_spare_kg,
            "search_hits_checked": self.search_hits_checked,
            "issues": [
                {"code": i.code, "car_key": i.car_key, "detail": i.detail}
                for i in self.issues
            ],
            "recorded_ts": self.recorded_ts,
        }


@dataclasses.dataclass(frozen=True)
class RestoreAuditReport:
    """Audit record of a mistaken-rollback restore, carrying the decision basis."""

    audit_id: str
    scenario_id: str
    mistaken_voucher_id: str
    restore_base_gen_id: int
    restored_gen_id: int
    passed: bool
    basis: dict[str, Any]
    issues: tuple[ParityAuditIssue, ...]
    recorded_ts: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "audit_id": self.audit_id,
            "scenario_id": self.scenario_id,
            "mistaken_voucher_id": self.mistaken_voucher_id,
            "restore_base_gen_id": self.restore_base_gen_id,
            "restored_gen_id": self.restored_gen_id,
            "passed": self.passed,
            "basis": self.basis,
            "issues": [i.to_dict() for i in self.issues],
            "recorded_ts": self.recorded_ts,
        }
