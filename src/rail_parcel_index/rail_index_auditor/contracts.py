"""Data contracts for cross-module index parity audits."""

from __future__ import annotations

import dataclasses
from typing import Any


@dataclasses.dataclass(frozen=True)
class ParityAuditIssue:
    code: str
    car_key: str
    detail: str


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
