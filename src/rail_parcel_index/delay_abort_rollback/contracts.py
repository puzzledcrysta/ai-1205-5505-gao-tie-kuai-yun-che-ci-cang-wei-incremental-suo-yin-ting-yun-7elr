"""Data contracts for train suspension withdrawal and generation rollback vouchers."""

from __future__ import annotations

import dataclasses
from typing import Any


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
        }
