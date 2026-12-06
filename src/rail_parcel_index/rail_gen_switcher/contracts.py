"""Contracts for rail index generation records and CAS pointer transitions."""

from __future__ import annotations

import dataclasses
from typing import Any


@dataclasses.dataclass(frozen=True)
class GenerationRecord:
    gen_id: int
    version_tag: str
    config_hash: str
    effective_start: int
    effective_end: int
    status: str
    parent_gen_id: int | None
    segment_count: int
    created_ts: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "gen_id": self.gen_id,
            "version_tag": self.version_tag,
            "config_hash": self.config_hash,
            "effective_start": self.effective_start,
            "effective_end": self.effective_end,
            "status": self.status,
            "parent_gen_id": self.parent_gen_id,
            "segment_count": self.segment_count,
            "created_ts": self.created_ts,
        }


@dataclasses.dataclass(frozen=True)
class GenerationSwitchResult:
    active_generation: GenerationRecord
    previous_gen_id: int | None
    cas_version: int
    snapshot_path: str | None
