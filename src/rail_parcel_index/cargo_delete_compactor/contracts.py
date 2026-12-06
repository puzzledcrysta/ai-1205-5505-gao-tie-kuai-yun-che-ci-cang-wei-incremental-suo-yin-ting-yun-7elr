"""Data contracts for car-level tombstones and merge-compaction reports."""

from __future__ import annotations

import dataclasses


@dataclasses.dataclass(frozen=True)
class TombstoneEntry:
    car_key: str
    deleted_seq: int
    reason_code: str
    compacted_gen_id: int | None = None


@dataclasses.dataclass(frozen=True)
class CompactionReport:
    before_postings: int
    after_postings: int
    purged_keys: tuple[str, ...]
    dead_ratio: float
    compaction_triggered: bool
    retained_spare_kg: float
    compacted_digest: str
