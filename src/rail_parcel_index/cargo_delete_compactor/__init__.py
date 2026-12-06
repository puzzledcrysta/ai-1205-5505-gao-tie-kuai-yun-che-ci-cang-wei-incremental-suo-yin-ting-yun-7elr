"""M3: Deleted train-car tombstone registry and index segment compaction."""

from .contracts import CompactionReport, TombstoneEntry
from .service import CargoDeleteCompactorService

__all__ = [
    "TombstoneEntry",
    "CompactionReport",
    "CargoDeleteCompactorService",
]
