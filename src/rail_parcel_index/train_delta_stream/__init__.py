"""M1: High-speed rail cargo capacity delta stream ingestion & cutoff validation."""

from .contracts import CarDeltaEvent, DeltaBatchSummary, RejectedDeltaRecord
from .service import TrainDeltaStreamService

__all__ = [
    "CarDeltaEvent",
    "RejectedDeltaRecord",
    "DeltaBatchSummary",
    "TrainDeltaStreamService",
]
