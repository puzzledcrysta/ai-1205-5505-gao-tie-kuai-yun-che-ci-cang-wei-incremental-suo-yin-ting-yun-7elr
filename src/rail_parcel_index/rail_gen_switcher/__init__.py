"""M4: SQLite WAL atomic generation pointer switcher with CAS & window checks."""

from .contracts import GenerationRecord, GenerationSwitchResult
from .service import RailGenSwitcherService

__all__ = [
    "GenerationRecord",
    "GenerationSwitchResult",
    "RailGenSwitcherService",
]
