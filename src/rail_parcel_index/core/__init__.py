"""Core storage, configuration, and domain error primitives for rail_parcel_index."""

from .ledger_sqlite import (
    LeakageHorizonViolation,
    RailIndexError,
    RailPolicyConfig,
    RailWalLedger,
    StaleGenerationConflict,
    WindowOverlapViolation,
    atomic_write_json,
    compute_payload_sha256,
    load_rail_policy,
)

__all__ = [
    "RailIndexError",
    "StaleGenerationConflict",
    "WindowOverlapViolation",
    "LeakageHorizonViolation",
    "RailPolicyConfig",
    "RailWalLedger",
    "atomic_write_json",
    "compute_payload_sha256",
    "load_rail_policy",
]
