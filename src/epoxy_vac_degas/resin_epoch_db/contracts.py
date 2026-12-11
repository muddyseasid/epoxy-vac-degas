"""Data contracts for SQLite WAL epoch checkpoint and commit ledger."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple


class EpochConflictError(RuntimeError):
    """Raised when optimistic epoch check fails inside BEGIN IMMEDIATE."""


class BatchPayloadConflictError(ValueError):
    """Raised when an existing batch_key is re-submitted with a different digest."""


@dataclass(frozen=True)
class LedgerConfig:
    """SQLite WAL storage and concurrency configuration."""

    db_path: str = ":memory:"
    busy_timeout_ms: int = 5000


@dataclass(frozen=True)
class EpochSnapshot:
    """Persisted checkpoint capturing multi-module state for a resin epoch."""

    epoch_id: int
    formulation_rev: str
    weights_state: Dict[str, object]
    scale_state: Dict[str, object]
    aggregate_state: Dict[str, object]
    drift_state: Dict[str, object]
    status: str
    created_at_ms: int


@dataclass(frozen=True)
class CommitRecord:
    """Persisted chamber micro-batch commit entry."""

    batch_key: str
    epoch_id: int
    payload_digest: str
    sample_count: int
    chamber_bays: Tuple[str, ...]
    aggregate_state: Dict[str, object]
    status: str
    created_at_ms: int


@dataclass(frozen=True)
class RevocationEntry:
    """Audit record for a late-revoked chamber batch."""

    revocation_id: int
    batch_key: str
    chamber_bay: str
    epoch_id: int
    reason: str
    revoked_at_ms: int


@dataclass(frozen=True)
class CommitOutcome:
    """Outcome of an idempotent optimistic-concurrency commit operation."""

    status: str
    batch_key: str
    epoch_id: int
    replayed: bool
    payload_digest: str


@dataclass(frozen=True)
class RollbackOutcome:
    """Result of rolling the WAL ledger back to an earlier epoch checkpoint."""

    from_epoch: int
    to_epoch: int
    rolled_back_epochs: int
    rolled_back_commits: int
    restored_snapshot: EpochSnapshot


@dataclass(frozen=True)
class MergeDecisionEntry:
    """Persisted evidence for a system-adaptive cross-chamber merge decision."""

    batch_key: str
    epoch_id: int
    decision: str
    policy: str
    bays: Tuple[str, ...]
    metrics: Dict[str, object]
    thresholds: Dict[str, object]
    homogeneous_groups: Tuple[Tuple[str, ...], ...]
    reasons: Tuple[str, ...]
    basis: str
    created_at_ms: int

    def to_dict(self) -> Dict[str, object]:
        """JSON-safe ledger projection."""
        return {
            "batch_key": self.batch_key,
            "epoch_id": self.epoch_id,
            "decision": self.decision,
            "policy": self.policy,
            "bays": list(self.bays),
            "metrics": dict(self.metrics),
            "thresholds": dict(self.thresholds),
            "homogeneous_groups": [list(group) for group in self.homogeneous_groups],
            "reasons": list(self.reasons),
            "basis": self.basis,
            "created_at_ms": self.created_at_ms,
        }
