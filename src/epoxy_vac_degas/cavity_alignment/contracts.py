"""Contracts for whole-cavity single-run alignment gating and the canonical record book."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Dict, Mapping, Optional, Tuple

from epoxy_vac_degas.degas_grad_step.contracts import VoidRateWeights


class CavityAlignmentError(RuntimeError):
    """Raised when a booked bubble estimate cannot be aligned to the whole-cavity run."""


@dataclass(frozen=True)
class AlignmentConfig:
    """Tolerance and arithmetic configuration for pre-booking alignment."""

    decimal_precision: int = 34
    quantize_scale: Decimal = Decimal("0.000000000001")
    # Quantized weights/gradients are compared at the same 1e-6 scale used by the
    # optimizer checkpoints; any residual beyond one quantum is a real divergence.
    weight_tolerance: Decimal = Decimal("0.000001")
    gradient_tolerance: Decimal = Decimal("0.000001")
    strict: bool = False


@dataclass(frozen=True)
class SingleRunReference:
    """Deterministic whole-cavity single-pass reference for one canonical record set."""

    scope: str
    record_count: int
    profile_count: int
    multiset_checksum: str
    quantized_means: Dict[str, str]
    mean_gradient: Tuple[str, ...]
    mean_huber_loss: str
    effective_lr: str
    weights: VoidRateWeights

    def to_dict(self) -> Dict[str, Any]:
        """JSON-safe projection of the reference run."""
        return {
            "scope": self.scope,
            "record_count": self.record_count,
            "profile_count": self.profile_count,
            "multiset_checksum": self.multiset_checksum,
            "quantized_means": dict(self.quantized_means),
            "mean_gradient": list(self.mean_gradient),
            "mean_huber_loss": self.mean_huber_loss,
            "effective_lr": self.effective_lr,
            "weights": self.weights.to_dict(),
        }


@dataclass(frozen=True)
class AlignmentVerdict:
    """Comparison between the incremental candidate and the whole-cavity reference."""

    scope: str
    record_count: int
    candidate_count: int
    aggregate_checksum_match: bool
    aggregate_count_match: bool
    max_weight_abs_diff: str
    max_gradient_abs_diff: str
    incremental_weights_aligned: bool
    booked_weights_aligned: bool
    reconciled_to_single_run: bool
    basis: str
    reference: Optional[SingleRunReference] = None
    candidate_weights: Optional[Dict[str, Any]] = None
    details: Dict[str, Any] = field(default_factory=dict)

    @property
    def aligned(self) -> bool:
        """The estimate that will be booked (canonical or reconciled) is aligned."""
        return (
            self.aggregate_checksum_match
            and self.aggregate_count_match
            and self.booked_weights_aligned
        )

    def to_dict(self) -> Dict[str, Any]:
        """JSON-safe verdict for commit responses, ledger audits, and HTTP."""
        return {
            "scope": self.scope,
            "aligned": self.aligned,
            "booked_weights_aligned": self.booked_weights_aligned,
            "incremental_weights_aligned": self.incremental_weights_aligned,
            "reconciled_to_single_run": self.reconciled_to_single_run,
            "record_count": self.record_count,
            "candidate_count": self.candidate_count,
            "aggregate_checksum_match": self.aggregate_checksum_match,
            "aggregate_count_match": self.aggregate_count_match,
            "max_weight_abs_diff": self.max_weight_abs_diff,
            "max_gradient_abs_diff": self.max_gradient_abs_diff,
            "basis": self.basis,
            "details": dict(self.details),
            "reference": self.reference.to_dict() if self.reference is not None else None,
            "candidate_weights": dict(self.candidate_weights or {}),
        }


def weights_max_abs_diff(
    left: VoidRateWeights | Mapping[str, Any], right: VoidRateWeights
) -> Decimal:
    """Return the max absolute difference across the four weights and bias."""
    if isinstance(left, VoidRateWeights):
        lw = left.feature_weights
        lb = left.bias
    else:
        raw_fw = left.get("feature_weights", ["0", "0", "0", "0"])
        lw = tuple(Decimal(str(v)) for v in raw_fw)
        lb = Decimal(str(left.get("bias", "0")))
    rw = right.feature_weights
    diffs = [abs(lw[i] - rw[i]) for i in range(4)] + [abs(lb - right.bias)]
    return max(diffs) if diffs else Decimal("0")
