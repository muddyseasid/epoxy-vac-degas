"""Contracts for adaptive cross-chamber batch coalescing decisions."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Dict, Tuple


DECISION_MERGE = "merge"
DECISION_SPLIT = "split"
DECISION_SINGLE = "single"

POLICY_AUTO = "auto"
POLICY_ALWAYS_MERGE = "always_merge"
POLICY_NEVER_MERGE = "never_merge"
POLICY_MERGE = "merge"
POLICY_SPLIT = "split"

VALID_POLICIES = (
    POLICY_AUTO,
    POLICY_MERGE,
    POLICY_ALWAYS_MERGE,
    POLICY_SPLIT,
    POLICY_NEVER_MERGE,
)


@dataclass(frozen=True)
class CrossChamberMergeConfig:
    """Viscosity-homogeneity thresholds governing cross-chamber coalescing."""

    enabled: bool = True
    # Absolute median-viscosity spread (mPa·s) allowed inside one merged batch.
    viscosity_gap_abs_mpas: Decimal = Decimal("800.0")
    # Relative spread (gap / lowest median) allowed inside one merged batch.
    viscosity_gap_rel: Decimal = Decimal("0.15")
    min_chambers: int = 2
    decimal_precision: int = 34
    quantize_scale: Decimal = Decimal("0.000001")

    def with_overrides(
        self,
        gap_abs_mpas: Decimal | str | float | None = None,
        gap_rel: Decimal | str | float | None = None,
        enabled: bool | None = None,
    ) -> "CrossChamberMergeConfig":
        """Return a copy with per-request threshold overrides."""
        return CrossChamberMergeConfig(
            enabled=self.enabled if enabled is None else bool(enabled),
            viscosity_gap_abs_mpas=(
                self.viscosity_gap_abs_mpas
                if gap_abs_mpas is None
                else Decimal(str(gap_abs_mpas))
            ),
            viscosity_gap_rel=(
                self.viscosity_gap_rel if gap_rel is None else Decimal(str(gap_rel))
            ),
            min_chambers=self.min_chambers,
            decimal_precision=self.decimal_precision,
            quantize_scale=self.quantize_scale,
        )


@dataclass(frozen=True)
class CrossChamberMergePlan:
    """Deterministic coalescing verdict plus the ledger-ready evidence basis."""

    decision: str
    policy: str
    bays: Tuple[str, ...]
    bay_median_viscosity: Dict[str, str]
    gap_abs_mpas: str
    gap_rel: str
    threshold_abs_mpas: str
    threshold_rel: str
    homogeneous_groups: Tuple[Tuple[str, ...], ...]
    reasons: Tuple[str, ...]
    basis: str

    @property
    def should_merge(self) -> bool:
        """True when the system may coalesce the participating chambers."""
        return self.decision in (DECISION_MERGE, DECISION_SINGLE)

    def to_dict(self) -> Dict[str, Any]:
        """JSON-safe evidence record persisted to the WAL ledger."""
        return {
            "decision": self.decision,
            "verdict": self.decision,
            "merged": self.should_merge,
            "should_merge": self.should_merge,
            "policy": self.policy,
            "bays": list(self.bays),
            "bay_median_viscosity": dict(self.bay_median_viscosity),
            "gap_abs_mpas": self.gap_abs_mpas,
            "gap_rel": self.gap_rel,
            "threshold_abs_mpas": self.threshold_abs_mpas,
            "threshold_rel": self.threshold_rel,
            "homogeneous_groups": [list(group) for group in self.homogeneous_groups],
            "groups": [list(group) for group in self.homogeneous_groups],
            "reasons": list(self.reasons),
            "basis": self.basis,
        }
