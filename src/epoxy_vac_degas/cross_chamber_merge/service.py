"""System-side adaptive cross-chamber batch coalescing planner.

The planner is the single decision point for whether parallel chamber telemetry may
be folded into one cross-chamber batch.  The rule is deterministic and auditable:
each chamber's representative viscosity is its canonical-record median; a payload is
coalesced only when the median-viscosity spread stays inside both the absolute and
relative thresholds.  Large viscosity gaps (e.g. a high-viscosity cavity that only
retransmitted an empty tray earlier) force viscosity-homogeneous grouping so the
shared standardization / bubble estimate cannot cross-talk between formulations.
Every verdict carries the metrics, thresholds, groups, reasons, and a basis string
that the pipeline writes into the WAL ledger.
"""

from __future__ import annotations

from decimal import Decimal, localcontext
from typing import Mapping, Sequence

from epoxy_vac_degas.chamber_vac_intake.contracts import ChamberRecord, ChamberSample
from epoxy_vac_degas.cross_chamber_merge.contracts import (
    DECISION_MERGE,
    DECISION_SINGLE,
    DECISION_SPLIT,
    POLICY_ALWAYS_MERGE,
    POLICY_AUTO,
    POLICY_MERGE,
    POLICY_NEVER_MERGE,
    POLICY_SPLIT,
    VALID_POLICIES,
    CrossChamberMergeConfig,
    CrossChamberMergePlan,
)


def _decimal_value(value: Decimal | float | int | str, precision: int) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(repr(float(value)))


def median_decimal(values: Sequence[Decimal], precision: int = 34) -> Decimal:
    """Deterministic median of Decimal values (average of two middles for even n)."""
    ordered = sorted(values)
    n = len(ordered)
    if n == 0:
        return Decimal("0")
    mid = n // 2
    if n % 2 == 1:
        return ordered[mid]
    with localcontext() as ctx:
        ctx.prec = precision
        return (ordered[mid - 1] + ordered[mid]) / Decimal("2")


class CrossChamberBatchPlanner:
    """Decides merge vs viscosity-isolated split for a multi-chamber payload."""

    def __init__(self, config: CrossChamberMergeConfig | None = None) -> None:
        self._config = config or CrossChamberMergeConfig()

    @property
    def config(self) -> CrossChamberMergeConfig:
        return self._config

    def plan_viscosity(
        self,
        bay_values: Mapping[str, Sequence[Decimal | float | int | str]],
        policy: str = POLICY_AUTO,
        config: CrossChamberMergeConfig | None = None,
    ) -> CrossChamberMergePlan:
        """Plan from per-chamber viscosity sample sequences."""
        cfg = config or self._config
        norm_policy = str(policy or POLICY_AUTO).strip().lower()
        if norm_policy not in VALID_POLICIES:
            raise ValueError(
                f"Unknown cross-chamber merge policy '{policy}'. "
                f"Expected one of {VALID_POLICIES}"
            )

        with localcontext() as ctx:
            ctx.prec = cfg.decimal_precision
            medians: dict[str, Decimal] = {}
            for bay in sorted(bay_values):
                vals = [_decimal_value(v, cfg.decimal_precision) for v in bay_values[bay]]
                vals = [v for v in vals if v.is_finite()]
                if vals:
                    medians[str(bay)] = median_decimal(vals, cfg.decimal_precision)

        bays = tuple(sorted(medians))
        q = cfg.quantize_scale

        def _q(value: Decimal) -> str:
            return str(value.quantize(q))

        if len(bays) < cfg.min_chambers or len(bays) <= 1:
            only = bays[0] if bays else ""
            return CrossChamberMergePlan(
                decision=DECISION_SINGLE,
                policy=norm_policy,
                bays=bays,
                bay_median_viscosity={b: _q(medians[b]) for b in bays},
                gap_abs_mpas=_q(Decimal("0")),
                gap_rel=_q(Decimal("0")),
                threshold_abs_mpas=_q(cfg.viscosity_gap_abs_mpas),
                threshold_rel=_q(cfg.viscosity_gap_rel),
                homogeneous_groups=(bays,) if bays else (),
                reasons=("single_chamber_payload",),
                basis=self._basis(norm_policy, DECISION_SINGLE, bays, medians,
                                  Decimal("0"), Decimal("0"), cfg, ("single_chamber_payload",)),
            )

        lo_bay = min(bays, key=lambda b: medians[b])
        hi_bay = max(bays, key=lambda b: medians[b])
        lo, hi = medians[lo_bay], medians[hi_bay]
        gap_abs = hi - lo
        gap_rel = (gap_abs / lo) if lo > Decimal("0") else Decimal("Infinity")

        abs_ok = gap_abs <= cfg.viscosity_gap_abs_mpas
        rel_ok = gap_rel <= cfg.viscosity_gap_rel

        if norm_policy in (POLICY_MERGE, POLICY_ALWAYS_MERGE):
            decision = DECISION_MERGE
            groups = (bays,)
            reasons = ("forced_merge_policy",)
        elif norm_policy in (POLICY_SPLIT, POLICY_NEVER_MERGE):
            decision = DECISION_SPLIT
            groups = tuple((bay,) for bay in bays)
            reasons = ("forced_split_policy",)
        elif abs_ok and rel_ok:
            decision = DECISION_MERGE
            groups = (bays,)
            reasons = ("viscosity_spread_within_threshold",)
        else:
            decision = DECISION_SPLIT
            groups = self._cluster_homogeneous(bays, medians, cfg)
            reasons = []
            if not abs_ok:
                reasons.append(
                    f"abs_gap {_q(gap_abs)} > threshold {_q(cfg.viscosity_gap_abs_mpas)} mPa·s"
                )
            if not rel_ok:
                rel_text = "infinity" if not gap_rel.is_finite() else _q(gap_rel)
                reasons.append(
                    f"rel_gap {rel_text} > threshold {_q(cfg.viscosity_gap_rel)}"
                )
            reasons.append(f"extreme_viscosity_chamber={hi_bay}")

        basis = self._basis(
            norm_policy, decision, bays, medians, gap_abs, gap_rel, cfg, tuple(reasons)
        )
        return CrossChamberMergePlan(
            decision=decision,
            policy=norm_policy,
            bays=bays,
            bay_median_viscosity={b: _q(medians[b]) for b in bays},
            gap_abs_mpas=_q(gap_abs),
            gap_rel=("infinity" if not gap_rel.is_finite() else _q(gap_rel)),
            threshold_abs_mpas=_q(cfg.viscosity_gap_abs_mpas),
            threshold_rel=_q(cfg.viscosity_gap_rel),
            homogeneous_groups=groups,
            reasons=tuple(reasons),
            basis=basis,
        )

    def plan_records(
        self,
        records: Sequence[ChamberRecord],
        policy: str = POLICY_AUTO,
        config: CrossChamberMergeConfig | None = None,
    ) -> CrossChamberMergePlan:
        """Plan from validated canonical ``ChamberRecord`` instances."""
        bay_values: dict[str, list[Decimal]] = {}
        for rec in records:
            bay_values.setdefault(rec.chamber_bay, []).append(rec.viscosity_mpas)
        return self.plan_viscosity(bay_values, policy=policy, config=config)

    def plan_samples(
        self,
        samples: Sequence[ChamberSample],
        policy: str = POLICY_AUTO,
        config: CrossChamberMergeConfig | None = None,
    ) -> CrossChamberMergePlan:
        """Plan from raw ``ChamberSample`` instances (filters are the caller's job)."""
        bay_values: dict[str, list[float]] = {}
        for sample in samples:
            bay_values.setdefault(str(sample.chamber_bay), []).append(float(sample.viscosity_mpas))
        return self.plan_viscosity(bay_values, policy=policy, config=config)

    @staticmethod
    def _cluster_homogeneous(
        bays: Sequence[str], medians: Mapping[str, Decimal], cfg: CrossChamberMergeConfig
    ) -> Tuple[Tuple[str, ...], ...]:
        """Greedy deterministic clustering by sorted median within both thresholds."""
        ordered = sorted(bays, key=lambda b: (medians[b], b))
        clusters: list[list[str]] = []
        cluster_mins: list[Decimal] = []
        for bay in ordered:
            value = medians[bay]
            placed = False
            for idx, members in enumerate(clusters):
                lo = cluster_mins[idx]
                spread_abs = value - lo
                spread_rel = spread_abs / lo if lo > Decimal("0") else Decimal("Infinity")
                if (
                    spread_abs <= cfg.viscosity_gap_abs_mpas
                    and spread_rel <= cfg.viscosity_gap_rel
                ):
                    members.append(bay)
                    placed = True
                    break
            if not placed:
                clusters.append([bay])
                cluster_mins.append(value)
        return tuple(tuple(members) for members in clusters)

    @staticmethod
    def _basis(
        policy: str,
        decision: str,
        bays: Sequence[str],
        medians: Mapping[str, Decimal],
        gap_abs: Decimal,
        gap_rel: Decimal,
        cfg: CrossChamberMergeConfig,
        reasons: Sequence[str],
    ) -> str:
        """Build a compact deterministic human/ledger-readable evidence basis."""
        median_blob = ",".join(f"{b}={medians[b]:.6f}" for b in bays)
        rel_blob = "inf" if not gap_rel.is_finite() else f"{gap_rel:.6f}"
        return (
            f"cross_chamber_merge:policy={policy}|decision={decision}|"
            f"bays={'+'.join(bays)}|median_viscosity_mpas=[{median_blob}]|"
            f"gap_abs={gap_abs:.6f}|gap_rel={rel_blob}|"
            f"limits_abs={cfg.viscosity_gap_abs_mpas}|limits_rel={cfg.viscosity_gap_rel}|"
            f"reasons={';'.join(reasons)}"
        )
