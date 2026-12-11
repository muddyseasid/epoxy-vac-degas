"""Whole-cavity single-run alignment gate and restart-safe canonical record book.

The gate rebuilds the reference "整腔单跑" (one-shot whole-cavity run) estimate from
the canonical accepted record multiset: one median-of-three profile over every
record, one pooled Huber step from the genesis weights, and a balanced reduction.
The pipeline books the reference weights so that out-of-order cuts, concurrent
resumes, and service restarts all converge to the same numbers as a single run.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple

from epoxy_vac_degas.bubble_ratio_norm.service import BubbleRatioNormService
from epoxy_vac_degas.chamber_vac_intake.contracts import ChamberRecord
from epoxy_vac_degas.cavity_alignment.contracts import (
    AlignmentConfig,
    AlignmentVerdict,
    CavityAlignmentError,
    SingleRunReference,
    weights_max_abs_diff,
)
from epoxy_vac_degas.degas_grad_step.contracts import GradStepConfig, VoidRateWeights
from epoxy_vac_degas.degas_grad_step.service import DegasGradStepService
from epoxy_vac_degas.potting_shard_sum.contracts import ShardAggregate
from epoxy_vac_degas.potting_shard_sum.service import PottingShardSumService


class CanonicalRecordBook:
    """Batch-keyed canonical accepted-record book surviving service restarts.

    Records are kept per committed batch (not globally deduplicated) so the book
    reproduces the ledger's multiset account, including legitimate retransmit
    batches; rollback and late retraction remove the corresponding batch pages.
    """

    def __init__(self, batches: Optional[Mapping[str, Sequence[ChamberRecord]]] = None) -> None:
        self._batches: Dict[str, Tuple[ChamberRecord, ...]] = {}
        if batches:
            for batch_key, records in batches.items():
                self.add_batch(str(batch_key), tuple(records))

    def add_batch(self, batch_key: str, records: Sequence[ChamberRecord]) -> None:
        """Register one committed batch's accepted records (idempotent per key)."""
        if batch_key in self._batches:
            return
        self._batches[batch_key] = tuple(records)

    def remove_batch(self, batch_key: str) -> bool:
        """Drop a batch page (late retraction / rollback pruning)."""
        return self._batches.pop(batch_key, None) is not None

    def batch_keys(self) -> Tuple[str, ...]:
        return tuple(sorted(self._batches.keys()))

    def batch_count(self) -> int:
        return len(self._batches)

    def record_count(self) -> int:
        return sum(len(records) for records in self._batches.values())

    def records_for(self, batch_key: str) -> Tuple[ChamberRecord, ...]:
        return self._batches.get(batch_key, ())

    def all_records(self) -> Tuple[ChamberRecord, ...]:
        """Flatten pages in deterministic batch-key order; reduction is order-free."""
        flattened: list[ChamberRecord] = []
        for batch_key in sorted(self._batches):
            flattened.extend(self._batches[batch_key])
        return tuple(flattened)

    def to_ledger_payload(self) -> Dict[str, list[Dict[str, Any]]]:
        """Serialize all pages for SQLite persistence."""
        return {
            key: [rec.to_dict() for rec in records]
            for key, records in sorted(self._batches.items())
        }

    @classmethod
    def from_ledger_payload(
        cls, raw_by_batch: Mapping[str, Sequence[Mapping[str, Any]]]
    ) -> "CanonicalRecordBook":
        """Rebuild the book from ``chamber_batch_records`` JSON rows."""
        batches: Dict[str, Tuple[ChamberRecord, ...]] = {}
        for batch_key, rows in raw_by_batch.items():
            batches[str(batch_key)] = tuple(ChamberRecord.from_dict(dict(row)) for row in rows)
        return cls(batches=batches)


class CavityAlignmentGate:
    """Builds the whole-cavity single-run reference and verdicts against candidates."""

    def __init__(
        self,
        config: AlignmentConfig | None = None,
        norm: BubbleRatioNormService | None = None,
        reducer: PottingShardSumService | None = None,
        grad_config: GradStepConfig | None = None,
    ) -> None:
        self._config = config or AlignmentConfig()
        # Private collaborators: fitting the reference must never mutate the
        # pipeline's active scaling profile or optimizer state.
        self._norm = norm or BubbleRatioNormService()
        self._reducer = reducer or PottingShardSumService()
        self._grad_config = grad_config or GradStepConfig()

    @property
    def config(self) -> AlignmentConfig:
        return self._config

    def build_single_run_reference(
        self,
        records: Sequence[ChamberRecord],
        target_epoch: int = 1,
        scope: str = "line",
        chamber_weights: Optional[Mapping[str, Decimal]] = None,
    ) -> SingleRunReference:
        """Run the canonical one-shot whole-cavity estimation over ``records``."""
        records = tuple(records)
        zero = Decimal("0")
        if not records:
            weights = VoidRateWeights(int(target_epoch), 1, (zero, zero, zero, zero), zero)
            return SingleRunReference(
                scope=scope, record_count=0, profile_count=0,
                multiset_checksum=self._reducer.empty_aggregate().multiset_checksum,
                quantized_means=self._reducer.quantize_means(self._reducer.empty_aggregate()),
                mean_gradient=(str(zero),) * 5, mean_huber_loss="0", effective_lr="0.05",
                weights=weights,
            )

        profile = self._norm.fit_profile(records, epoch_id=int(target_epoch))
        aggregate = self._reducer.reduce_records(records)
        standardized = self._norm.standardize_records(records, profile=profile)

        reference_grad = DegasGradStepService(config=self._grad_config)
        reference_grad.stage_micro_batch(
            standardized,
            batch_epoch=0,
            batch_key=f"whole-cavity-single-run:{scope}",
            chamber_weights=dict(chamber_weights) if chamber_weights is not None else None,
        )
        step = reference_grad.apply_staged_step(
            expected_epoch=0, next_epoch=int(target_epoch)
        )
        return SingleRunReference(
            scope=scope,
            record_count=len(records),
            profile_count=profile.count,
            multiset_checksum=aggregate.multiset_checksum,
            quantized_means=self._reducer.quantize_means(aggregate),
            mean_gradient=tuple(str(g) for g in step.mean_gradient),
            mean_huber_loss=str(step.mean_huber_loss),
            effective_lr=str(step.effective_lr),
            weights=step.updated_weights,
        )

    def verdict_for_booking(
        self,
        *,
        scope: str,
        candidate_aggregate: ShardAggregate,
        candidate_weights: VoidRateWeights | Mapping[str, Any],
        candidate_gradient: Optional[Sequence[Decimal]] = None,
        reference: SingleRunReference,
        reconciled: bool,
        candidate_count: Optional[int] = None,
    ) -> AlignmentVerdict:
        """Compare an incremental candidate with the canonical reference."""
        checksum_match = candidate_aggregate.multiset_checksum == reference.multiset_checksum
        count = candidate_aggregate.count if candidate_count is None else int(candidate_count)
        count_match = count == reference.record_count
        max_w_diff = weights_max_abs_diff(candidate_weights, reference.weights)

        max_g_diff = Decimal("0")
        if candidate_gradient is not None:
            ref_grad = tuple(Decimal(g) for g in reference.mean_gradient)
            cand_grad = tuple(candidate_gradient)
            max_g_diff = max(
                (abs(cand_grad[i] - ref_grad[i]) for i in range(min(5, len(ref_grad), len(cand_grad)))),
                default=Decimal("0"),
            )

        incremental_aligned = max_w_diff <= self._config.weight_tolerance
        # The booked estimate is the canonical reference whenever the pipeline
        # reconciles; otherwise the candidate itself must already match.
        booked_aligned = (
            True if reconciled else incremental_aligned
        ) and checksum_match and count_match
        basis = (
            f"whole_cavity_single_run:scope={scope}|records={reference.record_count}|"
            f"checksum={reference.multiset_checksum[:16]}|anchor_median_of_three=34d|"
            f"pooled_huber_step=1|reconciled={int(reconciled)}"
        )
        return AlignmentVerdict(
            scope=scope,
            record_count=reference.record_count,
            candidate_count=count,
            aggregate_checksum_match=checksum_match,
            aggregate_count_match=count_match,
            max_weight_abs_diff=str(max_w_diff.quantize(self._config.quantize_scale)),
            max_gradient_abs_diff=str(max_g_diff.quantize(self._config.quantize_scale)),
            incremental_weights_aligned=incremental_aligned,
            booked_weights_aligned=bool(booked_aligned),
            reconciled_to_single_run=bool(reconciled),
            basis=basis,
            reference=reference,
            candidate_weights=(
                candidate_weights.to_dict()
                if isinstance(candidate_weights, VoidRateWeights)
                else dict(candidate_weights)
            ),
            details={
                "weight_tolerance": str(self._config.weight_tolerance),
                "gradient_tolerance": str(self._config.gradient_tolerance),
                "strict": self._config.strict,
            },
        )

    def assert_aligned(self, verdict: AlignmentVerdict) -> None:
        """Strict gate: raise when the booked estimate is not single-run aligned."""
        if not verdict.aligned:
            raise CavityAlignmentError(
                f"Cavity estimate not aligned to whole-cavity single run: "
                f"checksum_match={verdict.aggregate_checksum_match}, "
                f"count_match={verdict.aggregate_count_match}, "
                f"max_weight_abs_diff={verdict.max_weight_abs_diff}"
            )


__all__ = [
    "AlignmentConfig",
    "AlignmentVerdict",
    "CanonicalRecordBook",
    "CavityAlignmentError",
    "CavityAlignmentGate",
    "SingleRunReference",
    "weights_max_abs_diff",
]
