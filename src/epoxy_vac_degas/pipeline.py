"""End-to-end orchestration pipeline wiring intake, scaling, reduction, alignment, and WAL ledger.

The commit entry point (:meth:`VacuumDegasPipeline.commit_batch`) remains the single
chamber submission door used by the HTTP API and CLI.  Before a bubble estimate is
booked it is reconciled against a whole-cavity single-run reference rebuilt from the
restart-safe canonical record book.  Zero-accepted (empty/dummy) tray retransmits are
never written to the formal ledger.  Cross-chamber coalescing is decided by the
deterministic viscosity-gap planner and every verdict is persisted as ledger evidence.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import threading
import time
from typing import Any, Dict, List, Optional, Sequence

from epoxy_vac_degas.bubble_ratio_norm.contracts import ChamberScaleProfile, NormConfig
from epoxy_vac_degas.bubble_ratio_norm.service import BubbleRatioNormService
from epoxy_vac_degas.cavity_alignment.contracts import AlignmentConfig
from epoxy_vac_degas.cavity_alignment.service import CanonicalRecordBook, CavityAlignmentGate
from epoxy_vac_degas.chamber_vac_intake.contracts import ChamberRecord, ChamberSample, IntakeConfig
from epoxy_vac_degas.chamber_vac_intake.service import ChamberVacIntakeService
from epoxy_vac_degas.cross_chamber_merge.contracts import (
    DECISION_SPLIT,
    POLICY_AUTO,
    CrossChamberMergeConfig,
    CrossChamberMergePlan,
)
from epoxy_vac_degas.cross_chamber_merge.service import CrossChamberBatchPlanner
from epoxy_vac_degas.degas_grad_step.contracts import GradStepConfig, VoidRateWeights
from epoxy_vac_degas.degas_grad_step.service import DegasGradStepService
from epoxy_vac_degas.degas_parity_probe.contracts import ParityReport
from epoxy_vac_degas.degas_parity_probe.service import DegasParityProbeService
from epoxy_vac_degas.pinhole_drift_fence.contracts import DriftFenceConfig, DriftFenceState
from epoxy_vac_degas.pinhole_drift_fence.service import PinholeDriftFenceService
from epoxy_vac_degas.potting_shard_sum.contracts import ReducerConfig, ShardAggregate
from epoxy_vac_degas.potting_shard_sum.service import PottingShardSumService
from epoxy_vac_degas.resin_epoch_db.contracts import EpochSnapshot, LedgerConfig
from epoxy_vac_degas.resin_epoch_db.service import ResinEpochDbService


@dataclass(frozen=True)
class PipelineConfig:
    """Unified configuration for the epoxy vacuum degassing pipeline."""

    db_path: str = ":memory:"
    num_shards: int = 4
    default_formulation_rev: str = "epx-v1"
    cross_chamber_gap_abs_mpas: str = "800.0"
    cross_chamber_gap_rel: str = "0.15"
    cross_chamber_policy: str = POLICY_AUTO
    alignment_weight_tolerance: str = "0.000001"

    @classmethod
    def from_defaults_file(cls, path: Path, db_path: str = ":memory:") -> "PipelineConfig":
        """Load pipeline defaults from config/defaults.json."""
        raw = json.loads(path.read_text(encoding="utf-8"))
        return cls(
            db_path=db_path,
            num_shards=int(raw.get("num_shards", 4)),
            default_formulation_rev=str(raw.get("default_formulation_rev", "epx-v1")),
            cross_chamber_gap_abs_mpas=str(
                raw.get("cross_chamber_viscosity_gap_mpas", "800.0")
            ),
            cross_chamber_gap_rel=str(raw.get("cross_chamber_viscosity_gap_rel", "0.15")),
            cross_chamber_policy=str(raw.get("cross_chamber_default_policy", POLICY_AUTO)),
            alignment_weight_tolerance=str(
                raw.get("alignment_weight_tolerance", "0.000001")
            ),
        )


class VacuumDegasPipeline:
    """Coordinated multi-module vacuum potting degassing aggregation pipeline."""

    def __init__(self, config: PipelineConfig | None = None) -> None:
        self._config = config or PipelineConfig()
        # Serialize the read-compute-write-restore commit sequence so threaded
        # HTTP resumes / parallel chamber submissions cannot clobber shared state.
        self._lock = threading.RLock()
        self.intake = ChamberVacIntakeService(IntakeConfig(num_shards=self._config.num_shards))
        self.norm = BubbleRatioNormService(NormConfig())
        self.reducer = PottingShardSumService(ReducerConfig())
        self.grad = DegasGradStepService(GradStepConfig())
        self.drift = PinholeDriftFenceService(
            DriftFenceConfig(default_formulation_rev=self._config.default_formulation_rev)
        )
        self.ledger = ResinEpochDbService(LedgerConfig(db_path=self._config.db_path))
        self.probe = DegasParityProbeService(num_shards=self._config.num_shards)
        merge_config = CrossChamberMergeConfig(
            viscosity_gap_abs_mpas=Decimal(self._config.cross_chamber_gap_abs_mpas),
            viscosity_gap_rel=Decimal(self._config.cross_chamber_gap_rel),
        )
        self.merge_planner = CrossChamberBatchPlanner(merge_config)
        # Attribute aliases for callers that name the component by its domain.
        self.cross_chamber_planner = self.merge_planner
        self.cross_chamber_merge_planner = self.merge_planner
        align_config = AlignmentConfig(
            weight_tolerance=Decimal(self._config.alignment_weight_tolerance),
            gradient_tolerance=Decimal(self._config.alignment_weight_tolerance),
        )
        self.alignment_gate = CavityAlignmentGate(config=align_config)
        self.alignment_service = self.alignment_gate
        self._canonical_book = CanonicalRecordBook()
        self._last_alignment: Optional[Dict[str, object]] = None
        self._active_aggregate: ShardAggregate = self.reducer.empty_aggregate()
        self._bootstrap_state()

    def _bootstrap_state(self) -> None:
        genesis = EpochSnapshot(
            epoch_id=0,
            formulation_rev=self._config.default_formulation_rev,
            weights_state=self.grad.weights.to_dict(),
            scale_state=self.norm.empty_profile(epoch_id=0).to_dict(),
            aggregate_state=self.reducer.empty_aggregate().to_dict(),
            drift_state=self.drift.state.to_dict(),
            status="active",
            created_at_ms=int(time.time() * 1000),
        )
        self.ledger.ensure_genesis_epoch(genesis)
        live_epoch = self.ledger.current_active_epoch()
        snap = self.ledger.get_epoch_snapshot(live_epoch)
        if snap is not None:
            self._restore_from_snapshot(snap)
        # Rebuild the restart-safe canonical record book from persisted batch pages.
        pages = self.ledger.load_all_batch_record_dicts()
        self._canonical_book = CanonicalRecordBook.from_ledger_payload(pages)

    def _restore_from_snapshot(self, snapshot: EpochSnapshot) -> int:
        restored_profile = ChamberScaleProfile.from_dict(snapshot.scale_state)
        restored_weights = VoidRateWeights.from_dict(snapshot.weights_state)
        restored_agg = ShardAggregate.from_dict(snapshot.aggregate_state)
        restored_drift = DriftFenceState.from_dict(snapshot.drift_state)

        self.norm.set_active_profile(restored_profile)
        wiped_staged = self.grad.rollback_to_epoch(restored_weights)
        self.drift.reset_for_rollback(restored_drift)
        self._active_aggregate = restored_agg
        return wiped_staged

    def close(self) -> None:
        """Close backing SQLite WAL connection cleanly."""
        with self._lock:
            self.ledger.close()

    @property
    def active_epoch(self) -> int:
        """Return currently active epoch from the WAL ledger."""
        with self._lock:
            return self.ledger.current_active_epoch()

    @property
    def canonical_book(self) -> CanonicalRecordBook:
        """Canonical accepted-record book used by the alignment gate."""
        return self._canonical_book

    def _batch_payload_digest(
        self, batch_agg: ShardAggregate, formulation_rev: str, cutoff_ts_ms: int
    ) -> str:
        token = f"{formulation_rev}|{cutoff_ts_ms}|{batch_agg.count}|{batch_agg.multiset_checksum}"
        return hashlib.sha256(token.encode("utf-8")).hexdigest()[:32]

    def _resolve_cutoff(
        self, samples: Sequence[ChamberSample], cutoff_ts_ms: Optional[int]
    ) -> int:
        if cutoff_ts_ms is not None:
            return int(cutoff_ts_ms)
        return max((s.cycle_ts_ms for s in samples), default=0)

    def _resolve_plan_config(
        self,
        gap_abs_mpas: Optional[Decimal | str | float],
        gap_rel: Optional[Decimal | str | float],
    ) -> CrossChamberMergeConfig:
        return self.merge_planner.config.with_overrides(
            gap_abs_mpas=gap_abs_mpas, gap_rel=gap_rel
        )

    @staticmethod
    def _decision_payload(
        plan: CrossChamberMergePlan, batch_key: str, epoch_id: int, record_count: int
    ) -> Dict[str, Any]:
        return {
            "batch_key": batch_key,
            "epoch_id": int(epoch_id),
            "decision": plan.decision,
            "policy": plan.policy,
            "bays": list(plan.bays),
            "metrics": {
                "record_count": int(record_count),
                "gap_abs_mpas": plan.gap_abs_mpas,
                "gap_rel": plan.gap_rel,
            },
            "thresholds": {
                "viscosity_gap_abs_mpas": plan.threshold_abs_mpas,
                "viscosity_gap_rel": plan.threshold_rel,
            },
            "homogeneous_groups": [list(group) for group in plan.homogeneous_groups],
            "reasons": list(plan.reasons),
            "basis": plan.basis,
            "created_at_ms": int(time.time() * 1000),
        }

    def _empty_tray_response(
        self, batch_key: str, intake_rep: Any, form_rev: str
    ) -> Dict[str, object]:
        """Build the no-book result for a batch whose every tray was filtered.

        Empty/dummy tray retransmits (``is_dummy_tray`` or ``tray_mask <= 0``,
        future/non-finite/sentinel rows) never create a commit row, advance the
        epoch, move weights/profile/aggregate, or write merge evidence.
        """
        reasons = sorted({item.reason for item in intake_rep.rejected})
        return {
            "status": "ignored_empty_tray",
            "booked": False,
            "empty_tray": True,
            "skipped": True,
            "replayed": False,
            "batch_key": batch_key,
            "epoch_id": self.ledger.current_active_epoch(),
            "payload_digest": None,
            "formulation_rev": form_rev,
            "accepted_count": 0,
            "rejected_count": len(intake_rep.rejected),
            "dropped_dummy_count": intake_rep.dropped_dummy_count,
            "dropped_future_count": intake_rep.dropped_future_count,
            "dropped_non_finite_count": intake_rep.dropped_non_finite_count,
            "dropped_duplicate_count": intake_rep.dropped_duplicate_count,
            "ignore_reasons": reasons,
            "quarantined_chambers": list(self.drift.state.quarantined_chambers),
            "mean_huber_loss": "0",
            "weights": self.grad.weights.to_dict(),
            "alignment": None,
            "merge_decision": None,
            "message": "empty_or_masked_tray_not_entered_into_official_ledger",
        }

    def commit_batch(
        self,
        samples: Sequence[ChamberSample],
        batch_key: str,
        expected_epoch: Optional[int] = None,
        cutoff_ts_ms: Optional[int] = None,
        formulation_rev: Optional[str] = None,
        merge_policy: Optional[str] = None,
        viscosity_gap_abs_mpas: Optional[Decimal | str | float] = None,
        viscosity_gap_rel: Optional[Decimal | str | float] = None,
    ) -> Dict[str, object]:
        """Ingest, filter, plan cross-chamber coalescing, align, and persist epoch.

        The chamber commit entry is the only public submission door.  A payload with
        zero accepted records is acknowledged but never booked.  In ``auto`` policy a
        large viscosity spread splits the payload into viscosity-homogeneous sub
        batches; otherwise the whole multi-chamber payload is coalesced as one batch.
        Every booked estimate is reconciled to the whole-cavity single-run reference
        before the WAL transaction commits.
        """
        with self._lock:
            live_epoch = self.ledger.current_active_epoch()
            exp_ep = live_epoch if expected_epoch is None else int(expected_epoch)
            form_rev = formulation_rev or self.drift.state.formulation_rev
            cutoff = self._resolve_cutoff(samples, cutoff_ts_ms)
            policy = str(merge_policy or self._config.cross_chamber_policy or POLICY_AUTO)
            plan_config = self._resolve_plan_config(
                viscosity_gap_abs_mpas, viscosity_gap_rel
            )

            # Formulation fencing happens before any statistical fitting/write.
            self.drift.verify_formulation(form_rev)
            intake_rep = self.intake.ingest_batch(samples, cutoff_ts_ms=cutoff)

            if not intake_rep.accepted:
                return self._empty_tray_response(batch_key, intake_rep, form_rev)

            plan = self.merge_planner.plan_records(
                intake_rep.accepted, policy=policy, config=plan_config
            )

            if plan.decision == DECISION_SPLIT and len(plan.homogeneous_groups) > 1:
                return self._commit_viscosity_split(
                    intake_rep=intake_rep,
                    plan=plan,
                    plan_config=plan_config,
                    batch_key=batch_key,
                    expected_epoch=exp_ep,
                    form_rev=form_rev,
                    cutoff=cutoff,
                )

            return self._book_accepted_batch(
                batch_records=intake_rep.accepted,
                intake_report=intake_rep,
                batch_key=batch_key,
                expected_epoch=exp_ep,
                form_rev=form_rev,
                cutoff=cutoff,
                plan=plan,
            )

    def _commit_viscosity_split(
        self,
        *,
        intake_rep: Any,
        plan: CrossChamberMergePlan,
        plan_config: CrossChamberMergeConfig,
        batch_key: str,
        expected_epoch: int,
        form_rev: str,
        cutoff: int,
    ) -> Dict[str, object]:
        """Book viscosity-homogeneous groups as separate batches to prevent cross-talk."""
        bay_to_group: Dict[str, int] = {}
        for idx, group in enumerate(plan.homogeneous_groups):
            for bay in group:
                bay_to_group[bay] = idx

        grouped: Dict[int, List[ChamberRecord]] = {
            idx: [] for idx in range(len(plan.homogeneous_groups))
        }
        for record in intake_rep.accepted:
            grouped[bay_to_group.get(record.chamber_bay, 0)].append(record)

        sub_commits: List[Dict[str, object]] = []
        first_expected: Optional[int] = int(expected_epoch)
        for idx in sorted(grouped):
            group_records = tuple(grouped[idx])
            if not group_records:
                continue
            group_bays = tuple(sorted({r.chamber_bay for r in group_records}))
            sub_key = f"{batch_key}__visc-group{idx}"
            sub_plan = self.merge_planner.plan_records(
                group_records, policy=POLICY_AUTO, config=plan_config
            )
            sub_result = self._book_accepted_batch(
                batch_records=group_records,
                intake_report=intake_rep,
                batch_key=sub_key,
                expected_epoch=first_expected,
                form_rev=form_rev,
                cutoff=cutoff,
                plan=sub_plan,
            )
            first_expected = None
            sub_commits.append(
                {
                    "batch_key": sub_result["batch_key"],
                    "epoch_id": sub_result["epoch_id"],
                    "status": sub_result["status"],
                    "replayed": sub_result["replayed"],
                    "group_bays": list(group_bays),
                    "accepted_count": sub_result["accepted_count"],
                    "merge_decision": sub_result["merge_decision"]["decision"],
                    "alignment_aligned": sub_result["alignment"]["aligned"]
                    if sub_result.get("alignment")
                    else None,
                }
            )

        outer_payload = self._decision_payload(
            plan, batch_key, self.ledger.current_active_epoch(), len(intake_rep.accepted)
        )
        # The outer key is the request identity; keep one immutable-ish evidence row
        # describing why the system chose not to coalesce this payload.
        self.ledger.insert_merge_decision(outer_payload)

        last = sub_commits[-1] if sub_commits else {}
        all_replayed = bool(sub_commits) and all(item["replayed"] for item in sub_commits)
        return {
            "status": "replayed" if all_replayed else "committed_split",
            "booked": not all_replayed,
            "split": True,
            "batch_key": batch_key,
            "epoch_id": last.get("epoch_id"),
            "payload_digest": None,
            "accepted_count": len(intake_rep.accepted),
            "rejected_count": len(intake_rep.rejected),
            "dropped_dummy_count": intake_rep.dropped_dummy_count,
            "dropped_future_count": intake_rep.dropped_future_count,
            "dropped_non_finite_count": intake_rep.dropped_non_finite_count,
            "dropped_duplicate_count": intake_rep.dropped_duplicate_count,
            "quarantined_chambers": list(self.drift.state.quarantined_chambers),
            "mean_huber_loss": "0",
            "weights": self.grad.weights.to_dict(),
            "alignment": self._last_alignment,
            "alignment_report": self._last_alignment,
            "merge_decision": plan.to_dict(),
            "cross_chamber_merge_decision": plan.to_dict(),
            "sub_commits": sub_commits,
        }

    def _book_accepted_batch(
        self,
        *,
        batch_records: Sequence[ChamberRecord],
        intake_report: Any,
        batch_key: str,
        expected_epoch: Optional[int],
        form_rev: str,
        cutoff: int,
        plan: CrossChamberMergePlan,
    ) -> Dict[str, object]:
        """Reduce, align to the whole-cavity reference, and atomically book one batch."""
        live_epoch = self.ledger.current_active_epoch()
        exp_ep = live_epoch if expected_epoch is None else int(expected_epoch)
        next_epoch = live_epoch + 1

        batch_agg = self.reducer.reduce_records(batch_records)
        payload_digest = self._batch_payload_digest(batch_agg, form_rev, cutoff)

        prior_snapshot = self.ledger.get_epoch_snapshot(live_epoch)
        batch_profile = self.norm.fit_profile(batch_records, epoch_id=next_epoch)
        merged_profile = self.norm.merge_profiles(
            self.norm.active_profile, batch_profile, epoch_id=next_epoch
        )
        candidate_agg = self.reducer.merge_aggregates(
            [self._active_aggregate, batch_agg]
        )
        drift_assess = self.drift.assess_aggregate(
            candidate_agg, epoch_id=next_epoch, formulation_rev=form_rev
        )

        # Incremental micro-batch step on the live optimizer: preserves the
        # streaming Huber path and provides the candidate for the alignment gate.
        std_records = self.norm.standardize_records(
            batch_records, profile=merged_profile
        )
        self.grad.stage_micro_batch(
            std_records,
            batch_epoch=self.grad.active_epoch,
            batch_key=batch_key,
            chamber_weights=drift_assess.active_weights,
        )
        step_rep = self.grad.apply_staged_step(
            expected_epoch=self.grad.active_epoch, next_epoch=next_epoch
        )

        # Pre-booking alignment: canonical whole-cavity single-run reference over
        # every active canonical page plus this batch.  The booked estimate is the
        # reference (reconciliation), making cuts/order/restart irrelevant.
        canonical_records = self._canonical_book.all_records() + tuple(batch_records)
        reference = self.alignment_gate.build_single_run_reference(
            canonical_records,
            target_epoch=next_epoch,
            scope="line",
            chamber_weights=drift_assess.active_weights,
        )
        incremental_diff = self._max_weight_diff(
            step_rep.updated_weights, reference.weights
        )
        reconciled = incremental_diff > self.alignment_gate.config.weight_tolerance
        verdict = self.alignment_gate.verdict_for_booking(
            scope="line",
            candidate_aggregate=candidate_agg,
            candidate_weights=step_rep.updated_weights,
            candidate_gradient=step_rep.mean_gradient,
            reference=reference,
            reconciled=reconciled,
        )
        booked_weights = reference.weights

        decision_payload = self._decision_payload(
            plan, batch_key, next_epoch, len(batch_records)
        )
        next_snapshot = EpochSnapshot(
            epoch_id=next_epoch,
            formulation_rev=form_rev,
            weights_state=booked_weights.to_dict(),
            scale_state=merged_profile.to_dict(),
            aggregate_state=candidate_agg.to_dict(),
            drift_state=self.drift.state.to_dict(),
            status="active",
            created_at_ms=int(time.time() * 1000),
        )
        bays = sorted(batch_agg.bay_summaries.keys())
        try:
            outcome = self.ledger.commit_batch_epoch(
                batch_key=batch_key,
                expected_epoch=exp_ep,
                payload_digest=payload_digest,
                sample_count=batch_agg.count,
                chamber_bays=bays,
                batch_aggregate_state=batch_agg.to_dict(),
                next_snapshot=next_snapshot,
                record_payloads=[record.to_dict() for record in batch_records],
                decision_payload=decision_payload,
            )
        except Exception:
            if prior_snapshot is not None:
                self._restore_from_snapshot(prior_snapshot)
            raise

        if outcome.replayed:
            if prior_snapshot is not None:
                self._restore_from_snapshot(prior_snapshot)
            return {
                "status": outcome.status,
                "replayed": True,
                "batch_key": outcome.batch_key,
                "epoch_id": outcome.epoch_id,
                "payload_digest": outcome.payload_digest,
                "accepted_count": len(batch_records),
                "rejected_count": len(intake_report.rejected),
                "quarantined_chambers": list(drift_assess.quarantined_chambers),
                "mean_huber_loss": str(step_rep.mean_huber_loss),
                "weights": self.grad.weights.to_dict(),
                "alignment": None,
                "merge_decision": plan.to_dict(),
                "booked": False,
            }

        self.norm.set_active_profile(merged_profile)
        self._active_aggregate = candidate_agg
        self.grad.adopt_weights(booked_weights)
        self._canonical_book.add_batch(batch_key, tuple(batch_records))
        self._last_alignment = verdict.to_dict()

        return {
            "status": outcome.status,
            "replayed": outcome.replayed,
            "batch_key": outcome.batch_key,
            "epoch_id": outcome.epoch_id,
            "payload_digest": outcome.payload_digest,
            "accepted_count": len(batch_records),
            "rejected_count": len(intake_report.rejected),
            "dropped_dummy_count": intake_report.dropped_dummy_count,
            "dropped_future_count": intake_report.dropped_future_count,
            "dropped_non_finite_count": intake_report.dropped_non_finite_count,
            "dropped_duplicate_count": intake_report.dropped_duplicate_count,
            "quarantined_chambers": list(drift_assess.quarantined_chambers),
            "mean_huber_loss": str(reference.mean_huber_loss),
            "incremental_mean_huber_loss": str(step_rep.mean_huber_loss),
            "weights": booked_weights.to_dict(),
            "alignment": verdict.to_dict(),
            "alignment_report": verdict.to_dict(),
            "merge_decision": plan.to_dict(),
            "cross_chamber_merge_decision": plan.to_dict(),
            "booked": True,
        }

    @staticmethod
    def _max_weight_diff(
        candidate: VoidRateWeights, reference: VoidRateWeights
    ) -> Decimal:
        diffs = [
            abs(candidate.feature_weights[i] - reference.feature_weights[i])
            for i in range(4)
        ] + [abs(candidate.bias - reference.bias)]
        return max(diffs)

    def plan_cross_chamber_merge(
        self,
        samples: Sequence[ChamberSample],
        merge_policy: Optional[str] = None,
        viscosity_gap_abs_mpas: Optional[Decimal | str | float] = None,
        viscosity_gap_rel: Optional[Decimal | str | float] = None,
    ) -> Dict[str, object]:
        """Dry-run the adaptive cross-chamber planner through the same intake filter."""
        with self._lock:
            cutoff = self._resolve_cutoff(samples, None)
            report = self.intake.ingest_batch(samples, cutoff_ts_ms=cutoff)
            config = self._resolve_plan_config(
                viscosity_gap_abs_mpas, viscosity_gap_rel
            )
            plan = self.merge_planner.plan_records(
                report.accepted,
                policy=str(merge_policy or self._config.cross_chamber_policy or POLICY_AUTO),
                config=config,
            )
            return {
                "plan": plan.to_dict(),
                "accepted_count": len(report.accepted),
                "rejected_count": len(report.rejected),
                "dropped_dummy_count": report.dropped_dummy_count,
            }

    def get_alignment_audit(self) -> Dict[str, object]:
        """Recompute the whole-cavity single-run reference and audit the live booking.

        This is the restart-verification entry: after reopening a file-backed ledger
        the restored weights/aggregate are compared against a fresh single run over
        the persisted canonical record book.
        """
        with self._lock:
            records = self._canonical_book.all_records()
            live_epoch = self.ledger.current_active_epoch()
            chamber_weights = self.drift.state.chamber_weights or None
            reference = self.alignment_gate.build_single_run_reference(
                records,
                target_epoch=live_epoch,
                scope="line",
                chamber_weights=chamber_weights,
            )
            verdict = self.alignment_gate.verdict_for_booking(
                scope="line",
                candidate_aggregate=self._active_aggregate,
                candidate_weights=self.grad.weights,
                reference=reference,
                reconciled=False,
            )
            return verdict.to_dict()

    def retract_chamber_batch(
        self, batch_key: str, chamber_bay: str, reason: str
    ) -> Dict[str, object]:
        """Revoke a committed batch, subtract its delta, and re-align surviving cavity."""
        with self._lock:
            commit_rec, rev_entry = self.ledger.revoke_chamber_batch(
                batch_key=batch_key, chamber_bay=chamber_bay, reason=reason
            )
            retracted_agg = ShardAggregate.from_dict(commit_rec.aggregate_state)
            ret_res = self.reducer.apply_retraction(
                self._active_aggregate, retracted_agg
            )
            updated_agg = ret_res.updated_aggregate
            self._active_aggregate = updated_agg
            self._canonical_book.remove_batch(batch_key)
            surviving = self._canonical_book.all_records()

            new_epoch = self.ledger.current_active_epoch() + 1
            form_rev = self.drift.state.formulation_rev
            surviving_profile = (
                self.norm.fit_profile(surviving, epoch_id=new_epoch)
                if surviving
                else self.norm.empty_profile(epoch_id=new_epoch)
            )
            drift_assess = self.drift.assess_aggregate(
                updated_agg, epoch_id=new_epoch, formulation_rev=form_rev
            )
            reference = self.alignment_gate.build_single_run_reference(
                surviving,
                target_epoch=new_epoch,
                scope="line",
                chamber_weights=drift_assess.active_weights,
            )
            verdict = self.alignment_gate.verdict_for_booking(
                scope="line",
                candidate_aggregate=updated_agg,
                candidate_weights=reference.weights,
                reference=reference,
                reconciled=False,
            )
            fresh_agg = (
                self.reducer.reduce_records(surviving)
                if surviving
                else self.reducer.empty_aggregate()
            )
            aggregate_single_run_parity = (
                fresh_agg.multiset_checksum == updated_agg.multiset_checksum
                and fresh_agg.count == updated_agg.count
            )

            next_snapshot = EpochSnapshot(
                epoch_id=new_epoch,
                formulation_rev=form_rev,
                weights_state=reference.weights.to_dict(),
                scale_state=surviving_profile.to_dict(),
                aggregate_state=updated_agg.to_dict(),
                drift_state=self.drift.state.to_dict(),
                status="active",
                created_at_ms=int(time.time() * 1000),
            )
            self.ledger.insert_epoch_snapshot(next_snapshot)
            self.norm.set_active_profile(surviving_profile)
            self.grad.adopt_weights(reference.weights)
            self._last_alignment = verdict.to_dict()

            return {
                "revocation_id": rev_entry.revocation_id,
                "batch_key": rev_entry.batch_key,
                "chamber_bay": rev_entry.chamber_bay,
                "reason": rev_entry.reason,
                "retracted_count": ret_res.retracted_count,
                "remaining_count": ret_res.remaining_count,
                "multiset_checksum": self._active_aggregate.multiset_checksum,
                "reconciled_epoch": new_epoch,
                "canonical_record_count": len(surviving),
                "aggregate_single_run_parity": aggregate_single_run_parity,
                "alignment": verdict.to_dict(),
            }

    def rollback_epoch(self, target_epoch: int) -> Dict[str, object]:
        """Atomically roll back ledger, scaler, gradient accumulator, drift gate, and book."""
        with self._lock:
            outcome = self.ledger.rollback_to_epoch(target_epoch)
            wiped_staged = self._restore_from_snapshot(outcome.restored_snapshot)
            pages = self.ledger.load_all_batch_record_dicts()
            self._canonical_book = CanonicalRecordBook.from_ledger_payload(pages)
            self._last_alignment = None
            return {
                "from_epoch": outcome.from_epoch,
                "to_epoch": outcome.to_epoch,
                "rolled_back_epochs": outcome.rolled_back_epochs,
                "rolled_back_commits": outcome.rolled_back_commits,
                "wiped_staged_samples": wiped_staged,
                "fence_generation": self.grad.fence_generation,
                "active_formulation_rev": self.drift.state.formulation_rev,
                "quarantined_chambers": list(self.drift.state.quarantined_chambers),
                "restored_weights": self.grad.weights.to_dict(),
                "canonical_record_count": self._canonical_book.record_count(),
            }

    def get_ledger_state(self) -> Dict[str, object]:
        """Return live WAL ledger state, checkpoints, commits, decisions, revocations."""
        with self._lock:
            active_ep = self.ledger.current_active_epoch()
            commits = self.ledger.list_commits(limit=50)
            revocations = self.ledger.list_revocations()
            decision_dicts = [d.to_dict() for d in self.ledger.list_merge_decisions(limit=200)]
            return {
                "active_epoch": active_ep,
                "journal_mode": self.ledger.journal_mode(),
                "formulation_rev": self.drift.state.formulation_rev,
                "active_sample_count": self._active_aggregate.count,
                "canonical_record_count": self._canonical_book.record_count(),
                "canonical_batch_count": self._canonical_book.batch_count(),
                "multiset_checksum": self._active_aggregate.multiset_checksum,
                "quantized_means": self.reducer.quantize_means(self._active_aggregate),
                "weights": self.grad.weights.to_dict(),
                "quarantined_chambers": list(self.drift.state.quarantined_chambers),
                "last_alignment": self._last_alignment,
                "alignment": self._last_alignment,
                "commits": [
                    {
                        "batch_key": c.batch_key,
                        "epoch_id": c.epoch_id,
                        "sample_count": c.sample_count,
                        "status": c.status,
                        "payload_digest": c.payload_digest,
                    }
                    for c in commits
                ],
                "merge_decisions": decision_dicts,
                "cross_chamber_merge_decisions": decision_dicts,
                "batch_merge_decisions": decision_dicts,
                "revocations": [
                    {
                        "revocation_id": r.revocation_id,
                        "batch_key": r.batch_key,
                        "chamber_bay": r.chamber_bay,
                        "reason": r.reason,
                    }
                    for r in revocations
                ],
            }

    def run_parity_check(
        self, samples: Sequence[ChamberSample], cutoff_ts_ms: int
    ) -> ParityReport:
        """Run six-mode numerical parity verification on supplied samples."""
        return self.probe.verify_six_modes(samples, cutoff_ts_ms=cutoff_ts_ms)

    # -- Compatibility aliases for the alignment / adaptive-merge surfaces ----

    def plan_merge(
        self,
        samples: Sequence[ChamberSample],
        merge_policy: Optional[str] = None,
        viscosity_gap_abs_mpas: Optional[Decimal | str | float] = None,
        viscosity_gap_rel: Optional[Decimal | str | float] = None,
    ) -> Dict[str, object]:
        """Alias for :meth:`plan_cross_chamber_merge`."""
        return self.plan_cross_chamber_merge(
            samples,
            merge_policy=merge_policy,
            viscosity_gap_abs_mpas=viscosity_gap_abs_mpas,
            viscosity_gap_rel=viscosity_gap_rel,
        )

    def align_cavity(self) -> Dict[str, object]:
        """Alias for :meth:`get_alignment_audit` (whole-cavity alignment re-check)."""
        return self.get_alignment_audit()

    def verify_restart_alignment(self) -> Dict[str, object]:
        """Alias for :meth:`get_alignment_audit` used after reopening a ledger."""
        return self.get_alignment_audit()
