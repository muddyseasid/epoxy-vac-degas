"""Acceptance tests for multi-cavity parallel ingestion:

- empty/dummy tray retransmits never enter the official ledger;
- out-of-order cuts / concurrent resumes converge to the whole-cavity single run;
- file-backed service restart restores the aligned bubble estimate;
- adaptive cross-chamber merge is decided by viscosity spread and evidenced in WAL;
- thousand-tray bench time/peak-memory stay inside the recorded baseline budget.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import threading
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

from epoxy_vac_degas.cli import main as cli_main
from epoxy_vac_degas.cross_chamber_merge import (
    CrossChamberBatchPlanner,
    CrossChamberMergeConfig,
)
from epoxy_vac_degas.chamber_vac_intake.contracts import ChamberSample
from epoxy_vac_degas.chamber_vac_intake.service import ChamberVacIntakeService
from epoxy_vac_degas.degas_parity_probe.service import (
    DegasParityProbeService,
    generate_synthetic_degas_samples,
)
from epoxy_vac_degas.http_api import DegasApiRouter
from epoxy_vac_degas.pipeline import PipelineConfig, VacuumDegasPipeline
from epoxy_vac_degas.potting_shard_sum.service import PottingShardSumService


def _coeff(weights: dict) -> tuple[tuple[str, ...], str]:
    return (tuple(weights["feature_weights"]), str(weights["bias"]))


def _dummy_empty_tray(bay: str = "BAY-D", ts: int = 1_700_000_001_000) -> ChamberSample:
    return ChamberSample(
        chamber_bay=bay, tray_slot="TRAY-EMPTY", sensor_id="SEN-EMPTY", cycle_ts_ms=ts,
        pressure_pa=120.0, viscosity_mpas=9500.0, hardener_ratio=0.32,
        mold_temp_c=58.0, void_rate_ppm=20.0, is_dummy_tray=True, tray_mask=1,
    )


def _high_viscosity_samples(count: int = 32, seed: int = 2611) -> list[ChamberSample]:
    samples = generate_synthetic_degas_samples(count=count, seed=seed)
    return [
        replace(s, viscosity_mpas=9800.0 + (s.cycle_ts_ms % 7) * 90.0)
        if s.chamber_bay == "BAY-D"
        else s
        for s in samples
    ]


class TestEmptyTrayNotBooked(unittest.TestCase):
    """An empty/dummy tray retransmit is acknowledged but never booked."""

    def test_dummy_only_batch_creates_no_commit_or_epoch(self) -> None:
        pipeline = VacuumDegasPipeline(PipelineConfig(db_path=":memory:"))
        try:
            samples = generate_synthetic_degas_samples(count=8, seed=1513)
            pipeline.commit_batch(
                samples, batch_key="real-1", expected_epoch=0,
                cutoff_ts_ms=samples[-1].cycle_ts_ms,
            )
            ledger_before = pipeline.get_ledger_state()
            epoch_before = ledger_before["active_epoch"]
            commits_before = len(ledger_before["commits"])

            result = pipeline.commit_batch(
                [_dummy_empty_tray()],
                batch_key="hv-empty-retry",
                cutoff_ts_ms=1_700_000_001_000,
            )
            self.assertEqual(result["status"], "ignored_empty_tray")
            self.assertFalse(result["booked"])
            self.assertEqual(result["accepted_count"], 0)
            self.assertEqual(result["dropped_dummy_count"], 1)
            self.assertIn("dummy_or_masked_tray", result["ignore_reasons"])

            ledger_after = pipeline.get_ledger_state()
            self.assertEqual(ledger_after["active_epoch"], epoch_before)
            self.assertEqual(len(ledger_after["commits"]), commits_before)
            self.assertFalse(
                any(c["batch_key"] == "hv-empty-retry" for c in ledger_after["commits"])
            )
            self.assertEqual(ledger_after["active_sample_count"], 8)

            # A literally empty sample list is the same empty-tray no-op.
            empty_list = pipeline.commit_batch([], batch_key="hv-empty-list", cutoff_ts_ms=1)
            self.assertEqual(empty_list["status"], "ignored_empty_tray")
            self.assertEqual(pipeline.get_ledger_state()["active_epoch"], epoch_before)
        finally:
            pipeline.close()

    def test_http_commit_entry_handles_empty_tray_without_ledger_row(self) -> None:
        pipeline = VacuumDegasPipeline(PipelineConfig(db_path=":memory:"))
        try:
            router = DegasApiRouter(pipeline)
            body = json.dumps(
                {"batch_key": "http-empty", "samples": [_dummy_empty_tray().__dict__]}
            ).encode()
            status, payload = router.dispatch("POST", "/api/v1/chambers/commit", body)
            self.assertEqual(status, 200)
            self.assertEqual(payload["status"], "ignored_empty_tray")
            self.assertFalse(payload["booked"])

            status_l, ledger = router.dispatch("GET", "/api/v1/chambers/ledger", b"")
            self.assertEqual(status_l, 200)
            self.assertEqual(ledger["active_epoch"], 0)
            self.assertEqual(ledger["commits"], [])

            body_empty = json.dumps({"batch_key": "http-empty-list", "samples": []}).encode()
            status_e, payload_e = router.dispatch(
                "POST", "/api/v1/chambers/commit", body_empty
            )
            self.assertEqual(status_e, 200)
            self.assertEqual(payload_e["status"], "ignored_empty_tray")

            body_missing = json.dumps({"batch_key": "no-samples"}).encode()
            status_m, _ = router.dispatch("POST", "/api/v1/chambers/commit", body_missing)
            self.assertEqual(status_m, 400)
        finally:
            pipeline.close()


class TestRestartAndOrderAlignment(unittest.TestCase):
    """Out-of-order cuts and restart must match a whole-cavity single run."""

    def test_shuffled_cuts_restart_match_single_run(self) -> None:
        samples = generate_synthetic_degas_samples(count=40, seed=1513)
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "line.sqlite3")
            pipeline = VacuumDegasPipeline(PipelineConfig(db_path=db_path))
            cuts = [samples[20:30], samples[0:10], samples[30:40], samples[10:20]]
            keys = ["shuf-3", "shuf-0", "shuf-4", "shuf-1"]
            for key, batch in zip(keys, cuts):
                result = pipeline.commit_batch(
                    batch, batch_key=key, cutoff_ts_ms=batch[-1].cycle_ts_ms
                )
                self.assertEqual(result["merge_decision"]["decision"], "merge")
                self.assertTrue(result["alignment"]["aligned"])
            pre_close = pipeline.get_ledger_state()
            pre_weights = pre_close["weights"]
            pipeline.close()

            # Simulate service restart against the same file-backed WAL ledger.
            restarted = VacuumDegasPipeline(PipelineConfig(db_path=db_path))
            try:
                audit = restarted.get_alignment_audit()
                self.assertTrue(audit["aligned"], msg=audit)
                self.assertEqual(Decimal(audit["max_weight_abs_diff"]), Decimal("0"))
                self.assertTrue(audit["aggregate_checksum_match"])
                self.assertEqual(audit["record_count"], 40)

                restarted_ledger = restarted.get_ledger_state()
                self.assertEqual(restarted_ledger["weights"], pre_weights)
                self.assertEqual(restarted_ledger["active_sample_count"], 40)
                self.assertEqual(restarted_ledger["canonical_record_count"], 40)
                checksum = restarted_ledger["multiset_checksum"]
                means = restarted_ledger["quantized_means"]
            finally:
                restarted.close()

            # Independent oracle: one whole-cavity commit on a fresh in-memory line.
            oracle = VacuumDegasPipeline(PipelineConfig(db_path=":memory:"))
            try:
                single = oracle.commit_batch(
                    samples, batch_key="whole-cavity-single-run",
                    cutoff_ts_ms=samples[-1].cycle_ts_ms,
                )
                self.assertTrue(single["alignment"]["aligned"])
                oracle_ledger = oracle.get_ledger_state()
                self.assertEqual(_coeff(oracle_ledger["weights"]), _coeff(pre_weights))
                self.assertEqual(oracle_ledger["quantized_means"], means)
                self.assertEqual(oracle_ledger["multiset_checksum"], checksum)
            finally:
                oracle.close()

    def test_cut_order_does_not_change_booked_estimate(self) -> None:
        samples = generate_synthetic_degas_samples(count=32, seed=2611)
        sequential = [samples[0:8], samples[8:16], samples[16:24], samples[24:32]]
        shuffled = [samples[24:32], samples[0:8], samples[16:24], samples[8:16]]
        pa = VacuumDegasPipeline(PipelineConfig(db_path=":memory:"))
        pb = VacuumDegasPipeline(PipelineConfig(db_path=":memory:"))
        try:
            for idx, batch in enumerate(sequential):
                pa.commit_batch(
                    batch, batch_key=f"seq-{idx}", cutoff_ts_ms=batch[-1].cycle_ts_ms
                )
            for idx, batch in enumerate(shuffled):
                pb.commit_batch(
                    batch, batch_key=f"shf-{idx}", cutoff_ts_ms=batch[-1].cycle_ts_ms
                )
            la, lb = pa.get_ledger_state(), pb.get_ledger_state()
            self.assertEqual(la["multiset_checksum"], lb["multiset_checksum"])
            self.assertEqual(la["quantized_means"], lb["quantized_means"])
            self.assertEqual(_coeff(la["weights"]), _coeff(lb["weights"]))
        finally:
            pa.close()
            pb.close()

    def test_concurrent_resume_commits_are_coherent(self) -> None:
        pipeline = VacuumDegasPipeline(PipelineConfig(db_path=":memory:"))
        try:
            router = DegasApiRouter(pipeline)
            base = generate_synthetic_degas_samples(count=40, seed=77)
            errors: list[tuple[int, str]] = []
            barrier = threading.Barrier(8)

            def worker(index: int) -> None:
                try:
                    barrier.wait(timeout=5)
                    batch = base[index * 5:(index + 1) * 5]
                    body = json.dumps(
                        {
                            "batch_key": f"conc-{index}",
                            "samples": [
                                {
                                    "chamber_bay": s.chamber_bay,
                                    "tray_slot": s.tray_slot,
                                    "sensor_id": s.sensor_id,
                                    "cycle_ts_ms": s.cycle_ts_ms,
                                    "pressure_pa": s.pressure_pa,
                                    "viscosity_mpas": s.viscosity_mpas,
                                    "hardener_ratio": s.hardener_ratio,
                                    "mold_temp_c": s.mold_temp_c,
                                    "void_rate_ppm": s.void_rate_ppm,
                                    "is_dummy_tray": s.is_dummy_tray,
                                    "tray_mask": s.tray_mask,
                                    "formulation_rev": s.formulation_rev,
                                }
                                for s in batch
                            ],
                        }
                    ).encode()
                    status, payload = router.dispatch(
                        "POST", "/api/v1/chambers/commit", body
                    )
                    if status != 200 or payload.get("status") != "committed":
                        errors.append((index, f"status={status} payload={payload}"))
                except Exception as exc:  # pragma: no cover - failure diagnostic
                    errors.append((index, f"{type(exc).__name__}: {exc}"))

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=10)
            self.assertEqual(errors, [])
            ledger = pipeline.get_ledger_state()
            self.assertEqual(ledger["active_epoch"], 8)
            self.assertEqual(len(ledger["commits"]), 8)
            self.assertEqual(ledger["active_sample_count"], 40)
            self.assertEqual(ledger["canonical_record_count"], 40)
            audit = pipeline.get_alignment_audit()
            self.assertTrue(audit["aligned"], msg=audit)
        finally:
            pipeline.close()

    def test_retraction_then_restart_aligns_to_survivors(self) -> None:
        samples = generate_synthetic_degas_samples(count=12, seed=55)
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "retract.sqlite3")
            pipeline = VacuumDegasPipeline(PipelineConfig(db_path=db_path))
            try:
                pipeline.commit_batch(
                    samples[:6], batch_key="b-keep", expected_epoch=0,
                    cutoff_ts_ms=samples[5].cycle_ts_ms,
                )
                pipeline.commit_batch(
                    samples[6:], batch_key="b-drop", expected_epoch=1,
                    cutoff_ts_ms=samples[-1].cycle_ts_ms,
                )
                ret = pipeline.retract_chamber_batch(
                    "b-drop", "BAY-C", "late_pinhole_qc_fail"
                )
                self.assertEqual(ret["retracted_count"], 6)
                self.assertEqual(ret["remaining_count"], 6)
                self.assertTrue(ret["aggregate_single_run_parity"])
            finally:
                pipeline.close()

            restarted = VacuumDegasPipeline(PipelineConfig(db_path=db_path))
            try:
                ledger = restarted.get_ledger_state()
                self.assertEqual(ledger["active_sample_count"], 6)
                self.assertEqual(ledger["canonical_record_count"], 6)
                audit = restarted.get_alignment_audit()
                self.assertTrue(audit["aligned"], msg=audit)
                self.assertEqual(Decimal(audit["max_weight_abs_diff"]), Decimal("0"))

                accepted = ChamberVacIntakeService().ingest_batch(
                    samples[:6], cutoff_ts_ms=samples[5].cycle_ts_ms
                ).accepted
                fresh = PottingShardSumService().reduce_records(accepted)
                self.assertEqual(ledger["multiset_checksum"], fresh.multiset_checksum)
            finally:
                restarted.close()

    def test_rollback_prunes_canonical_book_and_restart_stays_aligned(self) -> None:
        samples = generate_synthetic_degas_samples(count=16, seed=1513)
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "rollback.sqlite3")
            pipeline = VacuumDegasPipeline(PipelineConfig(db_path=db_path))
            try:
                pipeline.commit_batch(
                    samples[:8], batch_key="rb-1", expected_epoch=0,
                    cutoff_ts_ms=samples[7].cycle_ts_ms,
                )
                pipeline.commit_batch(
                    samples[8:], batch_key="rb-2", expected_epoch=1,
                    cutoff_ts_ms=samples[-1].cycle_ts_ms,
                )
                rb = pipeline.rollback_epoch(target_epoch=1)
                self.assertEqual(rb["to_epoch"], 1)
                self.assertEqual(rb["canonical_record_count"], 8)
                ledger = pipeline.get_ledger_state()
                self.assertEqual(ledger["active_epoch"], 1)
                self.assertEqual(ledger["canonical_record_count"], 8)
            finally:
                pipeline.close()

            restarted = VacuumDegasPipeline(PipelineConfig(db_path=db_path))
            try:
                audit = restarted.get_alignment_audit()
                self.assertTrue(audit["aligned"], msg=audit)
                ledger = restarted.get_ledger_state()
                self.assertEqual(ledger["active_epoch"], 1)
                self.assertEqual(ledger["canonical_record_count"], 8)
            finally:
                restarted.close()


class TestAdaptiveCrossChamberMerge(unittest.TestCase):
    """The system decides merge vs split from viscosity spread and records basis."""

    def test_planner_merges_homogeneous_and_splits_large_gap(self) -> None:
        planner = CrossChamberBatchPlanner(CrossChamberMergeConfig())
        homogeneous = planner.plan_viscosity(
            {"BAY-A": [4200.0, 4250.0, 4180.0], "BAY-B": [4210.0, 4230.0, 4200.0]}
        )
        self.assertEqual(homogeneous.decision, "merge")
        self.assertTrue(homogeneous.should_merge)
        self.assertEqual(homogeneous.homogeneous_groups, (("BAY-A", "BAY-B"),))

        high_gap = planner.plan_viscosity(
            {
                "BAY-A": [4200.0, 4210.0],
                "BAY-B": [4250.0, 4230.0],
                "BAY-C": [4190.0, 4205.0],
                "BAY-D": [9800.0, 10100.0, 9900.0],
            }
        )
        self.assertEqual(high_gap.decision, "split")
        self.assertFalse(high_gap.should_merge)
        groups = [set(group) for group in high_gap.homogeneous_groups]
        self.assertIn({"BAY-D"}, groups)
        self.assertTrue(any("gap" in reason for reason in high_gap.reasons))
        self.assertIn("cross_chamber_merge", high_gap.basis)

        single = planner.plan_viscosity({"BAY-A": [100.0, 200.0]})
        self.assertEqual(single.decision, "single")

        forced = planner.plan_viscosity(
            {"BAY-A": [4200.0], "BAY-D": [12000.0]}, policy="always_merge"
        )
        self.assertEqual(forced.decision, "merge")
        with self.assertRaises(ValueError):
            planner.plan_viscosity({"BAY-A": [1.0]}, policy="bogus")

    def test_high_viscosity_payload_is_split_with_ledger_evidence(self) -> None:
        pipeline = VacuumDegasPipeline(PipelineConfig(db_path=":memory:"))
        try:
            samples = _high_viscosity_samples(count=24)
            result = pipeline.commit_batch(
                samples, batch_key="hv-mixed-line",
                cutoff_ts_ms=samples[-1].cycle_ts_ms,
            )
            decision = result["merge_decision"]
            self.assertEqual(decision["decision"], "split")
            self.assertTrue(result["split"])
            self.assertEqual(len(result["sub_commits"]), 2)
            group_bays = [set(item["group_bays"]) for item in result["sub_commits"]]
            self.assertIn({"BAY-D"}, group_bays)
            self.assertTrue(all(item["alignment_aligned"] for item in result["sub_commits"]))

            ledger = pipeline.get_ledger_state()
            decision_rows = {d["batch_key"]: d for d in ledger["merge_decisions"]}
            self.assertIn("hv-mixed-line", decision_rows)
            outer = decision_rows["hv-mixed-line"]
            self.assertEqual(outer["decision"], "split")
            self.assertGreater(Decimal(outer["metrics"]["gap_abs_mpas"]), Decimal("800"))
            self.assertTrue(outer["basis"])
            # The outer request key is evidence only; formal commits are the groups.
            commit_keys = {c["batch_key"] for c in ledger["commits"]}
            self.assertNotIn("hv-mixed-line", commit_keys)
            self.assertTrue(any("visc-group1" in key for key in commit_keys))

            # The dry-run planner endpoint surface agrees with the commit decision.
            router = DegasApiRouter(pipeline)
            body = json.dumps(
                {"batch_key": "plan-only", "samples": [
                    {
                        "chamber_bay": s.chamber_bay, "tray_slot": s.tray_slot,
                        "sensor_id": s.sensor_id, "cycle_ts_ms": s.cycle_ts_ms,
                        "pressure_pa": s.pressure_pa, "viscosity_mpas": s.viscosity_mpas,
                        "hardener_ratio": s.hardener_ratio, "mold_temp_c": s.mold_temp_c,
                        "void_rate_ppm": s.void_rate_ppm,
                    }
                    for s in samples
                ]}
            ).encode()
            status, plan_body = router.dispatch(
                "POST", "/api/v1/chambers/merge-plan", body
            )
            self.assertEqual(status, 200)
            self.assertEqual(plan_body["plan"]["decision"], "split")

            status_r, routes = router.dispatch("GET", "/routes", b"")
            self.assertEqual(status_r, 200)
            paths = {route["path"] for route in routes["routes"]}
            self.assertIn("/api/v1/chambers/alignment", paths)
            self.assertIn("/api/v1/chambers/merge-plan", paths)
        finally:
            pipeline.close()

    def test_custom_thresholds_can_force_merge_for_moderate_gap(self) -> None:
        pipeline = VacuumDegasPipeline(PipelineConfig(db_path=":memory:"))
        try:
            samples = generate_synthetic_degas_samples(count=8, seed=1513)
            # Baseline spread is tiny; a strict 1 mPa·s absolute threshold splits it.
            strict = pipeline.commit_batch(
                samples, batch_key="strict-gap", cutoff_ts_ms=samples[-1].cycle_ts_ms,
                viscosity_gap_abs_mpas="1", viscosity_gap_rel="0.0001",
            )
            self.assertEqual(strict["merge_decision"]["decision"], "split")
            relaxed = pipeline.commit_batch(
                samples, batch_key="relaxed-gap", cutoff_ts_ms=samples[-1].cycle_ts_ms,
                viscosity_gap_abs_mpas="100000", viscosity_gap_rel="10",
            )
            self.assertEqual(relaxed["merge_decision"]["decision"], "merge")
        finally:
            pipeline.close()


class TestThousandTrayBaseline(unittest.TestCase):
    """The 1000-tray streaming bench must not regress time or peak memory."""

    def test_bench_1000_items_holds_baseline_budget(self) -> None:
        probe = DegasParityProbeService(num_shards=4)
        metrics = probe.run_benchmark(num_items=1000, num_batches=10)
        self.assertEqual(metrics.num_items, 1000)
        self.assertGreater(metrics.throughput_items_per_sec, 1000.0)
        # Recorded original baseline on the reference workstation: ~107 ms and
        # ~345 KiB peak; generous hard guards catch quadratic growth/retention.
        self.assertLess(metrics.elapsed_ms, 3000.0)
        self.assertLess(metrics.peak_memory_kib, 4096.0)
        self.assertEqual(len(metrics.multiset_checksum), 64)

    def test_cli_line_replay_exits_zero(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = cli_main(
                [
                    "line-replay", "--items", "120", "--batches", "4",
                    "--max-elapsed-ms", "5000", "--max-peak-memory-kib", "8192",
                ]
            )
        self.assertEqual(code, 0, msg=buf.getvalue()[:2000])
        report = json.loads(buf.getvalue())
        self.assertTrue(report["all_passed"], msg=report["checks"])
        self.assertTrue(report["checks"]["empty_tray_not_booked"])
        self.assertTrue(report["checks"]["restart_matches_whole_cavity_single_run"])
        self.assertTrue(report["checks"]["split_decision_evidence_persisted"])


if __name__ == "__main__":
    unittest.main()
