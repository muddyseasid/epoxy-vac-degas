"""Command-line interface for demo, benchmark, fault-replay, line-replay, and HTTP serving."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import Dict, List, Optional, Sequence

from epoxy_vac_degas.chamber_vac_intake.contracts import ChamberSample
from epoxy_vac_degas.degas_parity_probe.service import (
    DegasParityProbeService,
    generate_synthetic_degas_samples,
)
from epoxy_vac_degas.http_api import create_http_server
from epoxy_vac_degas.pipeline import PipelineConfig, VacuumDegasPipeline


def build_parser() -> argparse.ArgumentParser:
    """Create CLI argument parser with demo, bench, fault-replay, and serve commands."""
    parser = argparse.ArgumentParser(
        prog="epoxy_vac_degas",
        description="Epoxy vacuum potting degassing aggregation and numerical alignment CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    demo_p = sub.add_parser("demo", help="Run multi-batch demo with rollback and parity audit.")
    demo_p.add_argument("--db-path", default=":memory:", help="SQLite ledger path.")
    demo_p.add_argument("--samples", type=int, default=24, help="Synthetic sample count.")

    bench_p = sub.add_parser("bench", help="Run O(N) tracemalloc throughput/latency benchmark.")
    bench_p.add_argument("--items", type=int, default=400, help="Total telemetry items.")
    bench_p.add_argument("--batches", type=int, default=10, help="Number of micro-batches.")
    bench_p.add_argument("--shards", type=int, default=4, help="Canonical shard count.")

    fault_p = sub.add_parser(
        "fault-replay", help="Run 6-mode parity, quarantine, retraction, and rollback suite."
    )
    fault_p.add_argument("--shards", type=int, default=4, help="Canonical shard count.")

    line_p = sub.add_parser(
        "line-replay",
        help="Replay multi-cavity out-of-order cuts, empty-tray retransmit, restart "
        "alignment, adaptive viscosity merge evidence, and the 1000-tray baseline.",
    )
    line_p.add_argument("--db-path", default=None, help="SQLite ledger path (default: temp file).")
    line_p.add_argument("--items", type=int, default=1000, help="Thousand-tray benchmark items.")
    line_p.add_argument("--batches", type=int, default=10, help="Benchmark micro-batch count.")
    line_p.add_argument(
        "--max-elapsed-ms", type=float, default=3000.0,
        help="Hard elapsed-time guard against the recorded 1000-tray baseline.",
    )
    line_p.add_argument(
        "--max-peak-memory-kib", type=float, default=4096.0,
        help="Hard tracemalloc peak-memory guard (KiB) against the recorded baseline.",
    )

    serve_p = sub.add_parser("serve", help="Start pure-stdlib ThreadingHTTPServer API.")
    serve_p.add_argument("--host", default="0.0.0.0", help="Bind host address.")
    serve_p.add_argument("--port", type=int, default=8000, help="Bind port.")
    serve_p.add_argument(
        "--db-path",
        default=os.environ.get("EPOXY_DB_PATH", ":memory:"),
        help="SQLite WAL ledger file path.",
    )
    return parser


def run_demo(db_path: str = ":memory:", sample_count: int = 24) -> Dict[str, object]:
    """Execute a complete multi-epoch commit, rollback, and parity demonstration."""
    pipeline = VacuumDegasPipeline(PipelineConfig(db_path=db_path))
    try:
        all_samples = generate_synthetic_degas_samples(count=max(8, sample_count), seed=1513)
        half = len(all_samples) // 2
        batch_a = all_samples[:half]
        batch_b = all_samples[half:]
        c1 = pipeline.commit_batch(
            batch_a,
            batch_key="demo-cycle-001",
            expected_epoch=0,
            cutoff_ts_ms=batch_a[-1].cycle_ts_ms,
        )
        c2 = pipeline.commit_batch(
            batch_b,
            batch_key="demo-cycle-002",
            expected_epoch=1,
            cutoff_ts_ms=batch_b[-1].cycle_ts_ms,
        )
        rb = pipeline.rollback_epoch(target_epoch=1)
        parity = pipeline.run_parity_check(
            all_samples, cutoff_ts_ms=all_samples[-1].cycle_ts_ms
        )
        ledger = pipeline.get_ledger_state()
        return {
            "command": "demo",
            "commit_epoch_1": c1,
            "commit_epoch_2": c2,
            "rollback_to_epoch_1": rb,
            "six_mode_parity_ok": parity.parity_ok,
            "parity_max_abs_diff": parity.max_abs_diff,
            "active_epoch": ledger["active_epoch"],
            "active_sample_count": ledger["active_sample_count"],
        }
    finally:
        pipeline.close()


def run_bench(items: int = 400, batches: int = 10, shards: int = 4) -> Dict[str, object]:
    """Execute bounded-memory benchmark and return metrics dict."""
    probe = DegasParityProbeService(num_shards=shards)
    metrics = probe.run_benchmark(num_items=items, num_batches=batches)
    return {"command": "bench", **metrics.to_dict()}


def run_fault_replay(shards: int = 4) -> Dict[str, object]:
    """Execute full fault-replay verification suite."""
    probe = DegasParityProbeService(num_shards=shards)
    report = probe.run_fault_replay()
    return {"command": "fault-replay", **report.to_dict()}


def run_line_replay(
    db_path: Optional[str] = None,
    items: int = 1000,
    batches: int = 10,
    max_elapsed_ms: float = 3000.0,
    max_peak_memory_kib: float = 4096.0,
) -> Dict[str, object]:
    """Exercise the production narrative end-to-end with restart and baseline guards."""
    temporary_dir: Optional[tempfile.TemporaryDirectory] = None
    if db_path is None:
        temporary_dir = tempfile.TemporaryDirectory(prefix="epoxy-line-replay-")
        db_path = str(Path(temporary_dir.name) / "line_replay.sqlite3")

    checks: Dict[str, bool] = {}
    commit_trace: List[Dict[str, object]] = []
    restart_audit: Dict[str, object] = {}
    bench_payload: Dict[str, object] = {}
    empty_result: Dict[str, object] = {}
    p: Optional[VacuumDegasPipeline] = None
    p2: Optional[VacuumDegasPipeline] = None
    try:
        samples = generate_synthetic_degas_samples(count=32, seed=2611)
        # The high-viscosity cavity (BAY-D) is far outside the 15% / 800 mPa·s band.
        samples = [
            replace(s, viscosity_mpas=9800.0 + (s.cycle_ts_ms % 7) * 90.0)
            if s.chamber_bay == "BAY-D"
            else s
            for s in samples
        ]
        # Deliberately shuffled cut order (cut indices 0,2,1,3).
        cuts = [samples[0:8], samples[16:24], samples[8:16], samples[24:32]]
        keys = ["line-cut-0", "line-cut-2", "line-cut-1", "line-cut-3"]

        p = VacuumDegasPipeline(PipelineConfig(db_path=db_path))
        for key, batch in zip(keys, cuts):
            result = p.commit_batch(
                batch, batch_key=key, cutoff_ts_ms=batch[-1].cycle_ts_ms
            )
            commit_trace.append(
                {
                    "batch_key": key,
                    "status": result["status"],
                    "epoch_id": result["epoch_id"],
                    "decision": result["merge_decision"]["decision"],
                    "alignment_aligned": result["alignment"]["aligned"],
                    "reconciled": result["alignment"]["reconciled_to_single_run"],
                }
            )

        ledger_before_empty = p.get_ledger_state()
        epoch_before_empty = int(ledger_before_empty["active_epoch"])
        commits_before_empty = len(ledger_before_empty["commits"])

        empty_tray = ChamberSample(
            chamber_bay="BAY-D", tray_slot="TRAY-EMPTY", sensor_id="SEN-EMPTY",
            cycle_ts_ms=1_700_000_001_000, pressure_pa=120.0, viscosity_mpas=9500.0,
            hardener_ratio=0.32, mold_temp_c=58.0, void_rate_ppm=20.0,
            is_dummy_tray=True, tray_mask=1, formulation_rev="epx-v1",
        )
        empty_result = p.commit_batch(
            [empty_tray],
            batch_key="line-high-viscosity-empty-retry",
            cutoff_ts_ms=1_700_000_001_000,
        )
        ledger_after_empty = p.get_ledger_state()
        empty_key_booked = any(
            c["batch_key"] == "line-high-viscosity-empty-retry"
            for c in ledger_after_empty["commits"]
        )
        checks["empty_tray_not_booked"] = (
            empty_result["status"] == "ignored_empty_tray"
            and empty_result["booked"] is False
            and not empty_key_booked
            and int(ledger_after_empty["active_epoch"]) == epoch_before_empty
            and len(ledger_after_empty["commits"]) == commits_before_empty
        )
        checks["split_decision_evidence_persisted"] = any(
            d["decision"] == "split" and d["basis"]
            for d in ledger_after_empty["merge_decisions"]
        )
        checks["all_commit_alignments_booked"] = all(
            bool(item["alignment_aligned"]) for item in commit_trace
        )

        p.close()
        p = None

        # Service restart: reopen the same file-backed WAL ledger.
        p2 = VacuumDegasPipeline(PipelineConfig(db_path=db_path))
        restart_audit = p2.get_alignment_audit()
        restart_ledger = p2.get_ledger_state()
        checks["restart_matches_whole_cavity_single_run"] = (
            bool(restart_audit["aligned"])
            and Decimal(str(restart_audit["max_weight_abs_diff"])) == Decimal("0")
            and bool(restart_audit["aggregate_checksum_match"])
            and int(restart_audit["record_count"]) == 32
            and int(restart_ledger["canonical_record_count"]) == 32
        )

        # Thousand-tray degassing time / peak-memory baseline guard (streaming bench).
        probe = DegasParityProbeService(num_shards=4)
        metrics = probe.run_benchmark(num_items=items, num_batches=batches)
        bench_payload = metrics.to_dict()
        checks["thousand_tray_time_baseline"] = metrics.elapsed_ms <= max_elapsed_ms
        checks["thousand_tray_memory_baseline"] = (
            metrics.peak_memory_kib <= max_peak_memory_kib
        )
        all_passed = all(checks.values())
        return {
            "command": "line-replay",
            "all_passed": all_passed,
            "checks": checks,
            "db_path": db_path,
            "commit_trace": commit_trace,
            "empty_tray_result": {
                "status": empty_result.get("status"),
                "booked": empty_result.get("booked"),
                "ignore_reasons": empty_result.get("ignore_reasons"),
            },
            "restart_audit": restart_audit,
            "merge_decisions": [
                {
                    "batch_key": d["batch_key"],
                    "decision": d["decision"],
                    "groups": d["homogeneous_groups"],
                    "basis": d["basis"],
                }
                for d in restart_ledger["merge_decisions"]
            ],
            "bench": bench_payload,
            "baseline_guards": {
                "max_elapsed_ms": max_elapsed_ms,
                "max_peak_memory_kib": max_peak_memory_kib,
            },
        }
    finally:
        if p is not None:
            p.close()
        if p2 is not None:
            p2.close()
        if temporary_dir is not None:
            temporary_dir.cleanup()


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI entrypoint returning process exit status code."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "demo":
        payload = run_demo(db_path=args.db_path, sample_count=args.samples)
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0 if payload.get("six_mode_parity_ok") else 1

    if args.command == "bench":
        payload = run_bench(items=args.items, batches=args.batches, shards=args.shards)
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0

    if args.command == "fault-replay":
        payload = run_fault_replay(shards=args.shards)
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0 if payload.get("all_passed") else 1

    if args.command == "line-replay":
        payload = run_line_replay(
            db_path=args.db_path,
            items=args.items,
            batches=args.batches,
            max_elapsed_ms=args.max_elapsed_ms,
            max_peak_memory_kib=args.max_peak_memory_kib,
        )
        print(json.dumps(payload, indent=2, sort_keys=True, default=str))
        return 0 if payload.get("all_passed") else 1

    if args.command == "serve":
        pipeline = VacuumDegasPipeline(PipelineConfig(db_path=args.db_path))
        server = create_http_server(pipeline, host=args.host, port=args.port)
        try:
            print(
                json.dumps(
                    {
                        "event": "server_started",
                        "host": args.host,
                        "port": server.server_address[1],
                        "db_path": args.db_path,
                    }
                ),
                flush=True,
            )
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            pipeline.close()
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
