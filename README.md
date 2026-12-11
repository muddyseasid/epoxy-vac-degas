> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# Epoxy Vacuum Potting Degassing Aggregation Engine (`epoxy_vac_degas`)

Deterministic micro-batch sharded aggregation, numerical alignment, and SQLite WAL epoch rollback engine for multi-chamber epoxy resin vacuum potting degassing telemetry. Built purely on the Python 3.11 standard library with zero third-party runtime dependencies.

## Local Quickstart (Pure Python 3.11)

Run the full unit test suite directly with the Python 3.11 standard library:

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

If `pytest` is installed in your local environment, you may also run:

```bash
PYTHONPATH=src pytest -q
```

Run the built-in CLI workflows (`demo`, `bench`, `fault-replay`, `line-replay`, and `serve`):

```bash
PYTHONPATH=src python3 -m epoxy_vac_degas demo --samples 24
PYTHONPATH=src python3 -m epoxy_vac_degas bench --items 400 --batches 10
PYTHONPATH=src python3 -m epoxy_vac_degas fault-replay
PYTHONPATH=src python3 -m epoxy_vac_degas line-replay
PYTHONPATH=src python3 -m epoxy_vac_degas serve --host 127.0.0.1 --port 8000
```

`line-replay` replays the production narrative end to end — shuffled cavity cuts, a
high-viscosity cavity split decision, an empty-tray retransmit, a file-backed service
restart alignment audit, and the 1000-tray time/peak-memory baseline guard — and exits
non-zero if any acceptance check fails.

## Domain Architecture and Modules

During epoxy vacuum potting degassing, multiple vacuum bays emit high-frequency sensor streams covering chamber pressure (Pa), resin viscosity (mPa·s), hardener stoichiometric mix ratio, mold platen temperature (°C), and inspected residual micro-bubble void rate (ppm). The engine isolates nine domain subpackages in a strict directed acyclic graph under `src/epoxy_vac_degas/`:

- `chamber_vac_intake`: Enforces causal degas-cycle timestamp cutoffs, filters dummy calibration trays (`is_dummy_tray=True`, `tray_mask <= 0`), discards non-finite or sentinel readings, deduplicates canonical keys, and assigns deterministic shards via `(chamber_bay, tray_slot, sensor_id)`.
- `bubble_ratio_norm`: Performs median-of-three anchor shifted standardization in 34-digit high-precision `Decimal` arithmetic so large pressure/viscosity offsets preserve exact variance, with guards for zero-variance and empty chambers.
- `potting_shard_sum`: Executes canonical balanced pairwise `Decimal(prec=34)` binary-tree reduction invariant across single-item, micro-batch, full-batch, shuffled, sharded, and padded runs, alongside exact late-chamber retraction deltas.
- `degas_grad_step`: Accumulates Huber-loss micro-batch gradients for residual void-rate regression weights with L2 norm clipping, vacuum-stage learning-rate decay, epoch fencing, atomic staged-buffer wipe on rollback, and adoption of canonical aligned weights.
- `pinhole_drift_fence`: Detects cross-batch vacuum seal leaks and pinhole spikes using peer median/MAD deviation and pressure jump thresholds, computes overflow/underflow-safe max-shifted exponential chamber weights, quarantines leaking bays, and enforces epoxy formulation revision fencing.
- `resin_epoch_db`: Persists checkpoints, batch commits, canonical per-batch records, adaptive merge decisions, and revocations in SQLite WAL tables (`resin_epochs`, `chamber_commits`, `chamber_batch_records`, `batch_merge_decisions`, `revoked_chambers`) with `BEGIN IMMEDIATE` optimistic epoch concurrency, idempotent batch-key replay, payload conflict rejection, and transactional epoch rollback/retraction pruning.
- `cavity_alignment`: Rebuilds the deterministic whole-cavity single-run reference (one median-of-three profile, one balanced reduction, one pooled Huber step from genesis) from the restart-safe canonical record book and verdicts the booked bubble estimate before it enters the ledger; the pipeline reconciles every commit to this reference so shuffled cuts, concurrent resumes, and service restarts match a whole-cavity single run exactly at quantized precision.
- `cross_chamber_merge`: System-side adaptive cross-chamber coalescing planner. It compares per-chamber median viscosity spreads against absolute (`cross_chamber_viscosity_gap_mpas`, default `800`) and relative (`cross_chamber_viscosity_gap_rel`, default `0.15`) thresholds; homogeneous payloads are coalesced for throughput, large viscosity gaps are split into viscosity-homogeneous sub-batches to prevent estimate cross-talk, and every verdict (metrics, thresholds, groups, reasons, basis) is persisted as ledger evidence.
- `degas_parity_probe`: Verifies six-mode numerical parity (`single`, `micro`, `full`, `shuffled`, `sharded`, `padded`), executes the rollback/retraction fault-replay suite, and runs bounded-memory `tracemalloc` benchmarks (the 1000-tray baseline is ~0.12 s and ~0.3–0.35 MiB peak).

## HTTP API and Configuration

Default thresholds live in `config/defaults.json` (`num_shards`, `decimal_precision`, `huber_delta`, `max_grad_norm`, `leak_z_threshold`, `max_pressure_leak_pa`, `default_formulation_rev`, `cross_chamber_viscosity_gap_mpas`, `cross_chamber_viscosity_gap_rel`, `cross_chamber_default_policy`, `alignment_weight_tolerance`).

The standard-library `ThreadingHTTPServer` exposes eight JSON endpoints:

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/healthz` | Liveness status and active resin epoch |
| `GET` | `/routes` | Machine-readable endpoint directory |
| `POST` | `/api/v1/chambers/commit` | Commit a chamber micro-batch through the single chamber entry (empty/dummy trays are acknowledged as `ignored_empty_tray` and never booked; alignment gate + adaptive merge run before commit) |
| `GET` | `/api/v1/chambers/ledger` | Inspect WAL mode, active weights, commits, merge-decision evidence, canonical record count, and revocations |
| `POST` | `/api/v1/chambers/rollback` | Atomically roll back ledger, scaler, gradient buffer, canonical book, and drift gate |
| `POST` | `/api/v1/chambers/parity` | Execute six-mode batching and sharding numerical parity check |
| `GET` | `/api/v1/chambers/alignment` | Re-audit live weights/aggregate against the whole-cavity single-run reference (restart verification) |
| `POST` | `/api/v1/chambers/merge-plan` | Dry-run the adaptive cross-chamber viscosity-gap planner |

Commit requests accept optional `merge_policy` (`auto`/`merge`/`split`/`always_merge`/`never_merge`), `viscosity_gap_abs_mpas`, and `viscosity_gap_rel` overrides. An empty `samples` list (or a list whose rows are all dummy/masked/filtered) returns HTTP 200 with `status="ignored_empty_tray"` and creates no `chamber_commits` row, no epoch advance, and no merge evidence.

## Phase-2 Roadmap

Three planned Phase-2 extensions are intentionally scoped out of v1.0 while keeping clean interfaces:

1. Multi-stage cure-profile interaction terms (pressure-by-temperature cross features) inside `degas_grad_step`.
2. Asynchronous multi-process shard workers streaming pre-reduced `ShardAggregate` payloads over IPC into `potting_shard_sum`.
3. Rolling compaction and snapshot archival for long-running SQLite WAL ledgers in `resin_epoch_db`.

## Optional Container Deployment

To run the HTTP API in an isolated container mapped to host port `18582`:

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18582/healthz
docker compose down
```
