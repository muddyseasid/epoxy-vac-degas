# Technical Specification — `epoxy_vac_degas`

## 1. Scope and Invariants

This specification defines the functional, numerical, persistence, and interface requirements for the `epoxy_vac_degas` vacuum potting degassing engine.

### 1.1 Numerical Invariants
1. **Six-Mode Parity**: Executing the same telemetry set in `single`, `micro`, `full`, `shuffled`, `sharded`, and `padded` modes must yield `max_abs_diff == 0` across quantized feature means, variances, canonical aggregate means, multiset checksum, Huber mean gradient, and updated model weights.
2. **Large-Offset Shift Invariance**: Shifting `pressure_pa` by `+1e9` must produce identical quantized variance, standard deviation, and standardized z-scores.
3. **Zero-Variance and Empty Guards**: Constant-value features and empty chamber inputs must produce finite `0` z-scores and `valid=False` profiles without raising arithmetic errors.
4. **Extreme Score Stability**: Chamber weighting scores spanning `[-10000, +10000]` must produce finite weights in `[0, 1]` summing to `1.0`.
5. **Causal Window Isolation**: Any sample with `cycle_ts_ms > cutoff_ts_ms` must be rejected prior to statistical fitting and aggregation.

### 1.2 Persistence and Rollback Invariants
1. **WAL Mode**: File-backed SQLite ledgers must run with `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`, and `PRAGMA busy_timeout=5000`.
2. **Optimistic Concurrency**: Concurrent or stale writes supplying `expected_epoch != live_epoch` must fail atomically with `EpochConflictError` (HTTP `409`).
3. **Idempotent Batch Keys**: Exact `(batch_key, payload_digest)` replay returns `replayed=True`; mismatched digest for an existing `batch_key` fails with `BatchPayloadConflictError` (HTTP `409`).
4. **Atomic Rollback Fencing**: `rollback_epoch(target_epoch)` must atomically mark epochs `> target_epoch` as `rolled_back`, wipe staged micro-batch gradient buffers, restore checkpoint weights, restore scaling anchors, and clear post-rollback drift quarantines.
5. **Late Chamber Retraction**: Revoking a committed batch must subtract its exact aggregate delta such that the remaining checksum and quantized means equal a fresh reduction of the surviving batches.
6. **Empty-Tray Non-Booking**: A commit whose accepted record set is empty (all rows dummy/masked, future-window, non-finite/sentinel, or duplicates) MUST return `status="ignored_empty_tray"` with `booked=false` and MUST NOT insert a `chamber_commits` row, advance `resin_epochs`, mutate weights/profile/aggregate/drift, or write a merge-decision row. This holds for a standalone retransmit and for an empty `samples` list.
7. **Pre-Booking Whole-Cavity Alignment**: Before a non-empty commit is persisted, the pipeline builds the whole-cavity single-run reference over the canonical active record book plus the new batch (single median-of-three profile, balanced reduction, one pooled Huber step from genesis with drift chamber weights). The booked weights are the canonical reference; the commit response carries an `alignment` verdict with checksum/count matches and weight diffs. After restart, `GET /api/v1/chambers/alignment` (and `VacuumDegasPipeline.get_alignment_audit`) MUST report `aligned=true` and zero weight residual against the rebuilt book.
8. **Order/Concurrency Convergence**: Shuffled cut order, out-of-order batch keys, threaded concurrent commits on one pipeline, and process restart over a file-backed WAL MUST yield identical quantized means, multiset checksum, and bubble-estimate coefficients for the same canonical record multiset. The pipeline serializes the full commit/rollback/retract sequence with a reentrant lock; the ledger retains `BEGIN IMMEDIATE` OCC for cross-process writers.
9. **Adaptive Cross-Chamber Merge Evidence**: The planner decides `merge` (homogeneous viscosity spread) vs `split` (spread beyond both `cross_chamber_viscosity_gap_mpas` and `cross_chamber_viscosity_gap_rel` in `auto` policy) vs `single`. A `split` payload is booked as viscosity-homogeneous sub-batches through the same commit entry; every verdict (decision, policy, per-bay median viscosity, gaps, thresholds, groups, reasons, deterministic basis) is persisted in `batch_merge_decisions` and exposed via the ledger.
10. **Baseline Guard**: The 1000-item streaming bench (`DegasParityProbeService.run_benchmark(num_items=1000, num_batches=10)`) must remain within the recorded baseline budget (local reference ≈ 107–142 ms elapsed and ≤ ≈ 0.35 MiB tracemalloc peak); the alignment/planner path is not wired into the streaming bench hot loop.

## 2. Interface Contracts

### 2.1 CLI Subcommands (`python3 -m epoxy_vac_degas`)
- `demo [--db-path PATH] [--samples N]`: Commits two epochs, rolls back to epoch 1, runs six-mode parity, emits JSON report.
- `bench [--items N] [--batches B] [--shards S]`: Streams micro-batches under `tracemalloc`, emitting throughput (`items/sec`), P95 latency (`ms`), and peak memory (`KiB`).
- `fault-replay [--shards S]`: Runs parity, offset-shift, extreme-softmax, leak-quarantine, retraction, idempotency, OCC, and rollback checks; exits `0` iff all pass.
- `line-replay [--db-path PATH] [--items 1000] [--batches 10] [--max-elapsed-ms ...] [--max-peak-memory-kib ...]`: Runs the multi-cavity shuffled-cut / empty-tray / high-viscosity-split / restart-alignment narrative and the 1000-tray baseline guards; exits `0` iff all checks pass.
- `serve [--host HOST] [--port PORT] [--db-path PATH]`: Starts `ThreadingHTTPServer`.

### 2.2 HTTP Endpoints
- `GET /healthz` -> `200` `{"status": "ok", "service": "epoxy-vac-degas", "active_epoch": int}`
- `GET /routes` -> `200` `{"routes": [...]}`
- `POST /api/v1/chambers/commit` -> `200` commit summary (or `200` `ignored_empty_tray` for zero accepted rows) | `400` validation/formulation/policy error | `409` epoch or payload conflict
- `GET /api/v1/chambers/ledger` -> `200` WAL ledger summary, weights, canonical book counts, merge decisions, commits, revocations
- `POST /api/v1/chambers/rollback` -> `200` rollback audit summary | `400` invalid target epoch
- `POST /api/v1/chambers/parity` -> `200` six-mode parity report
- `GET /api/v1/chambers/alignment` -> `200` whole-cavity single-run alignment verdict for the live restored state
- `POST /api/v1/chambers/merge-plan` -> `200` planner verdict and accepted/rejected intake counts (dry run, no ledger writes)

## 3. Non-Functional Targets & Phase-2 Boundaries

- Pure Python 3.11 standard library (`dependencies = []`).
- Unit test suite runtime `<= 1.0s` on local workstation.
- Bounded memory overhead verified via `tracemalloc` in `bench`.
- Phase-2 deferred boundaries: quadratic feature crosses, remote worker RPC aggregation, and background WAL ledger compaction.
