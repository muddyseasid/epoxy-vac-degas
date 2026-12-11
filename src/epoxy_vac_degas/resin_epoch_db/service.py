"""SQLite WAL ledger with BEGIN IMMEDIATE optimistic concurrency and rollback."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

from epoxy_vac_degas.resin_epoch_db.contracts import (
    BatchPayloadConflictError,
    CommitOutcome,
    CommitRecord,
    EpochConflictError,
    EpochSnapshot,
    LedgerConfig,
    MergeDecisionEntry,
    RevocationEntry,
    RollbackOutcome,
)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS resin_epochs (
    epoch_id INTEGER PRIMARY KEY,
    formulation_rev TEXT NOT NULL,
    weights_json TEXT NOT NULL,
    scale_json TEXT NOT NULL,
    aggregate_json TEXT NOT NULL,
    drift_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS chamber_commits (
    batch_key TEXT PRIMARY KEY,
    epoch_id INTEGER NOT NULL,
    payload_digest TEXT NOT NULL,
    sample_count INTEGER NOT NULL,
    chamber_bays_json TEXT NOT NULL,
    aggregate_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS revoked_chambers (
    revocation_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_key TEXT NOT NULL,
    chamber_bay TEXT NOT NULL,
    epoch_id INTEGER NOT NULL,
    reason TEXT NOT NULL,
    revoked_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS chamber_batch_records (
    batch_key TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    record_json TEXT NOT NULL,
    PRIMARY KEY (batch_key, ordinal)
);
CREATE TABLE IF NOT EXISTS batch_merge_decisions (
    batch_key TEXT PRIMARY KEY,
    epoch_id INTEGER NOT NULL,
    decision TEXT NOT NULL,
    policy TEXT NOT NULL,
    bays_json TEXT NOT NULL,
    metrics_json TEXT NOT NULL,
    thresholds_json TEXT NOT NULL,
    groups_json TEXT NOT NULL,
    reasons_json TEXT NOT NULL,
    basis TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
"""


def _now_ms() -> int:
    return int(time.time() * 1000)


class ResinEpochDbService:
    """Transactional SQLite WAL ledger for resin_epochs, chamber_commits, revocations."""

    def __init__(self, config: LedgerConfig | None = None) -> None:
        self._config = config or LedgerConfig()
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            self._config.db_path,
            timeout=self._config.busy_timeout_ms / 1000.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        cur = self._conn.cursor()
        if self._config.db_path != ":memory:":
            cur.execute("PRAGMA journal_mode=WAL;")
        cur.execute("PRAGMA synchronous=NORMAL;")
        cur.execute("PRAGMA foreign_keys=ON;")
        cur.execute(f"PRAGMA busy_timeout={int(self._config.busy_timeout_ms)};")
        cur.executescript(_SCHEMA_SQL)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"

    def ensure_genesis_epoch(self, snapshot: EpochSnapshot) -> EpochSnapshot:
        """Insert epoch 0 genesis checkpoint if ledger has no active epoch yet."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                existing = cur.execute(
                    "SELECT * FROM resin_epochs WHERE epoch_id = ?", (snapshot.epoch_id,)
                ).fetchone()
                if existing is not None:
                    cur.execute("COMMIT")
                    return self._row_to_snapshot(existing)
                cur.execute(
                    "INSERT INTO resin_epochs VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        snapshot.epoch_id, snapshot.formulation_rev,
                        json.dumps(snapshot.weights_state, sort_keys=True),
                        json.dumps(snapshot.scale_state, sort_keys=True),
                        json.dumps(snapshot.aggregate_state, sort_keys=True),
                        json.dumps(snapshot.drift_state, sort_keys=True),
                        "active", snapshot.created_at_ms or _now_ms(),
                    ),
                )
                cur.execute("COMMIT")
                return snapshot
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def current_active_epoch(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT MAX(epoch_id) AS max_ep FROM resin_epochs WHERE status = 'active'"
            ).fetchone()
            return int(row["max_ep"]) if row and row["max_ep"] is not None else 0

    def get_epoch_snapshot(self, epoch_id: int) -> Optional[EpochSnapshot]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM resin_epochs WHERE epoch_id = ?", (epoch_id,)
            ).fetchone()
            return self._row_to_snapshot(row) if row is not None else None

    def commit_batch_epoch(
        self, batch_key: str, expected_epoch: int, payload_digest: str,
        sample_count: int, chamber_bays: Sequence[str],
        batch_aggregate_state: Dict[str, object], next_snapshot: EpochSnapshot,
        record_payloads: Optional[Sequence[Dict[str, Any]]] = None,
        decision_payload: Optional[Dict[str, Any]] = None,
    ) -> CommitOutcome:
        """Atomically record batch commit, canonical records, merge decision, and epoch."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                prior = cur.execute(
                    "SELECT * FROM chamber_commits WHERE batch_key = ?", (batch_key,)
                ).fetchone()
                if prior is not None:
                    prior_digest = str(prior["payload_digest"])
                    if prior_digest != payload_digest:
                        raise BatchPayloadConflictError(
                            f"Batch '{batch_key}' digest conflict: '{prior_digest}' != '{payload_digest}'"
                        )
                    cur.execute("COMMIT")
                    return CommitOutcome("replayed", batch_key, int(prior["epoch_id"]), True, prior_digest)

                row = cur.execute(
                    "SELECT MAX(epoch_id) AS max_ep FROM resin_epochs WHERE status = 'active'"
                ).fetchone()
                live_epoch = int(row["max_ep"]) if row and row["max_ep"] is not None else 0
                if expected_epoch != live_epoch:
                    raise EpochConflictError(
                        f"Optimistic epoch conflict: expected={expected_epoch}, live={live_epoch}"
                    )

                now_ms = _now_ms()
                cur.execute(
                    "INSERT INTO chamber_commits VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        batch_key, next_snapshot.epoch_id, payload_digest, sample_count,
                        json.dumps(sorted(set(chamber_bays))),
                        json.dumps(batch_aggregate_state, sort_keys=True), "committed", now_ms,
                    ),
                )
                cur.execute(
                    "INSERT OR REPLACE INTO resin_epochs VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        next_snapshot.epoch_id, next_snapshot.formulation_rev,
                        json.dumps(next_snapshot.weights_state, sort_keys=True),
                        json.dumps(next_snapshot.scale_state, sort_keys=True),
                        json.dumps(next_snapshot.aggregate_state, sort_keys=True),
                        json.dumps(next_snapshot.drift_state, sort_keys=True), "active", now_ms,
                    ),
                )
                if record_payloads:
                    cur.executemany(
                        "INSERT INTO chamber_batch_records "
                        "(batch_key, ordinal, record_json) VALUES (?, ?, ?)",
                        [
                            (batch_key, ordinal, json.dumps(record, sort_keys=True))
                            for ordinal, record in enumerate(record_payloads)
                        ],
                    )
                if decision_payload is not None:
                    self._insert_decision_row(cur, decision_payload, now_ms)
                cur.execute("COMMIT")
                return CommitOutcome("committed", batch_key, next_snapshot.epoch_id, False, payload_digest)
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def revoke_chamber_batch(
        self, batch_key: str, chamber_bay: str, reason: str
    ) -> Tuple[CommitRecord, RevocationEntry]:
        """Mark a committed batch revoked and log an audit entry in revoked_chambers."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                row = cur.execute(
                    "SELECT * FROM chamber_commits WHERE batch_key = ?", (batch_key,)
                ).fetchone()
                if row is None:
                    raise KeyError(f"Unknown batch_key: '{batch_key}'")
                if str(row["status"]) != "committed":
                    raise ValueError(f"Batch '{batch_key}' has status '{row['status']}'")
                now_ms = _now_ms()
                cur.execute("UPDATE chamber_commits SET status = 'revoked' WHERE batch_key = ?", (batch_key,))
                # Retraction removes the batch's canonical record pages so a restart
                # rebuilds the whole-cavity single-run reference from survivors only.
                cur.execute("DELETE FROM chamber_batch_records WHERE batch_key = ?", (batch_key,))
                cur.execute(
                    "INSERT INTO revoked_chambers (batch_key, chamber_bay, epoch_id, reason, revoked_at_ms) VALUES (?, ?, ?, ?, ?)",
                    (batch_key, chamber_bay, int(row["epoch_id"]), reason, now_ms),
                )
                rev_id = int(cur.lastrowid)
                cur.execute("COMMIT")
                commit_rec = self._row_to_commit(row, override_status="revoked")
                return (commit_rec, RevocationEntry(rev_id, batch_key, chamber_bay, commit_rec.epoch_id, reason, now_ms))
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def rollback_to_epoch(self, target_epoch: int) -> RollbackOutcome:
        """Atomically fence epochs > target_epoch as rolled_back and return target snapshot."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                row_live = cur.execute(
                    "SELECT MAX(epoch_id) AS max_ep FROM resin_epochs WHERE status = 'active'"
                ).fetchone()
                from_epoch = int(row_live["max_ep"]) if row_live and row_live["max_ep"] is not None else 0
                target_row = cur.execute(
                    "SELECT * FROM resin_epochs WHERE epoch_id = ?", (target_epoch,)
                ).fetchone()
                if target_row is None:
                    raise KeyError(f"Target rollback epoch {target_epoch} does not exist")
                if target_epoch > from_epoch:
                    raise ValueError(f"Cannot roll forward from {from_epoch} to {target_epoch}")

                cur.execute(
                    "UPDATE resin_epochs SET status = 'rolled_back' WHERE epoch_id > ? AND status = 'active'",
                    (target_epoch,),
                )
                rolled_epochs = max(0, cur.rowcount)
                cur.execute(
                    "UPDATE chamber_commits SET status = 'rolled_back' WHERE epoch_id > ? AND status = 'committed'",
                    (target_epoch,),
                )
                rolled_commits = max(0, cur.rowcount)
                # Prune canonical record pages belonging to fenced epochs so the
                # restarted alignment book matches the restored checkpoint.
                cur.execute(
                    "DELETE FROM chamber_batch_records WHERE batch_key IN "
                    "(SELECT batch_key FROM chamber_commits WHERE epoch_id > ?)",
                    (target_epoch,),
                )
                cur.execute("UPDATE resin_epochs SET status = 'active' WHERE epoch_id = ?", (target_epoch,))
                cur.execute("COMMIT")
                return RollbackOutcome(
                    from_epoch, target_epoch, rolled_epochs, rolled_commits, self._row_to_snapshot(target_row)
                )
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def list_commits(self, limit: int = 50) -> List[CommitRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM chamber_commits ORDER BY epoch_id DESC, batch_key ASC LIMIT ?", (limit,)
            ).fetchall()
            return [self._row_to_commit(row) for row in rows]

    def list_revocations(self) -> List[RevocationEntry]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM revoked_chambers ORDER BY revocation_id ASC").fetchall()
            return [
                RevocationEntry(
                    int(r["revocation_id"]), str(r["batch_key"]), str(r["chamber_bay"]),
                    int(r["epoch_id"]), str(r["reason"]), int(r["revoked_at_ms"]),
                )
                for r in rows
            ]

    @staticmethod
    def _insert_decision_row(
        cur: sqlite3.Cursor, payload: Dict[str, Any], now_ms: int, or_replace: bool = False
    ) -> None:
        """Insert one merge-decision evidence row inside the caller's transaction."""
        verb = "INSERT OR REPLACE INTO" if or_replace else "INSERT INTO"
        cur.execute(
            f"{verb} batch_merge_decisions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                str(payload["batch_key"]),
                int(payload["epoch_id"]),
                str(payload["decision"]),
                str(payload.get("policy", "auto")),
                json.dumps([str(b) for b in payload.get("bays", [])], sort_keys=True),
                json.dumps(payload.get("metrics", {}), sort_keys=True),
                json.dumps(payload.get("thresholds", {}), sort_keys=True),
                json.dumps([list(group) for group in payload.get("homogeneous_groups", [])], sort_keys=True),
                json.dumps([str(r) for r in payload.get("reasons", [])], sort_keys=True),
                str(payload.get("basis", "")),
                int(payload.get("created_at_ms", now_ms)),
            ),
        )

    def insert_merge_decision(self, payload: Dict[str, Any]) -> MergeDecisionEntry:
        """Persist a standalone merge-decision evidence row (e.g. a split outer key)."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                now_ms = int(payload.get("created_at_ms") or _now_ms())
                payload = {**payload, "created_at_ms": now_ms}
                self._insert_decision_row(cur, payload, now_ms, or_replace=True)
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise
            return self._row_to_decision(
                self._conn.execute(
                    "SELECT * FROM batch_merge_decisions WHERE batch_key = ?",
                    (str(payload["batch_key"]),),
                ).fetchone()
            )

    def list_merge_decisions(self, limit: int = 200) -> List[MergeDecisionEntry]:
        """Return persisted cross-chamber merge decisions in chronological order."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM batch_merge_decisions ORDER BY epoch_id ASC, created_at_ms ASC, batch_key ASC LIMIT ?",
                (limit,),
            ).fetchall()
            return [self._row_to_decision(row) for row in rows]

    def load_all_batch_record_dicts(self) -> Dict[str, List[Dict[str, Any]]]:
        """Load canonical record pages for every batch still present in the store."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT batch_key, record_json FROM chamber_batch_records "
                "ORDER BY batch_key ASC, ordinal ASC"
            ).fetchall()
            pages: Dict[str, List[Dict[str, Any]]] = {}
            for row in rows:
                pages.setdefault(str(row["batch_key"]), []).append(json.loads(str(row["record_json"])))
            return pages

    def insert_epoch_snapshot(self, snapshot: EpochSnapshot) -> EpochSnapshot:
        """Insert a reconciled epoch checkpoint without touching chamber commits."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                now_ms = snapshot.created_at_ms or _now_ms()
                cur.execute(
                    "INSERT OR REPLACE INTO resin_epochs VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        snapshot.epoch_id, snapshot.formulation_rev,
                        json.dumps(snapshot.weights_state, sort_keys=True),
                        json.dumps(snapshot.scale_state, sort_keys=True),
                        json.dumps(snapshot.aggregate_state, sort_keys=True),
                        json.dumps(snapshot.drift_state, sort_keys=True),
                        snapshot.status or "active", now_ms,
                    ),
                )
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise
            return snapshot

    def _row_to_snapshot(self, row: sqlite3.Row) -> EpochSnapshot:
        return EpochSnapshot(
            int(row["epoch_id"]), str(row["formulation_rev"]),
            json.loads(str(row["weights_json"])), json.loads(str(row["scale_json"])),
            json.loads(str(row["aggregate_json"])), json.loads(str(row["drift_json"])),
            str(row["status"]), int(row["created_at_ms"]),
        )

    def _row_to_commit(self, row: sqlite3.Row, override_status: Optional[str] = None) -> CommitRecord:
        return CommitRecord(
            str(row["batch_key"]), int(row["epoch_id"]), str(row["payload_digest"]),
            int(row["sample_count"]), tuple(str(b) for b in json.loads(str(row["chamber_bays_json"]))),
            json.loads(str(row["aggregate_json"])), override_status or str(row["status"]), int(row["created_at_ms"]),
        )

    @staticmethod
    def _row_to_decision(row: sqlite3.Row) -> MergeDecisionEntry:
        groups_raw = json.loads(str(row["groups_json"]))
        return MergeDecisionEntry(
            batch_key=str(row["batch_key"]),
            epoch_id=int(row["epoch_id"]),
            decision=str(row["decision"]),
            policy=str(row["policy"]),
            bays=tuple(str(b) for b in json.loads(str(row["bays_json"]))),
            metrics=dict(json.loads(str(row["metrics_json"]))),
            thresholds=dict(json.loads(str(row["thresholds_json"]))),
            homogeneous_groups=tuple(tuple(str(b) for b in group) for group in groups_raw),
            reasons=tuple(str(r) for r in json.loads(str(row["reasons_json"]))),
            basis=str(row["basis"]),
            created_at_ms=int(row["created_at_ms"]),
        )
