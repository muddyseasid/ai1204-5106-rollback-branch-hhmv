"""SQLite WAL persistence engine for LTL trunk-line generations, tombstones, and snapshots."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class GenerationConflictError(RuntimeError):
    """Raised when optimistic CAS generation switch detects a concurrent pointer change."""

    def __init__(self, expected_generation: int, actual_generation: int, message: str = "") -> None:
        self.expected_generation = expected_generation
        self.actual_generation = actual_generation
        detail = message or (
            f"Generation CAS conflict: expected={expected_generation}, actual={actual_generation}"
        )
        super().__init__(detail)


def utc_now_iso() -> str:
    """Return an ISO-8601 UTC timestamp string."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def canonical_sha256(payload: Any) -> str:
    """Compute a deterministic SHA-256 hex digest over a JSON-serializable object."""
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def atomic_write_json(target_path: str | Path, payload: Any) -> str:
    """Write JSON atomically via temp file, fsync, and os.replace; return SHA-256 digest."""
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    rendered = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    raw = rendered.encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    tmp_name = f".{dest.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    tmp_path = dest.parent / tmp_name
    try:
        with open(tmp_path, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            with contextlib.suppress(OSError):
                tmp_path.unlink()
        raise
    return digest


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS ring_pointer (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    active_generation INTEGER NOT NULL,
    previous_generation INTEGER NOT NULL,
    policy_digest TEXT NOT NULL,
    reason TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS generations (
    generation_id INTEGER PRIMARY KEY,
    parent_generation INTEGER NOT NULL,
    status TEXT NOT NULL,
    policy_digest TEXT NOT NULL,
    shift_count INTEGER NOT NULL,
    tombstone_count INTEGER NOT NULL,
    segment_checksum TEXT NOT NULL,
    created_at TEXT NOT NULL,
    notes TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS generation_shifts (
    generation_id INTEGER NOT NULL,
    shift_id TEXT NOT NULL,
    revision_seq INTEGER NOT NULL,
    origin_city TEXT NOT NULL,
    dest_city TEXT NOT NULL,
    hub_city TEXT NOT NULL,
    corridor_code TEXT NOT NULL,
    vehicle_bay TEXT NOT NULL,
    depart_epoch_min INTEGER NOT NULL,
    arrive_epoch_min INTEGER NOT NULL,
    capacity_tons REAL NOT NULL,
    remaining_tons REAL NOT NULL,
    capacity_cbm REAL NOT NULL,
    remaining_cbm REAL NOT NULL,
    on_time_rate REAL NOT NULL,
    rate_per_ton REAL NOT NULL,
    service_tier TEXT NOT NULL,
    cold_chain INTEGER NOT NULL,
    hazmat_certified INTEGER NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    PRIMARY KEY (generation_id, shift_id)
);

CREATE INDEX IF NOT EXISTS idx_gen_shifts_od
    ON generation_shifts (generation_id, origin_city, dest_city);

CREATE INDEX IF NOT EXISTS idx_gen_shifts_corridor
    ON generation_shifts (generation_id, corridor_code);

CREATE TABLE IF NOT EXISTS shift_tombstones (
    generation_id INTEGER NOT NULL,
    shift_id TEXT NOT NULL,
    corridor_code TEXT NOT NULL,
    reason TEXT NOT NULL,
    alert_id TEXT NOT NULL,
    tombstoned_at TEXT NOT NULL,
    compacted INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (generation_id, shift_id)
);

CREATE TABLE IF NOT EXISTS index_segments (
    generation_id INTEGER NOT NULL,
    policy_digest TEXT NOT NULL,
    segment_checksum TEXT NOT NULL,
    posting_count INTEGER NOT NULL,
    vector_count INTEGER NOT NULL,
    dead_count INTEGER NOT NULL,
    segment_json TEXT NOT NULL,
    built_at TEXT NOT NULL,
    PRIMARY KEY (generation_id, policy_digest)
);

CREATE TABLE IF NOT EXISTS halt_receipts (
    receipt_id TEXT PRIMARY KEY,
    alert_id TEXT NOT NULL,
    corridor_code TEXT NOT NULL,
    action_mode TEXT NOT NULL,
    from_generation INTEGER NOT NULL,
    to_generation INTEGER NOT NULL,
    cancelled_shift_ids_json TEXT NOT NULL,
    cancelled_tons REAL NOT NULL,
    cancelled_cbm REAL NOT NULL,
    signature_hex TEXT NOT NULL,
    issued_at TEXT NOT NULL,
    payload_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_snapshots (
    audit_id TEXT PRIMARY KEY,
    generation_id INTEGER NOT NULL,
    conservation_ok INTEGER NOT NULL,
    ghost_count INTEGER NOT NULL,
    export_path TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    report_json TEXT NOT NULL
);
"""


class LaneWalRepository:
    """Thread-safe SQLite WAL repository coordinating generation ring state across modules."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        if str(self.db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    @contextlib.contextmanager
    def transaction(self, immediate: bool = True) -> Iterator[sqlite3.Connection]:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;" if immediate else "BEGIN;")
                yield conn
                conn.execute("COMMIT;")
            except Exception:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    @contextlib.contextmanager
    def read_connection(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            conn = self._connect()
            try:
                yield conn
            finally:
                conn.close()

    def _init_schema(self) -> None:
        with self.transaction(immediate=True) as conn:
            for statement in SCHEMA_SQL.strip().split(";"):
                sql = statement.strip()
                if sql:
                    conn.execute(sql)
            row = conn.execute("SELECT active_generation FROM ring_pointer WHERE id = 1").fetchone()
            if row is None:
                now = utc_now_iso()
                conn.execute(
                    """
                    INSERT INTO ring_pointer (id, active_generation, previous_generation, policy_digest, reason, updated_at)
                    VALUES (1, 0, 0, '', 'bootstrap', ?)
                    """,
                    (now,),
                )
                conn.execute(
                    """
                    INSERT OR IGNORE INTO generations (
                        generation_id, parent_generation, status, policy_digest,
                        shift_count, tombstone_count, segment_checksum, created_at, notes
                    ) VALUES (0, 0, 'BOOTSTRAP', '', 0, 0, '', ?, 'initial empty generation')
                    """,
                    (now,),
                )

    def journal_mode(self) -> str:
        with self.read_connection() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""

    def get_pointer(self) -> dict[str, Any]:
        with self.read_connection() as conn:
            row = conn.execute("SELECT * FROM ring_pointer WHERE id = 1").fetchone()
            return dict(row) if row else {}

    def next_generation_id(self) -> int:
        with self.read_connection() as conn:
            row = conn.execute("SELECT COALESCE(MAX(generation_id), 0) AS max_gen FROM generations").fetchone()
            return int(row["max_gen"]) + 1 if row else 1

    def write_generation_snapshot(
        self,
        generation_id: int,
        parent_generation: int,
        status: str,
        policy_digest: str,
        shifts: list[dict[str, Any]],
        tombstones: list[dict[str, Any]],
        segment_checksum: str,
        notes: str,
    ) -> None:
        now = utc_now_iso()
        with self.transaction(immediate=True) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO generations (
                    generation_id, parent_generation, status, policy_digest,
                    shift_count, tombstone_count, segment_checksum, created_at, notes
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    generation_id,
                    parent_generation,
                    status,
                    policy_digest,
                    len(shifts),
                    len(tombstones),
                    segment_checksum,
                    now,
                    notes,
                ),
            )
            conn.execute("DELETE FROM generation_shifts WHERE generation_id = ?", (generation_id,))
            for item in shifts:
                conn.execute(
                    """
                    INSERT INTO generation_shifts (
                        generation_id, shift_id, revision_seq, origin_city, dest_city, hub_city,
                        corridor_code, vehicle_bay, depart_epoch_min, arrive_epoch_min,
                        capacity_tons, remaining_tons, capacity_cbm, remaining_cbm,
                        on_time_rate, rate_per_ton, service_tier, cold_chain, hazmat_certified,
                        status, payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        generation_id,
                        item["shift_id"],
                        int(item["revision_seq"]),
                        item["origin_city"],
                        item["dest_city"],
                        item["hub_city"],
                        item["corridor_code"],
                        item["vehicle_bay"],
                        int(item["depart_epoch_min"]),
                        int(item["arrive_epoch_min"]),
                        float(item["capacity_tons"]),
                        float(item["remaining_tons"]),
                        float(item["capacity_cbm"]),
                        float(item["remaining_cbm"]),
                        float(item["on_time_rate"]),
                        float(item["rate_per_ton"]),
                        item["service_tier"],
                        1 if item["cold_chain"] else 0,
                        1 if item["hazmat_certified"] else 0,
                        item["status"],
                        json.dumps(item, ensure_ascii=False, sort_keys=True),
                    ),
                )
            conn.execute("DELETE FROM shift_tombstones WHERE generation_id = ?", (generation_id,))
            for tomb in tombstones:
                conn.execute(
                    """
                    INSERT INTO shift_tombstones (
                        generation_id, shift_id, corridor_code, reason, alert_id, tombstoned_at, compacted
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        generation_id,
                        tomb["shift_id"],
                        tomb["corridor_code"],
                        tomb["reason"],
                        tomb["alert_id"],
                        tomb.get("tombstoned_at", now),
                        1 if tomb.get("compacted", False) else 0,
                    ),
                )

    def compare_and_swap_active_generation(
        self,
        expected_generation: int,
        target_generation: int,
        reason: str,
        policy_digest: str,
        target_status: str = "ACTIVE",
    ) -> dict[str, Any]:
        """Atomically advance or roll back the active generation pointer using optimistic CAS."""
        now = utc_now_iso()
        with self.transaction(immediate=True) as conn:
            current = conn.execute("SELECT * FROM ring_pointer WHERE id = 1").fetchone()
            actual = int(current["active_generation"])
            if actual != expected_generation:
                raise GenerationConflictError(expected_generation, actual)
            target_row = conn.execute(
                "SELECT generation_id FROM generations WHERE generation_id = ?",
                (target_generation,),
            ).fetchone()
            if target_row is None:
                raise ValueError(f"Target generation {target_generation} does not exist in WAL ledger")
            conn.execute(
                """
                UPDATE ring_pointer
                SET active_generation = ?, previous_generation = ?, policy_digest = ?, reason = ?, updated_at = ?
                WHERE id = 1 AND active_generation = ?
                """,
                (target_generation, actual, policy_digest, reason, now, expected_generation),
            )
            if actual != target_generation and actual > 0:
                conn.execute(
                    "UPDATE generations SET status = CASE WHEN status = 'ACTIVE' THEN 'SUPERSEDED' ELSE status END WHERE generation_id = ?",
                    (actual,),
                )
            conn.execute(
                "UPDATE generations SET status = ? WHERE generation_id = ?",
                (target_status, target_generation),
            )
            updated = conn.execute("SELECT * FROM ring_pointer WHERE id = 1").fetchone()
            return dict(updated)

    def list_generations(self, limit: int = 32) -> list[dict[str, Any]]:
        with self.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM generations ORDER BY generation_id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_generation(self, generation_id: int) -> dict[str, Any] | None:
        with self.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM generations WHERE generation_id = ?",
                (generation_id,),
            ).fetchone()
            return dict(row) if row else None

    def get_generation_shifts(self, generation_id: int) -> list[dict[str, Any]]:
        with self.read_connection() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM generation_shifts WHERE generation_id = ? ORDER BY shift_id ASC",
                (generation_id,),
            ).fetchall()
            return [json.loads(r["payload_json"]) for r in rows]

    def list_all_generation_shift_payloads(self) -> list[dict[str, Any]]:
        """Return every committed shift payload across the whole generation ring.

        Used to seed cross-generation idempotency/revision watermarks so that a
        late write stranded in a superseded/rolled-back generation can never be
        re-applied through the rolled-back pointer merely because it shares the
        same ``shift_id`` (the stable schedule code) and a high revision.
        """
        with self.read_connection() as conn:
            rows = conn.execute(
                """
                SELECT generation_id, shift_id, payload_json
                FROM generation_shifts
                ORDER BY generation_id ASC, shift_id ASC
                """
            ).fetchall()
            return [
                {
                    "generation_id": int(r["generation_id"]),
                    "shift_id": str(r["shift_id"]),
                    "payload": json.loads(r["payload_json"]),
                }
                for r in rows
            ]

    def get_tombstones(self, generation_id: int) -> list[dict[str, Any]]:
        with self.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM shift_tombstones WHERE generation_id = ? ORDER BY shift_id ASC",
                (generation_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def save_tombstones(self, generation_id: int, tombstones: list[dict[str, Any]]) -> None:
        now = utc_now_iso()
        with self.transaction(immediate=True) as conn:
            for tomb in tombstones:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO shift_tombstones (
                        generation_id, shift_id, corridor_code, reason, alert_id, tombstoned_at, compacted
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        generation_id,
                        tomb["shift_id"],
                        tomb["corridor_code"],
                        tomb["reason"],
                        tomb["alert_id"],
                        tomb.get("tombstoned_at", now),
                        1 if tomb.get("compacted", False) else 0,
                    ),
                )
            count_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM shift_tombstones WHERE generation_id = ?",
                (generation_id,),
            ).fetchone()
            conn.execute(
                "UPDATE generations SET tombstone_count = ? WHERE generation_id = ?",
                (int(count_row["cnt"]), generation_id),
            )

    def mark_tombstones_compacted(self, generation_id: int, shift_ids: list[str]) -> int:
        if not shift_ids:
            return 0
        with self.transaction(immediate=True) as conn:
            placeholders = ",".join("?" for _ in shift_ids)
            cur = conn.execute(
                f"UPDATE shift_tombstones SET compacted = 1 WHERE generation_id = ? AND shift_id IN ({placeholders})",
                [generation_id, *shift_ids],
            )
            return int(cur.rowcount)

    def save_index_segment(
        self,
        generation_id: int,
        policy_digest: str,
        segment_checksum: str,
        posting_count: int,
        vector_count: int,
        dead_count: int,
        segment_payload: dict[str, Any],
    ) -> None:
        now = utc_now_iso()
        serialized = json.dumps(segment_payload, ensure_ascii=False, sort_keys=True)
        with self.transaction(immediate=True) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO index_segments (
                    generation_id, policy_digest, segment_checksum, posting_count,
                    vector_count, dead_count, segment_json, built_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    generation_id,
                    policy_digest,
                    segment_checksum,
                    posting_count,
                    vector_count,
                    dead_count,
                    serialized,
                    now,
                ),
            )
            conn.execute(
                "UPDATE generations SET segment_checksum = ?, policy_digest = ? WHERE generation_id = ?",
                (segment_checksum, policy_digest, generation_id),
            )

    def load_index_segment(self, generation_id: int, policy_digest: str) -> dict[str, Any] | None:
        with self.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM index_segments WHERE generation_id = ? AND policy_digest = ?",
                (generation_id, policy_digest),
            ).fetchone()
            if row is None:
                return None
            result = dict(row)
            result["segment"] = json.loads(result.pop("segment_json"))
            return result

    def delete_obsolete_segments(self, protected_generations: set[int]) -> int:
        with self.transaction(immediate=True) as conn:
            if not protected_generations:
                cur = conn.execute("DELETE FROM index_segments")
                return int(cur.rowcount)
            placeholders = ",".join("?" for _ in protected_generations)
            cur = conn.execute(
                f"DELETE FROM index_segments WHERE generation_id NOT IN ({placeholders})",
                sorted(protected_generations),
            )
            return int(cur.rowcount)

    def save_halt_receipt(self, receipt: dict[str, Any]) -> None:
        with self.transaction(immediate=True) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO halt_receipts (
                    receipt_id, alert_id, corridor_code, action_mode,
                    from_generation, to_generation, cancelled_shift_ids_json,
                    cancelled_tons, cancelled_cbm, signature_hex, issued_at, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt["receipt_id"],
                    receipt["alert_id"],
                    receipt["corridor_code"],
                    receipt["action_mode"],
                    int(receipt["from_generation"]),
                    int(receipt["to_generation"]),
                    json.dumps(receipt["cancelled_shift_ids"], ensure_ascii=False),
                    float(receipt["cancelled_tons"]),
                    float(receipt["cancelled_cbm"]),
                    receipt["signature_hex"],
                    receipt["issued_at"],
                    json.dumps(receipt, ensure_ascii=False, sort_keys=True),
                ),
            )

    def list_halt_receipts(self, limit: int = 32) -> list[dict[str, Any]]:
        with self.read_connection() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM halt_receipts ORDER BY issued_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [json.loads(r["payload_json"]) for r in rows]

    def save_audit_snapshot(self, audit_record: dict[str, Any]) -> None:
        with self.transaction(immediate=True) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO audit_snapshots (
                    audit_id, generation_id, conservation_ok, ghost_count,
                    export_path, manifest_sha256, created_at, report_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    audit_record["audit_id"],
                    int(audit_record["generation_id"]),
                    1 if audit_record["conservation_ok"] else 0,
                    int(audit_record["ghost_count"]),
                    audit_record["export_path"],
                    audit_record["manifest_sha256"],
                    audit_record["created_at"],
                    json.dumps(audit_record, ensure_ascii=False, sort_keys=True),
                ),
            )

    def list_audit_snapshots(self, limit: int = 20) -> list[dict[str, Any]]:
        with self.read_connection() as conn:
            rows = conn.execute(
                "SELECT report_json FROM audit_snapshots ORDER BY created_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [json.loads(r["report_json"]) for r in rows]
