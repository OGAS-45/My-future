"""SQLite backed outbox and local_id -> remote_record_id mapping."""

from __future__ import annotations

import json
import os
import random
import sqlite3
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from contextlib import contextmanager

from .schema import TODO_ITEM_TABLE


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class Store:
    def __init__(
        self,
        db_path: str | Path,
        *,
        retry_base_seconds: float = 30.0,
        retry_max_seconds: float = 300.0,
        retry_jitter_seconds: float = 0.0,
    ):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.db_path, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(fd)
        os.chmod(self.db_path, 0o600)
        self._lock = threading.RLock()
        self.retry_base_seconds = max(0.0, float(retry_base_seconds))
        self.retry_max_seconds = max(self.retry_base_seconds, float(retry_max_seconds))
        self.retry_jitter_seconds = max(0.0, float(retry_jitter_seconds))
        self._init_schema()

    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(str(self.db_path), timeout=10)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA synchronous=FULL")
        try:
            with conn:
                yield conn
        finally:
            conn.close()
            os.chmod(self.db_path, 0o600)

    def _init_schema(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS operations (
                    operation_id TEXT PRIMARY KEY,
                    sequence_id INTEGER UNIQUE,
                    operation_type TEXT NOT NULL,
                    local_id TEXT NOT NULL,
                    table_name TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'pending',
                    last_error TEXT NOT NULL DEFAULT '',
                    remote_record_id TEXT,
                    next_attempt_at TEXT,
                    completed_at TEXT,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_operations_status_created
                    ON operations(status, created_at);
                CREATE TABLE IF NOT EXISTS mappings (
                    table_name TEXT NOT NULL,
                    local_id TEXT NOT NULL,
                    remote_record_id TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (table_name, local_id)
                );
                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                """
            )
            columns = {
                row["name"] for row in conn.execute("PRAGMA table_info(operations)").fetchall()
            }
            if "sequence_id" not in columns:
                conn.execute("ALTER TABLE operations ADD COLUMN sequence_id INTEGER")
                conn.execute("UPDATE operations SET sequence_id = rowid WHERE sequence_id IS NULL")
            if "next_attempt_at" not in columns:
                conn.execute("ALTER TABLE operations ADD COLUMN next_attempt_at TEXT")
            if "completed_at" not in columns:
                conn.execute("ALTER TABLE operations ADD COLUMN completed_at TEXT")
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_operations_sequence "
                "ON operations(sequence_id)"
            )

    @staticmethod
    def normalize_operation(raw: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(raw, dict):
            raise ValueError("outbox operation must be an object")
        local_id = raw.get("local_id") or raw.get("id")
        if not local_id:
            raise ValueError("outbox operation missing local_id")

        legacy_type = raw.get("type")
        operation_type = raw.get("operation_type")
        if not operation_type:
            operation_type = "archive" if legacy_type == "delete" else "upsert"
        if operation_type not in ("upsert", "archive", "upsert_block"):
            raise ValueError(f"unsupported operation_type: {operation_type}")

        table = raw.get("table") or TODO_ITEM_TABLE
        payload: Any = raw.get("payload")
        if payload is None:
            if legacy_type == "delete":
                payload = {"status": "已归档"}
            else:
                item = raw.get("item") if isinstance(raw.get("item"), dict) else {}
                payload = dict(item)
                if raw.get("bag") and "bag" not in payload:
                    payload["bag"] = raw.get("bag")
        elif isinstance(payload, str):
            payload = json.loads(payload)
        if not isinstance(payload, dict):
            raise ValueError("outbox payload must be an object")

        created_at = raw.get("created_at") or raw.get("at") or now_iso()
        operation_id = raw.get("operation_id") or f"legacy-{local_id}-{created_at}"
        return {
            "operation_id": operation_id,
            "operation_type": operation_type,
            "local_id": str(local_id),
            "table_name": table,
            "payload": payload,
            "created_at": created_at,
            "retry_count": int(raw.get("retry_count") or 0),
            "status": raw.get("status") or "pending",
            "last_error": raw.get("last_error") or "",
            "next_attempt_at": raw.get("next_attempt_at") or None,
            "completed_at": raw.get("completed_at") or None,
        }

    def ingest_outbox(self, outbox: list[dict[str, Any]]) -> int:
        inserted = 0
        with self._lock, self._connect() as conn:
            next_sequence = conn.execute(
                "SELECT COALESCE(MAX(sequence_id), 0) + 1 AS next_sequence FROM operations"
            ).fetchone()["next_sequence"]
            for raw in outbox or []:
                op = self.normalize_operation(raw)
                existing = conn.execute(
                    "SELECT * FROM operations WHERE operation_id = ?",
                    (op["operation_id"],),
                ).fetchone()
                if existing:
                    if any(existing[key] != op[key] for key in ("operation_type", "local_id", "table_name")) or json.loads(existing["payload"]) != op["payload"]:
                        raise ValueError("相同 operation_id 对应不同内容；已拒绝覆盖原操作")
                    continue
                conn.execute(
                    """
                    INSERT INTO operations
                        (operation_id, sequence_id, operation_type, local_id, table_name, payload,
                         created_at, retry_count, status, last_error, remote_record_id,
                         next_attempt_at, completed_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?)
                    """,
                    (
                        op["operation_id"],
                        next_sequence,
                        op["operation_type"],
                        op["local_id"],
                        op["table_name"],
                        json.dumps(op["payload"], ensure_ascii=False),
                        op["created_at"],
                        0,
                        "pending",
                        "",
                        None,
                        None,
                        now_iso(),
                    ),
                )
                inserted += 1
                next_sequence += 1
        return inserted

    def _row_to_op(self, row: sqlite3.Row) -> dict[str, Any]:
        data = dict(row)
        try:
            data["payload"] = json.loads(data["payload"])
        except Exception:
            data["payload"] = {}
        return data

    def claim_next_operation(self) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                """
                SELECT * FROM operations
                WHERE status NOT IN ('done', 'conflict')
                ORDER BY sequence_id ASC, rowid ASC
                LIMIT 1
                """
            ).fetchone()
            if not row:
                return None
            next_attempt_at = row["next_attempt_at"]
            if next_attempt_at:
                try:
                    if datetime.fromisoformat(next_attempt_at) > datetime.now(timezone.utc):
                        return None
                except ValueError:
                    pass
            elif row["status"] == "failed" and row["retry_count"] > 0:
                # A permanent failure stays at the queue head until manually retried.
                return None
            return self._row_to_op(row)

    def get_operation(self, operation_id: str) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM operations WHERE operation_id = ?", (operation_id,)
            ).fetchone()
            return self._row_to_op(row) if row else None

    def mark_success(self, operation_id: str, remote_record_id: str | None) -> None:
        stamp = now_iso()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                UPDATE operations
                SET status = 'done', remote_record_id = ?, last_error = '',
                    next_attempt_at = NULL, completed_at = ?, updated_at = ?
                WHERE operation_id = ?
                """,
                (remote_record_id, stamp, stamp, operation_id),
            )
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('last_success_at', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (stamp,),
            )
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('current_operation', '') "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value"
            )

    def mark_conflict(self, operation_id: str, message: str) -> None:
        with self._lock, self._connect() as conn:
            conn.execute("UPDATE operations SET status='conflict', last_error=?, next_attempt_at=NULL, completed_at=?, updated_at=? WHERE operation_id=?", (message, now_iso(), now_iso(), operation_id))
            conn.execute("INSERT INTO meta VALUES ('current_operation','') ON CONFLICT(key) DO UPDATE SET value='' ")

    def conflicted_operations(self) -> list[dict]:
        with self._lock, self._connect() as conn:
            rows=conn.execute("SELECT * FROM operations WHERE status='conflict' ORDER BY sequence_id").fetchall()
            return [self._row_to_op(row) for row in rows]

    def request_pull(self) -> int:
        with self._lock, self._connect() as conn:
            conn.execute("INSERT INTO meta VALUES ('pull_request_generation','1') ON CONFLICT(key) DO UPDATE SET value=CAST(CAST(value AS INTEGER)+1 AS TEXT)")
            return int(conn.execute("SELECT value FROM meta WHERE key='pull_request_generation'").fetchone()['value'])

    def mark_failure(self, operation_id: str, error: str, *, retryable: bool = True) -> None:
        stamp = now_iso()
        safe_error = str(error)[:1500]
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT retry_count FROM operations WHERE operation_id = ?",
                (operation_id,),
            ).fetchone()
            retry_count = int(row["retry_count"] if row else 0) + 1
            next_attempt_at = None
            if retryable:
                delay = min(
                    self.retry_max_seconds,
                    self.retry_base_seconds * (2 ** min(20, max(0, retry_count - 1))),
                )
                if self.retry_jitter_seconds:
                    delay += random.uniform(0, self.retry_jitter_seconds)
                next_attempt_at = (
                    datetime.now(timezone.utc) + timedelta(seconds=delay)
                ).isoformat()
            conn.execute(
                """
                UPDATE operations
                SET retry_count = retry_count + 1, status = 'failed',
                    last_error = ?, next_attempt_at = ?, updated_at = ?
                WHERE operation_id = ?
                """,
                (safe_error, next_attempt_at, stamp, operation_id),
            )
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('last_failure_at', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (stamp,),
            )
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('last_error', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (safe_error,),
            )
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('current_operation', '') "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value"
            )

    def set_current_operation(self, operation_id: str) -> None:
        self.set_meta("current_operation", operation_id)

    def save_mapping(self, table_name: str, local_id: str, remote_record_id: str) -> None:
        stamp = now_iso()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO mappings(table_name, local_id, remote_record_id, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(table_name, local_id) DO UPDATE SET
                    remote_record_id = excluded.remote_record_id,
                    updated_at = excluded.updated_at
                """,
                (table_name, local_id, remote_record_id, stamp, stamp),
            )

    def get_mapping(self, table_name: str, local_id: str) -> str | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT remote_record_id FROM mappings WHERE table_name = ? AND local_id = ?",
                (table_name, local_id),
            ).fetchone()
            return row["remote_record_id"] if row else None

    def pending_count(self) -> int:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS c FROM operations WHERE status NOT IN ('done', 'conflict')"
            ).fetchone()
            return int(row["c"])

    def retry_failed(self, operation_id: str | None = None) -> int:
        """Release failed operations for an explicit user retry."""
        with self._lock, self._connect() as conn:
            if operation_id:
                cursor = conn.execute(
                    """
                    UPDATE operations
                    SET status = 'pending', next_attempt_at = NULL, updated_at = ?
                    WHERE operation_id = ? AND status = 'failed'
                    """,
                    (now_iso(), operation_id),
                )
            else:
                cursor = conn.execute(
                    """
                    UPDATE operations
                    SET status = 'pending', next_attempt_at = NULL, updated_at = ?
                    WHERE status = 'failed'
                    """,
                    (now_iso(),),
                )
            return int(cursor.rowcount)

    def synced_operation_ids(self) -> list[str]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT operation_id FROM operations WHERE status = 'done' ORDER BY updated_at ASC"
            ).fetchall()
            return [row["operation_id"] for row in rows]

    def completed_operations(self) -> list[dict]:
        with self._lock, self._connect() as conn:
            rows = conn.execute("SELECT * FROM operations WHERE status='done' ORDER BY sequence_id").fetchall()
            return [self._row_to_op(row) for row in rows]

    def set_meta(self, key: str, value: str) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT INTO meta(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )

    def publish_remote_snapshot(self, snapshot: dict, mappings: list[tuple]) -> None:
        with self._lock, self._connect() as conn:
            for table, local_id, remote_id in mappings:
                conn.execute(
                    "INSERT INTO mappings VALUES (?, ?, ?, ?, ?) "
                    "ON CONFLICT(table_name, local_id) DO UPDATE SET "
                    "remote_record_id=excluded.remote_record_id, updated_at=excluded.updated_at",
                    (table, local_id, remote_id, now_iso(), now_iso()),
                )
            conn.execute("INSERT INTO meta VALUES ('pull_completed_generation', ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(snapshot.get('pull_generation',0)),))
            conn.execute(
                "INSERT INTO meta VALUES ('remote_snapshot', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (json.dumps(snapshot, ensure_ascii=False),),
            )

    def sync_response(self) -> dict:
        snapshot = json.loads(self.get_meta("remote_snapshot", "null"))
        return {"ok": True, "status": self.status(), "remote_snapshot": snapshot,
                "synced_operation_ids": snapshot["covered_operation_ids"] if snapshot else []}

    def get_meta(self, key: str, default: str = "") -> str:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else default

    def status(self) -> dict[str, Any]:
        with self._lock, self._connect() as conn:
            pending = conn.execute(
                "SELECT COUNT(*) AS c FROM operations WHERE status IN ('pending', 'failed')"
            ).fetchone()["c"]
            failed = conn.execute(
                "SELECT COUNT(*) AS c FROM operations WHERE status = 'failed'"
            ).fetchone()["c"]
            retrying = conn.execute(
                "SELECT COUNT(*) AS c FROM operations "
                "WHERE status = 'failed' AND next_attempt_at IS NOT NULL"
            ).fetchone()["c"]
            next_attempt = conn.execute(
                """
                SELECT next_attempt_at FROM operations
                WHERE status NOT IN ('done', 'conflict')
                ORDER BY sequence_id ASC, rowid ASC LIMIT 1
                """
            ).fetchone()
            done = conn.execute(
                "SELECT COUNT(*) AS c FROM operations WHERE status = 'done'"
            ).fetchone()["c"]
            meta = {
                row["key"]: row["value"]
                for row in conn.execute("SELECT key, value FROM meta").fetchall()
            }
        return {
            "pending_count": int(pending),
            "failed_count": int(failed),
            "retrying_count": int(retrying),
            "done_count": int(done),
            "conflict_count": len(self.conflicted_operations()),
            "current_operation": meta.get("current_operation", ""),
            "last_success_at": meta.get("last_success_at", ""),
            "last_failure_at": meta.get("last_failure_at", ""),
            "last_error": meta.get("last_error", ""),
            "connection_status": meta.get("connection_status", "unknown"),
            "updated_at": meta.get("status_updated_at", ""),
            "next_attempt_at": next_attempt["next_attempt_at"] if next_attempt else "",
        }
