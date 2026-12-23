from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class IdempotencyConflict(Exception):
    pass


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


class JobStore:
    def __init__(self, database_path: str):
        self.path = database_path
        Path(database_path).parent.mkdir(parents=True, exist_ok=True) if Path(database_path).parent != Path('.') else None
        self._lock = threading.RLock()
        self._db = sqlite3.connect(database_path, check_same_thread=False, timeout=15)
        self._db.row_factory = sqlite3.Row
        with self._lock:
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA foreign_keys=ON")
            self._db.execute("""CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY, prompt TEXT NOT NULL, request_hash TEXT NOT NULL,
                priority TEXT NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                timeout_seconds REAL, idempotency_key TEXT UNIQUE,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                started_at TEXT, finished_at TEXT, result TEXT, error TEXT,
                enqueued_monotonic REAL, started_monotonic REAL
            )""")
            columns = {row["name"] for row in self._db.execute("PRAGMA table_info(jobs)").fetchall()}
            if "started_monotonic" not in columns:
                self._db.execute("ALTER TABLE jobs ADD COLUMN started_monotonic REAL")
            self._db.commit()
            # In-process workers do not survive restart. Mark unfinished work explicitly.
            now = utcnow()
            self._db.execute("UPDATE jobs SET status='failed', error='service_restarted', finished_at=?, updated_at=? WHERE status IN ('queued','running','retrying')", (now, now))
            self._db.commit()

    def create(self, prompt: str, priority: str, timeout_seconds: float | None, idempotency_key: str | None) -> tuple[dict[str, Any], bool]:
        digest = hashlib.sha256(json.dumps({"prompt": prompt, "priority": priority, "timeout_seconds": timeout_seconds}, sort_keys=True).encode()).hexdigest()
        now = utcnow()
        with self._lock:
            if idempotency_key:
                row = self._db.execute("SELECT * FROM jobs WHERE idempotency_key=?", (idempotency_key,)).fetchone()
                if row:
                    if row["request_hash"] != digest:
                        raise IdempotencyConflict("idempotency key was already used with a different request")
                    return dict(row), False
            job_id = str(uuid.uuid4())
            self._db.execute("INSERT INTO jobs(id,prompt,request_hash,priority,status,timeout_seconds,idempotency_key,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
                             (job_id, prompt, digest, priority, "queued", timeout_seconds, idempotency_key, now, now))
            self._db.commit()
            return dict(self._db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()), True

    def get(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                return None
            value = dict(row)
            if value.get("started_monotonic") is not None and value.get("enqueued_monotonic") is not None:
                value["queue_wait_ms"] = max(0.0, (value["started_monotonic"] - value["enqueued_monotonic"]) * 1000.0)
            else:
                value["queue_wait_ms"] = None
            return value

    def transition(self, job_id: str, new_status: str, *, error: str | None = None, result: str | None = None, increment_attempt: bool = False, started: bool = False, finished: bool = False) -> bool:
        allowed = {"queued": {"running", "retrying", "cancelled", "failed"}, "running": {"retrying", "succeeded", "failed"}, "retrying": {"queued", "cancelled", "failed"}}
        now = utcnow()
        with self._lock:
            row = self._db.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row or new_status not in allowed.get(row["status"], set()):
                return False
            fields = ["status=?", "updated_at=?", "error=?", "result=?"]
            values: list[Any] = [new_status, now, error, result]
            if increment_attempt:
                fields.append("attempts=attempts+1")
            if started:
                fields.append("started_at=?"); values.append(now)
                fields.append("started_monotonic=?"); values.append(__import__("time").monotonic())
            if finished:
                fields.append("finished_at=?"); values.append(now)
            values.append(job_id)
            self._db.execute(f"UPDATE jobs SET {','.join(fields)} WHERE id=?", values)
            self._db.commit()
            return True

    def set_enqueued(self, job_id: str, monotonic_value: float) -> None:
        with self._lock:
            self._db.execute("UPDATE jobs SET enqueued_monotonic=?, started_monotonic=NULL WHERE id=?", (monotonic_value, job_id)); self._db.commit()

    def counts(self) -> dict[str, int]:
        with self._lock:
            rows = self._db.execute("SELECT status,COUNT(*) AS n FROM jobs GROUP BY status").fetchall()
        return {row["status"]: row["n"] for row in rows}

    def completed_waits(self) -> list[tuple[str, float]]:
        with self._lock:
            rows = self._db.execute("SELECT priority, (started_monotonic-enqueued_monotonic)*1000 AS wait_ms FROM jobs WHERE started_monotonic IS NOT NULL AND enqueued_monotonic IS NOT NULL").fetchall()
        return [(row["priority"], max(0.0, float(row["wait_ms"] or 0.0))) for row in rows]

    def delete_rejected(self, job_id: str) -> None:
        with self._lock:
            self._db.execute("DELETE FROM jobs WHERE id=? AND status='failed' AND error='queue_full_or_stopping'", (job_id,))
            self._db.commit()

    def close(self) -> None:
        with self._lock:
            self._db.close()
