"""Private, bounded SQLite spool. All disk/network work belongs outside robot loops."""

import hashlib
import json
import os
import random
import sqlite3
import sys
import threading
import time
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

from ._types import EpisodeWriter, FilePath, FileUploader, Identifier, JSONDict, StreamWriter
from .errors import APIError, ProtocolError, TransportError


class _DirectoryLease:
    def __init__(self, path: Path) -> None:
        self.file = path.open("a+b")
        try:
            if sys.platform == "win32":
                import msvcrt

                self.file.write(b"0")
                self.file.flush()
                self.file.seek(0)
                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(self.file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.file.close()
            raise RuntimeError("A synchronization worker already owns this buffer") from None

    def close(self) -> None:
        self.file.close()

    def __del__(self) -> None:
        self.file.close()


class OfflineBuffer:
    """Durable FIFO jobs with stable payloads, per-stream limits and crash recovery.

    One consumer per directory (an OS file lock prevents competing workers).
    Bind scope to API origin/project/robot, never a credential. Terminal errors
    block FIFO until retry(job_id) or discard(job_id) is explicitly requested.
    """

    def __init__(
        self,
        directory: FilePath,
        *,
        scope: str,
        max_bytes: int = 64 * 1024 * 1024,
        max_jobs: int = 10000,
        stream_bytes: int = 8 * 1024 * 1024,
        overflow: str = "reject",
    ) -> None:
        if not scope or len(scope) > 500:
            raise ValueError("Stable origin/project/robot scope required")
        if not 4096 <= stream_bytes <= max_bytes <= 1024**3 or not 1 <= max_jobs <= 100000:
            raise ValueError("Invalid buffer limits")
        if overflow not in ("reject", "drop_oldest"):
            raise ValueError("Unknown overflow policy")
        self.directory = Path(directory)
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.directory.is_symlink():
            raise ValueError("Buffer directory cannot be a symlink")
        os.chmod(self.directory, 0o700)
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._worker_error: str | None = None
        self._guard = _DirectoryLease(self.directory / "consumer.lock")
        self.max_bytes, self.max_jobs, self.stream_bytes = max_bytes, max_jobs, stream_bytes
        self.overflow = overflow
        path = self.directory / "queue.sqlite3"
        if path.is_symlink():
            raise ValueError("Buffer database cannot be a symlink")
        self.db = sqlite3.connect(path, check_same_thread=False, timeout=5)
        os.chmod(path, 0o600)
        # DELETE journal avoids an unbounded WAL; SQLite pages are reused under max_page_count.
        self.db.execute("PRAGMA journal_mode=DELETE")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA max_page_count=" + str((max_bytes * 2 + 8 * 1024**2) // 4096))
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS jobs (id INTEGER PRIMARY KEY AUTOINCREMENT,
          operation TEXT NOT NULL, stream TEXT NOT NULL, payload TEXT NOT NULL,
          digest TEXT NOT NULL, size INTEGER NOT NULL, samples INTEGER NOT NULL,
          blob BLOB, attempts INTEGER NOT NULL DEFAULT 0, due REAL NOT NULL DEFAULT 0,
          blocked INTEGER NOT NULL DEFAULT 0, error TEXT);
        CREATE INDEX IF NOT EXISTS jobs_stream ON jobs(stream);
        CREATE TABLE IF NOT EXISTS receipts (id INTEGER PRIMARY KEY, result TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS gaps (id INTEGER PRIMARY KEY AUTOINCREMENT,
            stream TEXT NOT NULL, samples INTEGER NOT NULL, reason TEXT NOT NULL);
        """)
        fingerprint = hashlib.sha256(scope.encode()).hexdigest()
        with self.db:
            existing = self.db.execute("SELECT value FROM metadata WHERE key='scope'").fetchone()
            if existing and existing[0] != fingerprint:
                self._guard.close()
                raise ValueError("Buffer belongs to another origin/project/robot")
            self.db.execute("INSERT OR IGNORE INTO metadata VALUES ('scope', ?)", (fingerprint,))
            for key in ("dropped_samples", "dropped_jobs", "completed", "retries"):
                self.db.execute("INSERT OR IGNORE INTO metadata VALUES (?, ?)", (key, "0"))

    def _increment(self, key: str, value: int) -> None:
        self.db.execute(
            "UPDATE metadata SET value=CAST(value AS INTEGER)+? WHERE key=?", (value, key)
        )

    def _gap(self, stream: str, samples: int, reason: str) -> None:
        self.db.execute(
            "INSERT INTO gaps(stream,samples,reason) VALUES (?,?,?)", (stream, samples, reason)
        )
        self.db.execute(
            "DELETE FROM gaps WHERE id NOT IN (SELECT id FROM gaps ORDER BY id DESC LIMIT 100)"
        )

    def result(self, job_id: int) -> JSONDict | None:
        """Last 100 successful receipts, including IDs assigned to offline episode starts."""
        with self._lock:
            row = self.db.execute("SELECT result FROM receipts WHERE id=?", (job_id,)).fetchone()
            return cast(JSONDict, json.loads(row[0])) if row else None

    def enqueue(
        self,
        operation: str,
        payload: JSONDict,
        *,
        stream_id: Identifier | None = None,
        samples: int = 0,
    ) -> int | None:
        """Blocking durable write; returns job ID or None on rejected overflow.

        Each stream may use a separate buffer/directory for independent limits/policy.
        Never queue bearer tokens, capability URLs or unbounded application records.
        """
        if operation not in (
            "ingest_stream",
            "create_episode",
            "append_events",
            "complete_episode",
        ):
            raise ValueError("Unsupported synchronization operation")
        if type(samples) is not int or samples < 0:
            raise ValueError("Invalid sample count")
        payload = json.loads(json.dumps(payload, allow_nan=False))
        stream = str(UUID(str(stream_id))) if stream_id else operation
        if operation == "ingest_stream":
            if not stream_id or payload.get("live"):
                raise ValueError("Only historical stream batches can be buffered")
            payload.setdefault("idempotency_key", uuid4().hex)
        if operation == "create_episode":
            payload.setdefault("idempotency_key", uuid4().hex)
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
        size = len(raw.encode())
        if size > min(self.stream_bytes, 2 * 1024 * 1024):
            raise ValueError("Job exceeds buffer/payload limit")
        with self._lock, self.db:
            while True:
                total, count = self.db.execute(
                    "SELECT COALESCE(SUM(size),0), COUNT(*) FROM jobs"
                ).fetchone()
                used = self.db.execute(
                    "SELECT COALESCE(SUM(size),0) FROM jobs WHERE stream=?", (stream,)
                ).fetchone()[0]
                if (
                    total + size <= self.max_bytes
                    and count < self.max_jobs
                    and used + size <= self.stream_bytes
                ):
                    break
                # Never evict the job currently in flight; _lock spans send/ack.
                row = self.db.execute(
                    "SELECT id,samples FROM jobs WHERE stream=? ORDER BY id LIMIT 1", (stream,)
                ).fetchone()
                if self.overflow == "reject" or not row:
                    self._gap(stream, samples, "overflow_rejected")
                    self._increment("dropped_samples", samples)
                    self._increment("dropped_jobs", 1)
                    return None
                self.db.execute("DELETE FROM jobs WHERE id=?", (row[0],))
                self._gap(stream, row[1], "overflow_evicted")
                self._increment("dropped_samples", row[1])
                self._increment("dropped_jobs", 1)
            cursor = self.db.execute(
                "INSERT INTO jobs(operation,stream,payload,digest,size,samples) VALUES "
                "(?,?,?,?,?,?)",
                (
                    operation,
                    stream,
                    raw,
                    hashlib.sha256(raw.encode()).hexdigest(),
                    size,
                    samples,
                ),
            )
            return cursor.lastrowid

    def enqueue_file(
        self, path: FilePath, *, content_type: str = "application/octet-stream", **metadata: Any
    ) -> int | None:
        """Snapshot a bounded file before returning; retries resume verified multipart upload.

        Run on a data worker, never in a robot control loop. The snapshot is kept in
        SQLite, so removal and job acknowledgement are atomic. Limit files to 64 MiB.
        """
        source = Path(path)
        limit = min(self.stream_bytes, self.max_bytes, 64 * 1024 * 1024)
        with source.open("rb") as handle:
            blob = handle.read(limit + 1)
        if not blob or len(blob) > limit:
            raise ValueError("File exceeds snapshot limit or is empty")
        payload = dict(
            content_type=content_type,
            idempotency_key=uuid4().hex,
            _filename=source.name,
            **metadata,
        )
        raw = json.dumps(payload, sort_keys=True, allow_nan=False)
        size = len(blob) + len(raw.encode())
        if len(raw.encode()) > 16384:
            raise ValueError("File metadata exceeds limit")
        with self._lock, self.db:
            used, count = self.db.execute(
                "SELECT COALESCE(SUM(size),0),COUNT(*) FROM jobs"
            ).fetchone()
            stream_used = self.db.execute(
                "SELECT COALESCE(SUM(size),0) FROM jobs WHERE stream='files'"
            ).fetchone()[0]
            if (
                used + size > self.max_bytes
                or stream_used + size > self.stream_bytes
                or count >= self.max_jobs
            ):
                self._increment("dropped_jobs", 1)
                return None
            return self.db.execute(
                "INSERT INTO jobs(operation,stream,payload,digest,size,samples,blob) "
                "VALUES (?,?,?,?,?,0,?)",
                (
                    "upload_file",
                    "files",
                    raw,
                    hashlib.sha256(raw.encode() + blob).hexdigest(),
                    size,
                    blob,
                ),
            ).lastrowid

    def status(self) -> JSONDict:
        with self._lock:
            count, size, blocked = self.db.execute(
                "SELECT COUNT(*),COALESCE(SUM(size),0),COALESCE(SUM(blocked),0) FROM jobs"
            ).fetchone()
            counters = {
                k: int(v)
                for k, v in self.db.execute("SELECT key,value FROM metadata WHERE key!='scope'")
            }
            jobs = [
                dict(
                    zip(
                        ("id", "operation", "stream", "attempts", "blocked", "error"),
                        r,
                        strict=False,
                    )
                )
                for r in self.db.execute(
                    "SELECT id,operation,stream,attempts,blocked,error FROM jobs ORDER BY "
                    "id LIMIT 100"
                )
            ]
            gaps = [
                dict(stream=r[0], samples=r[1], reason=r[2])
                for r in self.db.execute(
                    "SELECT stream,samples,reason FROM gaps ORDER BY id DESC LIMIT 100"
                )
            ]
            return dict(
                worker_running=bool(self._thread and self._thread.is_alive()),
                worker_error=self._worker_error,
                pending=count,
                bytes=size,
                blocked=blocked,
                jobs=jobs,
                gaps=gaps,
                **counters,
            )

    def report(self) -> JSONDict:
        """Return a bounded diagnostic snapshot without customer payloads or paths."""
        with self._lock:
            status = self.status()
            jobs = [
                dict(
                    id=r[0],
                    operation=r[1],
                    stream=r[2],
                    attempts=r[3],
                    blocked=bool(r[4]),
                    error=r[5],
                    size_bytes=r[6],
                    samples=r[7],
                    next_retry_at=float(r[8]),
                )
                for r in self.db.execute(
                    "SELECT id,operation,stream,attempts,blocked,error,size,samples,due "
                    "FROM jobs ORDER BY id LIMIT 25"
                )
            ]
            receipts = [
                dict(job_id=r[0], **json.loads(r[1]))
                for r in self.db.execute("SELECT id,result FROM receipts ORDER BY id DESC LIMIT 25")
            ]
            return dict(
                buffer_id=self.db.execute(
                    "SELECT value FROM metadata WHERE key='scope'"
                ).fetchone()[0],
                **{
                    k: status[k]
                    for k in (
                        "pending",
                        "bytes",
                        "blocked",
                        "completed",
                        "retries",
                        "dropped_samples",
                        "dropped_jobs",
                        "worker_running",
                        "worker_error",
                    )
                },
                max_bytes=self.max_bytes,
                max_jobs=self.max_jobs,
                stream_bytes=self.stream_bytes,
                overflow=self.overflow,
                jobs=jobs,
                receipts=receipts,
            )

    def retry(self, job_id: int) -> None:
        with self._lock, self.db:
            self.db.execute("UPDATE jobs SET blocked=0,due=0,error=NULL WHERE id=?", (job_id,))

    def discard(self, job_id: int) -> None:
        with self._lock, self.db:
            row = self.db.execute(
                "SELECT samples,stream FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
            if row:
                self._gap(row[1], row[0], "explicit_discard")
                self._increment("dropped_samples", row[0])
                self._increment("dropped_jobs", 1)
                self.db.execute("DELETE FROM jobs WHERE id=?", (job_id,))

    def sync_once(self, client: object) -> bool:
        """Send at most one FIFO job. Safe to retry after a process crash."""
        with self._lock:
            row = self.db.execute(
                "SELECT id,operation,stream,payload,digest,attempts,due,blocked FROM "
                "jobs ORDER BY id LIMIT 1"
            ).fetchone()
            if not row or row[7] or row[6] > time.time():
                return False
            job_id, op, stream, raw, digest, attempts, _, _ = row
            try:
                blob_row = self.db.execute("SELECT blob FROM jobs WHERE id=?", (job_id,)).fetchone()
                blob = blob_row[0] or b""
                if hashlib.sha256(raw.encode() + blob).hexdigest() != digest:
                    raise ValueError("Integrity mismatch")
                payload = json.loads(raw)
                if op == "upload_file":
                    import tempfile

                    # Private bounded scratch snapshot is deleted even after errors.
                    with tempfile.TemporaryDirectory(prefix="exprts-sync-") as scratch:
                        filename = payload.pop("_filename", "recording.bin")
                        if Path(filename).name != filename or filename in (".", ".."):
                            raise ValueError("Invalid snapshot filename")
                        path = Path(scratch) / filename
                        path.write_bytes(blob)
                        result = cast(FileUploader, client).upload_file(path, **payload)
                elif op == "ingest_stream":
                    result = cast(StreamWriter, client).ingest_stream(stream, payload)
                elif op == "create_episode":
                    result = cast(EpisodeWriter, client).create_episode(**payload)
                else:
                    episode = str(UUID(payload.pop("episode_id")))
                    if op == "append_events":
                        result = cast(EpisodeWriter, client).append_events(
                            episode, payload["events"]
                        )
                    else:
                        result = cast(EpisodeWriter, client).complete_episode(episode, **payload)
            except Exception as error:
                retryable = (
                    isinstance(error, TransportError)
                    or isinstance(error, APIError)
                    and error.retryable
                )
                delay = random.uniform(1, min(60, 2 ** min(attempts + 1, 6)))
                if isinstance(error, APIError) and error.retry_after is not None:
                    delay = max(delay, min(error.retry_after, 3600))
                # Persist only sanitized codes; arbitrary exceptions may contain secrets.
                code = (
                    "http_" + str(error.status_code)
                    if isinstance(error, APIError)
                    else "transport"
                    if retryable
                    else "validation_or_integrity"
                )
                with self.db:
                    self.db.execute(
                        "UPDATE jobs SET attempts=attempts+1,due=?,blocked=?,error=? WHERE id=?",
                        (time.time() + delay, int(not retryable), code, job_id),
                    )
                    self._increment("retries", int(retryable))
                return False
            with self.db:
                # Keep only bounded identifiers/status; never store capabilities or credentials.
                if isinstance(result, dict):
                    result = result.get("data", result)
                    receipt: dict[str, str] = {
                        k: str(result[k])[:100]
                        for k in ("id", "file_id", "status", "state")
                        if isinstance(result, dict) and k in result
                    }
                else:
                    receipt = {}
                from datetime import datetime, timezone

                receipt["acknowledged_at"] = datetime.now(timezone.utc).isoformat()
                self.db.execute("INSERT INTO receipts VALUES (?,?)", (job_id, json.dumps(receipt)))
                self.db.execute(
                    "DELETE FROM receipts WHERE id NOT IN (SELECT id FROM receipts ORDER "
                    "BY id DESC LIMIT 100)"
                )
                self.db.execute("DELETE FROM jobs WHERE id=?", (job_id,))
                self._increment("completed", 1)
            return True

    def start(
        self, client: object, *, report_interval_seconds: float | None = None
    ) -> "OfflineBuffer":
        """Start background recovery outside control loops. Single consumer per directory."""
        if report_interval_seconds is not None and not 30 <= report_interval_seconds <= 3600:
            raise ValueError("Report interval must be 30–3600 seconds")
        reporter = (
            getattr(client, "report_sync", None) if report_interval_seconds is not None else None
        )
        if report_interval_seconds is not None and not callable(reporter):
            raise ValueError("This client does not support device synchronization reports")
        with self._lock:
            if self._thread and self._thread.is_alive():
                return self
            self._worker_error = None
            self._stop.clear()

            def run() -> None:
                next_report = 0.0
                while not self._stop.is_set():
                    try:
                        if reporter is not None and time.monotonic() >= next_report:
                            # Metadata reporting shares the existing background worker;
                            # failures never block or discard queued customer data.
                            next_report = time.monotonic() + float(report_interval_seconds or 30)
                            try:
                                reporter(self.report())
                            except APIError as error:
                                if not error.retryable:
                                    next_report = float("inf")
                                elif error.retry_after:
                                    next_report = max(
                                        next_report, time.monotonic() + min(error.retry_after, 3600)
                                    )
                            except ProtocolError:
                                next_report = float("inf")
                            except TransportError:
                                pass
                        if not self.sync_once(client):
                            self._stop.wait(0.5)
                    except (sqlite3.Error, OSError):
                        self._worker_error = "local_storage_unavailable"
                        return

            self._thread = threading.Thread(target=run, daemon=True, name="exprts-offline-sync")
            self._thread.start()
        return self

    def close(self, timeout: float = 5) -> bool:
        self._stop.set()
        if self._thread:
            self._thread.join(max(0, min(timeout, 60)))
            if self._thread.is_alive():
                return False
        with self._lock:
            if self._guard:
                self._guard.close()
            self.db.close()
        return True
