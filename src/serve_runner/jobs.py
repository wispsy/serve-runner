"""Single-host, at-least-once jobs with transactional, fenced SQLite leases."""

from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from enum import StrEnum
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import secrets
import sqlite3
import stat
import time
from typing import Protocol
from uuid import uuid4


class QueueError(RuntimeError):
    """Queue failure with fixed metadata, excluding application data."""


class QueueFull(QueueError):
    pass


class LeaseLost(QueueError):
    pass


class JobCancelled(QueueError):
    pass


class IdempotencyConflict(QueueError):
    pass


class JobState(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


def _identifier(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 128 or any(ord(c) < 33 or ord(c) == 127 or 0xD800 <= ord(c) <= 0xDFFF for c in value):
        raise ValueError("job metadata requires 1-128 visible non-space characters")


def _number(value, minimum, maximum):
    if type(value) not in (int, float) or not minimum <= value <= maximum or not math.isfinite(value):
        raise ValueError("job time or duration is outside its finite range")
    return float(value)


@dataclass(frozen=True, slots=True)
class JobLimits:
    max_jobs: int = 10000
    max_payload_bytes: int = 65536
    max_checkpoint_bytes: int = 4 * 1024**2
    max_result_bytes: int = 65536
    timeout_database: float = 5.0
    max_lease_seconds: float = 3600.0

    def __post_init__(self):
        for name in ("max_jobs", "max_payload_bytes", "max_checkpoint_bytes", "max_result_bytes"):
            value = getattr(self, name)
            if type(value) is not int or not 1 <= value <= 2**31 - 1:
                raise ValueError("job capacities must be bounded positive integers")
        _number(self.timeout_database, 0.001, 300)
        _number(self.max_lease_seconds, 0.001, 86400)


@dataclass(frozen=True, slots=True)
class Job:
    id: str
    kind: str
    payload: bytes = field(repr=False)
    state: JobState
    attempts: int
    max_attempts: int
    available_at: float
    created_at: float
    updated_at: float
    retry_delay: float
    idempotency_key: str | None = field(default=None, repr=False)
    checkpoint: bytes | None = field(default=None, repr=False)
    result: bytes | None = field(default=None, repr=False)
    cancel_requested: bool = False
    error_code: str | None = None


@dataclass(frozen=True, slots=True)
class JobLease:
    job: Job
    worker: str
    expires_at: float
    token: str = field(repr=False)


class JobQueue(Protocol):
    """Blocking persistence seam; each owner uses its own connection/thread."""

    def submit(self, kind: str, payload: bytes, *, idempotency_key: str | None = None,
               max_attempts: int = 3, retry_delay: float = 1, not_before: float | None = None) -> Job: ...
    def get(self, job_id: str) -> Job: ...
    def claim(self, worker: str, *, lease_seconds: float = 30, kinds: tuple[str, ...] | None = None) -> JobLease | None: ...
    def check(self, lease: JobLease) -> Job: ...
    def renew(self, lease: JobLease, *, lease_seconds: float = 30) -> JobLease: ...
    def checkpoint(self, lease: JobLease, data: bytes) -> Job: ...
    def complete(self, lease: JobLease, result: bytes | None = None) -> Job: ...
    def fail(self, lease: JobLease, *, error_code: str = "handler_failed", retry_delay: float | None = None) -> Job: ...
    def cancel(self, job_id: str) -> Job: ...
    def acknowledge_cancel(self, lease: JobLease) -> Job: ...
    def reconcile(self) -> int: ...


_APPLICATION_ID = 0x5352564A
_SCHEMA = """
CREATE TABLE jobs (
    id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload BLOB NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','failed','cancelled')),
    attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
    available_at REAL NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL,
    retry_delay REAL NOT NULL, idempotency_key TEXT UNIQUE, request_hash BLOB NOT NULL,
    checkpoint BLOB, result BLOB, cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK(cancel_requested IN (0,1)),
    error_code TEXT, lease_token TEXT, worker TEXT, lease_until REAL,
    CHECK(attempts >= 0 AND attempts <= max_attempts AND max_attempts > 0),
    CHECK((state = 'running' AND lease_token IS NOT NULL AND worker IS NOT NULL AND lease_until IS NOT NULL)
       OR (state != 'running' AND lease_token IS NULL AND worker IS NULL AND lease_until IS NULL))
);
"""


def _private_path(path, *, create, exclusive=False):
    path = Path(path).absolute()
    path.parent.mkdir(mode=0o700, exist_ok=True)
    parent = path.parent.stat()
    if not stat.S_ISDIR(parent.st_mode) or parent.st_mode & 0o077 or parent.st_uid != os.getuid():
        raise QueueError("queue_directory_must_be_private_and_owned")
    if create:
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0), 0o600)
        except FileExistsError:
            if exclusive:
                raise FileExistsError("backup_destination_exists") from None
        else:
            os.close(fd)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077 or info.st_uid != os.getuid():
        raise QueueError("queue_file_must_be_private_owned_and_regular")
    return path


def _job(row):
    return Job(**{name: (JobState(row[name]) if name == "state" else bool(row[name]) if name == "cancel_requested" else row[name])
                  for name in Job.__dataclass_fields__})


class SQLiteJobQueue:
    """One connection, local filesystem, serialized short writes; no handler runs in a transaction."""

    def __init__(self, path, *, limits: JobLimits | None = None, clock=time.time):
        self.limits, self.clock = JobLimits() if limits is None else limits, clock
        if not isinstance(self.limits, JobLimits) or not callable(clock):
            raise ValueError("job limits and a callable clock are required")
        if os.name != "posix":
            raise NotImplementedError("job storage is qualified on Linux and macOS")
        self.path = _private_path(path, create=True)
        try:
            self._db = sqlite3.connect(self.path, timeout=self.limits.timeout_database, autocommit=True)
        except sqlite3.Error:
            raise QueueError("queue_database_unavailable") from None
        self._db.row_factory = sqlite3.Row
        try:
            with self._transaction():
                version = self._db.execute("PRAGMA user_version").fetchone()[0]
                identity = self._db.execute("PRAGMA application_id").fetchone()[0]
                if version == 0 and identity == 0 and not self._db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone():
                    self._db.execute(_SCHEMA)
                    self._db.execute("CREATE INDEX runnable_jobs ON jobs(state, available_at, created_at, id)")
                    self._db.execute(f"PRAGMA application_id={_APPLICATION_ID}")
                    self._db.execute("PRAGMA user_version=1")
                elif version != 1 or identity != _APPLICATION_ID:
                    raise QueueError("unsupported_queue_schema")
            if self._db.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() != "wal":
                raise QueueError("queue_requires_wal")
            self._db.execute("PRAGMA synchronous=FULL")
        except BaseException as exc:
            self._db.close()
            if isinstance(exc, sqlite3.Error):
                raise QueueError("queue_database_unavailable") from None
            raise

    @contextmanager
    def _transaction(self):
        try:
            self._db.execute("BEGIN IMMEDIATE")
            yield
            self._db.execute("COMMIT")
        except BaseException as exc:
            if self._db.in_transaction:
                with suppress(sqlite3.Error):
                    self._db.execute("ROLLBACK")
            if isinstance(exc, sqlite3.Error):
                raise QueueError("queue_database_unavailable") from None
            raise

    def _now(self):
        return _number(self.clock(), 0, 2**53)

    def _bytes(self, value, maximum):
        if not isinstance(value, bytes) or len(value) > maximum:
            raise ValueError("job data must be immutable bytes within its budget")

    def _get(self, job_id):
        row = self._db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise KeyError("job_not_found")
        return row

    def get(self, job_id):
        _identifier(job_id)
        try:
            return _job(self._get(job_id))
        except sqlite3.Error:
            raise QueueError("queue_database_unavailable") from None

    def submit(self, kind, payload, *, idempotency_key=None, max_attempts=3, retry_delay=1, not_before=None):
        with self._transaction():
            return self._submit(kind, payload, idempotency_key=idempotency_key, max_attempts=max_attempts,
                                retry_delay=retry_delay, not_before=not_before)

    def _submit(self, kind, payload, *, idempotency_key=None, max_attempts=3, retry_delay=1, not_before=None):
        _identifier(kind)
        self._bytes(payload, self.limits.max_payload_bytes)
        if idempotency_key is not None:
            _identifier(idempotency_key)
        if type(max_attempts) is not int or not 1 <= max_attempts <= 1000:
            raise ValueError("max_attempts must be an integer from 1 to 1000")
        retry_delay = _number(retry_delay, 0, 86400)
        if not_before is not None:
            not_before = _number(not_before, 0, 2**53)
        fingerprint = hashlib.sha256(json.dumps([kind, max_attempts, retry_delay, not_before], separators=(",", ":")).encode() + b"\0" + payload).digest()
        now = self._now()
        if idempotency_key is not None:
            existing = self._db.execute("SELECT * FROM jobs WHERE idempotency_key=?", (idempotency_key,)).fetchone()
            if existing is not None:
                if not hmac.compare_digest(existing["request_hash"], fingerprint):
                    raise IdempotencyConflict("idempotency_key_conflict")
                return _job(existing)
        if self._db.execute("SELECT count(*) FROM jobs").fetchone()[0] >= self.limits.max_jobs:
            raise QueueFull("queue_job_limit")
        job_id = uuid4().hex
        self._db.execute("""INSERT INTO jobs(id,kind,payload,state,max_attempts,available_at,created_at,updated_at,
                         retry_delay,idempotency_key,request_hash) VALUES(?,?,?,'queued',?,?,?,?,?,?,?)""",
                         (job_id, kind, payload, max_attempts, now if not_before is None else not_before,
                          now, now, retry_delay, idempotency_key, fingerprint))
        return _job(self._get(job_id))

    def _reconcile(self, now):
        result = self._db.execute("""UPDATE jobs SET
            state=CASE WHEN cancel_requested=1 THEN 'cancelled' WHEN attempts>=max_attempts THEN 'failed' ELSE 'queued' END,
            available_at=?+retry_delay, updated_at=?, error_code=CASE WHEN cancel_requested=1 THEN NULL ELSE 'lease_expired' END,
            lease_token=NULL,worker=NULL,lease_until=NULL WHERE state='running' AND lease_until<=?""", (now, now, now))
        return result.rowcount

    def reconcile(self):
        with self._transaction():
            return self._reconcile(self._now())

    def claim(self, worker, *, lease_seconds=30, kinds=None):
        _identifier(worker)
        duration = _number(lease_seconds, 0.001, self.limits.max_lease_seconds)
        if kinds is not None:
            if not isinstance(kinds, tuple) or not 1 <= len(kinds) <= 64:
                raise ValueError("claim kinds must be a tuple of 1-64 identifiers")
            for kind in kinds:
                _identifier(kind)
        with self._transaction():
            now = self._now()
            self._reconcile(now)
            clause = "" if kinds is None else " AND kind IN (" + ",".join("?" for _ in kinds) + ")"
            row = self._db.execute("SELECT id FROM jobs WHERE state='queued' AND available_at<=?" + clause +
                                   " ORDER BY available_at,created_at,id LIMIT 1", (now, *(kinds or ()))).fetchone()
            if row is None:
                return None
            token = secrets.token_urlsafe(32)
            self._db.execute("""UPDATE jobs SET state='running', attempts=attempts+1, updated_at=?,
                             lease_token=?,worker=?,lease_until=? WHERE id=?""", (now, token, worker, now + duration, row["id"]))
            return JobLease(_job(self._get(row["id"])), worker, now + duration, token)

    def _owned(self, lease, now, *, allow_cancel=False):
        if not isinstance(lease, JobLease):
            raise ValueError("a JobLease is required")
        try:
            row = self._get(lease.job.id)
        except KeyError:
            raise LeaseLost("job_lease_lost") from None
        if row["state"] != "running" or row["lease_until"] <= now or row["worker"] != lease.worker or not hmac.compare_digest(row["lease_token"], lease.token):
            raise LeaseLost("job_lease_lost")
        if row["cancel_requested"] and not allow_cancel:
            raise JobCancelled("job_cancel_requested")
        return row

    def check(self, lease):
        with self._transaction():
            return _job(self._owned(lease, self._now()))

    def renew(self, lease, *, lease_seconds=30):
        duration = _number(lease_seconds, 0.001, self.limits.max_lease_seconds)
        with self._transaction():
            now = self._now()
            self._owned(lease, now)
            self._db.execute("UPDATE jobs SET lease_until=?,updated_at=? WHERE id=?", (now + duration, now, lease.job.id))
            return JobLease(_job(self._get(lease.job.id)), lease.worker, now + duration, lease.token)

    def checkpoint(self, lease, data):
        self._bytes(data, self.limits.max_checkpoint_bytes)
        with self._transaction():
            now = self._now()
            self._owned(lease, now)
            self._db.execute("UPDATE jobs SET checkpoint=?,updated_at=? WHERE id=?", (data, now, lease.job.id))
            return _job(self._get(lease.job.id))

    def _finish(self, lease, state, now, *, result=None, error_code=None, available_at=None):
        self._db.execute("""UPDATE jobs SET state=?,result=?,error_code=?,available_at=coalesce(?,available_at),updated_at=?,
                         lease_token=NULL,worker=NULL,lease_until=NULL WHERE id=?""",
                         (state, result, error_code, available_at, now, lease.job.id))
        return _job(self._get(lease.job.id))

    def complete(self, lease, result=None):
        if result is not None:
            self._bytes(result, self.limits.max_result_bytes)
        with self._transaction():
            now = self._now()
            self._owned(lease, now)
            return self._finish(lease, "succeeded", now, result=result)

    def fail(self, lease, *, error_code="handler_failed", retry_delay=None):
        _identifier(error_code)
        if retry_delay is not None:
            retry_delay = _number(retry_delay, 0, 86400)
        with self._transaction():
            now = self._now()
            row = self._owned(lease, now)
            delay = row["retry_delay"] if retry_delay is None else retry_delay
            state = "failed" if row["attempts"] >= row["max_attempts"] else "queued"
            return self._finish(lease, state, now, error_code=error_code, available_at=now + delay)

    def cancel(self, job_id):
        _identifier(job_id)
        with self._transaction():
            row = self._get(job_id)
            if row["state"] in ("queued", "running"):
                self._db.execute("""UPDATE jobs SET cancel_requested=1,updated_at=?,state=CASE WHEN state='queued'
                                  THEN 'cancelled' ELSE state END WHERE id=?""", (self._now(), job_id))
            return _job(self._get(job_id))

    def acknowledge_cancel(self, lease):
        with self._transaction():
            now = self._now()
            row = self._owned(lease, now, allow_cancel=True)
            if not row["cancel_requested"]:
                raise QueueError("job_cancellation_not_requested")
            return self._finish(lease, "cancelled", now)

    def prune(self, *, before, limit=1000):
        """Explicitly forget terminal jobs AND their submission idempotency keys."""
        before = _number(before, 0, 2**53)
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("prune limit must be an integer from 1 to 1000")
        with self._transaction():
            return self._db.execute("""DELETE FROM jobs WHERE id IN (SELECT id FROM jobs WHERE
                state IN ('succeeded','failed','cancelled') AND updated_at<? ORDER BY updated_at,id LIMIT ?)""", (before, limit)).rowcount

    def backup(self, path, *, timeout=30):
        """Create a new consistent SQLite snapshot; caller owns cross-store coordination."""
        timeout = _number(timeout, 0.001, 300)
        target = Path(path).absolute()
        target.parent.mkdir(mode=0o700, exist_ok=True)
        if target.exists() or target.is_symlink():
            raise FileExistsError("backup_destination_exists")
        temporary = _private_path(target.with_name("." + target.name + "." + uuid4().hex + ".tmp"), create=True, exclusive=True)
        begin = time.monotonic()
        def progress(status, remaining, total):
            if time.monotonic() - begin > timeout:
                raise QueueError("queue_backup_deadline")
        try:
            destination = sqlite3.connect(temporary, autocommit=True)
            try:
                self._db.backup(destination, pages=128, progress=progress, sleep=0.01)
                if destination.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise QueueError("queue_backup_integrity_failed")
            finally:
                destination.close()
            # Publish only a complete copy; link refuses a concurrent destination.
            fd = os.open(temporary, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            os.link(temporary, target)
            temporary.unlink()
            fd = os.open(target.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except BaseException as exc:
            temporary.unlink(missing_ok=True)
            if isinstance(exc, sqlite3.Error):
                raise QueueError("queue_backup_failed") from None
            raise
        return target

    def close(self):
        self._db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
