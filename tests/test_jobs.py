import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from serve_runner import (FunctionSequenceHandler, IdempotencyConflict, JobCancelled, JobLimits,
                           JobState, LeaseLost, QueueError, QueueFull, SQLiteJobQueue, execute_job)


class QueueFixture:
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="runner-jobs-")
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / "jobs.db"
        self.now = 100.0
        self.queue = self.open()

    def open(self, **kwargs):
        queue = SQLiteJobQueue(self.path, clock=lambda: self.now, **kwargs)
        self.addCleanup(queue.close)
        return queue

    def submit(self, **kwargs):
        return self.queue.submit("example", b"private-payload", retry_delay=0, **kwargs)


class JobTests(QueueFixture, unittest.TestCase):
    def test_data_tokens_and_idempotency_key_are_hidden(self):
        job = self.submit(idempotency_key="private-key")
        lease = self.queue.claim("worker")
        current = self.queue.checkpoint(lease, b"private-checkpoint")
        completed = self.queue.complete(lease, b"private-result")
        text = repr((job, lease, current, completed))
        for value in ("private-payload", "private-key", lease.token, "private-checkpoint", "private-result"):
            self.assertNotIn(value, text)

    def test_submission_idempotency_survives_completion_and_full_capacity(self):
        queue = self.open(limits=JobLimits(max_jobs=1))
        job = queue.submit("example", b"payload", idempotency_key="once")
        queue.complete(queue.claim("worker"))
        self.now += 1
        self.assertEqual(queue.submit("example", b"payload", idempotency_key="once").id, job.id)
        with self.assertRaises(IdempotencyConflict):
            queue.submit("example", b"changed", idempotency_key="once")
        with self.assertRaises(QueueFull):
            queue.submit("example", b"new")

    def test_future_ordering_and_handler_filter(self):
        later = self.submit(not_before=101)
        ready = self.queue.submit("other", b"ready")
        self.assertIsNone(self.queue.claim("worker", kinds=("example",)))
        self.assertEqual(self.queue.claim("worker", kinds=("other",)).job.id, ready.id)
        self.now = 101
        self.assertEqual(self.queue.claim("worker").job.id, later.id)

    def test_expiry_checkpoint_and_stale_tokens(self):
        job = self.submit()
        old = self.queue.claim("worker", lease_seconds=10)
        self.queue.checkpoint(old, b"checkpoint")
        self.now = 110
        lease = self.queue.claim("worker", lease_seconds=10)
        self.assertEqual((lease.job.id, lease.job.attempts, lease.job.checkpoint), (job.id, 2, b"checkpoint"))
        self.assertNotEqual(old.token, lease.token)
        for action in (self.queue.check, self.queue.complete, self.queue.fail, self.queue.renew,
                       lambda value: self.queue.checkpoint(value, b"stale"), self.queue.acknowledge_cancel):
            with self.subTest(action=action), self.assertRaises(LeaseLost):
                action(old)
        with self.assertRaises(LeaseLost):
            self.queue.complete(replace(lease, token="forged"))
        self.queue.complete(lease)
        self.assertIsNone(self.queue.claim("worker"))

    def test_expired_attempts_exhaust_and_expired_ack_is_refused_without_reclaim(self):
        job = self.submit(max_attempts=1)
        lease = self.queue.claim("worker", lease_seconds=1)
        self.now = 101
        with self.assertRaises(LeaseLost):
            self.queue.complete(lease)
        self.assertEqual(self.queue.reconcile(), 1)
        self.assertEqual(self.queue.reconcile(), 0)
        self.assertEqual(self.queue.get(job.id).state, JobState.FAILED)
        self.assertEqual(self.queue.get(job.id).error_code, "lease_expired")
        self.assertIsNone(self.queue.claim("worker"))

    def test_retry_delay_failure_and_checkpoint_preservation(self):
        job = self.queue.submit("example", b"x", max_attempts=2, retry_delay=3)
        lease = self.queue.claim("worker")
        self.queue.checkpoint(lease, b"stage-one")
        failed = self.queue.fail(lease, error_code="transient")
        self.assertEqual((failed.state, failed.available_at), (JobState.QUEUED, 103))
        self.assertIsNone(self.queue.claim("worker"))
        self.now = 103
        lease = self.queue.claim("worker")
        self.assertEqual(lease.job.checkpoint, b"stage-one")
        self.assertEqual(self.queue.fail(lease).state, JobState.FAILED)
        self.assertEqual(self.queue.get(job.id).attempts, 2)

    def test_expiry_obeys_declared_retry_delay(self):
        job = self.queue.submit("example", b"x", retry_delay=3)
        self.queue.claim("worker", lease_seconds=1)
        self.now = 101
        self.assertIsNone(self.queue.claim("worker"))
        self.assertEqual(self.queue.get(job.id).available_at, 104)
        self.now = 104
        self.assertEqual(self.queue.claim("worker").job.attempts, 2)

    def test_renewal_keeps_fence_and_extends_current_deadline(self):
        self.submit()
        lease = self.queue.claim("worker", lease_seconds=10)
        self.now = 109
        renewed = self.queue.renew(lease, lease_seconds=20)
        self.assertEqual((renewed.expires_at, renewed.token), (129, lease.token))
        self.now = 111
        self.assertIsNone(self.queue.claim("another"))
        self.assertEqual(self.queue.complete(lease).state, JobState.SUCCEEDED)

    def test_cancel_before_claim_and_after_completion(self):
        job = self.submit()
        self.assertEqual(self.queue.cancel(job.id).state, JobState.CANCELLED)
        self.assertIsNone(self.queue.claim("worker"))
        job = self.submit()
        self.queue.complete(self.queue.claim("worker"))
        self.assertEqual(self.queue.cancel(job.id).state, JobState.SUCCEEDED)

    def test_running_cancellation_fences_writes_and_acknowledges(self):
        job = self.submit()
        lease = self.queue.claim("worker")
        with self.assertRaises(QueueError):
            self.queue.acknowledge_cancel(lease)
        self.assertEqual(self.queue.cancel(job.id).state, JobState.RUNNING)
        for action in (self.queue.complete, self.queue.renew, self.queue.fail, self.queue.check,
                       lambda value: self.queue.checkpoint(value, b"no")):
            with self.subTest(action=action), self.assertRaises(JobCancelled):
                action(lease)
        self.assertEqual(self.queue.acknowledge_cancel(lease).state, JobState.CANCELLED)

    def test_dead_cancelled_worker_reconciles_without_retry(self):
        job = self.submit()
        self.queue.claim("worker", lease_seconds=1)
        self.queue.cancel(job.id)
        self.now = 101
        self.assertIsNone(self.queue.claim("other"))
        self.assertEqual(self.queue.get(job.id).state, JobState.CANCELLED)

    def test_prune_is_explicit_terminal_only_and_forgets_submission_key(self):
        job = self.submit(idempotency_key="once")
        running = self.submit()
        lease = self.queue.claim("worker")
        self.queue.cancel(job.id)
        if lease.job.id == job.id:
            self.queue.acknowledge_cancel(lease)
        self.now = 101
        self.assertEqual(self.queue.prune(before=101), 1)
        self.assertNotEqual(self.submit(idempotency_key="once").id, job.id)
        self.assertIn(self.queue.get(running.id).state, (JobState.QUEUED, JobState.RUNNING))

    def test_backup_reopen_checkpoint_lease_and_idempotency(self):
        job = self.submit(idempotency_key="once")
        lease = self.queue.claim("worker", lease_seconds=10)
        self.queue.checkpoint(lease, b"stored")
        target = self.path.with_name("backup.db")
        self.queue.backup(target)
        with SQLiteJobQueue(target, clock=lambda: 111) as restored:
            lease = restored.claim("restored")
            self.assertEqual((lease.job.id, lease.job.attempts, lease.job.checkpoint), (job.id, 2, b"stored"))
            restored.complete(lease, b"result")
            self.assertEqual(restored.submit("example", b"private-payload", idempotency_key="once", retry_delay=0).id, job.id)
        with SQLiteJobQueue(target) as reopened:
            self.assertEqual(reopened.get(job.id).result, b"result")
        with self.assertRaises(FileExistsError):
            self.queue.backup(target)

    def test_backup_deadline_cleans_partial_destination(self):
        target = self.path.with_name("partial.db")
        self.submit()
        with patch("serve_runner.jobs.time.monotonic", side_effect=[0, 2]):
            with self.assertRaisesRegex(QueueError, "backup_deadline"):
                self.queue.backup(target, timeout=1)
        self.assertFalse(target.exists())
        self.assertIsNotNone(self.queue.claim("worker"))

    def test_backup_sees_committed_wal_snapshot_during_other_write(self):
        job = self.submit()
        target = self.path.with_name("online.db")
        with closing(sqlite3.connect(self.path, autocommit=True)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            writer.execute("UPDATE jobs SET payload=? WHERE id=?", (b"uncommitted", job.id))
            self.queue.backup(target)
            writer.execute("ROLLBACK")
        with SQLiteJobQueue(target) as restored:
            self.assertEqual(restored.get(job.id).payload, job.payload)

    def test_destination_idempotency_prevents_duplicate_effect_after_expiry(self):
        job = self.submit(idempotency_key="operation")
        destination = self.path.with_name("application.db")
        with closing(sqlite3.connect(destination, autocommit=True)) as database:
            database.execute("CREATE TABLE effects(operation TEXT PRIMARY KEY, value TEXT)")
            self.queue.claim("old", lease_seconds=1)
            database.execute("INSERT OR IGNORE INTO effects VALUES(?,?)", (job.id, "done"))
            self.now = 101
            replacement = self.queue.claim("new")
            database.execute("INSERT OR IGNORE INTO effects VALUES(?,?)", (job.id, "done"))
            self.queue.complete(replacement)
            self.assertEqual(database.execute("SELECT count(*) FROM effects").fetchone()[0], 1)

    def test_private_paths_unknown_schema_and_symlinks(self):
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
        link = self.path.with_name("link.db")
        link.symlink_to(self.path)
        with self.assertRaises(QueueError):
            SQLiteJobQueue(link)
        other = self.path.with_name("other.db")
        other.touch(mode=0o600)
        with closing(sqlite3.connect(other)) as database:
            database.execute("CREATE TABLE application(value)")
        with self.assertRaisesRegex(QueueError, "unsupported_queue_schema"):
            SQLiteJobQueue(other)
        public = self.path.parent / "public"
        public.mkdir(mode=0o755)
        public.chmod(0o755)
        with self.assertRaises(QueueError):
            SQLiteJobQueue(public / "jobs.db")
        with closing(sqlite3.connect(other)) as database:
            self.assertEqual(database.execute("SELECT name FROM sqlite_master").fetchone()[0], "application")

    def test_connection_failure_is_redacted(self):
        with patch("serve_runner.jobs.sqlite3.connect", side_effect=sqlite3.OperationalError("private driver details")):
            with self.assertRaisesRegex(QueueError, "^queue_database_unavailable$"):
                SQLiteJobQueue(self.path)

    def test_invalid_metadata_data_and_limits(self):
        for fields in ({"max_jobs": True}, {"max_payload_bytes": 0}, {"timeout_database": float("nan")},
                       {"max_lease_seconds": 10**1000}, {"max_checkpoint_bytes": 2**31}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                JobLimits(**fields)
        for fields in ({"kind": "bad name"}, {"kind": "\ud800"}, {"payload": bytearray(b"x")},
                       {"payload": b"x" * 65537}, {"max_attempts": True}, {"max_attempts": 0},
                       {"retry_delay": -1}, {"not_before": float("inf")}, {"idempotency_key": ""}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                self.queue.submit(**({"kind": "example", "payload": b"x"} | fields))
        for fields in ({"lease_seconds": 0}, {"lease_seconds": 3601}, {"kinds": []}, {"kinds": ()}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                self.queue.claim("worker", **fields)
        lease = self.queue.claim("worker")
        self.assertIsNone(lease)
        self.submit()
        lease = self.queue.claim("worker")
        with self.assertRaises(ValueError):
            self.queue.complete(lease, b"x" * 65537)
        with self.assertRaises(ValueError):
            self.queue.checkpoint(lease, b"x" * (4 * 1024**2 + 1))
        self.assertEqual(self.queue.get(lease.job.id).state, JobState.RUNNING)

    def test_lock_timeout_is_redacted_and_rolls_back(self):
        queue = self.open(limits=JobLimits(timeout_database=0.01))
        job = self.submit()
        with closing(sqlite3.connect(self.path, autocommit=True)) as blocker:
            blocker.execute("BEGIN IMMEDIATE")
            with self.assertRaisesRegex(QueueError, "^queue_database_unavailable$"):
                queue.claim("worker")
            blocker.execute("ROLLBACK")
        self.assertEqual(queue.get(job.id).attempts, 0)
        self.assertEqual(queue.claim("worker").job.id, job.id)

    def test_clock_is_read_after_waiting_for_write_lock(self):
        self.submit()
        initialized, go, waiting = threading.Event(), threading.Event(), threading.Event()
        def claim():
            with SQLiteJobQueue(self.path, clock=lambda: self.now) as queue:
                queue._db.set_trace_callback(lambda statement: waiting.set() if statement == "BEGIN IMMEDIATE" else None)
                initialized.set()
                go.wait(5)
                return queue.claim("worker", lease_seconds=10)
        with ThreadPoolExecutor(max_workers=1) as executor:
            result = executor.submit(claim)
            self.assertTrue(initialized.wait(5))
            with closing(sqlite3.connect(self.path, autocommit=True)) as blocker:
                blocker.execute("BEGIN IMMEDIATE")
                go.set()
                self.assertTrue(waiting.wait(5))
                self.now = 111
                blocker.execute("COMMIT")
            self.assertEqual(result.result(timeout=5).expires_at, 121)

    def test_competing_connections_submit_once_and_claim_once(self):
        barrier = threading.Barrier(8)
        def submit_and_claim(number):
            with SQLiteJobQueue(self.path, clock=lambda: 100) as queue:
                barrier.wait(timeout=5)
                job = queue.submit("example", b"payload", idempotency_key="concurrent")
                return job.id, queue.claim(f"worker-{number}")
        with ThreadPoolExecutor(max_workers=8) as executor:
            results = list(executor.map(submit_and_claim, range(8)))
        self.assertEqual(len({job_id for job_id, _ in results}), 1)
        self.assertEqual(sum(lease is not None for _, lease in results), 1)


class ExecutionTests(QueueFixture, unittest.IsolatedAsyncioTestCase):
    async def test_handler_checkpoints_and_next_attempt_resumes_opaque_data(self):
        job = self.submit()
        async def handler(context):
            context.heartbeat(lease_seconds=60)
            if context.job.checkpoint is None:
                context.checkpoint(b"stage-one")
                raise RuntimeError("private exception value")
            self.assertEqual(context.job.checkpoint, b"stage-one")
            return b"done"
        result = await execute_job(self.queue, self.queue.claim("worker"), handler)
        self.assertEqual((result.state, result.error_code), (JobState.QUEUED, "handler_failed"))
        self.assertNotIn("private exception", repr(result))
        result = await execute_job(self.queue, self.queue.claim("worker"), handler)
        self.assertEqual((result.state, result.result, result.id), (JobState.SUCCEEDED, b"done", job.id))

    async def test_cooperative_job_cancel_blocks_success(self):
        job = self.submit()
        async def handler(context):
            self.queue.cancel(job.id)
            context.check_cancelled()
            self.fail("must not continue")
        result = await execute_job(self.queue, self.queue.claim("worker"), handler)
        self.assertEqual(result.state, JobState.CANCELLED)

    async def test_owner_task_cancellation_releases_for_retry(self):
        job = self.submit()
        ready = asyncio.Event()
        async def handler(context):
            ready.set()
            await asyncio.Event().wait()
        task = asyncio.create_task(execute_job(self.queue, self.queue.claim("worker"), handler))
        await ready.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.queue.get(job.id).error_code, "worker_stopped")
        self.assertEqual(self.queue.claim("replacement").job.attempts, 2)

    async def test_task_cancellation_survives_unavailable_release_database(self):
        queue = self.open(limits=JobLimits(timeout_database=0.01))
        job = self.submit()
        ready = asyncio.Event()
        async def handler(context):
            ready.set()
            await asyncio.Event().wait()
        task = asyncio.create_task(execute_job(queue, queue.claim("worker", lease_seconds=1), handler))
        await ready.wait()
        with closing(sqlite3.connect(self.path, autocommit=True)) as blocker:
            blocker.execute("BEGIN IMMEDIATE")
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            blocker.execute("ROLLBACK")
        self.now = 101
        self.assertEqual(queue.claim("replacement").job.id, job.id)

    async def test_expired_handler_cannot_ack_or_hide_lease_loss(self):
        self.submit()
        async def handler(context):
            self.now = 131
            return b"too late"
        with self.assertRaises(LeaseLost):
            await execute_job(self.queue, self.queue.claim("worker"), handler)
        self.assertEqual(self.queue.claim("replacement").job.attempts, 2)

    async def test_function_sequence_seam_preserves_caller_recovery_options(self):
        self.submit()
        seen = []
        async def execute(**options):
            seen.append(options)
            return {"status": "completed", "outputs": {"ok": True}}
        handler = FunctionSequenceHandler(execute, prepare=lambda context: {"resume": True, "retry": False, "checkpoint": "caller-owned"},
                                          encode=lambda result: b"encoded")
        result = await execute_job(self.queue, self.queue.claim("worker"), handler)
        self.assertEqual((result.state, result.result), (JobState.SUCCEEDED, b"encoded"))
        self.assertEqual(seen, [{"resume": True, "retry": False, "checkpoint": "caller-owned"}])

    async def test_real_process_crashes_before_claim_commit_effect_and_ack(self):
        fixture = Path(__file__).with_name("job_crash_worker.py")
        for stage in ("before_claim", "uncommitted", "claimed", "effect", "completed"):
            with self.subTest(stage=stage), tempfile.TemporaryDirectory(prefix="job-death-") as temporary:
                directory = Path(temporary)
                path, effects = directory / "jobs.db", directory / "effects.db"
                with SQLiteJobQueue(path, clock=lambda: 100) as queue:
                    job = queue.submit("example", b"x", retry_delay=0)
                with closing(sqlite3.connect(effects)) as database:
                    database.execute("CREATE TABLE effects(job_id TEXT)")
                process = await asyncio.create_subprocess_exec(sys.executable, "-I", str(fixture), str(path), str(effects), stage,
                                                               stdout=asyncio.subprocess.PIPE)
                try:
                    self.assertEqual(await asyncio.wait_for(process.stdout.readline(), 5), b"ready\n")
                finally:
                    if process.returncode is None:
                        process.kill()
                    await process.wait()
                with SQLiteJobQueue(path, clock=lambda: 111) as queue:
                    lease = queue.claim("recovered")
                    if stage == "completed":
                        self.assertIsNone(lease)
                        self.assertEqual(queue.get(job.id).result, b"complete")
                    else:
                        self.assertEqual(lease.job.attempts, 1 if stage in ("before_claim", "uncommitted") else 2)
                        if stage == "claimed":
                            self.assertEqual(lease.job.checkpoint, b"prepared")
                        with closing(sqlite3.connect(effects, autocommit=True)) as database:
                            database.execute("INSERT INTO effects(job_id) VALUES(?)", (job.id,))
                        queue.complete(lease)
                    with closing(sqlite3.connect(effects)) as database:
                        count = database.execute("SELECT count(*) FROM effects").fetchone()[0]
                    self.assertEqual(count, 2 if stage == "effect" else 1)
