import asyncio
from pathlib import Path
import os
import sys
import tempfile
import unittest

from serve_runner import (JobState, JobWorkerLimits, ProcessJobHandler, QueueWorker,
                          Schedule, ScheduledWorker, SQLiteJobQueue, SQLiteScheduler)


class JobWorkerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.now = 100.0
        self.queue = SQLiteJobQueue(Path(self.temp.name) / 'jobs.db', clock=lambda: self.now)
        self.addCleanup(self.queue.close)

    async def wait_for(self, predicate):
        async with asyncio.timeout(3):
            while not predicate():
                await asyncio.sleep(0.001)

    async def test_concurrency_limit_and_async_checkpoints(self):
        jobs = [self.queue.submit('example', bytes([i])) for i in range(5)]
        active = peak = 0
        released = asyncio.Event()
        async def handler(context):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            try:
                context.checkpoint(b'checkpoint')
                await released.wait()
                return context.job.payload
            finally:
                active -= 1
        worker = QueueWorker(self.queue, {'example': handler}, limits=JobWorkerLimits(concurrency=2, poll_interval=0.001))
        await worker.start(())
        self.addAsyncCleanup(worker.stop)
        await self.wait_for(lambda: active == 2)
        self.assertEqual(worker.status.active, 2)
        released.set()
        await self.wait_for(lambda: worker.status.succeeded == 5)
        self.assertEqual(peak, 2)
        for job in jobs:
            self.assertEqual(self.queue.get(job.id).checkpoint, b'checkpoint')
        await worker.stop()
        self.assertFalse(worker.ready)

    async def test_renewal_and_cancelled_job_recovery(self):
        job = self.queue.submit('example', b'data')
        entered, finish = asyncio.Event(), asyncio.Event()
        async def handler(context):
            entered.set()
            await finish.wait()
            return b'done'
        worker = QueueWorker(self.queue, {'example': handler}, limits=JobWorkerLimits(
            poll_interval=0.001, lease_seconds=0.05, renew_interval=0.005, timeout_stop=0.01))
        await worker.start(())
        self.addAsyncCleanup(worker.stop)
        await entered.wait()
        self.now = 100.03
        await asyncio.sleep(0.02)
        self.now = 100.06  # Beyond the original claim; the automatic renewal retains ownership.
        finish.set()
        await self.wait_for(lambda: self.queue.get(job.id).state == JobState.SUCCEEDED)
        await worker.stop()
        entered.clear()
        finish.clear()
        job = self.queue.submit('example', b'cancel')
        worker = QueueWorker(self.queue, {'example': handler}, limits=JobWorkerLimits(poll_interval=0.001, renew_interval=0.005))
        await worker.start(())
        self.addAsyncCleanup(worker.stop)
        await entered.wait()
        self.queue.cancel(job.id)
        await self.wait_for(lambda: self.queue.get(job.id).state == JobState.CANCELLED)
        self.assertEqual(worker.status.cancelled, 1)

    async def test_stop_requeues_and_timeout_exhausts(self):
        job = self.queue.submit('example', b'data')
        entered = asyncio.Event()
        async def blocked(context):
            entered.set()
            await asyncio.Event().wait()
        worker = QueueWorker(self.queue, {'example': blocked}, limits=JobWorkerLimits(timeout_stop=0.01))
        await worker.start(())
        await entered.wait()
        await worker.stop()
        self.assertEqual(self.queue.get(job.id).state, JobState.QUEUED)
        self.queue.cancel(job.id)
        job = self.queue.submit('example', b'data', max_attempts=1)
        worker = QueueWorker(self.queue, {'example': blocked}, limits=JobWorkerLimits(timeout_job=0.01, poll_interval=0.001))
        await worker.start(())
        self.addAsyncCleanup(worker.stop)
        await self.wait_for(lambda: self.queue.get(job.id).state == JobState.FAILED)
        self.assertEqual(self.queue.get(job.id).error_code, 'handler_timeout')

    async def test_process_handler_result_output_cap_and_cancellation(self):
        handler = ProcessJobHandler((sys.executable, '-c', 'import sys;sys.stdout.buffer.write(sys.stdin.buffer.read().upper())'))
        job = self.queue.submit('process', b'hello')
        worker = QueueWorker(self.queue, {'process': handler}, limits=JobWorkerLimits(poll_interval=0.001, timeout_stop=0.01))
        await worker.start(())
        self.addAsyncCleanup(worker.stop)
        await self.wait_for(lambda: self.queue.get(job.id).state == JobState.SUCCEEDED)
        self.assertEqual(self.queue.get(job.id).result, b'HELLO')
        await worker.stop()
        job = self.queue.submit('process', b'hello', max_attempts=1)
        worker = QueueWorker(self.queue, {'process': ProcessJobHandler((sys.executable, '-c', 'import sys;sys.stdout.buffer.write(b"x"*1048576)'), max_output_bytes=2)})
        await worker.start(())
        self.addAsyncCleanup(worker.stop)
        await self.wait_for(lambda: self.queue.get(job.id).state == JobState.FAILED)
        await worker.stop()
        marker = Path(self.temp.name) / 'pid'
        command = (sys.executable, '-c', 'import os,sys,time;from pathlib import Path;Path(sys.stdin.buffer.read().decode()).write_text(str(os.getpid()));time.sleep(60)')
        job = self.queue.submit('process', str(marker).encode())
        worker = QueueWorker(self.queue, {'process': ProcessJobHandler(command, timeout_stop=0.01)}, limits=JobWorkerLimits(timeout_stop=0.01))
        await worker.start(())
        self.addAsyncCleanup(worker.stop)
        await self.wait_for(marker.exists)
        pid = int(marker.read_text())
        await worker.stop()
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)
        self.assertEqual(self.queue.get(job.id).state, JobState.QUEUED)

    async def test_scheduled_worker_materializes_and_limits_are_validated(self):
        scheduler = SQLiteScheduler(self.queue)
        scheduler.register(Schedule('timer', 'example', b'', 100, interval_seconds=10))
        worker = ScheduledWorker(scheduler, poll_interval=0.001)
        await worker.start(())
        self.addAsyncCleanup(worker.stop)
        lease = self.queue.claim('verify')
        self.assertEqual(lease.job.available_at, 100)
        self.queue.complete(lease)
        self.now = 110
        await self.wait_for(lambda: self.queue._db.execute("SELECT count(*) FROM jobs").fetchone()[0] == 2)
        await worker.stop()
        for values in ({'concurrency': True}, {'concurrency': 0}, {'poll_interval': float('nan')},
                       {'renew_interval': 30}, {'timeout_job': 0}):
            with self.subTest(values=values), self.assertRaises(ValueError):
                JobWorkerLimits(**values)
