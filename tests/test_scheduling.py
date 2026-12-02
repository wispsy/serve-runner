from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from serve_runner import QueueError, QueueFull, Schedule, SQLiteJobQueue, SQLiteScheduler


def stamp(value):
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp()


class SchedulingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'jobs.db'
        self.now = 135.0
        self.queue = self.open()
        self.scheduler = SQLiteScheduler(self.queue)

    def open(self, **kwargs):
        queue = SQLiteJobQueue(self.path, clock=lambda: self.now, **kwargs)
        self.addCleanup(queue.close)
        return queue

    def spec(self, name='daily', **kwargs):
        return Schedule(name, 'example', b'private-payload', start_at=100, interval_seconds=10, **kwargs)

    def test_bounded_catch_up_survives_restart_without_duplicates(self):
        spec = self.spec(missed='catch_up', overlap='allow', max_catch_up=2)
        self.scheduler.register(spec)
        first = self.scheduler.tick()
        self.assertEqual([job.available_at for job in first.submitted], [100, 110])
        self.assertTrue(first.backlog)
        reopened = SQLiteScheduler(self.open())
        reopened.register(spec)
        second = reopened.tick()
        self.assertEqual([job.available_at for job in second.submitted], [120, 130])
        self.assertFalse(second.backlog)
        self.assertFalse(self.scheduler.tick().submitted)
        self.assertNotIn('private-payload', repr((first, spec)))

    def test_coalesce_skip_and_clock_adjustments(self):
        self.scheduler.register(self.spec(overlap='allow'))
        self.assertEqual([j.available_at for j in self.scheduler.tick().submitted], [130])
        self.now = 125
        self.assertFalse(self.scheduler.tick().submitted)
        self.now = 165
        self.assertEqual([j.available_at for j in self.scheduler.tick().submitted], [160])
        self.scheduler.register(self.spec('skip', missed='skip', misfire_grace=2, overlap='allow'))
        self.assertFalse(self.scheduler.tick().submitted)
        self.now = 171
        result = self.scheduler.tick()
        self.assertEqual(sorted(j.available_at for j in result.submitted), [170, 170])

    def test_overlap_skips_outstanding_attempts_including_queued_work(self):
        self.scheduler.register(self.spec(missed='catch_up'))
        report = self.scheduler.tick()
        self.assertEqual((len(report.submitted), report.suppressed), (1, 3))
        self.queue.cancel(report.submitted[0].id)
        self.now = 140
        self.assertEqual(len(self.scheduler.tick().submitted), 1)

    def test_atomic_cursor_and_submission_rollback(self):
        spec = self.spec(missed='catch_up', overlap='allow')
        self.scheduler.register(spec)
        original = self.queue._submit
        count = 0
        def interrupted(*args, **kwargs):
            nonlocal count
            count += 1
            if count == 2:
                raise QueueFull('interrupted')
            return original(*args, **kwargs)
        with patch.object(self.queue, '_submit', side_effect=interrupted), self.assertRaises(QueueFull):
            self.scheduler.tick()
        restarted = SQLiteScheduler(self.open())
        report = restarted.tick()
        self.assertEqual([job.available_at for job in report.submitted], [100, 110, 120, 130])
        self.assertFalse(self.scheduler.tick().submitted)

    def test_bounds_definition_conflicts_and_two_owners(self):
        scheduler = SQLiteScheduler(self.queue, max_schedules=1)
        scheduler.register(self.spec())
        scheduler.register(self.spec())
        with self.assertRaises(ValueError):
            scheduler.register(replace(self.spec(), payload=b'different'))
        with self.assertRaises(QueueError):
            scheduler.register(self.spec('other'))
        other = SQLiteScheduler(self.open())
        self.assertEqual(len(scheduler.tick().submitted), 1)
        self.assertFalse(other.tick().submitted)
        for values in ({'interval_seconds': True}, {'hour': 24, 'interval_seconds': None},
                       {'timezone': 'missing/zone'}, {'missed': 'all'}, {'max_catch_up': 0},
                       {'start_at': float('nan')}, {'minute': True}):
            with self.subTest(values=values), self.assertRaises(ValueError):
                replace(self.spec(), **values)
        scheduler.remove('daily')
        self.assertFalse(scheduler.tick().submitted)

    def test_zero_epoch_interval_includes_its_first_occurrence(self):
        self.now = 0
        self.scheduler.register(Schedule('epoch', 'example', b'', 0, interval_seconds=60))
        self.assertEqual([job.available_at for job in self.scheduler.tick().submitted], [0])
        self.assertFalse(self.scheduler.tick().submitted)

    def test_daily_dst_gap_and_fold_are_explicit(self):
        spring = Schedule('spring', 'example', b'', start_at=stamp('2026-03-07T00:00:00'),
                          hour=2, minute=30, timezone='America/Los_Angeles')
        before = stamp('2026-03-07T10:30:00')
        self.assertEqual(spring.next_after(before), stamp('2026-03-09T09:30:00'))
        self.assertEqual(spring.latest_at(stamp('2026-03-08T23:00:00')), before)
        fall = replace(spring, name='fall', hour=1, start_at=stamp('2026-11-01T00:00:00'))
        first = fall.next_after(fall.start_at)
        second = replace(fall, fold='second').next_after(fall.start_at)
        self.assertEqual((first, second), (stamp('2026-11-01T08:30:00'), stamp('2026-11-01T09:30:00')))
        self.assertEqual(fall.next_after(first), stamp('2026-11-02T09:30:00'))
        self.now = stamp('2026-11-02T12:00:00')
        self.scheduler.register(fall)
        jobs = self.scheduler.tick().submitted
        self.assertEqual([j.available_at for j in jobs], [stamp('2026-11-02T09:30:00')])

    def test_backup_restores_schedule_cursor_with_jobs(self):
        self.scheduler.register(self.spec(overlap='allow'))
        self.scheduler.tick()
        backup = Path(self.temp.name) / 'backup.db'
        self.queue.backup(backup)
        restored = SQLiteJobQueue(backup, clock=lambda: self.now)
        self.addCleanup(restored.close)
        scheduler = SQLiteScheduler(restored)
        self.assertFalse(scheduler.tick().submitted)
        self.now = 140
        self.assertEqual([j.available_at for j in scheduler.tick().submitted], [140])
