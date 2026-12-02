"""Persistent, bounded UTC-interval and timezone-aware daily scheduling."""

from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone as tz
import hashlib
import json
import math
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .jobs import Job, QueueError, SQLiteJobQueue, _identifier, _number


@dataclass(frozen=True, slots=True)
class Schedule:
    name: str
    kind: str
    payload: bytes = field(repr=False)
    start_at: float
    interval_seconds: float | None = None
    hour: int | None = None
    minute: int = 0
    timezone: str = 'UTC'
    fold: str = 'first'
    missed: str = 'coalesce'
    overlap: str = 'skip'
    max_catch_up: int = 16
    misfire_grace: float = 60.0
    max_attempts: int = 3
    retry_delay: float = 1.0

    def __post_init__(self):
        _identifier(self.name)
        _identifier(self.kind)
        if not isinstance(self.payload, bytes):
            raise ValueError('schedule payload must be bytes')
        object.__setattr__(self, "start_at", _number(self.start_at, 0, 253370764800))
        if (self.interval_seconds is None) == (self.hour is None):
            raise ValueError('choose an interval or a daily hour')
        if self.interval_seconds is not None:
            object.__setattr__(self, "interval_seconds", _number(self.interval_seconds, 1, 31536000))
            if self.timezone != 'UTC' or self.minute != 0:
                raise ValueError('intervals use UTC and no civil minute')
        elif type(self.hour) is not int or not 0 <= self.hour <= 23:
            raise ValueError('daily hour must be 0-23')
        if type(self.minute) is not int or not 0 <= self.minute <= 59:
            raise ValueError('daily minute must be 0-59')
        if not isinstance(self.timezone, str):
            raise ValueError('timezone must be an IANA name')
        try:
            ZoneInfo(self.timezone)
        except (ValueError, ZoneInfoNotFoundError):
            raise ValueError('timezone is unavailable') from None
        if self.fold not in ('first', 'second') or self.missed not in ('skip', 'coalesce', 'catch_up') or self.overlap not in ('allow', 'skip'):
            raise ValueError('invalid scheduling policy')
        if type(self.max_catch_up) is not int or not 1 <= self.max_catch_up <= 256:
            raise ValueError('max_catch_up must be 1-256')
        if type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 1000:
            raise ValueError('max_attempts must be 1-1000')
        object.__setattr__(self, "misfire_grace", _number(self.misfire_grace, 0, 86400))
        object.__setattr__(self, "retry_delay", _number(self.retry_delay, 0, 86400))

    def _civil(self, date):
        zone = ZoneInfo(self.timezone)
        naive = datetime(date.year, date.month, date.day, self.hour, self.minute)
        times = set()
        for fold in (0, 1):
            instant = naive.replace(tzinfo=zone, fold=fold).timestamp()
            if datetime.fromtimestamp(instant, zone).replace(tzinfo=None) == naive:
                times.add(instant)
        if not times:  # DST gap: no occurrence that civil day.
            return None
        return min(times) if self.fold == 'first' else max(times)

    def next_after(self, after):
        if self.interval_seconds is not None:
            if after < self.start_at:
                return self.start_at
            n = max(0, math.floor((after - self.start_at) / self.interval_seconds) + 1)
            return self.start_at + n * self.interval_seconds
        date = datetime.fromtimestamp(max(after, self.start_at), ZoneInfo(self.timezone)).date()
        for offset in range(370):
            instant = self._civil(date + timedelta(days=offset))
            if instant is not None and instant >= self.start_at and instant > after:
                return instant
        raise QueueError('schedule_has_no_future_occurrence')

    def latest_at(self, now):
        if self.interval_seconds is not None:
            n = math.floor((now - self.start_at) / self.interval_seconds)
            return None if n < 0 else self.start_at + n * self.interval_seconds
        date = datetime.fromtimestamp(now, ZoneInfo(self.timezone)).date()
        for offset in range(370):
            instant = self._civil(date - timedelta(days=offset))
            if instant is not None and self.start_at <= instant <= now:
                return instant
        return None

    @property
    def key_prefix(self):
        return 'sched:' + hashlib.sha256(self.name.encode()).hexdigest() + ':'


@dataclass(frozen=True, slots=True)
class ScheduleReport:
    submitted: tuple[Job, ...]
    suppressed: int
    backlog: bool


class SQLiteScheduler:
    """Borrow a queue on its owning thread; enqueue and advance in one transaction."""

    def __init__(self, queue: SQLiteJobQueue, *, max_schedules=128):
        if not isinstance(queue, SQLiteJobQueue) or type(max_schedules) is not int or not 1 <= max_schedules <= 1024:
            raise ValueError('scheduler requires a SQLite queue and 1-1024 schedules')
        self.queue, self.max_schedules = queue, max_schedules
        with queue._transaction():
            queue._db.execute('''CREATE TABLE IF NOT EXISTS runner_schedules (
                name TEXT PRIMARY KEY, definition TEXT NOT NULL, payload BLOB NOT NULL,
                next_at REAL NOT NULL)''')

    def register(self, schedule: Schedule):
        if not isinstance(schedule, Schedule):
            raise ValueError('a Schedule is required')
        self.queue._bytes(schedule.payload, self.queue.limits.max_payload_bytes)
        data = asdict(schedule)
        payload = data.pop('payload')
        definition = json.dumps({'v': 1, **data}, sort_keys=True, separators=(',', ':'), allow_nan=False)
        with self.queue._transaction():
            current = self.queue._db.execute('SELECT definition,payload FROM runner_schedules WHERE name=?', (schedule.name,)).fetchone()
            if current is not None:
                if current['definition'] != definition or current['payload'] != payload:
                    raise ValueError('schedule_definition_conflict')
                return
            if self.queue._db.execute('SELECT count(*) FROM runner_schedules').fetchone()[0] >= self.max_schedules:
                raise QueueError('schedule_capacity_reached')
            self.queue._db.execute('INSERT INTO runner_schedules VALUES(?,?,?,?)',
                                   (schedule.name, definition, payload, schedule.next_after(math.nextafter(schedule.start_at, -math.inf))))

    def remove(self, name):
        """Stop future materialization; already queued/running jobs remain owned by the queue."""
        _identifier(name)
        with self.queue._transaction():
            self.queue._db.execute('DELETE FROM runner_schedules WHERE name=?', (name,))

    def _read(self, row):
        try:
            data = json.loads(row['definition'])
            if data.pop('v') != 1:
                raise ValueError
            return Schedule(payload=row['payload'], **data)
        except (ValueError, TypeError, KeyError):
            raise QueueError('invalid_schedule_definition') from None

    def tick(self, *, now=None):
        now = _number(self.queue._now() if now is None else now, 0, 253370764800)
        submitted, suppressed = [], 0
        # Bound total work even if a database was opened with a larger prior limit.
        with self.queue._transaction():
            names = self.queue._db.execute('SELECT name FROM runner_schedules ORDER BY name LIMIT ?', (self.max_schedules + 1,)).fetchall()
            if len(names) > self.max_schedules:
                raise QueueError('schedule_capacity_reached')
        for row in names:
            with self.queue._transaction():
                current = self.queue._db.execute('SELECT * FROM runner_schedules WHERE name=?', (row['name'],)).fetchone()
                if current is None or current['next_at'] > now:
                    continue
                spec = self._read(current)
                due = current['next_at']
                if spec.missed != 'catch_up':
                    due = spec.latest_at(now)
                for _ in range(spec.max_catch_up if spec.missed == 'catch_up' else 1):
                    if due is None or due > now:
                        break
                    active = spec.overlap == 'skip' and self.queue._db.execute(
                        "SELECT 1 FROM jobs WHERE substr(idempotency_key,1,?)=? AND state IN ('queued','running') LIMIT 1",
                        (len(spec.key_prefix), spec.key_prefix)).fetchone() is not None
                    expired = spec.missed == 'skip' and now - due > spec.misfire_grace
                    if active or expired:
                        suppressed += 1
                    else:
                        submitted.append(self.queue._submit(spec.kind, spec.payload,
                            idempotency_key=spec.key_prefix + float(due).hex(), max_attempts=spec.max_attempts,
                            retry_delay=spec.retry_delay, not_before=due))
                    due = spec.next_after(due if spec.missed == 'catch_up' else now)
                    self.queue._db.execute('UPDATE runner_schedules SET next_at=? WHERE name=?', (due, spec.name))
        with self.queue._transaction():
            backlog = self.queue._db.execute('SELECT 1 FROM runner_schedules WHERE next_at<=? LIMIT 1', (now,)).fetchone() is not None
        return ScheduleReport(tuple(submitted), suppressed, backlog)
