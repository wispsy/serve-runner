"""Rehearse interrupted upgrades and clean restores using explicit retained wheels."""

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time


def ledger(path):
    connection = sqlite3.connect(path, autocommit=True)
    connection.execute("CREATE TABLE IF NOT EXISTS effects (id TEXT PRIMARY KEY, value TEXT NOT NULL)")
    return connection


def phase(name, root):
    # Import from the selected isolated installation, never an application payload.
    from serve_runner import (JobState, LeaseLost, QueueError, Schedule,
                              SQLiteJobQueue, SQLiteScheduler)

    root = Path(root)
    live = root / "live"
    snapshot = root / "snapshot"
    if name == "seed":
        live.mkdir(mode=0o700)
        snapshot.mkdir(mode=0o700)
        ids = {}
        with SQLiteJobQueue(live / "jobs.db", clock=lambda: 1000) as queue:
            for kind in ("retry", "cancel_running", "exhausted"):
                job = queue.submit(kind, b"input", max_attempts=1 if kind == "exhausted" else 3,
                                   retry_delay=0, idempotency_key=kind)
                ids[kind] = job.id
                lease = queue.claim("retired-worker", kinds=(kind,), lease_seconds=10)
                queue.checkpoint(lease, b"prepared")
                if kind == "cancel_running":
                    queue.cancel(job.id)
            for kind in ("complete", "cancelled", "queued"):
                job = queue.submit(kind, b"input", idempotency_key=kind)
                ids[kind] = job.id
                if kind == "complete":
                    queue.complete(queue.claim("old-worker", kinds=(kind,)), b"done")
                if kind == "cancelled":
                    queue.cancel(job.id)
            scheduler = SQLiteScheduler(queue)
            scheduler.register(Schedule("every-minute", "scheduled", b"tick", start_at=1000,
                                        interval_seconds=60, overlap="allow"))
            scheduled = scheduler.tick()
            assert len(scheduled.submitted) == 1
            ids["scheduled"] = scheduled.submitted[0].id
            # Destination idempotency is application-owned, outside the queue transaction.
            with closing(ledger(live / "application.db")) as application:
                application.execute("INSERT INTO effects VALUES(?,?)", (ids["retry"], "committed-before-ack"))
                with closing(sqlite3.connect(snapshot / "application.db")) as destination:
                    application.backup(destination)
            queue.backup(snapshot / "jobs.db")
        (root / "ids.json").write_text(json.dumps(ids))
        return {"snapshot": "jobs, cursors and quiesced application state"}

    ids = json.loads((root / "ids.json").read_text())
    if name == "upgrade":
        with SQLiteJobQueue(live / "jobs.db", clock=lambda: 1001) as queue:
            queue.submit("post_snapshot", b"new", idempotency_key="post-snapshot")
        with closing(ledger(live / "application.db")) as application:
            application.execute("INSERT INTO effects VALUES('new-application-data','preserve-on-rollback')")
        # A real process exit interrupts a migration transaction after its writes.
        connection = sqlite3.connect(live / "jobs.db", autocommit=True)
        connection.execute("BEGIN IMMEDIATE")
        connection.execute("PRAGMA user_version=2")
        connection.execute("UPDATE jobs SET checkpoint=? WHERE id=?", (b"uncommitted-upgrade", ids["retry"]))
        (root / "interrupted").write_text("transaction writes reached")
        os._exit(91)

    if name == "rollback":
        assert (root / "interrupted").is_file()
        with SQLiteJobQueue(live / "jobs.db", clock=lambda: 1001) as queue:
            assert queue.get(ids["retry"]).checkpoint == b"prepared"
            assert queue.get(ids["retry"]).state == JobState.RUNNING
            assert SQLiteScheduler(queue).tick().submitted == ()
            assert queue.submit("post_snapshot", b"new", idempotency_key="post-snapshot").attempts == 0
        with closing(ledger(live / "application.db")) as application:
            assert application.execute("SELECT count(*) FROM effects").fetchone()[0] == 2
        return {"interrupted_transaction": "rolled back", "committed_application_rows": 2,
                "artifact_rollback": "prior wheel reopened live state"}

    if name == "restore":
        restored = root / "restored"
        restored.mkdir(mode=0o700)
        for filename in ("jobs.db", "application.db"):
            shutil.copyfile(snapshot / filename, restored / filename)
            (restored / filename).chmod(0o600)
        with SQLiteJobQueue(restored / "jobs.db", clock=lambda: 1011) as queue:
            assert queue.reconcile() == 3
            assert queue.get(ids["cancel_running"]).state == JobState.CANCELLED
            assert queue.get(ids["exhausted"]).state == JobState.FAILED
            assert queue.get(ids["complete"]).state == JobState.SUCCEEDED
            assert queue.get(ids["complete"]).result == b"done"
            assert queue.get(ids["cancelled"]).state == JobState.CANCELLED
            assert queue.get(ids["queued"]).state == JobState.QUEUED
            retry = queue.claim("restored-worker", kinds=("retry",))
            assert retry.job.id == ids["retry"] and retry.job.attempts == 2
            assert retry.job.checkpoint == b"prepared"
            with closing(ledger(restored / "application.db")) as application:
                application.execute("INSERT OR IGNORE INTO effects VALUES(?,?)", (retry.job.id, "repeat-effect"))
                assert application.execute("SELECT count(*) FROM effects").fetchone()[0] == 1
            queue.complete(retry, b"done-after-restore")
            try:
                queue.complete(retry)
            except LeaseLost:
                pass
            else:
                raise AssertionError("completed lease remained writable")
            assert queue.submit("retry", b"input", max_attempts=3, retry_delay=0,
                                idempotency_key="retry").id == ids["retry"]
            scheduler = SQLiteScheduler(queue)
            assert scheduler.tick(now=1011).submitted == ()
            assert len(scheduler.tick(now=1060).submitted) == 1
            assert scheduler.tick(now=1060).submitted == ()
            assert queue.get(ids["scheduled"]).state == JobState.QUEUED
        # Unsupported committed migrations require a compatible artifact or full restore.
        future = restored / "future.db"
        shutil.copyfile(snapshot / "jobs.db", future)
        future.chmod(0o600)
        with closing(sqlite3.connect(future, autocommit=True)) as connection:
            connection.execute("PRAGMA user_version=2")
        try:
            SQLiteJobQueue(future)
        except QueueError as exc:
            assert str(exc) == "unsupported_queue_schema"
        else:
            raise AssertionError("future schema admitted")
        with closing(sqlite3.connect(future)) as connection:
            assert connection.execute("PRAGMA user_version").fetchone()[0] == 2
        return {"expired_leases_reconciled": 3, "retry_attempts": 2,
                "application_effect_rows": 1, "schedule_cursor": "preserved",
                "terminal_states": "preserved", "future_schema": "refused without downgrade"}
    raise ValueError("unknown restoration phase")


def exercise(previous_python, candidate_python, root):
    """Run each phase in a fresh process; no queue connection crosses an upgrade."""
    reports = {}
    script = str(Path(__file__).resolve())
    for name, python in (("seed", previous_python), ("upgrade", candidate_python),
                         ("rollback", previous_python), ("restore", candidate_python)):
        completed = subprocess.run([str(python), "-I", "-W", "error", script,
                                    "--phase", name, "--state", str(root)],
                                   capture_output=True, text=True, timeout=30)
        expected = 91 if name == "upgrade" else 0
        if completed.returncode != expected:
            # Do not put child exception text, paths or database values into receipts.
            raise RuntimeError("restoration_phase_failed:" + name)
        reports[name] = {"exit": 91} if name == "upgrade" else json.loads(completed.stdout)
    return reports


def install(wheel, directory):
    subprocess.run(["uv", "venv", str(directory), "--python", sys.executable], check=True,
                   capture_output=True, timeout=60)
    python = directory / "bin/python"
    subprocess.run(["uv", "pip", "install", "--python", str(python), "--no-deps", str(wheel)],
                   check=True, capture_output=True, timeout=60)
    return python


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous-wheel", type=Path)
    parser.add_argument("--candidate-wheel", type=Path)
    parser.add_argument("--output", type=Path, default=Path("reports/restoration.json"))
    parser.add_argument("--phase", choices=("seed", "upgrade", "rollback", "restore"), help=argparse.SUPPRESS)
    parser.add_argument("--state", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.phase:
        if args.state is None:
            parser.error("--state is required for an isolated phase")
        print(json.dumps(phase(args.phase, args.state)))
        return
    if not args.previous_wheel or not args.candidate_wheel:
        parser.error("--previous-wheel and --candidate-wheel are required")
    report = {"passed": False, "python": platform.python_version(), "platform": platform.system(),
              "sqlite": sqlite3.sqlite_version,
              "source": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()}
    start = time.monotonic()
    try:
        for name in ("previous", "candidate"):
            path = getattr(args, name + "_wheel").resolve()
            if path.suffix != ".whl":
                raise ValueError("an explicit retained wheel is required")
            with path.open("rb") as artifact:
                report[name + "_sha256"] = hashlib.file_digest(artifact, "sha256").hexdigest()
        with tempfile.TemporaryDirectory(prefix="runner-restore-", dir="/tmp") as temporary:
            root = Path(temporary)
            previous = install(args.previous_wheel.resolve(), root / "previous")
            candidate = install(args.candidate_wheel.resolve(), root / "candidate")
            state = root / "state"
            state.mkdir(mode=0o700)
            report["rehearsal"] = exercise(previous, candidate, state)
        report["passed"] = True
    except BaseException as exc:
        report["failure"] = type(exc).__name__
        raise
    finally:
        report["elapsed_seconds"] = round(time.monotonic() - start, 3)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
