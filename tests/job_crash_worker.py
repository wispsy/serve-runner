"""Owned subprocess fixture for transaction/claim/effect/ack crash boundaries."""

import sqlite3
from contextlib import closing
import sys
import time

from serve_runner import SQLiteJobQueue


def pause():
    print("ready", flush=True)
    time.sleep(60)


path, effects, stage = sys.argv[1:]
with SQLiteJobQueue(path, clock=lambda: 100) as queue:
    if stage == "before_claim":
        pause()
    if stage == "uncommitted":
        queue._db.set_trace_callback(lambda statement: pause() if statement == "COMMIT" else None)
    lease = queue.claim("crash-worker", lease_seconds=10)
    if stage == "claimed":
        queue.checkpoint(lease, b"prepared")
        pause()
    with closing(sqlite3.connect(effects, autocommit=True)) as database:
        database.execute("INSERT INTO effects(job_id) VALUES(?)", (lease.job.id,))
    if stage == "effect":
        pause()
    queue.complete(lease, b"complete")
    pause()
