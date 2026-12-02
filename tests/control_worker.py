"""Heartbeat fixture for installed control, secret-reference and activation checks."""

import json
import os
from pathlib import Path
import signal
import socket
import time

path = Path(os.environ['SERVE_HEARTBEAT_PATH'])
pending = path.with_suffix('.pending')
running = True


def stop(*args):
    global running
    running = False


signal.signal(signal.SIGTERM, stop)
progress = 0
if os.environ.get('SERVE_LISTEN_FDS'):
    with socket.socket(fileno=os.dup(int(os.environ['SERVE_LISTEN_FDS'].split(',')[0]))) as listener:
        progress = listener.getsockname()[1]
if os.environ.get('APP_SECRET') == 'private-fixture':
    (path.parent / 'secret-confirmed').touch()
try:
    while running:
        pending.write_text(json.dumps({'timestamp': time.monotonic(), 'ready': True, 'progress': progress}))
        pending.replace(path)
        time.sleep(0.01)
finally:
    pending.unlink(missing_ok=True)
