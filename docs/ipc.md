# Private local IPC

IPCServer and IPCClient provide version-one, length-framed JSON pub/sub on a caller-selected Unix socket. The base package has no gateway dependency. Each registered peer has its own 32–256-byte credential; hmac comparison authenticates that peer rather than trusting a peer name supplied in a publish message. Credentials are never included in exceptions or representations.

```python
import asyncio
from pathlib import Path
import secrets
import tempfile
from serve_runner import IPCClient, IPCServer

async def example():
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "events.sock"
        credentials = {"publisher": secrets.token_bytes(32), "subscriber": secrets.token_bytes(32)}
        async with IPCServer(path, credentials):
            async with await IPCClient.connect(path, "subscriber", credentials["subscriber"]) as subscriber:
                await subscriber.subscribe("updates")
                async with await IPCClient.connect(path, "publisher", credentials["publisher"]) as publisher:
                    report = await publisher.publish("updates", b"hello")
                    print(report, (await subscriber.receive()).payload)

asyncio.run(example())
```

The runtime directory must be owned and private (0700); the socket is 0600. The server refuses to overwrite an existing path and removes only the inode it created. Linux additionally checks SO_PEERCRED UID. macOS uses endpoint permissions plus per-peer credentials; Windows is not qualified. Use a protected runtime directory and protected credential files/inherited descriptors for actual workers; do not put secrets in command arguments or logs. Authorization is an optional synchronous callback `(peer, operation, channel) -> bool`. Without one, registered trusted local peers may use all channels; this is not a tenant policy.

## Delivery and failure semantics

subscribe/unsubscribe/publish/ping use bounded request IDs. Messages carry opaque bytes, channel, server-generated ID and authenticated source peer. A publish returns accepted/rejected queue counts; a rejected destination is never silently counted as accepted. Per-peer accepted frames retain queue order. Concurrent publishers have event-loop arrival order, not a distributed total order. An acknowledgement means local queue acceptance, not durable storage or processing. Disconnect, cancellation or process death may discard queued/in-flight work; no replay, persistence or exactly-once guarantee is provided.

Defaults bound frames to 128 KiB, payloads to 64 KiB, connections/channels to 128, subscriptions to 1024, data queues/pending requests to 16. One additional server output slot reserves an acknowledgement. Handshakes have a 2-second deadline, I/O and requests 5 seconds, and idle connections 300 seconds. Long-lived quiet clients should ping within the configured idle budget. Bad versions, duplicate fields, malformed JSON/base64, oversized frames, identity spoofing and unauthorized credentials fail closed. Client receive overflow closes with an explicit IPCError.

Server stop closes listeners and clients, cancels handlers, aborts remaining transports and waits for descriptor cleanup. Reconnection is explicit: construct a new client, authenticate again and restore subscriptions. A server restart does not resume old requests or events. No durable delivery or automatic retry is implied.

## Gateway seam and verification

IPCClient exposes subscribe/publish/receive plus structural `send(message)`/close methods for a selected gateway Transport. The adapter forwards channel/payload and reports IPC peer provenance; it does not impersonate an application peer or make the packages depend on one another. send raises on partial overflow; publish provides the detailed acceptance report. Cross-worker gateway ordering, deduplication and invalidation semantics remain GW-05.

Tests use actual Unix sockets and an independent Python child to verify binary delivery, credentials, malformed/oversized input, queue overflow, subscription cleanup, cancellation, server restart and path ownership. Both installed artifacts exercise the IPC API, while Linux/macOS CI covers the full process and health suites.
