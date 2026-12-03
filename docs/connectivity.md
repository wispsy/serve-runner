# Optional connectivity services

The runtime can operate selected messaging gateways, browser-signaling owners and relay providers as independent worker pools. Protocols and provider clients belong to injected workers; the supervisor continues to manage process health, restart budgets, listeners and cleanup. Import the optional helpers from `serve_runner.connectivity`; the stable core import contract and empty runtime dependency set are unchanged.

## Independent pools and explicit opt-ins

Supply fresh workers with application-specific health checks. A gateway worker may use the existing IPC adapter; a signaling worker hosts the selected gateway signaling application; a relay worker comes from a separately approved provider. Each has its own scaling and recovery budget. An optional relay being unavailable should disable relay-dependent connectivity rather than make an otherwise healthy gateway unready. Declare `requires_ready` only for actual hard prerequisites.

```python
from contextlib import AsyncExitStack
from serve_runner import WorkerPool

async def operate(stop, gateway_factory, signaling_factory, *, relay_factory=None):
    async with AsyncExitStack() as owned:
        gateway = await owned.enter_async_context(WorkerPool(gateway_factory, size=2))
        signaling = await owned.enter_async_context(WorkerPool(signaling_factory, size=1))
        relay = None
        if relay_factory is not None:  # explicitly selected provider, credentials and policy
            relay = await owned.enter_async_context(WorkerPool(relay_factory, size=1))
        await signaling.scale(2)       # gateway/relay counts remain unchanged
        await stop.wait()
```

Factories own the selected worker adapter and listener policy. Use `CommandWorker(Service(...), health_check=...)` for an external executable, `AsyncWorker` for an injected coroutine or `ASGIWorker` for an explicitly selected application server. A relay that binds its own sockets can use `CommandWorker` without inherited listeners. An fd-aware service can use `EndpointWorker`. No relay executable, public hostname, credentials, firewall change or external service is inferred or started by these helpers.

## First-party relay supervision

The optional `relay-qualification` development group explicitly selects the
gateway's first-party STUN/TURN CLI; base runner installation remains independent.
The [installed recovery profile](../scripts/qualify_relay.py) runs it through
`CommandWorker` with no inherited listeners and application-owned private secret,
readiness, heartbeat and aggregate metrics paths. Readiness checks require the
current PID, declared relay capability and a heartbeat newer than the first
probe of that PID. A stale PID or heartbeat cannot warm a replacement. Receipt
readers reject symlinks, other owners, public permissions and oversized files.

The profile kills and restarts the relay twice within a two-restart budget,
checks fresh readiness and real UDP Binding after each replacement, and verifies
that an independently supervised signaling PID remains ready throughout. Normal
close removes owned health receipts and reaps every recorded process. Reports
retain package/source/profile identities and fixed outcomes without credentials,
peer identities, data or network addresses. Linux/macOS CI runs normal installed
packages and retains the sanitized receipt.

```sh
uv run --locked --group relay-qualification --no-editable python -I scripts/qualify_relay.py
```

Relay restart closes its sockets and loses all allocations, permissions, channels
and nonces. Clients need new allocations and fresh negotiation; existing sessions
are not migrated. The relay CLI can serve TCP/TLS clients to UDP relay endpoints,
but the recovery profile measures process/health isolation and UDP availability.
Gateway's separate browser/network qualification covers actual relayed data and
fallback. Deployment, certificate/secret provisioning, port mappings and public
network qualification remain explicit operator tasks.

`CapabilityProbe(name, check, enabled=True, timeout=2)` calls an explicitly supplied **async** check. Omitting `enabled=True` returns `disabled` without calling the check. Enabled probes accept only an exact `True` as available, enforce a finite deadline and return fixed `available`, `unavailable`, `timeout` or `check_failed` reasons without provider exception text. Cancellation propagates. Checks must cooperate with cancellation and close their own resources. Readiness probes and restart policy remain separate; a capability result does not automatically restart or install anything.

```python
from serve_runner.connectivity import CapabilityProbe

async def capabilities(check_signaling):
    signaling = await CapabilityProbe("browser-signaling", check_signaling, enabled=True)()
    relay = await CapabilityProbe("relay")()  # no infrastructure opt-in
    return signaling, relay
```

## Signaling affinity and endpoint ownership

Browser offers, answers and candidates are transient control traffic. Once connected, native data channels bypass ingress, the gateway and the supervisor. The [gateway browser profile](https://github.com/wispsy/serve-gateway/blob/main/docs/browser-qualification.md) supplies authentication, discovery authorization, finite negotiation state and two real browser engines. It accepts direct host/peer-reflexive candidates and configures no STUN/TURN servers or media.

`EndpointWorker(factory, listener_factory=ListeningSocket.tcp)` owns one loopback TCP listener per worker by default. Its synchronous factory receives that `ListeningSocket` and returns a fresh `Worker`; the wrapper passes the same listener to the worker's `start()`. It rejects pool-shared listeners. Stop, failed warmup and cancellation close the owned endpoint after stopping the selected worker. `address` becomes `None` after cleanup; the wrapper is single-use.

```python
from serve_runner import CommandWorker
from serve_runner.connectivity import EndpointWorker

def signaling_factory(worker_id):
    def command(listener):
        # The application supplies its command, private configuration and PID-specific health.
        service, check = selected_signaling_service(worker_id, listener.address)
        return CommandWorker(service, health_check=check)
    return EndpointWorker(command)
```

`selected_signaling_service` is application-owned. The executable duplicates the descriptor from `SERVE_LISTEN_FDS`; the wrapper retains the original across an inner process restart. The executable must honor TERM, report current-process readiness and remove its protected health receipts when it stops. The [executable qualification profile](../scripts/qualify_connectivity.py) is a complete example using the pinned optional gateway fixture and PID-checked HTTP health.

Each process-local signaling owner has a separate endpoint. Route both peers in an authorized group to that same owner. Scaling adds another affinity group; it does not distribute one group's in-memory negotiation state or turn plain HTTP load balancing into session migration. Preserve routes for existing owners until sessions drain. Rolling creates a fresh endpoint: change routing explicitly, let peers rediscover/retry as needed, and retire the old owner under an application-owned policy. Do not advertise seamless active-session replacement. The profile rolls an idle owner after the browser exercise has closed its sessions.

The topology owner must expose only intended listener addresses through a reviewed ingress configuration. The shipped fixture binds loopback, uses private temporary credentials and exact-origin cookies, and enables its revocation control only for this qualification. It is not a public authentication service.

## Reproduce the selected profile

The `connectivity-qualification` development group selects a pinned gateway source, the existing optional ASGI server and Playwright 1.65.3. It adds no base runtime dependency. Check out the exact `serve-gateway` revision in `[tool.uv.sources]` into a separate directory, then run:

```sh
uv sync --locked --group connectivity-qualification --no-editable
uv run --locked --group connectivity-qualification --no-editable python -m playwright install --with-deps chromium firefox
uv run --locked --group connectivity-qualification --no-editable python -I scripts/qualify_connectivity.py --gateway-source /absolute/path/to/selected-gateway --output /tmp/connectivity.json
```

The Linux workflow installs normal packages and both real browser engines. While Chromium and Firefox retain three authenticated signaling sessions and an open native channel, the pool grows from one to two owners, kills the second owned process and verifies its bounded restart with a new PID. The first owner's PID, endpoint and sessions remain intact. Scale-down removes the second endpoint. Bidirectional data exchange, data with signaling disconnected, fresh reconnect handles and grant revocation use the shared browser profile. An idle owner is then replaced; all owned processes are reaped and health receipts removed. Reports contain versions, source/profile hashes, counts, candidate **types** and fixed outcomes, without credentials, peer handles, SDP, ICE addresses, browser traces or message contents.

Linux/macOS source and installed-artifact tests cover capability opt-ins/deadlines, independent endpoint scaling, failed warmup, invalid providers, cancellation and listener cleanup. Browser topology qualification currently targets Linux; it does not establish NAT traversal, relay allocations, public deployment, native WebRTC endpoints or media support.

Authenticated STUN/TURN selection and constrained-network qualification remain [GW-11](https://github.com/wispsy/serve-gateway/issues/11), which requires an explicit infrastructure/dependency decision. Native endpoint feasibility remains [GW-12](https://github.com/wispsy/serve-gateway/issues/12). A disabled relay capability is an intentional, observable state until those decisions are made.
