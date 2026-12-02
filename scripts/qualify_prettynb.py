"""Installed multi-worker application, local IPC, ingress and recovery topology."""

import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import secrets
import shutil
import sqlite3
import sys
import tempfile

from serve_runner import CommandWorker, HealthPolicy, IPCServer, ListeningSocket, PoolLimits, Service, WorkerPool


def tree_digest(root):
    return {str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in root.rglob("*") if path.is_file()}


async def qualify(manifest, asgi_source, gateway_source, nginx):
    sys.path.insert(0, str(asgi_source / "scripts"))
    from prettynb_profile import Ingress, Site, populate, publication, request, verify
    with tempfile.TemporaryDirectory(prefix="runner-app-", dir="/tmp") as temporary:
        directory = Path(temporary)
        control = directory / "control"
        control.mkdir(mode=0o700)
        credentials = {f"member-{index}": secrets.token_bytes(32) for index in range(32)}
        (control / "peers.json").write_text(json.dumps(list(credentials)))
        for name, secret in credentials.items():
            path = control / f"{name}.credential"
            path.write_bytes(secret)
            path.chmod(0o600)
        broker = IPCServer(control / "events.sock", credentials,
                           authorize=lambda peer, op, channel: peer in credentials and channel == "public-index")
        site = Site(manifest, directory / "site")
        backend = site.address
        counter = 0
        pids = set()
        pool = None
        def make_pool(size=4):
            nonlocal pool
            listener = ListeningSocket.duplicate(site.socket)
            def factory(name):
                nonlocal counter
                peer = f"member-{counter}"
                counter += 1
                if peer not in credentials:
                    raise ValueError("finite fixture worker registry exhausted")
                heartbeat = control / (name + ".heartbeat")
                environment = {**site._environment, "PROFILE_WORKER": peer, "PROFILE_CONTROL": str(control),
                               "SERVE_HEARTBEAT": str(heartbeat)}
                return CommandWorker(Service(name, (manifest["profiles"]["candidate"], "-I",
                    str(gateway_source / "scripts/prettynb_worker.py"), "--worker", "--web", manifest["web"],
                    "--fd", str(listener.socket.fileno())), env=environment,
                    health=HealthPolicy(kind="heartbeat", path=str(heartbeat), interval=0.03,
                                        timeout=0.2, startup_grace=5, heartbeat_timeout=2),
                    timeout_start=8, timeout_stop=3))
            pool = WorkerPool(factory, [listener], size=size, limits=PoolLimits(max_workers=4, timeout_start=30))
            return pool
        def remember():
            pids.update(worker._supervisor.statuses[name].pid for name, worker in pool.workers.items())
        async def call(method, path, **options):
            return await asyncio.to_thread(request, site.address, method, path, **options)
        async def every_worker(expected, target=4):
            observed = set()
            for _ in range(64):
                replies = await asyncio.gather(*(call("GET", "/api/search?q=" + expected) for _ in range(8)))
                for reply in replies:
                    assert reply.status == 200 and reply.json()["total"] == 1
                    observed.add(int(reply.headers["x-test-worker"]))
                if len(observed) >= target:
                    return observed
            raise AssertionError("bounded traffic did not exercise every ready worker")
        try:
            await broker.start()
            await make_pool().start()
            remember()
            with Ingress(nginx, backend, directory / "ingress") as ingress:
                site.address = ingress.address
                authenticated = await asyncio.to_thread(populate, site)
                original_pids = await every_worker("Qualified")
                assert len(original_pids) == 4
                inventory = await call("GET", "/api/publishing/inventory", headers=authenticated)
                etag = inventory.json()["pages"][0]["etag"]
                replies = await asyncio.gather(*(call("PUT", "/api/publishing/publication",
                    headers={**authenticated, "If-Match": etag},
                    value=publication(f"<p>Qualified persistent content topology-{index}</p>")) for index in range(8)))
                assert sorted(reply.status for reply in replies) == [200] + [412] * 7
                winner = next(index for index, reply in enumerate(replies) if reply.status == 200)
                await every_worker(f"topology-{winner}")
                async def traffic():
                    for _ in range(60):
                        assert (await call("GET", "/qualified")).status == 200
                        await asyncio.sleep(0.003)
                continuous = asyncio.create_task(traffic())
                try:
                    await pool.roll()
                    remember()
                    await continuous
                finally:
                    continuous.cancel()
                    await asyncio.gather(continuous, return_exceptions=True)
                replacements = await every_worker(f"topology-{winner}")
                assert not original_pids & replacements
                await pool.scale(2)
                assert pool.ready and len(pool.workers) == 2
                await pool.close()
                await make_pool().start()
                remember()
                await every_worker(f"topology-{winner}")
                await pool.close()
                assert not pool.workers
                database = site.state / "db.sqlite3"
                with sqlite3.connect(database) as connection:
                    assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
                    assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
                backup, restored = directory / "stopped-backup", directory / "restored"
                shutil.copytree(site.state, backup)
                shutil.copytree(backup, restored)
                assert tree_digest(site.state) == tree_digest(backup) == tree_digest(restored)
                site._environment.update(PRETTYNB_DATA_DIR=str(restored), PRETTYNB_DATABASE_URL="sqlite://" + str(restored / "db.sqlite3"))
                await make_pool(size=2).start()
                remember()
                await asyncio.to_thread(verify, site, authenticated)
                inbox = await call("GET", "/api/forms/contact/submissions", headers=authenticated)
                assert inbox.status == 200 and inbox.json()[0]["payload"]["email_message"] == "Retained inbox"
                await every_worker(f"topology-{winner}", target=2)
                await pool.close()
                await broker.close()
                await asyncio.to_thread(site.start, "rollback")
                await asyncio.to_thread(verify, site, authenticated)
                assert (await call("GET", "/api/search?q=" + f"topology-{winner}")).json()["total"] == 1
                await asyncio.to_thread(site.stop)
        finally:
            if pool is not None:
                await pool.close()
            site.close()
            await broker.close()
        for pid in pids:
            import os
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                pass
            else:
                raise AssertionError("a topology worker survived shutdown")
    return {"application_revision": manifest["application_revision"], "application_wheel": manifest["application_wheel"],
            "serving_wheel": manifest["serving_wheel"], "paired_wheels": manifest["extra_wheels"],
            "checks": ["four_installed_workers_through_nginx", "all_worker_revision_visibility", "concurrent_write_coordination",
                       "continuous_traffic_during_rolling_drain", "pool_scale_and_restart", "stopped_complete_backup_and_restore",
                       "authenticated_restored_workflow", "prior_server_and_messaging_rollback", "worker_reaping"],
            "deployment": "private_fixture_staging_topology_only"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--asgi-source", type=Path, required=True)
    parser.add_argument("--gateway-source", type=Path, required=True)
    parser.add_argument("--nginx", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    result = asyncio.run(qualify(json.loads(arguments.manifest.read_text()), arguments.asgi_source.resolve(), arguments.gateway_source.resolve(), arguments.nginx.resolve()))
    arguments.output.parent.mkdir(parents=True, exist_ok=True)
    arguments.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({"checks": len(result["checks"]), "status": "passed"}))
