"""Exercise the Go binary against the paired scheduler and its real private fixtures."""

import asyncio
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

sys.path.insert(0, str(Path.cwd()))
from tests.unit.server.recovery.conftest import Fixture
from tests.unit.server.recovery.test_service import (
    listening,
    resolve,
    confirm,
    check_audit,
    cancel_fields,
    operation_stage,
    wait_until,
)
from takler.server.recovery.cancellation import Target
from takler.server.recovery.local import manage


async def cancellation(lab, client, invoke, request, verdict):
    fields = cancel_fields(lab)
    caps = await request("capabilities")
    assert caps["backend"] == "local" and "cancel" in caps["operations"]
    assert await invoke("recovery", "cancel", "--path", "/*", expected=1) is None
    token = fields.pop("operation")
    lab.spawn(managed=True)
    lab.a.init(lab.job)
    lab.add("intent", "accepted", "started")
    lab.publish(fenced=False)
    refused = await request("cancel", expected=1, operation=token, **fields)
    assert refused["code"] == "unsupported_backend"
    target = Target("/f/a", lab.gen, lab.attempt)
    with manage(lab.config.recovery, target, lab.ticket, lab.process) as job:
        initial = await request("cancel", **fields)
        assert initial["phase"] == "registered" and not initial["verified"]
        key = initial["operation"]
        await wait_until(job.request)
        assert job.request().operation == key
        unknown = await request("operation", operation=key)
        assert unknown["backend"] == "unknown" and not unknown["verified"]
        job.reply(job.request(), verdict)
        expected = int(verdict == "rejected")
        python = await operation_stage(client, key, verdict)
        go = await request("operation", expected=expected, operation=key)
        assert go == python.model_dump() and go["state"] == "active"
        assert go["backend"] == verdict and not go["verified"]
        assert lab.process.poll() is None and lab.limit.value == 1
        assert await request("cancel", expected=expected, operation=key, **fields) == go
        conflict = await request(
            "cancel", expected=1, operation=key, **dict(fields, reason="changed")
        )
        assert conflict["code"] == "operation_conflict"
        assert len(list(lab.manager.cancellations.backend.root.glob("*.request"))) == 1
        if verdict == "accepted":
            job.terminate(job.request())
            lab.process.wait(timeout=5)
            lab.add(job.exited())
            lab.publish(fenced=False)
            final = await operation_stage(client, key, "settled")
            assert (
                final.verified and final.backend == "terminated" and not lab.limit.value
            )
            assert await request("operation", operation=key) == final.model_dump()
        else:
            lab.a.complete()
            lab.end()
            assert job.exited() == "completed" and not lab.limit.value
    check_audit(lab)


async def delayed_save(lab, invoke, request, fields):
    """Hold one real save across the CLI deadline, then look up the original ID."""
    original = lab.manager.publish_reconciled
    release = asyncio.Event()
    previous = lab.path.read_bytes()
    saves = 0

    async def defer():
        nonlocal saves
        saves += 1
        await asyncio.wait_for(release.wait(), 30)
        return await original()

    before = len(lab.records)
    operation = fields["operation"]
    args = [arg for k, v in fields.items() for arg in ("--" + k, v)]
    with patch.object(lab.manager, "publish_reconciled", defer):
        try:
            started = asyncio.get_running_loop().time()
            failure = await invoke("recovery", "resolve", *args, expected=4)
            elapsed = asyncio.get_running_loop().time() - started
            assert elapsed >= 9 and f"operation={operation}".encode() in failure
            pending = await request("operation", expected=1, operation=operation)
            assert pending["flag"] == 33 and pending["code"] == "pending"
            assert pending["operation"] == operation and pending["phase"] == "pending"
            assert not pending["verified"] and not pending["snapshot"]
            assert saves == 1 and lab.path.read_bytes() == previous
            assert lab.server.bunch.recovery_held
        finally:
            release.set()
            await lab.server.recovery.drain()
    result = await request("operation", operation=operation)
    records = [r.command for r in lab.records[before:] if r.event == "recovery"]
    assert records.count("resolve") == 1 and saves == 1, records
    assert records.count("capabilities") == 3 and records.count("operation") == 2, (
        records
    )
    assert result["operation"] == operation and result["phase"] == "resolved"
    published = lab.path.read_bytes()
    assert published != previous and sha256(published).hexdigest() == result["snapshot"]
    assert lab.server.bunch.recovery_held
    print(f"Timeout after {elapsed:.3f}s, one resolve, one save, pending then resolved")
    return result


async def run(binary, lab, transport, verdict=None):
    try:
        if verdict:
            lab.enable_cancellation()
        async with listening(
            lab,
            transport,
            state="submitted" if verdict else "unknown",
            live=bool(verdict),
        ) as client:
            env = {k: v for k, v in os.environ.items() if not k.startswith("TAKLER_")}
            env.update(
                TAKLER_HOST="127.0.0.1",
                TAKLER_PORT=str(client.port),
                TAKLER_TRANSPORT=transport,
                TAKLER_SECRET_FILE=str(lab.secret),
                TAKLER_TIMEOUT="0",
                NO_PROXY="127.0.0.1,localhost",
            )

            async def invoke(*command, expected=0, authorized=True):
                settings = env.copy()
                if not authorized:
                    settings.pop("TAKLER_SECRET_FILE")
                    settings["TAKLER_PASS"] = "job-only"
                process = await asyncio.create_subprocess_exec(
                    binary,
                    *command,
                    env=settings,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                try:
                    out, err = await asyncio.wait_for(process.communicate(), 20)
                except TimeoutError:
                    process.kill()
                    await process.wait()
                    raise
                assert (
                    b"private-original" not in out + err
                    and b"job-only" not in out + err
                )
                assert process.returncode == expected, (
                    transport,
                    command[:2],
                    process.returncode,
                    err,
                )
                assert bool(err) == bool(expected)
                if expected == 4:
                    assert not out
                    return err
                return json.loads(out) if out else None

            async def request(name, expected=0, **fields):
                before = len(lab.records)
                args = [arg for k, v in fields.items() for arg in ("--" + k, v)]
                reply = await invoke("recovery", name, *args, expected=expected)
                calls = [
                    r.command for r in lab.records[before:] if r.event == "recovery"
                ]
                assert calls == (
                    ["capabilities"]
                    if name == "capabilities"
                    else ["capabilities", name]
                ), calls
                return reply

            if verdict:
                await cancellation(lab, client, invoke, request, verdict)
                print(transport, verdict, "cancellation contract passed")
                return
            lab.add("intent", "not_started")
            lab.publish()
            assert (await request("capabilities"))["access"] == "operator"
            assert (
                await invoke("recovery", "inspect", expected=1, authorized=False)
                is None
            )
            assert (await invoke("server-resume", expected=1))["flag"] == 33
            api = client.recovery
            view = await asyncio.to_thread(api.inspect)
            assert await request("inspect") == view.model_dump()
            args = resolve(view)
            index = len(lab.records)
            assert (
                await invoke("recovery", "resolve", "--item", "*", expected=1) is None
            )
            assert index == len(lab.records)
            result = await delayed_save(lab, invoke, request, args)
            assert result["verified"] and result["state"] == "aborted"
            assert await request("operation", operation=args["operation"]) == result
            assert await request("resolve", **args) == result
            args["action"] = "complete"
            assert (await request("resolve", expected=1, **args))[
                "code"
            ] == "operation_conflict"
            view = await asyncio.to_thread(api.inspect)
            args = confirm(view)
            args.pop("operation")
            approval = await request("confirm", **args)
            assert approval["phase"] == "approved"
            assert (
                await request("operation", operation=approval["operation"]) == approval
            )
            assert lab.server.bunch.recovery_held
            assert (await invoke("server-resume"))["flag"] == 0
            assert (await invoke("server-status"))["status"] == "running"
            assert (await request("inspect", expected=1))["code"] == "not_recovering"
            check_audit(lab)
            print(
                transport, "recovery contract passed, refusal 1, timeout 4, success 0"
            )
    finally:
        lab.close()


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Contract checks require assertions")
    for kind in ("grpc", "http"):
        for answer in (None, "accepted", "rejected"):
            with TemporaryDirectory() as private:
                asyncio.run(run(sys.argv[1], Fixture(Path(private)), kind, answer))
