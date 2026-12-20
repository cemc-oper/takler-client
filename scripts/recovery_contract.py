"""Exercise the Go binary against the paired scheduler and its real private fixtures."""

import asyncio
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path.cwd()))
from tests.unit.server.recovery.conftest import Fixture
from tests.unit.server.recovery.test_service import (
    listening,
    resolve,
    confirm,
    check_audit,
)


async def run(binary, lab, transport):
    try:
        async with listening(lab, transport) as client:
            lab.add("intent", "not_started")
            lab.publish()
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
            result = await request("resolve", **args)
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
            print(transport, "recovery contract passed")
    finally:
        lab.close()


if __name__ == "__main__":
    for kind in ("grpc", "http"):
        with TemporaryDirectory() as private:
            asyncio.run(run(sys.argv[1], Fixture(Path(private)), kind))
