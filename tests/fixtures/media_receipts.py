"""Inject bounded reply fixtures and pause publication through the real store."""

import asyncio
import sys
from dataclasses import replace
from pathlib import Path


def executor_main():
    from uvibe.infrastructure.multimedia import executor
    from uvibe.infrastructure.multimedia.protocol import (
        HEADER_BYTES,
        PROBE_OUTPUT_BYTES,
        VERSION,
        Action,
        frame,
    )

    fault = Path("/scratch/reply-fault")
    send = executor.send_receipt

    async def reply(writer, request, receipt, payload=b"", output=None):
        case = fault.read_text() if fault.exists() else ""
        action = Action.DECODE if case in {"invalid-progress", "forged-decode"} else Action.INSPECT
        if not case or request.action != action:
            await send(writer, request, receipt, payload, output)
            return
        fault.unlink()
        match case:
            case "wrong-id":
                changed = "1" if request.identity[0] == "0" else "0"
                request = replace(request, identity=changed + request.identity[1:])
            case "oversized-header":
                writer.write((HEADER_BYTES + 1).to_bytes(2, "big"))
                await writer.drain()
                return
            case "oversized-payload":
                receipt = replace(receipt, size=PROBE_OUTPUT_BYTES + 1)
                payload = b""
            case "invalid-status":
                writer.write(
                    frame({"v": VERSION, "id": request.identity, "status": "done", "size": 0})
                )
                await writer.drain()
                return
            case "duplicate-receipt":
                await send(writer, request, receipt, payload)
            case "invalid-metadata":
                payload = b'{"format":{"size":"1","size":"2"},"streams":[{"index":0}]}'
                receipt = replace(receipt, size=len(payload))
            case "invalid-progress":
                payload = b"out_time_us=1000000\nprogress=continue\nprogress=end\n"
                receipt = replace(receipt, size=len(payload))
            case "forged-decode":
                payload = b"out_time_us=1000000\nprogress=end\n"
                receipt = replace(receipt, size=len(payload))
            case _:
                raise AssertionError(case)
        await send(writer, request, receipt, payload)

    executor.send_receipt = reply
    executor.main()


def worker_main():
    from uvibe.bootstrap import worker
    from uvibe.features.conversions.persistence import PostgresJobs

    # This path is inside the disposable Worker's private tmpfs.
    hold = Path("/tmp/hold-publication")  # noqa: S108
    publish = PostgresJobs.publish

    async def delayed(store, attempt, result):
        if hold.exists():
            hold.with_name("publication-ready").touch()
            while hold.exists():
                await asyncio.sleep(0.025)
        return await publish(store, attempt, result)

    PostgresJobs.publish = delayed
    sys.argv = [sys.argv[0]]
    worker.main()


if __name__ == "__main__":
    if sys.argv[1] == "executor":
        executor_main()
    else:
        worker_main()
