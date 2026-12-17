"""Test-only barriers at the live native process and Unix stream boundaries."""

import asyncio
import os
import sys
from pathlib import Path

from uvibe.infrastructure.multimedia import protocol

# Small chunks let the barriers stop well inside the normal trusted fixtures.
protocol.CHUNK_BYTES = 1024


def executor_main(fault):
    from uvibe.infrastructure.multimedia import executor, ffmpeg

    scratch = Path("/scratch")
    serve_request = executor.serve_request
    execute = ffmpeg.execute
    send_receipt = executor.send_receipt

    async def blocked_probe(tool, options, fds, *args, **kwargs):
        if tool != ffmpeg.FFPROBE or not (scratch / "arm").exists():
            return await execute(tool, options, fds, *args, **kwargs)
        (scratch / "arm").unlink()
        read_end, write_end = os.pipe()
        try:
            # Supply a genuine prefix and hold the rest open. The real FFprobe
            # cannot complete its read before the worker revokes the request.
            prefix = os.pread(fds[0], 256, 0)
            assert len(prefix) == 256
            os.write(write_end, prefix)
            index = options.index("-fd") + 1
            options = (*options[:index], str(read_end), *options[index + 1 :])
            return await execute(tool, options, (read_end,), *args, **kwargs)
        finally:
            os.close(read_end)
            os.close(write_end)

    async def tracked_request(reader, writer, **kwargs):
        before = scratch_usage()
        eof = asyncio.Event()
        feed_eof = reader.feed_eof

        def track_eof():
            feed_eof()
            eof.set()

        reader.feed_eof = track_eof

        async def partial_reply(peer, request, receipt, payload=b"", output=None):
            if output is None or not (scratch / "arm").exists():
                await send_receipt(peer, request, receipt, payload, output)
                return
            (scratch / "arm").unlink()
            assert receipt.status == protocol.Status.OK and receipt.size > protocol.CHUNK_BYTES
            drain = peer.drain

            async def hold_after_chunk():
                await drain()
                await eof.wait()
                if fault == "truncated-output":
                    peer.transport.abort()
                    raise ConnectionAbortedError

            peer.drain = hold_after_chunk
            try:
                await send_receipt(peer, request, receipt, payload, output)
            finally:
                peer.drain = drain

        if fault in {"output", "truncated-output"}:
            executor.send_receipt = partial_reply
        await serve_request(reader, writer, **kwargs)
        assert before == scratch_usage()

    def scratch_usage():
        stats = os.statvfs(scratch)
        # The zero-length arm marker is consumed by the test hook.
        return stats.f_bfree, stats.f_ffree + len(list(scratch.iterdir()))

    if fault == "ffprobe":
        ffmpeg.execute = blocked_probe
    executor.serve_request = tracked_request
    executor.main()


def worker_main(fault):
    from uvibe.bootstrap import worker
    from uvibe.infrastructure.multimedia import client

    marker = Path("/tmp/ipc-partial")  # noqa: S108 - Private disposable worker tmpfs.
    upload = client.upload
    receive = client.receive
    read_chunk = client.read_chunk
    observed = False

    async def partial_upload(writer, source, request, stopping):
        nonlocal observed
        if observed:
            await upload(writer, source, request, stopping)
            return
        observed = True
        assert request.size > protocol.CHUNK_BYTES
        drain = writer.drain

        async def hold_after_chunk():
            await drain()
            marker.touch()
            await stopping.wait()

        writer.drain = hold_after_chunk
        try:
            await upload(writer, source, request, stopping)
        finally:
            writer.drain = drain

    async def track_receive(reader, request, target, stopping):
        nonlocal observed
        if target is None or observed:
            return await receive(reader, request, target, stopping)
        observed = True

        async def observe_chunk(stream, remaining):
            chunk = await read_chunk(stream, remaining)
            if not marker.exists():
                assert 0 < len(chunk) < remaining
                marker.touch()
            return chunk

        client.read_chunk = observe_chunk
        try:
            return await receive(reader, request, target, stopping)
        finally:
            client.read_chunk = read_chunk

    if fault == "input":
        client.upload = partial_upload
    else:
        client.receive = track_receive
    sys.argv = [sys.argv[0]]
    worker.main()


if __name__ == "__main__":
    role, fault = sys.argv[1:]
    if role == "executor":
        executor_main(fault)
    else:
        worker_main(fault)
