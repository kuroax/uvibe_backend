"""Bounds for the long synthetic handoff, including its isolated executor entry point."""

import asyncio
import logging
import os
from functools import partialmethod
from typing import BinaryIO

DURATION = 285
MEDIA_SECONDS = 286  # Include the WebM muxer and MP3 frame padding.
INPUT_BYTES = 1280 * 1024
OUTPUT_BYTES = 1152 * 1024
SCRATCH_BYTES = INPUT_BYTES + OUTPUT_BYTES


def run_executor() -> None:
    from uvibe.features.conversions import media
    from uvibe.infrastructure.multimedia import executor, ffmpeg, protocol

    class VerificationFFmpeg(ffmpeg.FFmpeg):
        # The encode path probes WebM again before passing it to FFmpeg.
        probe = partialmethod(ffmpeg.FFmpeg.probe, max_input_bytes=INPUT_BYTES)

    send_receipt = executor.send_receipt

    async def measured_receipt(
        writer: asyncio.StreamWriter,
        request: protocol.Request,
        receipt: protocol.Receipt,
        payload: bytes = b"",
        output: BinaryIO | None = None,
    ) -> None:
        # Both scratch descriptors are still open, including the fully encoded output.
        space = os.statvfs(executor.SCRATCH)
        used_bytes = (space.f_blocks - space.f_bfree) * space.f_frsize
        executor.logger.info("verification scratch bytes %d", used_bytes)
        await send_receipt(writer, request, receipt, payload, output)

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    executor.require_container(scratch_bytes=SCRATCH_BYTES)
    media.MAX_MEDIA_SECONDS = MEDIA_SECONDS
    protocol.MAX_INPUT_BYTES = executor.MAX_INPUT_BYTES = INPUT_BYTES
    ffmpeg.MAX_ARTIFACT_BYTES = executor.MAX_ARTIFACT_BYTES = OUTPUT_BYTES
    executor.FFmpeg = VerificationFFmpeg
    executor.send_receipt = measured_receipt
    asyncio.run(executor.serve())


if __name__ == "__main__":
    run_executor()
