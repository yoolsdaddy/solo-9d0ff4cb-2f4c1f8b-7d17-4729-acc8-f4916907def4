"""Streaming orchestration: verify block-by-block, emit only requested bytes.

Memory bound is one block (``block_size``) plus small yield chunks; the image
itself is never accumulated. Cancellation (installer disconnect) propagates
into the in-flight httpx request via the ``async with client.stream(...)``
context in the fetcher, so the gateway stops pulling from the upstream.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator

import httpx

from .concurrency import ConcurrencyManager, TrafficClass
from .config import Settings
from .fetcher import BlockUnavailable, fetch_verified_block
from .manifest import Manifest
from .session import Session
from .sources import Source

log = logging.getLogger("gateway.stream")


async def stream_image(
    client: httpx.AsyncClient,
    sources: tuple[Source, ...],
    session: Session,
    manifest: Manifest,
    settings: Settings,
    concurrency: ConcurrencyManager | None = None,
) -> AsyncIterator[bytes]:
    """Yield the raw image bytes for ``[manifest.offset, total_size)``.

    For every block overlapping the request range the full block is fetched
    and SHA-256-verified first; only then the overlapping slice is yielded.
    """
    session.state = "streaming"
    session.next_offset = manifest.offset
    session.touch()

    first_block = manifest.offset // manifest.block_size

    try:
        for block_index in range(first_block, manifest.n_blocks):
            block, source_name, elapsed_ms = await fetch_verified_block(
                client,
                sources,
                manifest,
                block_index,
                settings,
                session,
                concurrency=concurrency,
                traffic=TrafficClass.INSTALL,
            )
            log.debug(
                "session=%s block=%d verified via %s in %dms (%d bytes)",
                session.id,
                block_index,
                source_name,
                elapsed_ms,
                len(block),
            )

            block_start = manifest.block_start(block_index)
            # For the first block the request may start inside it; emit only
            # the suffix the installer asked for.
            emit_offset = max(manifest.offset, block_start) - block_start
            payload = block[emit_offset:]

            for chunk_start in range(0, len(payload), settings.yield_chunk_size):
                chunk = payload[chunk_start : chunk_start + settings.yield_chunk_size]
                yield chunk
                # Account only bytes handed to the ASGI send path. The
                # installer's own persisted count remains the authoritative
                # resume offset.
                session.bytes_delivered += len(chunk)
                session.next_offset = manifest.offset + session.bytes_delivered

            session.touch()

        session.state = "completed"
        session.next_offset = manifest.total_size
        session.finished_at = time.time()
        session.touch()
        log.info(
            "session=%s completed: %d bytes delivered",
            session.id,
            session.bytes_delivered,
        )

    except BlockUnavailable as failure:
        session.state = "failed"
        session.failed_block = failure.block_index
        # Block-granular emission means this equals the offset the installer
        # should resume from when its own byte count matches.
        session.next_offset = manifest.offset + session.bytes_delivered
        session.error = {
            "code": "block_unavailable",
            "message": str(failure),
            "block": failure.block_index,
            "block_start": failure.block_start,
            "block_length": failure.block_length,
            "resume_offset": session.next_offset,
            "failures": failure.failures,
        }
        session.finished_at = time.time()
        session.touch()
        log.warning(
            "session=%s block=%d failed on all sources; stream truncated at offset=%s",
            session.id,
            failure.block_index,
            session.next_offset,
        )
        # Stopping the generator here makes the response body shorter than the
        # declared Content-Length; the installer observes an incomplete read
        # and resumes with the original manifest + the new offset (see
        # GET /v1/sessions/{id} or start_offset + bytes_received).
        return

    except asyncio.CancelledError:
        # Starlette cancels the stream task when the installer disconnects
        # (StreamingResponse.listen_for_disconnect). Propagate after recording.
        session.state = "canceled"
        session.next_offset = manifest.offset + session.bytes_delivered
        session.finished_at = time.time()
        session.touch()
        log.info(
            "session=%s canceled by client disconnect at offset=%s",
            session.id,
            session.next_offset,
        )
        raise
