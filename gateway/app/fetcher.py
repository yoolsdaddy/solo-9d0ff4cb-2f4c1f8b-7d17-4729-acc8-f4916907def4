"""Block fetching with Range requests, SHA-256 verification and failover."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import time
from typing import Any

import httpx

from .concurrency import ConcurrencyManager, TrafficClass
from .config import Settings
from .manifest import Manifest
from .session import Session
from .sources import Source

log = logging.getLogger("gateway.fetcher")


class BlockError(Exception):
    """A single source attempt failed (status, truncation, timeout, hash...)."""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message

    def to_record(self, source: str, block: int, attempt: int) -> dict[str, Any]:
        return {
            "block": block,
            "source": source,
            "ok": False,
            "kind": self.kind,
            "detail": self.message,
            "attempt": attempt,
        }


class BlockUnavailable(Exception):
    """Every configured source failed to produce a verified block."""

    def __init__(
        self,
        block_index: int,
        block_start: int,
        block_length: int,
        failures: list[dict[str, Any]],
    ) -> None:
        self.block_index = block_index
        self.block_start = block_start
        self.block_length = block_length
        self.failures = failures
        super().__init__(
            f"block {block_index} (bytes {block_start}+{block_length}) could not be "
            f"verified from any upstream: {len(failures)} failed attempt(s)"
        )


async def fetch_verified_block_from_source(
    client: httpx.AsyncClient,
    source: Source,
    manifest: Manifest,
    block_index: int,
    chunk_size: int,
    concurrency: ConcurrencyManager | None = None,
    traffic: TrafficClass = TrafficClass.INSTALL,
) -> tuple[bytes, int]:
    """Fetch exactly one block from one source and verify its SHA-256.

    The whole block is buffered (at most ``block_size`` bytes) and hashed
    incrementally; nothing is returned to the caller until the digest matches
    the manifest. Any protocol/network/hash problem raises ``BlockError``.

    Every Range request passes through the per-source concurrency manager
    (shared install/inspection cap with install-first queuing). When the
    caller is canceled (e.g. the inspection client disconnects) the slot
    context manager releases the slot and the httpx stream context closes the
    in-flight upstream connection.
    """
    start = manifest.block_start(block_index)
    end_exclusive = manifest.block_end_exclusive(block_index)
    end_inclusive = end_exclusive - 1
    block_length = end_exclusive - start
    url = source.block_url(manifest.image_path, start, end_exclusive)

    headers = {
        "Range": f"bytes={start}-{end_inclusive}",
        # Never ask for compression: blocks are hashed as raw bytes and the
        # fixture/image is already incompressible in tests.
        "Accept-Encoding": "identity",
    }

    started = time.monotonic()
    slot_cm = (
        concurrency.slot(source.name, traffic)
        if concurrency is not None
        else contextlib.nullcontext()
    )
    try:
        async with slot_cm:
            async with client.stream("GET", url, headers=headers) as response:
                if response.status_code != 206:
                    # Drain (and release) the response body before raising so the
                    # connection can be reused where possible.
                    await response.aread()
                    raise BlockError(
                        "http_status",
                        f"{source.name} returned HTTP {response.status_code} for block {block_index}",
                    )

                content_range = response.headers.get("content-range")
                if content_range is not None:
                    expected = f"bytes {start}-{end_inclusive}/{manifest.total_size}"
                    if content_range.strip() != expected:
                        raise BlockError(
                            "bad_content_range",
                            f"{source.name} Content-Range {content_range!r} does not match "
                            f"requested {expected!r}",
                        )

                digest = hashlib.sha256()
                buffer = bytearray()
                received = 0

                async for chunk in response.aiter_bytes(chunk_size):
                    if not chunk:
                        continue
                    if received + len(chunk) > block_length:
                        raise BlockError(
                            "range_overshoot",
                            f"{source.name} sent more than {block_length} bytes for block "
                            f"{block_index}",
                        )
                    digest.update(chunk)
                    buffer.extend(chunk)
                    received += len(chunk)

                if received != block_length:
                    raise BlockError(
                        "short_read",
                        f"{source.name} block {block_index}: received {received}/{block_length} bytes "
                        "(stream ended early)",
                    )

                actual = digest.hexdigest()
                expected_hash = manifest.block_hash(block_index)
                if actual != expected_hash:
                    raise BlockError(
                        "bad_sha256",
                        f"{source.name} block {block_index} SHA-256 mismatch: "
                        f"got {actual[:16]}... want {expected_hash[:16]}...",
                    )

                elapsed_ms = int((time.monotonic() - started) * 1000)
                return bytes(buffer), elapsed_ms

    except BlockError:
        raise
    except httpx.TimeoutException as exc:
        raise BlockError(
            "timeout",
            f"{source.name} block {block_index} timed out ({type(exc).__name__})",
        ) from exc
    except httpx.HTTPError as exc:
        raise BlockError(
            "network",
            f"{source.name} block {block_index} network error: {type(exc).__name__}: {exc}",
        ) from exc


async def fetch_verified_block(
    client: httpx.AsyncClient,
    sources: tuple[Source, ...],
    manifest: Manifest,
    block_index: int,
    settings: Settings,
    session: Session | None = None,
    concurrency: ConcurrencyManager | None = None,
    traffic: TrafficClass = TrafficClass.INSTALL,
) -> tuple[bytes, str, int]:
    """Try every source in order until one returns a verified block.

    A broken stream / bad hash from one source immediately moves to the next.
    If all sources fail, raise ``BlockUnavailable`` carrying every attempt.
    """
    failures: list[dict[str, Any]] = []

    for source in sources:
        for attempt in range(1, settings.attempts_per_source + 1):
            try:
                block, elapsed_ms = await fetch_verified_block_from_source(
                    client,
                    source,
                    manifest,
                    block_index,
                    settings.block_chunk_size,
                    concurrency=concurrency,
                    traffic=traffic,
                )
                if session is not None:
                    session.block_sources[block_index] = source.name
                    session.touch()
                return block, source.name, elapsed_ms
            except BlockError as error:
                record = error.to_record(source.name, block_index, attempt)
                failures.append(record)
                log.warning(
                    "block=%d source=%s attempt=%d failed: %s (%s)",
                    block_index, source.name, attempt, error.kind, error.message,
                )
                if session is not None:
                    session.add_attempt(record)
                    session.touch()
                if attempt < settings.attempts_per_source:
                    await asyncio.sleep(0.05 * attempt)

    raise BlockUnavailable(
        block_index=block_index,
        block_start=manifest.block_start(block_index),
        block_length=manifest.block_length(block_index),
        failures=failures,
    )
