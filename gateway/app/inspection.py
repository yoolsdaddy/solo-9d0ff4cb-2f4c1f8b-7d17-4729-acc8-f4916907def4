"""Repair-list inspection (巡检): verify every block on every upstream.

The operator posts the same image manifest used for installs. The gateway
walks every block from byte 0 and, for **each upstream independently**, issues
the block's ``Range`` request and verifies the SHA-256. There is no failover
inside an inspection: a healthy source must still be probed so the report can
name it as a repair source for a peer's bad block.

Output per block:

* byte range ``[start, end_exclusive)``;
* per-source failure reason (``bad_sha256 / network / timeout / http_status /
  short_read / ...``) when that source did not pass;
* ``repair_sources``: sources that returned a verified copy and can repair the
  block;
* ``no_available_source``: set when neither upstream passed.

Inspections share the per-upstream concurrency pools with installs (see
``concurrency.py``); their fetches run as ``TrafficClass.INSPECTION`` and
therefore yield the next slot to any queued install fetch. The run is tied to
the initiating HTTP stream: when that client disconnects the run task is
canceled, in-flight Range requests are closed and every held slot is released.
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

import httpx

from .concurrency import ConcurrencyManager, TrafficClass
from .config import Settings
from .fetcher import BlockError, fetch_verified_block_from_source
from .manifest import Manifest
from .sources import Source

log = logging.getLogger("gateway.inspection")

STATE_RUNNING = "running"
STATE_COMPLETED = "completed"
STATE_CANCELED = "canceled"
STATE_FAILED = "failed"

_TERMINAL_EVENTS = {"done", "canceled", "failed"}


@dataclass
class Inspection:
    id: str
    manifest: Manifest
    state: str = STATE_RUNNING
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    finished_at: float | None = None
    blocks_total: int = 0
    blocks_checked: int = 0
    blocks_anomalous: int = 0
    blocks_no_source: int = 0
    #: block index -> result record (kept for polling / replay)
    results: dict[int, dict[str, Any]] = field(default_factory=dict)
    #: every published event in order (start/block/terminal), used to replay
    #: the full stream to a late subscriber without reordering.
    events: list[dict[str, Any]] = field(default_factory=list)
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task | None = None
    error: str | None = None
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    _subscribers: set[asyncio.Queue] = field(default_factory=set)
    _seq: int = 0

    def touch(self) -> None:
        self.updated_at = time.time()

    def subscribe(self) -> asyncio.Queue:
        """Register an event queue pre-seeded with every event published so far."""
        queue: asyncio.Queue = asyncio.Queue()
        # Replay the full ordered event log (start, block records, terminal).
        for event in self.events:
            queue.put_nowait(event)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        self._subscribers.discard(queue)

    async def publish(self, event: dict[str, Any]) -> None:
        async with self._lock:
            self._seq += 1
            event = {"seq": self._seq, **event}
            self.events.append(event)
            for queue in tuple(self._subscribers):
                # Bounded by the block count; put_nowait is safe because every
                # queue only receives n_blocks+2 events total.
                queue.put_nowait(event)

    def _start_event(self) -> dict[str, Any]:
        return {
            "inspection_id": self.id,
            "image_path": self.manifest.image_path,
            "total_size": self.manifest.total_size,
            "block_size": self.manifest.block_size,
            "blocks_total": self.blocks_total,
            "state": self.state,
            "event": "start",
        }

    async def publish_start(self) -> None:
        await self.publish(self._start_event())

    def _terminal_event(self) -> dict[str, Any]:
        name = {
            STATE_COMPLETED: "done",
            STATE_CANCELED: "canceled",
            STATE_FAILED: "failed",
        }.get(self.state, "done")
        return {
            "event": name,
            "inspection_id": self.id,
            "state": self.state,
            "blocks_total": self.blocks_total,
            "blocks_checked": self.blocks_checked,
            "blocks_anomalous": self.blocks_anomalous,
            "blocks_no_available_source": self.blocks_no_source,
            "error": self.error,
            "finished_at": self.finished_at,
        }

    def cancel(self, reason: str = "client disconnected") -> None:
        if self.state != STATE_RUNNING:
            return
        self.cancel_event.set()
        self.error = reason
        if self.task is not None:
            self.task.cancel()
        log.info("inspection=%s cancel requested: %s", self.id, reason)

    async def add_result(self, record: dict[str, Any]) -> None:
        async with self._lock:
            self.results[record["block"]] = record
            self.blocks_checked += 1
            if record["anomalous"]:
                self.blocks_anomalous += 1
            if record["no_available_source"]:
                self.blocks_no_source += 1
            self.touch()
        await self.publish({"event": "block", **record})

    def finish(self, state: str, error: str | None = None) -> None:
        self.state = state
        self.finished_at = time.time()
        if error is not None:
            self.error = error
        self.touch()

    def to_dict(self) -> dict[str, Any]:
        return {
            "inspection_id": self.id,
            "state": self.state,
            "image_path": self.manifest.image_path,
            "total_size": self.manifest.total_size,
            "block_size": self.manifest.block_size,
            "blocks_total": self.blocks_total,
            "blocks_checked": self.blocks_checked,
            "blocks_anomalous": self.blocks_anomalous,
            "blocks_no_available_source": self.blocks_no_source,
            "error": self.error,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "finished_at": self.finished_at,
            "blocks": [self.results[i] for i in sorted(self.results)],
        }


class InspectionRegistry:
    def __init__(self, max_inspections: int = 128) -> None:
        self._items: dict[str, Inspection] = {}
        self._order: list[str] = []
        self._max = max(1, max_inspections)

    def create(self, manifest: Manifest) -> Inspection:
        inspection = Inspection(
            id="insp_" + secrets.token_hex(12),
            manifest=manifest,
            blocks_total=manifest.n_blocks,
        )
        self._items[inspection.id] = inspection
        self._order.append(inspection.id)
        while len(self._items) > self._max:
            oldest = self._order.pop(0)
            stale = self._items.pop(oldest, None)
            if stale is not None and stale.state == STATE_RUNNING:
                stale.cancel("registry eviction")
        return inspection

    def get(self, inspection_id: str) -> Inspection | None:
        return self._items.get(inspection_id)


async def _check_one_source(
    client: httpx.AsyncClient,
    source: Source,
    manifest: Manifest,
    block_index: int,
    settings: Settings,
    concurrency: ConcurrencyManager,
) -> dict[str, Any]:
    """Probe one source for one block; never raises, always returns a record."""
    started = time.monotonic()
    try:
        _block, elapsed_ms = await fetch_verified_block_from_source(
            client,
            source,
            manifest,
            block_index,
            settings.block_chunk_size,
            concurrency=concurrency,
            traffic=TrafficClass.INSPECTION,
        )
        return {
            "source": source.name,
            "ok": True,
            "elapsed_ms": elapsed_ms,
        }
    except BlockError as error:
        log.info(
            "inspection block=%d source=%s failed: %s",
            block_index, source.name, error.kind,
        )
        return {
            "source": source.name,
            "ok": False,
            "kind": error.kind,
            "detail": error.message,
            "elapsed_ms": int((time.monotonic() - started) * 1000),
        }


async def inspect_block(
    client: httpx.AsyncClient,
    sources: tuple[Source, ...],
    manifest: Manifest,
    block_index: int,
    settings: Settings,
    concurrency: ConcurrencyManager,
) -> dict[str, Any]:
    """Verify one block against every source independently (no failover)."""
    source_results = await asyncio.gather(
        *[
            _check_one_source(
                client, source, manifest, block_index, settings, concurrency
            )
            for source in sources
        ]
    )
    repair_sources = [r["source"] for r in source_results if r["ok"]]
    start = manifest.block_start(block_index)
    end_exclusive = manifest.block_end_exclusive(block_index)
    return {
        "block": block_index,
        "byte_range": {
            "start": start,
            "end_exclusive": end_exclusive,
            "length": end_exclusive - start,
        },
        "anomalous": any(not r["ok"] for r in source_results),
        "repair_sources": repair_sources,
        "no_available_source": not repair_sources,
        "sources": list(source_results),
    }


async def run_inspection(
    inspection: Inspection,
    client: httpx.AsyncClient,
    sources: tuple[Source, ...],
    manifest: Manifest,
    settings: Settings,
    concurrency: ConcurrencyManager,
) -> None:
    """Drive the whole-block sweep with bounded internal parallelism.

    Only ``INSPECTION_CONCURRENCY`` blocks are checked at once; each block in
    turn acquires per-source slots through the shared concurrency manager.
    Cancellation (owner disconnect) cancels in-flight fetches, whose slot
    context managers release the upstream capacity.
    """
    if not inspection.events:
        await inspection.publish_start()
    semaphore = asyncio.Semaphore(settings.inspection_concurrency)

    async def worker(index: int) -> None:
        if inspection.cancel_event.is_set():
            return
        async with semaphore:
            if inspection.cancel_event.is_set():
                return
            record = await inspect_block(
                client, sources, manifest, index, settings, concurrency
            )
            await inspection.add_result(record)

    tasks = [asyncio.create_task(worker(i)) for i in range(manifest.n_blocks)]
    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        inspection.finish(STATE_CANCELED, inspection.error or "client disconnected")
        await inspection.publish(inspection._terminal_event())
        log.info(
            "inspection=%s canceled: checked=%d/%d anomalous=%d",
            inspection.id, inspection.blocks_checked, inspection.blocks_total,
            inspection.blocks_anomalous,
        )
        raise
    except Exception as exc:  # noqa: BLE001 - report instead of killing the API
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        inspection.finish(STATE_FAILED, f"{type(exc).__name__}: {exc}")
        await inspection.publish(inspection._terminal_event())
        log.exception("inspection=%s failed", inspection.id)
        return

    inspection.finish(STATE_COMPLETED)
    await inspection.publish(inspection._terminal_event())
    log.info(
        "inspection=%s completed: %d blocks, %d anomalous, %d with no available source",
        inspection.id,
        inspection.blocks_checked,
        inspection.blocks_anomalous,
        inspection.blocks_no_source,
    )


async def inspection_event_stream(
    inspection: Inspection,
    *,
    owner: bool,
) -> AsyncIterator[bytes]:
    """NDJSON event stream for an inspection.

    The queue handed out by ``subscribe`` is pre-seeded with past events, so a
    late or re-attaching consumer still sees the full repair list. When the
    *owner* stream disconnects while the run is active, the inspection is
    canceled (requirement: 发起巡检的客户端断开后停止巡检并释放名额).
    """
    queue = inspection.subscribe()
    try:
        while True:
            event = await queue.get()
            yield (json.dumps(event, ensure_ascii=False) + "\n").encode("utf-8")
            if event.get("event") in _TERMINAL_EVENTS:
                break
    finally:
        inspection.unsubscribe(queue)
        if owner and inspection.state == STATE_RUNNING:
            inspection.cancel()
