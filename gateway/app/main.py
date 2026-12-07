"""FastAPI application: image download gateway with dual-upstream failover."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os

import httpx
from fastapi import FastAPI
from fastapi.responses import JSONResponse, StreamingResponse

from .concurrency import ConcurrencyManager
from .config import settings
from .inspection import (
    InspectionRegistry,
    inspection_event_stream,
    run_inspection,
)
from .manifest import ManifestError, build_manifest
from .models import DownloadRequest
from .session import SessionRegistry
from .sources import Source
from .stream import stream_image

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
# Per-block upstream traffic is logged by our own stream/fetcher loggers;
# httpx's per-request INFO lines are too verbose for a block-at-a-time gateway.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("gateway")


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    timeout = httpx.Timeout(
        connect=settings.connect_timeout,
        read=settings.read_timeout,
        write=settings.write_timeout,
        pool=settings.pool_timeout,
    )
    app.state.http_client = httpx.AsyncClient(
        timeout=timeout,
        # The explicit per-source concurrency manager is the capacity gate;
        # keep the httpx pool comfortably above the sum of source limits so
        # queuing (and install-first scheduling) happens in our code.
        limits=httpx.Limits(max_connections=128, max_keepalive_connections=32),
        follow_redirects=False,
    )
    app.state.sessions = SessionRegistry(max_sessions=settings.session_max)
    app.state.sources = tuple(
        Source(name=name, base_url=url)
        for name, url in zip(settings.upstream_names, settings.upstream_urls)
    )
    app.state.concurrency = ConcurrencyManager(settings.upstream_concurrency_limits)
    app.state.inspections = InspectionRegistry(max_inspections=settings.inspection_max)
    log.info(
        "gateway started; upstreams=%s read_timeout=%ss block_chunk=%s "
        "concurrency_limits=%s inspection_concurrency=%d",
        [(s.name, s.base_url) for s in app.state.sources],
        settings.read_timeout,
        settings.block_chunk_size,
        settings.upstream_concurrency_limits,
        settings.inspection_concurrency,
    )
    try:
        yield
    finally:
        await app.state.http_client.aclose()


app = FastAPI(
    title="装机镜像下载网关",
    version="1.1.0",
    description=(
        "客户端提交镜像清单（路径/总长度/块大小/各块 SHA-256/起读偏移），"
        "网关从两个 HTTP 上游按 Range 取块，整块验签后才发送范围内字节；"
        "单路断流或错块自动切换另一路，两路同块失败时截断响应并给出续读偏移。"
        "另提供修复清单巡检 API：逐块独立校验两路副本，给出异常块字节范围、"
        "各路失败原因与可补块上游。装机与巡检共用每路上游可配置的回源并发上限，"
        "同路有装机排队时优先放行装机；巡检客户端断开即停止巡检并释放名额。"
    ),
    lifespan=lifespan,
)


@app.get("/")
async def root() -> dict:
    return {
        "service": "image-download-gateway",
        "version": app.version,
        "endpoints": {
            "download": "POST /v1/download (manifest JSON -> octet-stream)",
            "create_session": "POST /v1/sessions (manifest JSON -> session JSON)",
            "session_status": "GET /v1/sessions/{session_id}",
            "session_stream": "GET /v1/sessions/{session_id}/stream",
            "create_inspection": "POST /v1/inspections (manifest JSON -> NDJSON repair list)",
            "inspection_status": "GET /v1/inspections/{inspection_id}",
            "inspection_events": "GET /v1/inspections/{inspection_id}/events",
            "inspection_cancel": "POST /v1/inspections/{inspection_id}/cancel",
            "concurrency": "GET /v1/concurrency",
            "health": "GET /healthz",
        },
    }


@app.get("/healthz")
async def healthz() -> dict:
    return {
        "status": "ok",
        "service": "image-download-gateway",
        "upstreams": [
            {"name": s.name, "base_url": s.base_url} for s in app.state.sources
        ],
        "concurrency": app.state.concurrency.snapshot(),
    }


def _error(status_code: int, code: str, message: str, **extra) -> JSONResponse:
    body = {"error": {"code": code, "message": message, **extra}}
    return JSONResponse(status_code=status_code, content=body)


def _download_headers(session, manifest) -> dict[str, str]:
    # No Content-Length: the response uses chunked framing so that a
    # two-source block failure can end the stream early without a protocol
    # error. The installer compares received bytes against
    # total_size - offset from the original manifest (and can query the
    # session status for the gateway-side resume offset).
    return {
        "X-Session-Id": session.id,
        "X-Block-Size": str(manifest.block_size),
        "X-Total-Size": str(manifest.total_size),
        "X-Start-Offset": str(manifest.offset),
        "X-Expected-Bytes": str(manifest.total_size - manifest.offset),
        "X-Image-Path": manifest.image_path,
        "X-Verified-Blocks": "sha256-per-block",
        "Cache-Control": "no-store",
    }


@app.post("/v1/download")
async def post_download(request: DownloadRequest):
    """Primary contract: submit the manifest, receive raw image bytes.

    On success the body is exactly ``total_size - offset`` bytes of the image.
    If a block cannot be verified from either upstream, the response is
    truncated (short read vs Content-Length); the ``X-Session-Id`` header lets
    the client fetch ``GET /v1/sessions/{id}`` for ``resume_offset``.
    """
    try:
        manifest = build_manifest(request, settings)
    except ManifestError as exc:
        return _error(400, "invalid_manifest", str(exc))

    session = app.state.sessions.create(manifest, manifest.offset)
    log.info(
        "download session=%s image=%s total=%s block=%s offset=%s blocks=%d",
        session.id,
        manifest.image_path,
        manifest.total_size,
        manifest.block_size,
        manifest.offset,
        manifest.n_blocks,
    )

    return StreamingResponse(
        stream_image(
            app.state.http_client,
            app.state.sources,
            session,
            manifest,
            settings,
            concurrency=app.state.concurrency,
        ),
        media_type="application/octet-stream",
        headers=_download_headers(session, manifest),
    )


@app.post("/v1/sessions", status_code=201)
async def create_session(request: DownloadRequest):
    """Create a resumable download session without streaming bytes yet."""
    try:
        manifest = build_manifest(request, settings)
    except ManifestError as exc:
        return _error(400, "invalid_manifest", str(exc))
    session = app.state.sessions.create(manifest, manifest.offset)
    return JSONResponse(status_code=201, content=session.to_dict())


@app.get("/v1/sessions/{session_id}")
async def get_session(session_id: str):
    session = app.state.sessions.get(session_id)
    if session is None:
        return _error(404, "session_not_found", f"unknown session {session_id}")
    return session.to_dict()


@app.get("/v1/sessions/{session_id}/stream")
async def stream_session(session_id: str):
    """Stream bytes for a previously created session."""
    session = app.state.sessions.get(session_id)
    if session is None:
        return _error(404, "session_not_found", f"unknown session {session_id}")
    manifest = session.manifest
    return StreamingResponse(
        stream_image(
            app.state.http_client,
            app.state.sources,
            session,
            manifest,
            settings,
            concurrency=app.state.concurrency,
        ),
        media_type="application/octet-stream",
        headers=_download_headers(session, manifest),
    )


# --------------------------------------------------------------------------- #
# 修复清单巡检 API
# --------------------------------------------------------------------------- #

def _log_inspection_task(task) -> None:
    try:
        task.result()
    except asyncio.CancelledError:
        pass
    except Exception:  # noqa: BLE001
        log.exception("inspection background task ended with an exception")


@app.post("/v1/inspections")
async def create_inspection(request: DownloadRequest):
    """Submit a manifest and receive the live repair list as an NDJSON stream.

    The gateway verifies every block from byte 0 against **each** upstream
    with an independent Range request (no failover inside the inspection).
    Each line is one JSON event: ``start``, one ``block`` per checked block
    (byte range, per-source failure reasons, repair sources), then a terminal
    ``done`` / ``canceled`` / ``failed`` event.

    The stream belongs to the calling client: if that client disconnects the
    inspection stops immediately, in-flight Range requests are closed and all
    per-source concurrency slots are released. The status/result can also be
    polled via ``GET /v1/inspections/{id}``.
    """
    try:
        manifest = build_manifest(request, settings)
    except ManifestError as exc:
        return _error(400, "invalid_manifest", str(exc))

    inspection = app.state.inspections.create(manifest)
    task = asyncio.create_task(
        run_inspection(
            inspection,
            app.state.http_client,
            app.state.sources,
            manifest,
            settings,
            app.state.concurrency,
        ),
        name=f"inspection-{inspection.id}",
    )
    inspection.task = task
    task.add_done_callback(_log_inspection_task)
    log.info(
        "inspection=%s created image=%s blocks=%d",
        inspection.id, manifest.image_path, manifest.n_blocks,
    )

    return StreamingResponse(
        inspection_event_stream(inspection, owner=True),
        media_type="application/x-ndjson",
        headers={
            "X-Inspection-Id": inspection.id,
            "Cache-Control": "no-store",
        },
    )


@app.get("/v1/inspections/{inspection_id}")
async def get_inspection(inspection_id: str):
    """Poll the inspection state and the full (partial) repair list."""
    inspection = app.state.inspections.get(inspection_id)
    if inspection is None:
        return _error(404, "inspection_not_found", f"unknown inspection {inspection_id}")
    return inspection.to_dict()


@app.get("/v1/inspections/{inspection_id}/events")
async def stream_inspection_events(inspection_id: str):
    """Re-attach an NDJSON event stream (replays events already produced).

    A consumer attached here is not the owner: disconnecting this stream does
    not cancel the inspection; only the original ``POST /v1/inspections``
    client or the explicit cancel endpoint can stop it.
    """
    inspection = app.state.inspections.get(inspection_id)
    if inspection is None:
        return _error(404, "inspection_not_found", f"unknown inspection {inspection_id}")
    return StreamingResponse(
        inspection_event_stream(inspection, owner=False),
        media_type="application/x-ndjson",
        headers={"X-Inspection-Id": inspection.id, "Cache-Control": "no-store"},
    )


@app.post("/v1/inspections/{inspection_id}/cancel")
async def cancel_inspection(inspection_id: str):
    inspection = app.state.inspections.get(inspection_id)
    if inspection is None:
        return _error(404, "inspection_not_found", f"unknown inspection {inspection_id}")
    if inspection.state != "running":
        return {
            "ok": True,
            "inspection_id": inspection_id,
            "state": inspection.state,
            "note": "inspection already terminal",
        }
    inspection.cancel("canceled via API")
    return {"ok": True, "inspection_id": inspection_id, "state": "canceling"}


@app.get("/v1/concurrency")
async def get_concurrency():
    """Per-upstream shared 回源 concurrency: limits, in-use slots, queued waits."""
    return app.state.concurrency.snapshot()
