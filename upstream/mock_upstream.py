"""Fault-injecting local HTTP upstream for the image gateway self-test.

Serves the deterministic fixture with single-Range support and admin APIs to
inject, per block:

* ``corrupt`` - flip a byte so the block SHA-256 no longer matches;
* ``drop``    - send part of the block then abort the stream (断流);
* ``stall``   - answer 206 with headers but never send the body (挂起);
* ``error``   - fail the Range request with HTTP 500.

Also supports a byte throttle (``POST /admin/config``) so client-disconnect
cancellation can be observed mid-block.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from fixture import ensure_fixture

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("mock-upstream")

UPSTREAM_NAME = os.environ.get("UPSTREAM_NAME", "a")
DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
IMAGE_PATH = os.environ.get("IMAGE_PATH", "demo.img")
FIXTURE_SIZE_MB = int(os.environ.get("FIXTURE_SIZE_MB", "16"))
MANIFEST_BLOCK_SIZE = int(os.environ.get("MANIFEST_BLOCK_SIZE", str(256 * 1024)))
# Block index used by fault rules is derived from the Range start using this
# size; keep it equal to the manifest block size used by the self-test.
FAULT_BLOCK_SIZE = int(os.environ.get("FAULT_BLOCK_SIZE", str(MANIFEST_BLOCK_SIZE)))
CHUNK_SIZE = 16 * 1024
STALL_SECONDS = float(os.environ.get("STALL_SECONDS", "3600"))

MANIFEST = ensure_fixture(
    DATA_DIR,
    image_path=IMAGE_PATH,
    size_mb=FIXTURE_SIZE_MB,
    block_size=MANIFEST_BLOCK_SIZE,
)
IMAGE_FILE = DATA_DIR / "images" / IMAGE_PATH
IMAGE_SIZE = IMAGE_FILE.stat().st_size

app = FastAPI(title=f"fault-injecting-upstream-{UPSTREAM_NAME}", version="1.0.0")

#: rule key -> {"mode": "corrupt|drop|stall|error", ...extra}
faults: dict[Any, dict[str, Any]] = {}
config: dict[str, Any] = {"throttle_bytes_per_sec": 0}
stats: dict[str, int] = {
    "requests": 0,
    "range_requests": 0,
    "bytes_served": 0,
    "active": 0,
    "cancelled": 0,
    "errors": 0,
    "drops": 0,
    "corruptions": 0,
    "stalls": 0,
    "started_at": int(time.time()),
}
state_lock = asyncio.Lock()

_RANGE_RE = re.compile(r"^bytes=(\d+)-(\d*)$")


def _rule_for_start(start: int) -> dict[str, Any] | None:
    # Exact range-start rules take precedence, then block-index rules.
    if start in faults:
        return faults[start]
    return faults.get(start // FAULT_BLOCK_SIZE)


def _range_headers(start: int, end_inclusive: int, length: int, mode: str) -> dict[str, str]:
    return {
        "Content-Range": f"bytes {start}-{end_inclusive}/{IMAGE_SIZE}",
        "Content-Length": str(length),
        "Accept-Ranges": "bytes",
        "X-Upstream": UPSTREAM_NAME,
        "X-Fault-Mode": mode,
    }


async def _range_generator(start: int, length: int, rule: dict[str, Any] | None):
    """Yield the requested byte range, applying the injected fault."""
    mode = rule.get("mode", "none") if rule else "none"
    stats["active"] += 1
    sent = 0
    corrupted = False
    try:
        if mode == "stall":
            stats["stalls"] += 1
            # Headers are already sent by StreamingResponse; hang before body.
            await asyncio.sleep(STALL_SECONDS)
            return

        half = max(1, length // 2) if mode == "drop" else None

        with IMAGE_FILE.open("rb") as f:
            f.seek(start)
            remaining = length
            while remaining > 0:
                read_size = min(CHUNK_SIZE, remaining)
                chunk = f.read(read_size)
                if not chunk:
                    break

                if mode == "corrupt" and not corrupted:
                    data = bytearray(chunk)
                    pos = min(100, len(data) - 1)
                    data[pos] ^= 0xFF
                    chunk = bytes(data)
                    corrupted = True
                    stats["corruptions"] += 1

                if mode == "drop":
                    if sent >= half:
                        stats["drops"] += 1
                        raise ConnectionResetError("simulated mid-stream break")
                    if sent + len(chunk) > half:
                        chunk = chunk[: half - sent]

                bps = int(config.get("throttle_bytes_per_sec", 0))
                if bps > 0:
                    await asyncio.sleep(len(chunk) / bps)

                stats["bytes_served"] += len(chunk)
                sent += len(chunk)
                remaining -= len(chunk)
                yield chunk

        if mode == "drop":
            stats["drops"] += 1
            raise ConnectionResetError("simulated mid-stream break after half block")

    except asyncio.CancelledError:
        stats["cancelled"] += 1
        raise
    except Exception as exc:  # noqa: BLE001 - mock must report and close
        stats["errors"] += 1
        log.warning("upstream %s range generator failed: %r", UPSTREAM_NAME, exc)
        raise
    finally:
        stats["active"] -= 1


@app.get("/admin/healthz")
async def admin_healthz() -> dict[str, Any]:
    return {"status": "ok", "upstream": UPSTREAM_NAME, "image_size": IMAGE_SIZE}


@app.get("/admin/manifest")
async def admin_manifest() -> dict[str, Any]:
    """Return the canonical manifest for the generated fixture."""
    return MANIFEST


@app.get("/admin/stats")
async def admin_stats() -> dict[str, Any]:
    return {"upstream": UPSTREAM_NAME, **stats}


@app.post("/admin/stats/reset")
async def admin_stats_reset() -> dict[str, Any]:
    keep_active = stats["active"]
    stats.clear()
    stats.update({
        "requests": 0, "range_requests": 0, "bytes_served": 0,
        "active": keep_active, "cancelled": 0, "errors": 0,
        "drops": 0, "corruptions": 0, "stalls": 0,
        "started_at": int(time.time()),
    })
    return {"ok": True}


@app.post("/admin/faults")
async def admin_set_faults(request: Request) -> JSONResponse:
    try:
        body = await request.json()
    except json.JSONDecodeError:
        return JSONResponse(status_code=400, content={"error": "invalid JSON"})
    rules = body.get("rules", [])
    if not isinstance(rules, list):
        return JSONResponse(status_code=400, content={"error": "rules must be a list"})

    async with state_lock:
        faults.clear()
        for rule in rules:
            if not isinstance(rule, dict) or "mode" not in rule:
                return JSONResponse(
                    status_code=400,
                    content={"error": "each rule needs a 'mode'"},
                )
            mode = rule["mode"]
            if mode not in ("corrupt", "drop", "stall", "error"):
                return JSONResponse(
                    status_code=400,
                    content={"error": f"unsupported mode {mode!r}"},
                )
            if "range_start" in rule and rule["range_start"] is not None:
                key: Any = int(rule["range_start"])
            else:
                key = int(rule.get("block", 0))
            faults[key] = {k: v for k, v in rule.items() if k not in ("block",)}
    log.info("upstream %s faults set: %s", UPSTREAM_NAME, faults)
    return JSONResponse(
        status_code=200,
        content={"ok": True, "upstream": UPSTREAM_NAME,
                "faults": {str(k): v for k, v in faults.items()}},
    )


@app.post("/admin/faults/reset")
async def admin_reset_faults() -> dict[str, Any]:
    async with state_lock:
        faults.clear()
    return {"ok": True, "upstream": UPSTREAM_NAME, "faults": {}}


@app.post("/admin/config")
async def admin_set_config(request: Request) -> JSONResponse:
    try:
        body = await request.json()
    except json.JSONDecodeError:
        return JSONResponse(status_code=400, content={"error": "invalid JSON"})
    if "throttle_bytes_per_sec" in body:
        value = int(body["throttle_bytes_per_sec"])
        if value < 0:
            return JSONResponse(status_code=400,
                                content={"error": "throttle must be >= 0"})
        config["throttle_bytes_per_sec"] = value
    return JSONResponse(status_code=200,
                        content={"ok": True, "upstream": UPSTREAM_NAME, "config": config})


@app.get("/")
async def root() -> dict[str, Any]:
    return {
        "service": f"mock-upstream-{UPSTREAM_NAME}",
        "image": f"/images/{IMAGE_PATH}",
        "admin": ["/admin/healthz", "/admin/manifest", "/admin/stats",
                  "/admin/faults", "/admin/faults/reset", "/admin/config"],
    }


@app.get("/images/{image_path:path}")
async def get_image(image_path: str, request: Request):
    stats["requests"] += 1

    if image_path != IMAGE_PATH:
        return JSONResponse(
            status_code=404,
            content={"error": "unknown image", "requested": image_path,
                     "available": IMAGE_PATH},
        )

    range_header = request.headers.get("range", "")
    match = _RANGE_RE.fullmatch(range_header.strip())
    if not match:
        return JSONResponse(
            status_code=416,
            content={"error": "single Range header required", "got": range_header},
            headers={"Accept-Ranges": "bytes"},
        )

    start = int(match.group(1))
    end_raw = match.group(2)
    end_inclusive = IMAGE_SIZE - 1 if end_raw == "" else int(end_raw)

    if start >= IMAGE_SIZE or end_inclusive >= IMAGE_SIZE or start > end_inclusive:
        return JSONResponse(
            status_code=416,
            content={"error": "range not satisfiable",
                     "range": range_header, "image_size": IMAGE_SIZE},
            headers={"Content-Range": f"bytes */{IMAGE_SIZE}"},
        )

    length = end_inclusive - start + 1
    stats["range_requests"] += 1
    rule = _rule_for_start(start)
    mode = rule.get("mode", "none") if rule else "none"
    block_index = start // FAULT_BLOCK_SIZE

    if mode == "error":
        stats["errors"] += 1
        log.warning("upstream %s injected error for block %d", UPSTREAM_NAME, block_index)
        return JSONResponse(
            status_code=500,
            content={"error": "simulated upstream failure",
                     "upstream": UPSTREAM_NAME, "block": block_index},
        )

    log.info(
        "upstream %s serving range start=%d end=%d block=%d mode=%s",
        UPSTREAM_NAME, start, end_inclusive, block_index, mode,
    )
    return StreamingResponse(
        _range_generator(start, length, rule),
        status_code=206,
        media_type="application/octet-stream",
        headers=_range_headers(start, end_inclusive, length, mode),
    )
