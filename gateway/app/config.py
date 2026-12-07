"""Runtime configuration, all overridable through environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _csv(name: str, default: str) -> tuple[str, ...]:
    raw = os.environ.get(name, default)
    return tuple(u.strip().rstrip("/") for u in raw.split(",") if u.strip())


def _names(urls: tuple[str, ...]) -> tuple[str, ...]:
    raw = os.environ.get("UPSTREAM_NAMES", "")
    names = [n.strip() for n in raw.split(",") if n.strip()]
    return tuple(names[i] if i < len(names) else f"source-{i + 1}" for i in range(len(urls)))


def _per_source_limits(names: tuple[str, ...], default_limit: int) -> dict[str, int]:
    """Parse ``UPSTREAM_MAX_CONCURRENCY_PER_SOURCE`` ("a:2,b:4" or "2")."""
    raw = os.environ.get("UPSTREAM_MAX_CONCURRENCY_PER_SOURCE", "").strip()
    if not raw:
        return {name: default_limit for name in names}
    if ":" not in raw:
        value = max(1, int(raw))
        return {name: value for name in names}
    parsed: dict[str, int] = {}
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        key, _, value = item.partition(":")
        parsed[key.strip()] = max(1, int(value.strip()))
    return {name: parsed.get(name, default_limit) for name in names}


@dataclass(frozen=True)
class Settings:
    upstream_urls: tuple[str, ...]
    upstream_names: tuple[str, ...]
    connect_timeout: float
    read_timeout: float
    write_timeout: float
    pool_timeout: float
    block_chunk_size: int
    yield_chunk_size: int
    max_block_size: int
    attempts_per_source: int
    session_max: int
    #: default max simultaneous回源 requests per upstream (shared by 装机/巡检)
    upstream_max_concurrency: int
    #: optional per-source override, source name -> concurrency limit
    upstream_concurrency_limits: dict[str, int] = field(default_factory=dict)
    #: how many blocks one inspection verifies concurrently
    inspection_concurrency: int = 4
    #: in-memory inspection registry cap (FIFO eviction)
    inspection_max: int = 128
    host: str = "0.0.0.0"
    port: int = 8000


def load_settings() -> Settings:
    urls = _csv("UPSTREAM_URLS", "http://upstream-a:8080,http://upstream-b:8080")
    names = _names(urls)
    default_limit = max(1, int(os.environ.get("UPSTREAM_MAX_CONCURRENCY", "2")))
    return Settings(
        upstream_urls=urls,
        upstream_names=names,
        connect_timeout=float(os.environ.get("UPSTREAM_CONNECT_TIMEOUT", "5")),
        read_timeout=float(os.environ.get("UPSTREAM_READ_TIMEOUT", "6")),
        write_timeout=float(os.environ.get("UPSTREAM_WRITE_TIMEOUT", "5")),
        pool_timeout=float(os.environ.get("UPSTREAM_POOL_TIMEOUT", "5")),
        block_chunk_size=int(os.environ.get("BLOCK_CHUNK_SIZE", "65536")),
        yield_chunk_size=int(os.environ.get("YIELD_CHUNK_SIZE", "65536")),
        max_block_size=int(os.environ.get("MAX_BLOCK_SIZE", str(64 * 1024 * 1024))),
        attempts_per_source=max(1, int(os.environ.get("ATTEMPTS_PER_SOURCE", "1"))),
        session_max=int(os.environ.get("SESSION_MAX", "512")),
        upstream_max_concurrency=default_limit,
        upstream_concurrency_limits=_per_source_limits(names, default_limit),
        inspection_concurrency=max(1, int(os.environ.get("INSPECTION_CONCURRENCY", "4"))),
        inspection_max=int(os.environ.get("INSPECTION_MAX", "128")),
        host=os.environ.get("GATEWAY_HOST", "0.0.0.0"),
        port=int(os.environ.get("GATEWAY_PORT", "8000")),
    )


settings = load_settings()
