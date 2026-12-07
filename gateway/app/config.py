"""Runtime configuration, all overridable through environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _csv(name: str, default: str) -> tuple[str, ...]:
    raw = os.environ.get(name, default)
    return tuple(u.strip().rstrip("/") for u in raw.split(",") if u.strip())


def _names(urls: tuple[str, ...]) -> tuple[str, ...]:
    raw = os.environ.get("UPSTREAM_NAMES", "")
    names = [n.strip() for n in raw.split(",") if n.strip()]
    return tuple(names[i] if i < len(names) else f"source-{i + 1}" for i in range(len(urls)))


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
    host: str
    port: int


def load_settings() -> Settings:
    urls = _csv("UPSTREAM_URLS", "http://upstream-a:8080,http://upstream-b:8080")
    return Settings(
        upstream_urls=urls,
        upstream_names=_names(urls),
        connect_timeout=float(os.environ.get("UPSTREAM_CONNECT_TIMEOUT", "5")),
        read_timeout=float(os.environ.get("UPSTREAM_READ_TIMEOUT", "6")),
        write_timeout=float(os.environ.get("UPSTREAM_WRITE_TIMEOUT", "5")),
        pool_timeout=float(os.environ.get("UPSTREAM_POOL_TIMEOUT", "5")),
        block_chunk_size=int(os.environ.get("BLOCK_CHUNK_SIZE", "65536")),
        yield_chunk_size=int(os.environ.get("YIELD_CHUNK_SIZE", "65536")),
        max_block_size=int(os.environ.get("MAX_BLOCK_SIZE", str(64 * 1024 * 1024))),
        attempts_per_source=max(1, int(os.environ.get("ATTEMPTS_PER_SOURCE", "1"))),
        session_max=int(os.environ.get("SESSION_MAX", "512")),
        host=os.environ.get("GATEWAY_HOST", "0.0.0.0"),
        port=int(os.environ.get("GATEWAY_PORT", "8000")),
    )


settings = load_settings()
