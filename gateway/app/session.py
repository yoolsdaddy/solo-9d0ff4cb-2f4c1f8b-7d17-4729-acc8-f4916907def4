"""In-memory download sessions.

A session records where a streamed download got to. The authoritative resume
offset for an installer is always ``request_offset + bytes_received`` (the
bytes it actually persisted); ``next_offset`` here mirrors gateway-accounted
progress and the terminal failure point.
"""

from __future__ import annotations

import collections
import secrets
import time
from dataclasses import dataclass, field
from typing import Any

from .manifest import Manifest

STATE_CREATED = "created"
STATE_STREAMING = "streaming"
STATE_COMPLETED = "completed"
STATE_FAILED = "failed"
STATE_CANCELED = "canceled"


@dataclass
class Session:
    id: str
    manifest: Manifest
    offset: int
    state: str = STATE_CREATED
    bytes_delivered: int = 0
    next_offset: int = 0
    failed_block: int | None = None
    error: dict[str, Any] | None = None
    #: block index -> source name that supplied the verified block
    block_sources: dict[int, str] = field(default_factory=dict)
    #: failure/attempt records (bounded so a long run cannot grow unbounded)
    attempts: list[dict[str, Any]] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    finished_at: float | None = None

    def touch(self) -> None:
        self.updated_at = time.time()

    def add_attempt(self, record: dict[str, Any], limit: int = 128) -> None:
        self.attempts.append(record)
        if len(self.attempts) > limit:
            del self.attempts[:-limit]

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.id,
            "state": self.state,
            "image_path": self.manifest.image_path,
            "total_size": self.manifest.total_size,
            "block_size": self.manifest.block_size,
            "start_offset": self.offset,
            "bytes_delivered": self.bytes_delivered,
            "next_offset": self.next_offset,
            "resume_offset": self.next_offset,
            "failed_block": self.failed_block,
            "error": self.error,
            "block_sources": {str(k): v for k, v in sorted(self.block_sources.items())},
            "recent_attempts": list(self.attempts[-32:]),
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "finished_at": self.finished_at,
        }


class SessionRegistry:
    def __init__(self, max_sessions: int = 512) -> None:
        self._sessions: dict[str, Session] = {}
        self._order: collections.deque[str] = collections.deque()
        self._max = max(1, max_sessions)

    def create(self, manifest: Manifest, offset: int) -> Session:
        session_id = "sess_" + secrets.token_hex(12)
        session = Session(id=session_id, manifest=manifest, offset=offset, next_offset=offset)
        self._sessions[session_id] = session
        self._order.append(session_id)
        while len(self._sessions) > self._max:
            oldest = self._order.popleft()
            self._sessions.pop(oldest, None)
        return session

    def get(self, session_id: str) -> Session | None:
        return self._sessions.get(session_id)
