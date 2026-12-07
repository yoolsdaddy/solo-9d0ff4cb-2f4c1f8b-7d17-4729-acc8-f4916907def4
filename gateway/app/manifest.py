"""Manifest validation and block geometry."""

from __future__ import annotations

import re
from dataclasses import dataclass

from .config import Settings
from .models import DownloadRequest

_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_SAFE_PATH = re.compile(r"^[A-Za-z0-9._\-/]+$")


class ManifestError(ValueError):
    """The client supplied an invalid manifest."""


def validate_image_path(image_path: str) -> str:
    """Validate the upstream-relative image path.

    The path is used to build an upstream URL, so reject absolute paths,
    scheme-like prefixes, backslashes and ``..`` components to avoid any
    path traversal / SSRF-ish ambiguity.
    """
    p = image_path.strip()
    if not p:
        raise ManifestError("image_path must not be empty")
    if "\x00" in p:
        raise ManifestError("image_path must not contain NUL bytes")
    if p.startswith(("/", "\\")) or re.match(r"^[A-Za-z]:[\\/]", p):
        raise ManifestError("image_path must be a relative path, not absolute")
    if "\\" in p:
        raise ManifestError("image_path must use '/' separators")
    parts = p.split("/")
    for part in parts:
        if part in ("", ".", ".."):
            raise ManifestError(
                f"image_path component {part!r} is not allowed (use plain relative segments)"
            )
    if not _SAFE_PATH.fullmatch(p):
        raise ManifestError(
            "image_path may only contain letters, digits, '.', '_', '-' and '/'"
        )
    return p


@dataclass(frozen=True)
class Manifest:
    image_path: str
    total_size: int
    block_size: int
    sha256_blocks: tuple[str, ...]
    offset: int

    @property
    def n_blocks(self) -> int:
        return (self.total_size + self.block_size - 1) // self.block_size

    def block_start(self, index: int) -> int:
        return index * self.block_size

    def block_end_exclusive(self, index: int) -> int:
        return min((index + 1) * self.block_size, self.total_size)

    def block_length(self, index: int) -> int:
        return self.block_end_exclusive(index) - self.block_start(index)

    def block_hash(self, index: int) -> str:
        return self.sha256_blocks[index]


def build_manifest(req: DownloadRequest, settings: Settings) -> Manifest:
    path = validate_image_path(req.image_path)

    if req.block_size > settings.max_block_size:
        raise ManifestError(
            f"block_size={req.block_size} exceeds MAX_BLOCK_SIZE={settings.max_block_size}"
        )

    expected_count = (req.total_size + req.block_size - 1) // req.block_size
    hashes = tuple(h.strip().lower() for h in req.sha256_blocks)

    if len(hashes) != expected_count:
        raise ManifestError(
            f"sha256_blocks has {len(hashes)} entries but total_size={req.total_size} "
            f"with block_size={req.block_size} requires {expected_count} blocks"
        )

    for i, digest in enumerate(hashes):
        if not _HEX64.fullmatch(digest):
            raise ManifestError(
                f"sha256_blocks[{i}]={req.sha256_blocks[i]!r} is not a 64-char hex SHA-256"
            )

    if req.offset < 0 or req.offset >= req.total_size:
        raise ManifestError(
            f"offset={req.offset} must satisfy 0 <= offset < total_size={req.total_size}"
        )

    return Manifest(
        image_path=path,
        total_size=req.total_size,
        block_size=req.block_size,
        sha256_blocks=hashes,
        offset=req.offset,
    )
