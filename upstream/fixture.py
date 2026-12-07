"""Deterministic fixture image + manifest generation (stdlib only).

Both mock upstreams generate the *same* image from the same seed, so the
gateway's two sources hold identical bytes and the self-test can compute
expected hashes / reference slices from either one.
"""

from __future__ import annotations

import hashlib
import json
import random
from pathlib import Path

MASK64 = (1 << 64) - 1
# Fixed seed mix; changing this would change the fixture and its manifest.
SEED_BASE = 0x5EED_1234_5678_9ABC
BLOCK_STRIDE = 0x9E37_79B9_7F4A_7C15


def block_seed(block_index: int) -> int:
    return (SEED_BASE + (block_index * BLOCK_STRIDE)) & MASK64


def generate_block(block_index: int, length: int) -> bytes:
    rng = random.Random(block_seed(block_index))
    return rng.randbytes(length)


def build_manifest(image_path: str, total_size: int, block_size: int) -> dict:
    n_blocks = (total_size + block_size - 1) // block_size
    hashes = []
    for i in range(n_blocks):
        length = min(block_size, total_size - i * block_size)
        hashes.append(hashlib.sha256(generate_block(i, length)).hexdigest())
    return {
        "image_path": image_path,
        "total_size": total_size,
        "block_size": block_size,
        "sha256_blocks": hashes,
        "generator": "deterministic-random-v1",
    }


def ensure_fixture(
    data_dir: str | Path,
    image_path: str = "demo.img",
    size_mb: int = 16,
    block_size: int = 256 * 1024,
) -> dict:
    """Create ``<data_dir>/images/<image_path>`` and ``<data_dir>/manifest.json``.

    Existing files with the expected size are reused (and the manifest is
    rebuilt/verified when missing).
    """
    data = Path(data_dir)
    image_file = data / "images" / image_path
    manifest_file = data / "manifest.json"
    total_size = size_mb * 1024 * 1024
    n_blocks = (total_size + block_size - 1) // block_size

    image_file.parent.mkdir(parents=True, exist_ok=True)

    if not image_file.exists() or image_file.stat().st_size != total_size:
        hashes: list[str] = []
        with image_file.open("wb") as f:
            for i in range(n_blocks):
                length = min(block_size, total_size - i * block_size)
                block = generate_block(i, length)
                hashes.append(hashlib.sha256(block).hexdigest())
                f.write(block)
        manifest = {
            "image_path": image_path,
            "total_size": total_size,
            "block_size": block_size,
            "sha256_blocks": hashes,
            "generator": "deterministic-random-v1",
        }
        manifest_file.write_text(json.dumps(manifest, indent=2, sort_keys=True))
        return manifest

    if manifest_file.exists():
        try:
            manifest = json.loads(manifest_file.read_text())
            if (
                manifest.get("total_size") == total_size
                and manifest.get("block_size") == block_size
                and len(manifest.get("sha256_blocks", [])) == n_blocks
            ):
                return manifest
        except (json.JSONDecodeError, OSError):
            pass

    manifest = build_manifest(image_path, total_size, block_size)
    manifest_file.write_text(json.dumps(manifest, indent=2, sort_keys=True))
    return manifest
