#!/usr/bin/env python3
"""Generate the deterministic fixture image + manifest on the host.

The mock upstreams generate the same fixture automatically at startup; this
script is only for inspecting the artifact or running servers with a shared
DATA_DIR. Uses only the Python standard library.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "upstream"))

from fixture import ensure_fixture  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default=str(Path(__file__).resolve().parent.parent / "fixtures"))
    parser.add_argument("--size-mb", type=int, default=16)
    parser.add_argument("--block-size", type=int, default=256 * 1024)
    parser.add_argument("--image-path", default="demo.img")
    args = parser.parse_args()

    manifest = ensure_fixture(
        args.out,
        image_path=args.image_path,
        size_mb=args.size_mb,
        block_size=args.block_size,
    )
    image = Path(args.out) / "images" / args.image_path
    print(f"image:    {image} ({manifest['total_size']} bytes)")
    print(f"manifest: {Path(args.out) / 'manifest.json'}")
    print(f"blocks:   {len(manifest['sha256_blocks'])} x {manifest['block_size']} bytes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
