"""Upstream source description and URL construction."""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import quote


@dataclass(frozen=True)
class Source:
    name: str
    base_url: str

    def block_url(self, image_path: str, start: int, end_exclusive: int) -> str:
        """URL for the image path; the Range header carries the block bytes."""
        relative = quote(image_path, safe="/")
        return f"{self.base_url}/images/{relative}"
