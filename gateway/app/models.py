"""Request/response models for the gateway API."""

from __future__ import annotations

from pydantic import BaseModel, Field, model_validator


class DownloadRequest(BaseModel):
    """Manifest + start offset sent by the installation client.

    ``image_path`` is the image path relative to the upstream image root
    (the gateway appends it to each upstream base URL under ``/images/``).
    ``sha256_blocks[i]`` is the SHA-256 of block ``i``: the raw byte range
    ``[i*block_size, min((i+1)*block_size, total_size))``.
    """

    image_path: str = Field(..., min_length=1, max_length=256, description="镜像路径（相对上游镜像根）")
    total_size: int = Field(..., gt=0, description="镜像总长度（字节）")
    block_size: int = Field(..., gt=0, description="块大小（字节）")
    sha256_blocks: list[str] = Field(..., description="每个块的 SHA-256，顺序与块索引一致")
    offset: int = Field(0, ge=0, description="起读偏移（字节），不必块对齐")

    @model_validator(mode="before")
    @classmethod
    def _accept_image_alias(cls, data: object) -> object:
        # Allow the shorter alias ``image`` for convenience.
        if isinstance(data, dict) and not data.get("image_path") and data.get("image"):
            data = dict(data)
            data["image_path"] = data["image"]
        return data


class CreateSessionRequest(DownloadRequest):
    """Same manifest; used by the explicit session API."""
