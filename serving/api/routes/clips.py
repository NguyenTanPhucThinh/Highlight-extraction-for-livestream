"""Serve object-backed MP4 clips and VLM product thumbnails without buffering."""

import re
from collections.abc import Iterator
from typing import Annotated, Any
from uuid import UUID

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Header
from sqlalchemy import text
from starlette.responses import Response, StreamingResponse
from starlette.types import Receive, Scope, Send

from serving.api.deps import Resources
from serving.api.errors import ApiError
from serving.common.storage import parse_s3_uri

router = APIRouter(prefix="/api/v1/clips", tags=["clips"])
_CHUNK_SIZE = 64 * 1024
_RANGE = re.compile(r"bytes=([0-9]*)-([0-9]*)", re.IGNORECASE)


class ObjectStreamResponse(StreamingResponse):
    """Stream an S3 object body in bounded chunks and close it deterministically."""

    def __init__(self, body: Any, status: int, headers: dict[str, str], media_type: str = "video/mp4") -> None:
        self.body_stream = body
        super().__init__(self.iter_chunks(), status_code=status, headers=headers, media_type=media_type)

    def iter_chunks(self) -> Iterator[bytes]:
        while chunk := self.body_stream.read(_CHUNK_SIZE):
            yield chunk

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            self.body_stream.close()


def _byte_range(value: str, size: int) -> tuple[int, int] | None:
    match = _RANGE.fullmatch(value.strip())
    if not match or not size:
        return None
    first, last = match.groups()
    if not (first or last):
        return None
    ceiling = size + 1

    def bounded_int(digits: str) -> int:
        digits = digits.lstrip("0")
        return ceiling if len(digits) > len(str(ceiling)) else min(int(digits or "0"), ceiling)

    if not first:
        suffix = bounded_int(last)
        return (max(size - suffix, 0), size - 1) if suffix else None
    start = bounded_int(first)
    end = min(bounded_int(last), size - 1) if last else size - 1
    return (start, end) if start <= end else None


def _serve_clip(
    resources: Resources,
    clip_id: UUID,
    range_header: str | None = None,
    *,
    download: bool = False,
) -> Response:
    with resources.db_engine.connect() as connection:
        row = connection.execute(
            text("SELECT cut_status, clip_minio_uri FROM clips WHERE id = :clip_id"),
            {"clip_id": str(clip_id)},
        ).mappings().one_or_none()
    if row is None:
        raise ApiError(404, "CLIP_NOT_FOUND", "The clip does not exist.")
    if row["cut_status"] == "FAILED" or row["clip_minio_uri"] is None:
        raise ApiError(409, "CLIP_CUT_FAILED", "Clip cutting failed for this highlight.")
    uri = row["clip_minio_uri"]
    try:
        bucket, key = parse_s3_uri(uri)
        if bucket != resources.settings.minio_bucket:
            raise ValueError("Clip is outside the configured storage bucket")
        reference = {"Bucket": bucket, "Key": key}
        size = resources.s3_client.head_object(**reference)["ContentLength"]
        headers = {"Accept-Ranges": "bytes", "Content-Length": str(size)}
        status = 200
        if range_header is not None:
            selected = _byte_range(range_header, size)
            if selected is None:
                return ApiError(416, "RANGE_NOT_SATISFIABLE", "The requested byte range is not available.").response(
                    {"Content-Range": f"bytes */{size}", "Accept-Ranges": "bytes"},
                )
            start, end = selected
            reference["Range"] = f"bytes={start}-{end}"
            headers.update({"Content-Length": str(end - start + 1), "Content-Range": f"bytes {start}-{end}/{size}"})
            status = 206
        if download:
            headers["Content-Disposition"] = f'attachment; filename="highlight-{clip_id}.mp4"'
        body = resources.s3_client.get_object(**reference)["Body"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
            raise ApiError(404, "CLIP_NOT_FOUND", "The clip object does not exist.") from exc
        raise ApiError(503, "STORAGE_UNAVAILABLE", "The clip storage is unavailable.") from exc
    except (BotoCoreError, OSError, ValueError) as exc:
        raise ApiError(503, "STORAGE_UNAVAILABLE", "The clip storage is unavailable.") from exc
    return ObjectStreamResponse(body, status, headers, media_type="video/mp4")


@router.get("/{clip_id}/stream")
def stream_clip(clip_id: UUID, resources: Resources, range_header: Annotated[str | None, Header(alias="Range")] = None):
    """Stream a playable MP4 clip with HTTP 206 byte-range support."""
    return _serve_clip(resources, clip_id, range_header)


@router.get("/{clip_id}/download")
def download_clip(clip_id: UUID, resources: Resources):
    """Download a playable MP4 clip with attachment headers."""
    return _serve_clip(resources, clip_id, download=True)


@router.get("/{clip_id}/product-image")
def product_image(clip_id: UUID, resources: Resources) -> Response:
    """Stream the VLM-selected JPEG product thumbnail for an enriched clip."""
    with resources.db_engine.connect() as connection:
        row = connection.execute(
            text("SELECT vlm_status, product_image_uri FROM clips WHERE id = :clip_id"),
            {"clip_id": str(clip_id)},
        ).mappings().one_or_none()
    if row is None or row["vlm_status"] != "READY" or not row["product_image_uri"]:
        raise ApiError(404, "PRODUCT_IMAGE_NOT_FOUND", "The product thumbnail is not available.")
    try:
        bucket, key = parse_s3_uri(row["product_image_uri"])
        if bucket != resources.settings.minio_bucket:
            raise ValueError("Product image is outside the configured storage bucket")
        reference = {"Bucket": bucket, "Key": key}
        size = resources.s3_client.head_object(**reference)["ContentLength"]
        body = resources.s3_client.get_object(**reference)["Body"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
            raise ApiError(404, "PRODUCT_IMAGE_NOT_FOUND", "The product thumbnail object does not exist.") from exc
        raise ApiError(503, "STORAGE_UNAVAILABLE", "The clip storage is unavailable.") from exc
    except (BotoCoreError, OSError, ValueError) as exc:
        raise ApiError(503, "STORAGE_UNAVAILABLE", "The clip storage is unavailable.") from exc
    return ObjectStreamResponse(body, 200, {"Content-Length": str(size)}, media_type="image/jpeg")
