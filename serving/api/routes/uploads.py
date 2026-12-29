"""Resumable chunked browser upload routes backed by MinIO."""

from __future__ import annotations

import hashlib
import tempfile
from pathlib import Path
from uuid import UUID

from fastapi import APIRouter, Request
from starlette.concurrency import run_in_threadpool

from serving.api.deps import Resources
from serving.api.errors import ApiError
from serving.api.schemas import (
    UploadAbortResponse,
    UploadCompleteResponse,
    UploadFileRole,
    UploadInitRequest,
    UploadInitResponse,
    UploadPartResponse,
    UploadStatusResponse,
)

router = APIRouter(prefix="/api/v1/uploads", tags=["uploads"])
_STREAM_SLICE_BYTES = 64 * 1024


@router.post("/init", status_code=201)
def init_upload(payload: UploadInitRequest, resources: Resources) -> UploadInitResponse:
    """Initialize a resumable chunked upload session."""
    return resources.upload_manager.init_upload(payload)


@router.put("/{upload_id}/parts/{part_number}")
async def upload_part(
    upload_id: UUID,
    part_number: int,
    request: Request,
    resources: Resources,
    file_role: UploadFileRole = "video",
) -> UploadPartResponse:
    """Upload one binary chunk (``application/octet-stream``) for video or sidecar."""
    manager = resources.upload_manager
    has_streaming_api = (
        callable(getattr(manager, "prepare_part_upload", None))
        and callable(getattr(manager, "validate_part_size", None))
        and callable(getattr(manager, "commit_staged_part_file", None))
    )
    prepared = (
        await run_in_threadpool(manager.prepare_part_upload, upload_id, part_number, file_role)
        if has_streaming_api
        else None
    )

    content_length_raw = request.headers.get("content-length")
    if content_length_raw is not None:
        try:
            declared_length = int(content_length_raw)
        except ValueError:
            declared_length = None
        if declared_length is not None and declared_length >= 0:
            if declared_length == 0:
                raise ApiError(400, "INVALID_UPLOAD_PART", "Upload part body must not be empty.")
            if prepared is not None:
                manager.validate_part_size(prepared, declared_length)
            elif declared_length > resources.settings.max_upload_bytes:
                raise ApiError(413, "UPLOAD_TOO_LARGE", "Upload part exceeds maximum allowed size.")

    tmp_path: Path | None = None
    try:
        hasher = hashlib.md5()
        part_bytes = 0
        with tempfile.NamedTemporaryFile(prefix="upload-part-", delete=False) as tmp_file:
            tmp_path = Path(tmp_file.name)
            async for chunk in request.stream():
                if not chunk:
                    continue
                view = memoryview(chunk)
                for offset in range(0, len(view), _STREAM_SLICE_BYTES):
                    piece = view[offset : offset + _STREAM_SLICE_BYTES]
                    part_bytes += len(piece)
                    if prepared is not None:
                        manager.validate_part_size(prepared, part_bytes)
                    elif part_bytes > resources.settings.max_upload_bytes:
                        raise ApiError(413, "UPLOAD_TOO_LARGE", "Upload part exceeds maximum allowed size.")
                    hasher.update(piece)
                    tmp_file.write(piece)
            if part_bytes == 0:
                raise ApiError(400, "INVALID_UPLOAD_PART", "Upload part body must not be empty.")
            tmp_file.flush()

        if prepared is not None:
            return await run_in_threadpool(
                manager.commit_staged_part_file,
                prepared,
                tmp_path,
                part_bytes,
                hasher.hexdigest(),
            )

        def _upload_via_legacy_manager() -> UploadPartResponse:
            assert tmp_path is not None
            with tmp_path.open("rb") as handle:
                return manager.upload_part(
                    upload_id,
                    part_number,
                    file_role,
                    iter(lambda: handle.read(_STREAM_SLICE_BYTES), b""),
                )

        return await run_in_threadpool(_upload_via_legacy_manager)
    finally:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)


@router.get("/{upload_id}")
def get_upload(upload_id: UUID, resources: Resources) -> UploadStatusResponse:
    """Inspect upload progress and received parts for resume support."""
    return resources.upload_manager.get_upload(upload_id)


@router.post("/{upload_id}/complete", status_code=202)
def complete_upload(upload_id: UUID, resources: Resources) -> UploadCompleteResponse:
    """Assemble staged chunks in MinIO and start deterministic replay ingestion."""
    return resources.upload_manager.complete_upload(upload_id, resources.replay_launcher)


@router.delete("/{upload_id}")
def abort_upload(upload_id: UUID, resources: Resources) -> UploadAbortResponse:
    """Abort an incomplete upload and remove its staged MinIO objects."""
    return resources.upload_manager.abort_upload(upload_id)
