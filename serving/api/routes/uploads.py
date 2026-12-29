"""Resumable chunked browser upload routes backed by MinIO."""

from __future__ import annotations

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
    chunks: list[bytes] = []
    seen_bytes = 0
    max_bytes = resources.settings.max_upload_bytes
    async for chunk in request.stream():
        if not chunk:
            continue
        seen_bytes += len(chunk)
        if seen_bytes > max_bytes:
            raise ApiError(413, "UPLOAD_TOO_LARGE", "Upload part exceeds maximum allowed size.")
        chunks.append(chunk)

    return await run_in_threadpool(
        resources.upload_manager.upload_part,
        upload_id,
        part_number,
        file_role,
        chunks,
    )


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
