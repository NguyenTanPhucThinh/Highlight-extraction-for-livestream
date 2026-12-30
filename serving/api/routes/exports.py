"""Async multi-clip zip export routes backed by ``ExportManager`` and MinIO."""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Query
from starlette.responses import Response

from serving.api.deps import Resources
from serving.api.errors import ApiError
from serving.api.routes.clips import ObjectStreamResponse
from serving.api.schemas import (
    ExportCreateRequest,
    ExportDeleteResponse,
    ExportJobSummary,
    ExportStatus,
)

router = APIRouter(prefix="/api/v1/exports", tags=["exports"])


@router.post("", status_code=202)
def create_export(payload: ExportCreateRequest, resources: Resources) -> ExportJobSummary:
    """Create an async zip export job and schedule background archive assembly."""
    return resources.export_manager.create_export(payload)


@router.get("")
def list_exports(
    resources: Resources,
    status: ExportStatus | None = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
) -> list[ExportJobSummary]:
    """List export jobs ordered newest first."""
    return resources.export_manager.list_exports(status=status, limit=limit)


@router.get("/{job_id}")
def get_export(job_id: UUID, resources: Resources) -> ExportJobSummary:
    """Inspect status, progress, and download URL for one export job."""
    return resources.export_manager.get_export(job_id)


@router.get("/{job_id}/download")
def download_export(job_id: UUID, resources: Resources) -> Response:
    """Stream the generated ``.zip`` archive from MinIO in bounded 64 KiB chunks."""
    bucket, key, size = resources.export_manager.get_download_target(job_id)
    try:
        body = resources.s3_client.get_object(Bucket=bucket, Key=key)["Body"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
            raise ApiError(404, "EXPORT_NOT_FOUND", "The export archive object does not exist.") from exc
        raise ApiError(503, "STORAGE_UNAVAILABLE", "The export storage is unavailable.") from exc
    except (BotoCoreError, OSError) as exc:
        raise ApiError(503, "STORAGE_UNAVAILABLE", "The export storage is unavailable.") from exc

    headers = {
        "Content-Length": str(size),
        "Content-Disposition": f'attachment; filename="highlights-{job_id}.zip"',
    }
    return ObjectStreamResponse(body, 200, headers, media_type="application/zip")


@router.delete("/{job_id}")
def delete_export(job_id: UUID, resources: Resources) -> ExportDeleteResponse:
    """Delete an export job and its MinIO zip archive."""
    return resources.export_manager.delete_export(job_id)
