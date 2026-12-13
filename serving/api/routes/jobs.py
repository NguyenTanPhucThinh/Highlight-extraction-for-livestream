"""Job listing, live progress, details, and removal for the workspace."""

from typing import Annotated
from uuid import UUID

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Query, Request
from sqlalchemy import text
from starlette.responses import StreamingResponse

from serving.api.deps import Resources
from serving.api.errors import ApiError
from serving.api.schemas import (
    ClipSummary,
    DeleteJobResponse,
    HighlightWithClip,
    JobDetail,
    JobStatus,
    JobSummary,
    TranscriptSegmentItem,
)
from serving.api.sse import stream_jobs
from serving.common.storage import delete_job_objects

router = APIRouter(prefix="/api/v1/jobs", tags=["jobs"])

_JOB_SUMMARY = """
    SELECT jobs.id AS job_id, jobs.source_filename, jobs.status, jobs.duration_sec,
           jobs.file_size_bytes, jobs.total_chunks, jobs.processed_chunks,
           jobs.highlights_finalized, jobs.error_message, jobs.created_at,
           jobs.updated_at, jobs.completed_at,
           (SELECT COUNT(*) FROM clips WHERE clips.job_id = jobs.id) AS clip_count
    FROM jobs
"""
_DETAIL = text(_JOB_SUMMARY + "WHERE jobs.id = :job_id")
_HIGHLIGHTS = text("""
    SELECT h.id AS highlight_id, h.start_sec, h.end_sec, h.confidence, h.label, h.model_version, h.batch_seq,
           ROW_NUMBER() OVER (PARTITION BY h.job_id ORDER BY h.confidence DESC, h.start_sec ASC, h.id) AS rank,
           c.id AS clip_id, c.cut_mode, c.actual_start_sec, c.actual_end_sec,
           c.duration_sec, c.file_size_bytes, c.cut_latency_ms
    FROM highlights h LEFT JOIN clips c ON c.highlight_id = h.id
    WHERE h.job_id = :job_id
    ORDER BY rank
""")
_TRANSCRIPT = text("""
    SELECT segment_index, chunk_index, start_sec, end_sec, text, confidence
    FROM transcript_segments WHERE job_id = :job_id ORDER BY start_sec, segment_index
""")

def _job_not_found() -> ApiError:
    return ApiError(404, "JOB_NOT_FOUND", "The job does not exist.")

@router.get("")
def list_jobs(
    resources: Resources,
    status: JobStatus | None = None,
    limit: Annotated[int | None, Query(ge=1, le=1000)] = None,
) -> list[JobSummary]:
    """List confirmed jobs, newest first, with zero or more clips each."""
    where = "WHERE jobs.status = :status" if status else ""
    limit_clause = "LIMIT :limit" if limit is not None else ""
    statement = text(f"{_JOB_SUMMARY} {where} ORDER BY jobs.created_at DESC, jobs.id DESC {limit_clause}")
    with resources.db_engine.connect() as connection:
        rows = connection.execute(statement, {"status": status, "limit": limit}).mappings()
        return [JobSummary.model_validate(row) for row in rows]

@router.get("/stream")
async def job_stream(request: Request, resources: Resources) -> StreamingResponse:
    """Stream job deltas with a shared Kafka relay and independent database reconciliation."""
    return StreamingResponse(
        stream_jobs(resources, request.app.state.kafka_relay),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )

@router.get("/{job_id}")
def job_detail(job_id: UUID, resources: Resources) -> JobDetail:
    params = {"job_id": str(job_id)}
    with resources.db_engine.connect() as connection:
        summary = connection.execute(_DETAIL, params).mappings().one_or_none()
        if summary is None:
            raise _job_not_found()
        highlights = []
        for row in connection.execute(_HIGHLIGHTS, params).mappings():
            clip = None
            if row["clip_id"] is not None:
                base = f"/api/v1/clips/{row['clip_id']}"
                clip = ClipSummary.model_validate(
                    {**row, "stream_url": f"{base}/stream", "download_url": f"{base}/download"}
                )
            highlights.append(HighlightWithClip.model_validate({**row, "clip": clip}))
        segments = [
            TranscriptSegmentItem.model_validate(row) for row in connection.execute(_TRANSCRIPT, params).mappings()
        ]
    return JobDetail.model_validate({**summary, "highlights": highlights, "transcript_segments": segments})

@router.delete("/{job_id}")
def delete_job(job_id: UUID, resources: Resources) -> DeleteJobResponse:
    """Remove a terminal job and its objects, refusing jobs still in flight."""
    params = {"job_id": str(job_id)}
    with resources.db_engine.begin() as connection:
        lock = " FOR UPDATE" if connection.dialect.name == "postgresql" else ""
        row = connection.execute(text(f"SELECT id, status FROM jobs WHERE id = :job_id{lock}"), params).first()
        if row is None:
            raise _job_not_found()
        if row.status not in {"READY", "FAILED"}:
            raise ApiError(
                409,
                "JOB_ACTIVE_CONFLICT",
                "Cannot delete a job while pipeline processing is active. Wait until READY or FAILED.",
            )
        try:
            deleted = delete_job_objects(resources.s3_client, resources.settings.minio_bucket, job_id)
        except (BotoCoreError, ClientError, OSError) as exc:
            raise ApiError(503, "STORAGE_UNAVAILABLE", "The job's objects could not be removed.") from exc
        connection.execute(text("DELETE FROM jobs WHERE id = :job_id"), params)
    return DeleteJobResponse(job_id=job_id, deleted_objects=deleted)
