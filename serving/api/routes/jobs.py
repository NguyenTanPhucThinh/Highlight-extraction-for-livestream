"""Job listing for the workspace."""

from fastapi import APIRouter
from sqlalchemy import text

from serving.api.deps import Resources
from serving.api.schemas import JobSummary

router = APIRouter(prefix="/api/v1/jobs", tags=["jobs"])

_LIST_JOBS = text("""
    SELECT jobs.id AS job_id, jobs.source_filename, jobs.status, jobs.duration_sec,
           jobs.file_size_bytes, jobs.total_chunks, jobs.processed_chunks,
           jobs.highlights_finalized, jobs.error_message, jobs.created_at,
           jobs.updated_at, jobs.completed_at,
           COALESCE(clip_counts.clip_count, 0) AS clip_count
    FROM jobs
    LEFT JOIN (SELECT job_id, COUNT(*) AS clip_count FROM clips GROUP BY job_id) AS clip_counts
        ON clip_counts.job_id = jobs.id
    ORDER BY jobs.created_at DESC, jobs.id DESC
""")


@router.get("")
def list_jobs(resources: Resources) -> list[JobSummary]:
    """List confirmed jobs, newest first, with zero or more clips each."""
    with resources.db_engine.connect() as connection:
        return [JobSummary.model_validate(row) for row in connection.execute(_LIST_JOBS).mappings()]
