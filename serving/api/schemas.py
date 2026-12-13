"""Typed JSON contracts for the upload control plane."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class UploadCompleteRequest(BaseModel):
    """Client-provided display name for an uploaded original."""

    source_filename: str = Field(max_length=255)

    @field_validator("source_filename")
    @classmethod
    def validate_source_filename(cls, value: str) -> str:
        """Accept an MP4 basename, not a path or a control sequence."""
        if (
            not value[:-4].strip()
            or not value.lower().endswith(".mp4")
            or any(part in value for part in ("/", "\\", ".."))
            or any(ord(char) < 32 or ord(char) == 127 for char in value)
        ):
            raise ValueError("source_filename must be an MP4 basename")
        return value


class UploadInitRequest(UploadCompleteRequest):
    """Metadata required to issue a signed PUT URL."""

    content_type: Literal["video/mp4"]
    file_size_bytes: int = Field(strict=True, gt=0)


class UploadInitResponse(BaseModel):
    """Instructions for uploading directly to object storage."""

    job_id: UUID
    object_key: str
    upload_url: str
    method: Literal["PUT"] = "PUT"
    required_headers: dict[str, str]
    expires_in_sec: int


class UploadCompleteResponse(BaseModel):
    """The first or previously confirmed job record."""

    job_id: UUID
    source_filename: str
    status: str
    file_size_bytes: int
    created_at: datetime


class JobSummary(UploadCompleteResponse):
    """One job and its current processing progress."""

    duration_sec: float | None
    total_chunks: int
    processed_chunks: int
    clip_count: int
    highlights_finalized: bool
    error_message: str | None
    updated_at: datetime
    completed_at: datetime | None


class HealthResponse(BaseModel):
    """Process liveness for the initial API service."""

    status: Literal["ok"] = "ok"

JobStatus = Literal["UPLOADED", "CHUNKING", "STREAMING", "CUTTING", "READY", "FAILED"]

class ClipSummary(BaseModel):
    clip_id: UUID
    cut_mode: str
    actual_start_sec: float
    actual_end_sec: float
    duration_sec: float
    file_size_bytes: int
    cut_latency_ms: int
    stream_url: str
    download_url: str

class HighlightWithClip(BaseModel):
    highlight_id: UUID
    rank: int
    start_sec: float
    end_sec: float
    confidence: float
    label: str
    model_version: str
    batch_seq: int
    clip: ClipSummary | None = None

class TranscriptSegmentItem(BaseModel):
    segment_index: int
    chunk_index: int
    start_sec: float
    end_sec: float
    text: str
    confidence: float | None = None

class JobDetail(JobSummary):
    highlights: list[HighlightWithClip]
    transcript_segments: list[TranscriptSegmentItem]

class DeleteJobResponse(BaseModel):
    job_id: UUID
    deleted: bool = True
    deleted_objects: int

class StageLatencyStats(BaseModel):
    p50: float
    p95: float
    avg: float
    count: int

class DeploymentModeStats(BaseModel):
    total_samples: int = 0
    stage_latency_ms: dict[str, StageLatencyStats] = Field(default_factory=dict)

class TelemetrySummaryResponse(BaseModel):
    window_minutes: int
    active_jobs: int
    completed_jobs: int
    failed_jobs: int
    kafka_consumer_lag: int | None
    kafka_lag_source: Literal["broker", "metrics_fallback", "unavailable"]
    edge_consumer_lag: int | None = None
    throughput_audio_min_per_wall_min: float
    stage_latency_ms: dict[str, StageLatencyStats]
    deployment_mode_breakdown: dict[str, DeploymentModeStats]
    generated_at: datetime

class DependencyCheck(BaseModel):
    status: Literal["ok", "error"]
    latency_ms: float | None = None
    detail: str | None = None

class DetailedHealthResponse(BaseModel):
    status: Literal["ok", "degraded"]
    dependencies: dict[str, DependencyCheck]
