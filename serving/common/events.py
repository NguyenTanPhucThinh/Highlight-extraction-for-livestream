"""Versioned claim-check events and their partition keys."""

from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal, Self
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from typing_extensions import TypedDict

from .storage import S3Reference, UuidText, validate_uuid_str

Seconds = Annotated[float, Field(ge=0)]


class KafkaEventBase(BaseModel):
    """Metadata carried by every event on the wire."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    schema_version: Literal["1.0"] = "1.0"
    event_id: UuidText = Field(default_factory=lambda: str(uuid4()))
    job_id: UuidText
    emitted_at: datetime = Field(default_factory=lambda: datetime.now(UTC))

    @field_validator("event_id")
    @classmethod
    def _event_version(cls, value: str) -> str:
        if UUID(value).version != 4:
            raise ValueError("event_id must be a UUIDv4")
        return value

    @field_validator("emitted_at")
    @classmethod
    def _utc_timestamp(cls, value: datetime) -> datetime:
        if value.utcoffset() != timedelta(0):
            raise ValueError("emitted_at must be timezone-aware UTC")
        return value.astimezone(UTC)

    @field_validator("emitted_at", mode="before")
    @classmethod
    def _iso_timestamp(cls, value: object) -> datetime:
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            return datetime.fromisoformat(value)
        raise ValueError("emitted_at must be an ISO-8601 timestamp")


class VideoUploadedEvent(KafkaEventBase):
    """A recorded video has been verified in object storage."""

    source_filename: str = Field(min_length=1)
    video_minio_uri: S3Reference
    duration_sec: Seconds | None = None
    file_size_bytes: int = Field(gt=0)


class AudioChunkEvent(KafkaEventBase):
    """A single extracted FLAC chunk is ready for processing."""

    chunk_index: int = Field(ge=0)
    total_chunks: int = Field(gt=0)
    is_last_chunk: bool
    chunk_start_sec: Seconds
    chunk_end_sec: Seconds
    overlap_sec: Seconds
    sample_rate_hz: Literal[16000] = 16000
    audio_minio_uri: S3Reference

    @model_validator(mode="after")
    def _chunk_bounds(self) -> Self:
        if self.chunk_index >= self.total_chunks or self.is_last_chunk != (self.chunk_index + 1 == self.total_chunks):
            raise ValueError("chunk_index and is_last_chunk must agree with total_chunks")
        if self.chunk_end_sec <= self.chunk_start_sec:
            raise ValueError("chunk_end_sec must exceed chunk_start_sec")
        return self


class HighlightItem(BaseModel):
    """A finalized highlight interval within a batch."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    highlight_id: UuidText
    start_sec: Seconds
    end_sec: Seconds
    confidence: float = Field(ge=0, le=1)
    label: str = "highlight"

    @model_validator(mode="after")
    def _interval(self) -> Self:
        if self.end_sec <= self.start_sec:
            raise ValueError("end_sec must exceed start_sec")
        return self


class HighlightsReadyEvent(KafkaEventBase):
    """Newly finalized highlights, including the potentially empty final batch."""

    batch_seq: int = Field(ge=0)
    is_final_batch: bool
    finalized_until_sec: Seconds
    total_highlights_emitted: int = Field(ge=0)
    video_minio_uri: S3Reference
    model_version: str = Field(min_length=1)
    highlights: list[HighlightItem]

    @model_validator(mode="after")
    def _batch(self) -> Self:
        if self.total_highlights_emitted < len(self.highlights):
            raise ValueError("total_highlights_emitted cannot be smaller than the batch size")
        for highlight in self.highlights:
            if highlight.highlight_id != make_highlight_id(self.job_id, highlight.start_sec, highlight.end_sec):
                raise ValueError("highlight_id must match the canonical UUIDv5 for the job and interval")
        return self


class ClipsReadyEvent(KafkaEventBase):
    """Clips persisted for an incremental batch or a completed job."""

    batch_seq: int = Field(ge=0)
    is_final_batch: bool
    status: Literal["STREAMING", "READY"]
    new_clip_ids: list[UuidText]
    clip_count: int = Field(ge=0)

    @model_validator(mode="after")
    def _batch_status(self) -> Self:
        if self.is_final_batch != (self.status == "READY"):
            raise ValueError("only the final batch may have status READY")
        if self.clip_count < len(self.new_clip_ids):
            raise ValueError("clip_count cannot be smaller than the batch size")
        return self


class DlqReplayMetadata(TypedDict, total=False):
    """Optional object references for inspecting or replaying a failure."""

    __pydantic_config__ = ConfigDict(extra="forbid")

    video_minio_uri: S3Reference
    audio_minio_uri: S3Reference


class PipelineDlqEvent(KafkaEventBase):
    """A permanent stage failure with optional replay references."""

    stage: str = Field(min_length=1)
    chunk_index: int | None = Field(default=None, ge=0)
    error_code: str = Field(min_length=1)
    error_message: str = Field(min_length=1)
    original_payload: DlqReplayMetadata = Field(default_factory=dict)


def make_highlight_id(job_id: str | UUID, start_sec: float, end_sec: float) -> str:
    """Derive the stable UUIDv5 using the database contract's rounded milliseconds."""
    job_key = validate_uuid_str(job_id, "job_id")
    try:
        start_ms = int(round(start_sec * 1000))
        end_ms = int(round(end_sec * 1000))
    except (OverflowError, ValueError) as exc:
        raise ValueError("highlight timestamp cannot be represented in milliseconds") from exc
    return str(uuid5(NAMESPACE_URL, f"highlight:{job_key}:{start_ms}:{end_ms}"))


def video_uploaded_key(job_id: str | UUID) -> str:
    """Partition uploaded videos by job ID."""
    return validate_uuid_str(job_id, "job_id")


def audio_chunk_key(job_id: str | UUID, bucket: int | None = None) -> str:
    """Partition chunks by job ID, optionally sharded by a non-negative bucket."""
    job_key = validate_uuid_str(job_id, "job_id")
    if bucket is None:
        return job_key
    if bucket < 0:
        raise ValueError("bucket must be non-negative")
    return f"{job_key}:{bucket}"


def highlights_ready_key(job_id: str | UUID) -> str:
    """Preserve highlight batch ordering within a job."""
    return validate_uuid_str(job_id, "job_id")


def clips_ready_key(job_id: str | UUID) -> str:
    """Preserve clip batch ordering within a job."""
    return validate_uuid_str(job_id, "job_id")


def dlq_key(job_id: str | UUID) -> str:
    """Group permanent failures by job ID."""
    return validate_uuid_str(job_id, "job_id")
