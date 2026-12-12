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
