"""Versioned v2 claim-check Kafka events, sub-models, ID helpers, and partition keys."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal, Self
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .storage import S3Reference, UuidText, normalize_uuid_str

Seconds = Annotated[float, Field(ge=0.0)]
WsStatusLiteral = Literal["CONNECTED", "DEGRADED", "REPLAY", "DISCONNECTED"]
ExpansionModeLiteral = Literal["learned", "fixed"]


class ActiveShoppingSnapshot(BaseModel):
    """The latest pinned OecLiveShoppingEvent captured in collector memory."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    product_id: str = Field(min_length=1)
    title: str
    price_text: str
    pinned_at_sec: Seconds


class Frame5sSummary(BaseModel):
    """Anonymous per-5-second chat and interaction counts (zero viewer PII)."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    frame_index: int = Field(ge=0)
    frame_entry: str = Field(min_length=1)
    comments_count: int = Field(default=0, ge=0)
    sales_keywords_count: int = Field(default=0, ge=0)
    likes_count: int = Field(default=0, ge=0)
    gift_diamonds: int = Field(default=0, ge=0)
    shares_count: int = Field(default=0, ge=0)
    follows_count: int = Field(default=0, ge=0)
    joins_count: int = Field(default=0, ge=0)
    viewer_count: int = Field(default=0, ge=0)
    shopping_events_count: int = Field(default=0, ge=0)
    has_chat: bool = False


class SegmentMetadata(BaseModel):
    """Compact segment metadata carried by both modalities of ``frames.ready``."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    ws_status: WsStatusLiteral
    actual_start_sec: Seconds
    actual_end_sec: Seconds
    video_ts_uri: S3Reference
    frames_tar_uri: S3Reference
    events_jsonl_uri: S3Reference
    active_shopping_snapshot: ActiveShoppingSnapshot | None = None
    frames_5s: list[Frame5sSummary] = Field(default_factory=list)

    @model_validator(mode="after")
    def _bounds(self) -> Self:
        if self.actual_end_sec <= self.actual_start_sec:
            raise ValueError("actual_end_sec must exceed actual_start_sec")
        return self


class KafkaEventBase(BaseModel):
    """Metadata carried by every event on the wire."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    schema_version: Literal["2.0"] = "2.0"
    event_id: UuidText = Field(default_factory=lambda: str(uuid4()))
    session_id: UuidText
    emitted_at: datetime = Field(default_factory=lambda: datetime.now(UTC))

    @field_validator("event_id")
    @classmethod
    def _event_version(cls, value: str) -> str:
        if UUID(value).version != 4:
            raise ValueError("event_id must be a UUIDv4")
        return value

    @field_validator("emitted_at", mode="before")
    @classmethod
    def _iso_timestamp(cls, value: object) -> object:
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            try:
                return datetime.fromisoformat(value)
            except ValueError as exc:
                raise ValueError("emitted_at must be an ISO-8601 timestamp") from exc
        raise ValueError("emitted_at must be an ISO-8601 timestamp")

    @field_validator("emitted_at")
    @classmethod
    def _utc_timestamp(cls, value: datetime) -> datetime:
        if value.utcoffset() != timedelta(0):
            raise ValueError("emitted_at must be timezone-aware UTC")
        return value.astimezone(UTC)


class MediaSegmentEvent(KafkaEventBase):
    """A closed rolling 10-second segment with its anonymous 5s frame counts."""

    source_mode: Literal["live", "replay"]
    ws_status: WsStatusLiteral
    segment_index: int = Field(ge=0)
    is_final_segment: bool
    actual_start_sec: Seconds
    actual_end_sec: Seconds
    audio_start_sec: Seconds
    audio_end_sec: Seconds
    audio_overlap_sec: Seconds
    sample_rate_hz: Literal[16000] = 16000
    video_ts_uri: S3Reference
    audio_flac_uri: S3Reference
    frames_tar_uri: S3Reference
    events_jsonl_uri: S3Reference
    active_shopping_snapshot: ActiveShoppingSnapshot | None = None
    frames_5s: list[Frame5sSummary] = Field(default_factory=list)

    @model_validator(mode="after")
    def _bounds(self) -> Self:
        if self.actual_end_sec <= self.actual_start_sec:
            raise ValueError("actual_end_sec must exceed actual_start_sec")
        if self.audio_end_sec <= self.audio_start_sec:
            raise ValueError("audio_end_sec must exceed audio_start_sec")
        return self


class FramesReadyEvent(KafkaEventBase):
    """A completed (or degraded tombstone) STT or encoder result for one segment."""

    segment_index: int = Field(ge=0)
    is_final_segment: bool
    modality: Literal["encode", "stt"]
    status: Literal["OK", "DEGRADED"]
    frame_indices: list[int] = Field(min_length=1)
    has_image_flags: list[bool] | None = None
    has_text: bool | None = None
    features_uri: S3Reference
    artifact_uri: S3Reference | None = None
    speech_artifact_uri: S3Reference | None = None
    latency_ms: int = Field(ge=0)
    segment_metadata: SegmentMetadata

    @model_validator(mode="after")
    def _modality_contract(self) -> Self:
        if any(index < 0 for index in self.frame_indices):
            raise ValueError("frame_indices must be non-negative")
        if self.status == "OK" and self.artifact_uri is None:
            raise ValueError("artifact_uri is required when status is OK")
        if self.status == "DEGRADED" and self.artifact_uri is not None:
            raise ValueError("artifact_uri must be null when status is DEGRADED")
        if self.speech_artifact_uri is not None and (self.modality != "stt" or self.status != "OK"):
            raise ValueError("speech_artifact_uri is allowed only on OK stt events")
        if self.modality == "encode":
            if self.has_text is not None:
                raise ValueError("has_text must be null for encode events")
            if self.has_image_flags is None:
                raise ValueError("has_image_flags is required for encode events")
            if len(self.has_image_flags) != len(self.frame_indices):
                raise ValueError("has_image_flags length must match frame_indices")
            if self.status == "DEGRADED" and any(self.has_image_flags):
                raise ValueError("degraded encode tombstones must mark every frame without an image")
        else:
            if self.has_image_flags is not None:
                raise ValueError("has_image_flags must be null for stt events")
            if self.has_text is None:
                raise ValueError("has_text is required for stt events")
            if self.has_text != (self.status == "OK"):
                raise ValueError("has_text must be true for OK stt events and false for degraded tombstones")
        return self


class HighlightSeedEvent(KafkaEventBase):
    """A Pipeline 1 positive run with its last frame selected as seed_frame."""

    model_version: str = Field(min_length=1)
    seed_id: UuidText
    run_start_frame: int = Field(ge=0)
    run_end_frame: int = Field(ge=0)
    seed_frame: int = Field(ge=0)
    seed_sec: Seconds
    run_frame_count: int = Field(ge=1)
    confidence: float = Field(ge=0.0, le=1.0)

    @model_validator(mode="after")
    def _run_bounds(self) -> Self:
        if self.run_end_frame < self.run_start_frame:
            raise ValueError("run_end_frame must not be smaller than run_start_frame")
        if not self.run_start_frame <= self.seed_frame <= self.run_end_frame:
            raise ValueError("seed_frame must fall within the positive run")
        if self.seed_id != make_seed_id(self.session_id, self.run_start_frame, self.seed_frame):
            raise ValueError("seed_id must match the canonical UUIDv5 for the session and run")
        return self


class HighlightSegmentRef(BaseModel):
    """One MPEG-TS segment covering part of an expanded highlight."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    segment_index: int = Field(ge=0)
    actual_start_sec: Seconds
    actual_end_sec: Seconds
    video_ts_uri: S3Reference
    frames_tar_uri: S3Reference

    @model_validator(mode="after")
    def _bounds(self) -> Self:
        if self.actual_end_sec <= self.actual_start_sec:
            raise ValueError("actual_end_sec must exceed actual_start_sec")
        return self


class HighlightItem(BaseModel):
    """A finalized non-overlapping highlight within a batch."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    highlight_id: UuidText
    source_seed_id: UuidText
    run_start_sec: Seconds
    seed_sec: Seconds
    start_sec: Seconds
    end_sec: Seconds
    confidence: float = Field(ge=0.0, le=1.0)
    expansion_mode: ExpansionModeLiteral
    head_version: str = Field(min_length=1)
    active_shopping_snapshot_at_start: ActiveShoppingSnapshot | None = None
    segments: list[HighlightSegmentRef] = Field(default_factory=list)

    @model_validator(mode="after")
    def _interval(self) -> Self:
        if self.end_sec <= self.start_sec:
            raise ValueError("end_sec must exceed start_sec")
        return self


class HighlightsReadyEvent(KafkaEventBase):
    """Newly approved highlights, including the always-emitted empty final sentinel."""

    batch_seq: int = Field(ge=0)
    is_final_batch: bool
    finalized_until_sec: Seconds
    total_highlights_emitted: int = Field(ge=0)
    highlights: list[HighlightItem]

    @model_validator(mode="after")
    def _batch(self) -> Self:
        if not self.is_final_batch and not self.highlights:
            raise ValueError("non-final highlight batches must not be empty")
        if self.total_highlights_emitted < len(self.highlights):
            raise ValueError("total_highlights_emitted cannot be smaller than the batch size")
        for highlight in self.highlights:
            expected = make_highlight_id(self.session_id, highlight.start_sec, highlight.end_sec)
            if highlight.highlight_id != expected:
                raise ValueError("highlight_id must match the canonical UUIDv5 for the session and interval")
        return self


class ClipCutEvent(KafkaEventBase):
    """A playable zero-edit clip ready for asynchronous VLM enrichment."""

    clip_id: UuidText
    highlight_id: UuidText
    batch_seq: int = Field(ge=0)
    is_final_batch: bool
    start_sec: Seconds
    end_sec: Seconds
    seed_sec: Seconds
    clip_minio_uri: S3Reference
    features_uri: S3Reference
    active_shopping_snapshot_at_start: ActiveShoppingSnapshot | None = None
    frames_tar_uris: list[S3Reference] = Field(default_factory=list)
    events_jsonl_uris: list[S3Reference] = Field(default_factory=list)

    @model_validator(mode="after")
    def _interval(self) -> Self:
        if self.end_sec <= self.start_sec:
            raise ValueError("end_sec must exceed start_sec")
        return self


class ClipsReadyEvent(KafkaEventBase):
    """A VLM enrichment result or an empty final sentinel relayed to the API."""

    clip_id: UuidText | None = None
    highlight_id: UuidText | None = None
    batch_seq: int = Field(ge=0)
    is_final_batch: bool
    status: Literal["STREAMING", "READY"]
    vlm_status: Literal["PENDING", "READY", "FAILED"] | None = None
    product_name: str | None = None
    price_text: str | None = None
    clip_count: int = Field(ge=0)

    @model_validator(mode="after")
    def _batch(self) -> Self:
        if self.is_final_batch != (self.status == "READY"):
            raise ValueError("only the final batch may have status READY")
        if self.clip_count == 0:
            if not self.is_final_batch:
                raise ValueError("only a final batch may be empty")
            if self.clip_id is not None or self.highlight_id is not None or self.vlm_status is not None:
                raise ValueError("empty final clips batch must be a tombstone")
        elif self.clip_id is None or self.highlight_id is None or self.vlm_status is None:
            raise ValueError("clip_id, highlight_id, and vlm_status are required for clip batches")
        return self


class DlqClaimCheckPayload(BaseModel):
    """S3 claim-check references attached to a dead-lettered event (never raw media)."""

    model_config = ConfigDict(extra="forbid")

    video_ts_uri: S3Reference | None = None
    audio_flac_uri: S3Reference | None = None
    frames_tar_uri: S3Reference | None = None
    events_jsonl_uri: S3Reference | None = None
    features_uri: S3Reference | None = None
    artifact_uri: S3Reference | None = None
    clip_minio_uri: S3Reference | None = None
    product_image_uri: S3Reference | None = None
    frames_tar_uris: list[S3Reference] = Field(default_factory=list)
    events_jsonl_uris: list[S3Reference] = Field(default_factory=list)


class PipelineDlqEvent(KafkaEventBase):
    """A permanent stage failure with optional replay-ready claim-check references."""

    stage: str = Field(min_length=1)
    segment_index: int | None = Field(default=None, ge=0)
    error_code: str = Field(min_length=1)
    error_message: str = Field(min_length=1)
    original_payload: DlqClaimCheckPayload = Field(default_factory=DlqClaimCheckPayload)


def make_seed_id(session_id: str | UUID, run_start_frame: int, seed_frame: int) -> str:
    """Derive the deterministic UUIDv5 for a Pipeline 1 seed."""
    session_key = normalize_uuid_str(session_id, "session_id")
    if not isinstance(run_start_frame, int) or isinstance(run_start_frame, bool) or run_start_frame < 0:
        raise ValueError("run_start_frame must be a non-negative integer")
    if not isinstance(seed_frame, int) or isinstance(seed_frame, bool) or seed_frame < 0:
        raise ValueError("seed_frame must be a non-negative integer")
    if seed_frame < run_start_frame:
        raise ValueError("seed_frame must not be smaller than run_start_frame")
    return str(uuid5(NAMESPACE_URL, f"seed:{session_key}:{run_start_frame}:{seed_frame}"))


def make_highlight_id(session_id: str | UUID, start_sec: float, end_sec: float) -> str:
    """Derive the deterministic UUIDv5 using rounded milliseconds."""
    session_key = normalize_uuid_str(session_id, "session_id")
    for value in (start_sec, end_sec):
        if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
            raise ValueError("highlight timestamps must be finite numbers")
    if start_sec < 0:
        raise ValueError("start_sec must be non-negative")
    if end_sec <= start_sec:
        raise ValueError("end_sec must exceed start_sec")
    try:
        start_ms = int(round(start_sec * 1000))
        end_ms = int(round(end_sec * 1000))
    except (OverflowError, ValueError) as exc:
        raise ValueError("highlight timestamp cannot be represented in milliseconds") from exc
    return str(uuid5(NAMESPACE_URL, f"highlight:{session_key}:{start_ms}:{end_ms}"))


def media_segment_key(session_id: str | UUID, segment_index: int, partitions: int = 6) -> str:
    """Shard stateless fan-out by session and segment bucket."""
    session_key = normalize_uuid_str(session_id, "session_id")
    if not isinstance(segment_index, int) or isinstance(segment_index, bool) or segment_index < 0:
        raise ValueError("segment_index must be a non-negative integer")
    if not isinstance(partitions, int) or isinstance(partitions, bool) or partitions < 1:
        raise ValueError("partitions must be a positive integer")
    return f"{session_key}:{segment_index % partitions}"


def frames_ready_key(session_id: str | UUID) -> str:
    """Preserve per-session ordering for ``frames.ready``."""
    return normalize_uuid_str(session_id, "session_id")


def highlight_seed_key(session_id: str | UUID) -> str:
    """Preserve per-session ordering for ``highlights.seeds``."""
    return normalize_uuid_str(session_id, "session_id")


def highlights_ready_key(session_id: str | UUID) -> str:
    """Preserve per-session ordering for ``highlights.ready``."""
    return normalize_uuid_str(session_id, "session_id")


def clip_cut_key(clip_id: str | UUID) -> str:
    """Partition ``clips.cut`` by clip ID for independent VLM enrichment."""
    return normalize_uuid_str(clip_id, "clip_id")


def clips_ready_key(session_id: str | UUID) -> str:
    """Preserve per-session ordering for ``clips.ready``."""
    return normalize_uuid_str(session_id, "session_id")


def dlq_key(session_id: str | UUID) -> str:
    """Group permanent failures by session ID."""
    return normalize_uuid_str(session_id, "session_id")
