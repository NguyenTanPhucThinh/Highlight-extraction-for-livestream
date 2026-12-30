"""Typed JSON contracts for the v2 live-collection, replay, and telemetry API."""

from __future__ import annotations

import re
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any, Literal
from urllib.parse import urlparse
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from serving.common.stt import HighlightExplanation

ChannelPriority = Literal["high", "normal", "low"]
ChannelLiveStatus = Literal["OFFLINE", "LIVE", "RECORDING", "ERROR"]
SessionSourceMode = Literal["live", "replay"]
SessionStatus = Literal["RECORDING", "STREAMING", "FINALIZING", "READY", "PARTIAL", "FAILED"]
WsStatus = Literal["CONNECTED", "DEGRADED", "REPLAY", "DISCONNECTED"]
SeedStatus = Literal["PENDING", "EXPANDED", "SKIPPED_COVERED", "DROPPED_SHORT"]
ExpansionMode = Literal["learned", "fixed"]
ClipCutStatus = Literal["READY", "FAILED"]
ClipVlmStatus = Literal["PENDING", "READY", "FAILED"]
ClipReviewStatus = Literal["UNREVIEWED", "APPROVED", "REJECTED"]
BulkConflictMode = Literal["skip", "update"]

_HANDLE_PATTERN = re.compile(r"^[a-z0-9_][a-z0-9._]{1,63}$")


def normalize_tiktok_unique_id(raw_value: str) -> str:
    """Normalize a TikTok ``@handle`` or LIVE URL into a lowercase ``unique_id``."""
    if not isinstance(raw_value, str):
        raise ValueError("unique_id must be a string")
    candidate = raw_value.strip()
    if not candidate or any(ord(ch) < 32 or ord(ch) == 127 for ch in candidate):
        raise ValueError("unique_id must not be empty or contain control characters")

    if "://" in candidate or candidate.startswith(("www.tiktok.com/", "tiktok.com/", "m.tiktok.com/")):
        parsed = urlparse(candidate if "://" in candidate else f"https://{candidate}")
        host = (parsed.hostname or "").lower()
        if host not in {"tiktok.com", "www.tiktok.com", "m.tiktok.com"}:
            raise ValueError("URL must belong to tiktok.com")
        segments = [part for part in parsed.path.split("/") if part]
        handle_segment = next((part for part in segments if part.startswith("@")), None)
        if handle_segment is None:
            raise ValueError("TikTok URL must include an @username path segment")
        candidate = handle_segment

    normalized = candidate.lstrip("@").strip().lower()
    if ".." in normalized or not _HANDLE_PATTERN.fullmatch(normalized):
        raise ValueError("Provide a valid TikTok @username or LIVE URL")
    return normalized


class HealthResponse(BaseModel):
    """Process liveness for the API service."""

    status: Literal["ok"] = "ok"


class DependencyCheck(BaseModel):
    """Health result for a service dependency or model sub-component."""

    status: Literal["ok", "error"]
    latency_ms: float | None = None
    detail: str | None = None
    mode: str | None = None
    model_version: str | None = None


class DetailedHealthResponse(BaseModel):
    """Aggregated readiness across infrastructure dependencies and model components."""

    status: Literal["ok", "degraded"]
    dependencies: dict[str, DependencyCheck]


class ChannelCreateRequest(BaseModel):
    """Create a watched TikTok channel from an ``@username`` or LIVE URL."""

    unique_id: str = Field(min_length=1, max_length=255)
    display_name: str | None = Field(default=None, max_length=120)
    priority: ChannelPriority = "normal"
    group_name: str | None = Field(default=None, max_length=80)
    poll_interval_sec: int = Field(default=30, ge=5, le=86400)
    enabled: bool = True

    @model_validator(mode="before")
    @classmethod
    def _accept_handle_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict) and "unique_id" not in data:
            for alias in ("handle", "url", "channel"):
                if alias in data and isinstance(data[alias], str):
                    return {**data, "unique_id": data[alias]}
        return data

    @field_validator("unique_id")
    @classmethod
    def _validate_unique_id(cls, value: str) -> str:
        return normalize_tiktok_unique_id(value)

    @field_validator("display_name", "group_name")
    @classmethod
    def _clean_optional_text(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None


class ChannelUpdateRequest(BaseModel):
    """Partial update for a watched TikTok channel."""

    display_name: str | None = Field(default=None, max_length=120)
    priority: ChannelPriority | None = None
    group_name: str | None = Field(default=None, max_length=80)
    enabled: bool | None = None
    poll_interval_sec: int | None = Field(default=None, ge=5, le=86400)

    @field_validator("display_name", "group_name")
    @classmethod
    def _clean_optional_text(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None


class ChannelSummary(BaseModel):
    """Watched TikTok channel state and PostgreSQL lease metadata."""

    channel_id: UUID
    unique_id: str
    display_name: str | None = None
    enabled: bool
    priority: ChannelPriority = "normal"
    group_name: str | None = None
    skip_reason: str | None = None
    live_status: ChannelLiveStatus
    poll_interval_sec: int
    active_session_id: UUID | None = None
    lease_owner: str | None = None
    lease_expires_at: datetime | None = None
    last_checked_at: datetime | None = None
    last_live_at: datetime | None = None
    last_error: str | None = None
    created_at: datetime
    updated_at: datetime


class BulkChannelItem(BaseModel):
    """One item inside a bulk channel watchlist request (validated independently)."""

    unique_id: str
    display_name: str | None = None
    priority: str | None = None
    group_name: str | None = None
    poll_interval_sec: int | None = None
    enabled: bool | None = None

    @model_validator(mode="before")
    @classmethod
    def _accept_handle_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict) and "unique_id" not in data:
            for alias in ("handle", "url", "channel"):
                if alias in data and isinstance(data[alias], str):
                    return {**data, "unique_id": data[alias]}
        return data


class BulkChannelsRequest(BaseModel):
    """Bulk add or update watched TikTok channels with shared defaults."""

    items: list[BulkChannelItem] = Field(min_length=1, max_length=100)
    priority: ChannelPriority = "normal"
    group_name: str | None = Field(default=None, max_length=80)
    poll_interval_sec: int = Field(default=30, ge=5, le=86400)
    enabled: bool = True
    on_conflict: BulkConflictMode = "skip"

    @field_validator("group_name")
    @classmethod
    def _clean_group_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None


class BulkChannelResult(BaseModel):
    """Per-item outcome for a bulk watchlist operation."""

    input: str
    unique_id: str | None = None
    status: Literal["created", "updated", "skipped", "invalid"]
    channel: ChannelSummary | None = None
    error: str | None = None


class BulkChannelsResponse(BaseModel):
    """Aggregated counts and per-item results for ``POST /api/v1/channels/bulk``."""

    created_count: int
    updated_count: int
    skipped_count: int
    invalid_count: int
    results: list[BulkChannelResult]


class CollectorSettingsResponse(BaseModel):
    """Effective collector runtime concurrency setting."""

    max_concurrent_recordings: int
    source: Literal["database", "env_default"]
    updated_at: datetime | None = None


class CollectorSettingsUpdateRequest(BaseModel):
    """Runtime update payload for collector concurrency cap (validated with 422 INVALID_SETTING_VALUE)."""

    max_concurrent_recordings: Any


class DeleteChannelResponse(BaseModel):
    """Confirmation that a channel was removed from the watchlist."""

    channel_id: UUID
    deleted: bool = True


class ReplayRequest(BaseModel):
    """Launch a deterministic Live Replay from ``REPLAY_DATA_DIR``."""

    source_path: str = Field(min_length=1, max_length=512)
    events_path: str | None = Field(default=None, max_length=512)
    session_json_path: str | None = Field(default=None, max_length=512)
    speed: str | float = "max"
    channel_id: UUID | None = None
    recording_started_at: datetime | None = None

    @field_validator("source_path", "events_path", "session_json_path")
    @classmethod
    def _reject_control_chars(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        if not stripped or any(ord(ch) < 32 or ord(ch) == 127 for ch in stripped):
            raise ValueError("path must be a non-empty string without control characters")
        return stripped


class ReplayLaunchResponse(BaseModel):
    """Accepted Live Replay session metadata."""

    session_id: UUID
    channel_id: UUID | None = None
    source_mode: Literal["replay"] = "replay"
    replay_source_ref: str
    replay_speed: float | None = None
    status: SessionStatus = "RECORDING"
    ws_status: WsStatus = "REPLAY"
    started_at: datetime


class StopSessionResponse(BaseModel):
    """Acknowledgement that a stop signal was sent to an active session."""

    session_id: UUID
    status: SessionStatus
    stopped: bool = True


class DeleteSessionResponse(BaseModel):
    """Confirmation that a terminal session and its MinIO objects were deleted."""

    session_id: UUID
    deleted: bool = True
    deleted_objects: int


class SessionSummary(BaseModel):
    """Summary of one live or replay recording session."""

    session_id: UUID
    channel_id: UUID | None = None
    unique_id: str | None = None
    source_mode: SessionSourceMode
    room_id: str | None = None
    room_title: str | None = None
    replay_source_ref: str | None = None
    replay_speed: float | None = None
    status: SessionStatus
    ws_status: WsStatus
    total_segments: int
    processed_segments: int
    processed_minutes: float
    duration_sec: float | None = None
    highlights_finalized: bool
    expected_clips: int | None = None
    clip_count: int
    seed_count: int = 0
    error_message: str | None = None
    started_at: datetime
    ended_at: datetime | None = None
    updated_at: datetime
    completed_at: datetime | None = None


class TimelineFrame5sItem(BaseModel):
    """Anonymous 5-second frame interaction counts and causal model2 score."""

    frame_index: int
    segment_index: int
    start_sec: float
    end_sec: float
    has_image: bool
    has_chat: bool
    comments_count: int
    sales_keywords_count: int
    likes_count: int
    gift_diamonds: int
    shares_count: int
    follows_count: int
    joins_count: int
    viewer_count: int
    shopping_events_count: int
    model2_score: float | None = None
    is_positive: bool


class HighlightSeedItem(BaseModel):
    """Pipeline 1 positive run and its selected ``seed_frame``."""

    seed_id: UUID
    run_start_frame: int
    run_end_frame: int
    seed_frame: int
    seed_sec: float
    run_frame_count: int
    confidence: float
    model_version: str
    status: SeedStatus
    created_at: datetime


class ClipProductInfo(BaseModel):
    """Async Pipeline 3 VLM product enrichment metadata."""

    product_name: str | None = None
    price_text: str | None = None
    promo_text: str | None = None
    product_confidence: float | None = None
    best_frame_index: int | None = None
    image_url: str | None = None


class ClipConfidenceBreakdown(BaseModel):
    """Transparent scoring and ranking breakdown for an extracted highlight clip."""

    seed_peak_score: float | None = None
    seed_threshold: float
    expansion_mode: ExpansionMode
    product_confidence: float | None = None
    rank: int = Field(ge=1)
    rank_reason: str


class ClipSummary(BaseModel):
    """Two-phase clip status covering zero-edit cutting and async VLM enrichment."""

    clip_id: UUID
    cut_status: ClipCutStatus
    cut_error: str | None = None
    cut_mode: str | None = None
    actual_start_sec: float | None = None
    actual_end_sec: float | None = None
    duration_sec: float | None = None
    file_size_bytes: int | None = None
    cut_latency_ms: int | None = None
    stream_url: str | None = None
    download_url: str | None = None
    vlm_status: ClipVlmStatus
    vlm_model: str | None = None
    vlm_latency_ms: int | None = None
    vlm_error: str | None = None
    review_status: ClipReviewStatus = "UNREVIEWED"
    review_note: str | None = None
    reviewed_at: datetime | None = None
    product: ClipProductInfo | None = None
    explanation: HighlightExplanation | None = None
    confidence_breakdown: ClipConfidenceBreakdown | None = None


class ClipReviewRequest(BaseModel):
    """Curator review decision for an extracted clip."""

    review_status: str
    review_note: str | None = Field(default=None, max_length=1000)

    @field_validator("review_note")
    @classmethod
    def _clean_review_note(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None


class ClipReviewResponse(BaseModel):
    """Updated review metadata returned by ``PATCH /api/v1/clips/{clip_id}/review``."""

    clip_id: UUID
    review_status: ClipReviewStatus
    review_note: str | None = None
    reviewed_at: datetime


class ClipRetryVlmResponse(BaseModel):
    """Accepted response returned when queuing a VLM retry for a ready clip."""

    clip_id: UUID
    vlm_status: Literal["PENDING"] = "PENDING"
    queued: bool = True


class HighlightWithClip(BaseModel):
    """Ranked expanded highlight paired with its cut and VLM-enriched clip."""

    highlight_id: UUID
    rank: int
    source_seed_id: UUID | None = None
    start_sec: float
    end_sec: float
    confidence: float
    expansion_mode: ExpansionMode
    head_version: str
    batch_seq: int
    clip: ClipSummary | None = None


class SessionDetail(SessionSummary):
    """Full session view including 5s frames, Pipeline 1 seeds, and 2-phase clips."""

    frames_5s: list[TimelineFrame5sItem]
    seeds: list[HighlightSeedItem]
    highlights: list[HighlightWithClip]


class StageLatencyStats(BaseModel):
    """Latency distribution summary for one pipeline stage."""

    p50: float
    p95: float
    avg: float
    count: int


class DeploymentModeStats(BaseModel):
    """Per-deployment-mode stage latency breakdown."""

    total_samples: int = 0
    stage_latency_ms: dict[str, StageLatencyStats] = Field(default_factory=dict)


class ThroughputScope(BaseModel):
    """Descriptive window scope and session counts behind throughput calculations."""

    window_minutes: int
    active_sessions: int
    completed_sessions: int
    live_minutes_processed: float
    unit: Literal["live_min_per_wall_min"] = "live_min_per_wall_min"
    explanation: str


class StageLatencyGroups(BaseModel):
    """Latency percentiles grouped into per-stage execution vs end-to-end metrics."""

    per_stage_ms: dict[str, StageLatencyStats]
    end_to_end_ms: dict[str, StageLatencyStats]


class TelemetrySummaryResponse(BaseModel):
    """SE363 10-stage observability summary across live and replay sessions."""

    window_minutes: int
    active_sessions: int
    completed_sessions: int
    failed_sessions: int
    watched_channels: int
    live_channels: int
    kafka_consumer_lag: int | None
    kafka_lag_source: Literal["broker", "metrics_fallback", "unavailable"]
    kafka_lag_reason: str | None = None
    throughput_live_min_per_wall_min: float
    throughput_scope: ThroughputScope | None = None
    stage_latency_ms: dict[str, StageLatencyStats]
    stage_latency_groups: StageLatencyGroups | None = None
    deployment_mode_breakdown: dict[str, DeploymentModeStats]
    generated_at: datetime


UploadFileRole = Literal["video", "events", "transcript", "metadata"]
UploadStatus = Literal["INITIATED", "UPLOADING", "VALIDATING", "COMPLETED", "ABORTED", "FAILED", "EXPIRED"]
ExportScope = Literal["selected", "session", "channel"]
ExportStatus = Literal["PENDING", "BUILDING", "READY", "FAILED", "EXPIRED"]
LibrarySortOrder = Literal["newest", "confidence", "duration", "rank"]


def _validate_filename_extension(value: str | None, allowed_suffixes: tuple[str, ...]) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned or any(ord(ch) < 32 or ord(ch) == 127 for ch in cleaned):
        raise ValueError("filename must not be empty or contain control characters")
    suffix = PurePosixPath(cleaned.replace("\\", "/")).suffix.lower()
    if suffix not in allowed_suffixes:
        allowed = ", ".join(allowed_suffixes)
        raise ValueError(f"filename must end with {allowed}")
    return cleaned


class UploadFilesSpec(BaseModel):
    """Declared filenames for a resumable chunked browser upload."""

    video_filename: str = Field(min_length=1, max_length=255)
    events_filename: str | None = Field(default=None, max_length=255)
    transcript_filename: str | None = Field(default=None, max_length=255)
    metadata_filename: str | None = Field(default=None, max_length=255)

    @field_validator("video_filename")
    @classmethod
    def _validate_video_filename(cls, value: str) -> str:
        validated = _validate_filename_extension(value, (".mp4",))
        if validated is None:
            raise ValueError("video_filename is required")
        return validated

    @field_validator("events_filename")
    @classmethod
    def _validate_events_filename(cls, value: str | None) -> str | None:
        return _validate_filename_extension(value, (".jsonl",))

    @field_validator("transcript_filename")
    @classmethod
    def _validate_transcript_filename(cls, value: str | None) -> str | None:
        return _validate_filename_extension(value, (".json", ".jsonl"))

    @field_validator("metadata_filename")
    @classmethod
    def _validate_metadata_filename(cls, value: str | None) -> str | None:
        return _validate_filename_extension(value, (".json",))


class UploadInitRequest(BaseModel):
    """Initialize a resumable chunked upload session."""

    channel_id: UUID | None = None
    total_bytes: int = Field(gt=0)
    chunk_size_bytes: int = Field(gt=0)
    files: UploadFilesSpec


class UploadInitResponse(BaseModel):
    """Created resumable upload session metadata."""

    upload_id: UUID
    channel_id: UUID | None = None
    status: UploadStatus
    chunk_size_bytes: int
    total_parts: int
    total_bytes: int
    bytes_received: int
    minio_prefix: str
    expires_at: datetime


class UploadPartResponse(BaseModel):
    """Acknowledgement for one uploaded binary chunk."""

    upload_id: UUID
    file_role: UploadFileRole
    part_number: int
    part_bytes: int
    etag: str
    bytes_received: int
    total_bytes: int
    status: UploadStatus


class UploadStatusResponse(BaseModel):
    """Resumable upload session state and received chunk inventory."""

    upload_id: UUID
    channel_id: UUID | None = None
    status: UploadStatus
    bytes_received: int
    total_bytes: int
    received_parts: list[int]
    sidecars_received: list[UploadFileRole]
    session_id: UUID | None = None
    error_message: str | None = None
    expires_at: datetime
    created_at: datetime
    updated_at: datetime


class UploadCompleteResponse(BaseModel):
    """Accepted completion payload linking the assembled upload to a replay session."""

    upload_id: UUID
    status: UploadStatus
    session_id: UUID


class UploadAbortResponse(BaseModel):
    """Confirmation that an aborted upload and its staged objects were removed."""

    upload_id: UUID
    status: UploadStatus
    deleted_objects: int


class ExportFilter(BaseModel):
    """Optional multi-facet filter applied when selecting clips for zip export."""

    review_status: list[ClipReviewStatus] | None = None
    vlm_status: list[ClipVlmStatus] | None = None
    highlight_type: str | None = None
    min_confidence: float | None = Field(default=None, ge=0.0, le=1.0)
    date_from: datetime | None = None
    date_to: datetime | None = None

    @field_validator("highlight_type")
    @classmethod
    def _clean_highlight_type(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None


class ExportCreateRequest(BaseModel):
    """Create an async multi-clip zip export job."""

    scope: ExportScope
    session_id: UUID | None = None
    channel_id: UUID | Literal["unassigned"] | None = None
    clip_ids: list[UUID] = Field(default_factory=list)
    filter: ExportFilter | None = None
    include_thumbnails: bool = False
    include_rejected: bool = False

    @model_validator(mode="after")
    def _validate_scope_target(self) -> ExportCreateRequest:
        if self.scope == "selected" and not self.clip_ids:
            raise ValueError("clip_ids must not be empty when scope is 'selected'")
        if self.scope == "session" and self.session_id is None:
            raise ValueError("session_id is required when scope is 'session'")
        if self.scope == "channel" and self.channel_id is None:
            raise ValueError("channel_id is required when scope is 'channel'")
        return self


class ExportJobSummary(BaseModel):
    """Status and download metadata for an async zip export job."""

    job_id: UUID
    scope: ExportScope
    status: ExportStatus
    total_clips: int
    processed_clips: int
    file_size_bytes: int | None = None
    include_thumbnails: bool
    include_rejected: bool
    download_url: str | None = None
    error_message: str | None = None
    expires_at: datetime | None = None
    created_at: datetime


class ExportDeleteResponse(BaseModel):
    """Confirmation that an export job and its MinIO archive were removed."""

    job_id: UUID
    deleted: bool = True


class LibraryChannelSummary(BaseModel):
    """Level 1 Shorts Library folder summary for a channel or virtual unassigned bucket."""

    channel_id: UUID | Literal["unassigned"]
    unique_id: str
    display_name: str | None = None
    priority: ChannelPriority = "normal"
    group_name: str | None = None
    live_status: ChannelLiveStatus = "OFFLINE"
    session_count: int
    clip_count: int
    approved_count: int
    latest_session_id: UUID | None = None
    latest_session_at: datetime | None = None


class LibrarySessionSummary(BaseModel):
    """Level 2 Shorts Library session summary inside a channel folder."""

    session_id: UUID
    channel_id: UUID | None = None
    source_mode: SessionSourceMode
    room_title: str | None = None
    status: SessionStatus
    started_at: datetime
    duration_sec: float | None = None
    clip_count: int
    approved_count: int
    cover_thumbnail_url: str | None = None
    top_product_name: str | None = None


class LibraryClipItem(BaseModel):
    """Level 3 Shorts Library clip entry with review and VLM explanation fields."""

    clip_id: UUID
    highlight_id: UUID
    session_id: UUID
    channel_id: UUID | None = None
    unique_id: str | None = None
    rank: int
    start_sec: float
    end_sec: float
    duration_sec: float | None = None
    confidence: float
    expansion_mode: ExpansionMode
    cut_status: ClipCutStatus
    vlm_status: ClipVlmStatus
    review_status: ClipReviewStatus
    review_note: str | None = None
    reviewed_at: datetime | None = None
    stream_url: str | None = None
    download_url: str | None = None
    product: ClipProductInfo | None = None
    explanation: HighlightExplanation | None = None
    created_at: datetime


class LibraryClipsPage(BaseModel):
    """Paginated Level 3 Shorts Library clip search response."""

    items: list[LibraryClipItem]
    total: int
    limit: int
    offset: int


class StageProgressCounts(BaseModel):
    """Completed, total, and failed item counters for one pipeline stage."""

    completed: int
    total: int
    failed: int


class SessionEngagementSummary(BaseModel):
    """Aggregated engagement metrics across 5s timeline frames (null when no frames exist)."""

    viewer_peak: int | None = None
    likes_total: int | None = None
    comments_total: int | None = None
    gifts_total: int | None = None
    shopping_events_total: int | None = None


class RetryableItem(BaseModel):
    """Actionable failed item exposed in session progress for targeted retry."""

    target_type: Literal["clip_vlm", "clip_cut", "dlq_item", "segment_stage"]
    target_id: str
    stage: str
    error: str | None = None


class SessionProgressResponse(BaseModel):
    """Per-stage progress, lag, throughput, ETA, and engagement summary for a session."""

    session_id: UUID
    status: SessionStatus
    stages: dict[str, StageProgressCounts]
    live_edge_lag_sec: float | None = None
    throughput_live_min_per_wall_min: float
    eta_sec: float | None = None
    engagement_summary: SessionEngagementSummary
    latest_error: str | None = None
    retryable_items: list[RetryableItem]


OperatorHealthStatus = Literal["ok", "degraded", "error", "idle"]
TraceEntityTypeLiteral = Literal["segment", "seed", "clip", "session"]
TraceStatusLiteral = Literal["QUEUED", "RUNNING", "SUCCEEDED", "FAILED", "RETRYING", "SKIPPED"]
OperatorLogLevel = Literal["info", "warn", "error"]
OperatorRetryTargetType = Literal["clip_vlm", "clip_cut", "dlq_item", "segment_stage"]


class DurationPercentiles(BaseModel):
    """Average, p50, and p95 duration metrics in milliseconds."""

    avg: float = 0.0
    p50: float = 0.0
    p95: float = 0.0


class DataflowNode(BaseModel):
    """Live throughput, latency, queue depth, and error summary for one DAG node."""

    node_id: str
    label: str
    stage: str
    status: OperatorHealthStatus
    in_count: int
    out_count: int
    queue_depth: int
    error_count: int
    retry_count: int
    wait_ms: DurationPercentiles
    processing_ms: DurationPercentiles
    p50_ms: float
    p95_ms: float
    last_item_at: datetime | None = None
    worker_ids: list[str] = Field(default_factory=list)
    model_version: str | None = None


class DataflowEdge(BaseModel):
    """Directed Kafka topic edge connecting two pipeline DAG nodes."""

    model_config = ConfigDict(populate_by_name=True)

    from_node: str = Field(alias="from", serialization_alias="from")
    to: str
    topic: str
    lag: int | None = None


class OperatorDataflowResponse(BaseModel):
    """Pipeline DAG node and topic-edge observability snapshot."""

    scope: Literal["global", "session"]
    session_id: UUID | None = None
    window_minutes: int
    nodes: list[DataflowNode]
    edges: list[DataflowEdge]
    generated_at: datetime


class TraceSpanItem(BaseModel):
    """Single stage execution span for a session entity waterfall."""

    trace_id: int
    session_id: UUID
    entity_type: TraceEntityTypeLiteral
    entity_id: str
    stage: str
    service_name: str
    worker_id: str | None = None
    status: TraceStatusLiteral
    queued_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    wait_ms: int | None = None
    processing_ms: int | None = None
    total_ms: int
    retry_count: int = 0
    metadata_json: dict[str, Any] = Field(default_factory=dict)
    error_message: str | None = None


LineageStepStatusLiteral = Literal[
    "SUCCEEDED",
    "FAILED",
    "RETRYING",
    "RUNNING",
    "PENDING",
    "SKIPPED",
    "MISSING",
]


class SessionTraceResponse(BaseModel):
    """Filtered per-entity trace waterfall spans for a session."""

    session_id: UUID
    has_trace_data: bool = False
    total: int
    spans: list[TraceSpanItem]
    has_more: bool = False
    limit: int = 30
    offset: int = 0


class SessionTraceStageSummary(BaseModel):
    """Funnel counts and latency percentiles for one canonical pipeline stage."""

    stage: str
    label: str
    service_name: str
    total_count: int
    succeeded_count: int
    failed_count: int
    retrying_count: int
    skipped_count: int
    p50_ms: float
    p95_ms: float
    avg_ms: float
    avg_wait_ms: float


class SessionTraceHighlightSummary(BaseModel):
    """Level-1 highlight entry paired with clip metadata and lineage health rollups."""

    highlight_id: UUID
    clip_id: UUID | None = None
    source_seed_id: UUID | None = None
    rank: int
    start_sec: float
    end_sec: float
    duration_sec: float
    confidence: float
    expansion_mode: ExpansionMode
    cut_status: ClipCutStatus | None = None
    vlm_status: ClipVlmStatus | None = None
    product_name: str | None = None
    price_text: str | None = None
    promo_text: str | None = None
    covered_segment_count: int
    has_trace_data: bool
    failed_stage_count: int
    total_processing_ms: int


class SessionTraceSummaryResponse(BaseModel):
    """Level-1 session trace funnel summary across 7 canonical stages and highlights."""

    session_id: UUID
    has_trace_data: bool
    total_spans: int
    stages: list[SessionTraceStageSummary]
    highlights: list[SessionTraceHighlightSummary]


class HighlightLineageSummary(BaseModel):
    """Clip and highlight context header for a Level-2 highlight lineage drill-down."""

    highlight_id: UUID
    clip_id: UUID
    session_id: UUID
    source_seed_id: UUID | None = None
    rank: int
    start_sec: float
    end_sec: float
    duration_sec: float
    confidence: float
    expansion_mode: ExpansionMode
    head_version: str
    cut_status: ClipCutStatus
    vlm_status: ClipVlmStatus
    product_name: str | None = None
    price_text: str | None = None
    promo_text: str | None = None
    covered_segment_count: int
    covered_segment_indices: list[int] = Field(default_factory=list)
    seed_frame: int | None = None
    seed_sec: float | None = None


class HighlightLineageStep(BaseModel):
    """One causal stage step (1..7) inside a highlight's Level-2 lineage drill-down."""

    step_number: int
    stage: str
    label: str
    service_name: str
    entity_type: TraceEntityTypeLiteral
    is_grouped: bool
    status: LineageStepStatusLiteral
    total_spans: int
    succeeded_count: int
    failed_count: int
    retrying_count: int
    skipped_count: int
    total_wait_ms: int
    total_processing_ms: int
    avg_processing_ms: float
    p95_processing_ms: float
    started_at: datetime | None = None
    finished_at: datetime | None = None
    worker_ids: list[str] = Field(default_factory=list)
    business_context: str
    error_message: str | None = None
    spans: list[TraceSpanItem] = Field(default_factory=list)
    has_more_spans: bool = False


class HighlightLineageResponse(BaseModel):
    """Level-2 causal 7-step lineage drill-down for a single highlight clip."""

    session_id: UUID
    clip_id: UUID
    highlight_id: UUID
    has_trace_data: bool
    segment_offset: int
    segment_limit: int
    highlight_summary: HighlightLineageSummary
    steps: list[HighlightLineageStep] = Field(default_factory=list)


class KafkaPartitionInfo(BaseModel):
    """Offset bounds and message count for one Kafka partition."""

    partition: int
    low_offset: int
    high_offset: int
    message_count: int = 0


class KafkaConsumerGroupInfo(BaseModel):
    """Committed offset and lag for one consumer group."""

    group_id: str
    committed_offset: int | None = None
    lag: int | None = None


class KafkaTopicInfo(BaseModel):
    """Per-topic partition offsets, consumer lag, and status reason."""

    topic: str
    status_reason: str
    partitions: list[KafkaPartitionInfo] = Field(default_factory=list)
    total_messages: int = 0
    consumer_groups: list[KafkaConsumerGroupInfo] = Field(default_factory=list)


class SparkCheckpointLagInfo(BaseModel):
    """Spark Structured Streaming checkpoint offset lag attribution."""

    source_topic: str
    latest_batch_id: int | None = None
    committed_offsets: dict[str, int] = Field(default_factory=dict)
    estimated_lag: int | None = None
    per_partition_lag: dict[str, int] = Field(default_factory=dict)
    last_batch_at: datetime | None = None


class DlqPreviewItem(BaseModel):
    """Sanitized dead-letter queue message metadata preview."""

    topic: str
    partition: int
    offset: int
    timestamp: datetime | None = None
    source_stage: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    session_id: str | None = None
    entity_id: str | None = None


class OperatorKafkaResponse(BaseModel):
    """7-topic Kafka topology, Spark checkpoint lag, and bounded DLQ preview."""

    probe_status: Literal["ok", "unavailable"]
    status_reason: str
    topics: list[KafkaTopicInfo]
    spark_checkpoint_lag: SparkCheckpointLagInfo | None = None
    dlq_count: int = 0
    dlq_preview: list[DlqPreviewItem] = Field(default_factory=list)
    generated_at: datetime


class OperatorServiceStatus(BaseModel):
    """Runtime status, configuration summary, and error telemetry for one service."""

    service_name: str
    status: OperatorHealthStatus
    latency_ms: float | None = None
    deployment_mode: str
    model_version: str | None = None
    queue_depth: int = 0
    recent_error_count: int = 0
    last_error: str | None = None
    last_activity_at: datetime | None = None
    config_summary: dict[str, Any] = Field(default_factory=dict)


class OperatorServicesResponse(BaseModel):
    """Health and diagnostic summary across all 7 runtime services."""

    services: list[OperatorServiceStatus]
    generated_at: datetime


class OperatorLogItem(BaseModel):
    """Unified sanitized pipeline event or error log entry."""

    id: str
    timestamp: datetime
    level: OperatorLogLevel
    service: str
    stage: str | None = None
    session_id: str | None = None
    entity_type: str | None = None
    entity_id: str | None = None
    status: str | None = None
    message: str


class OperatorLogsResponse(BaseModel):
    """Filtered recent pipeline events and alerts."""

    items: list[OperatorLogItem]
    total: int
    has_more: bool = False


class OperatorRetryRequest(BaseModel):
    """Targeted retry request for a failed clip, highlight, segment, or DLQ item."""

    target_type: OperatorRetryTargetType
    target_id: str = Field(min_length=1, max_length=255)
    session_id: UUID | None = None


class OperatorRetryResponse(BaseModel):
    """Confirmation of a queued targeted operator retry."""

    accepted: bool
    target_type: OperatorRetryTargetType
    target_id: str
    retry_queued_at: datetime
