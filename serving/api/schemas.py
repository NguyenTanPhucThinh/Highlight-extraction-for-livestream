"""Typed JSON contracts for the v2 live-collection, replay, and telemetry API."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Literal
from urllib.parse import urlparse
from uuid import UUID

from pydantic import BaseModel, Field, field_validator, model_validator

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
    throughput_live_min_per_wall_min: float
    stage_latency_ms: dict[str, StageLatencyStats]
    deployment_mode_breakdown: dict[str, DeploymentModeStats]
    generated_at: datetime
