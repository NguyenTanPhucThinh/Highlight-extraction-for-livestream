"""Shared speech-to-text and async VLM provider contracts."""

from __future__ import annotations

from typing import Any, Protocol, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .storage import UuidText


class TranscriptWord(BaseModel):
    """Word spans measured from the beginning of the overlapped audio segment."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    start_sec: float = Field(ge=0.0)
    end_sec: float = Field(ge=0.0)
    text: str
    confidence: float | None = None


class TranscriptSegment(BaseModel):
    """A timestamped segment with optional word alignment."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    start_sec: float = Field(ge=0.0)
    end_sec: float = Field(ge=0.0)
    text: str
    confidence: float | None = None
    words: list[TranscriptWord] = Field(default_factory=list)


class STTRequest(BaseModel):
    """A single overlapped 16 kHz mono FLAC segment and speech recognition settings."""

    model_config = ConfigDict(extra="forbid")

    session_id: UuidText
    segment_index: int = Field(ge=0)
    audio_bytes: bytes
    mime_type: str = "audio/flac"
    language: str = "vi"


class STTResponse(BaseModel):
    """A provider's normalized transcript and latency."""

    model_config = ConfigDict(extra="forbid")

    provider: str
    language: str
    latency_ms: int = Field(ge=0)
    segments: list[TranscriptSegment]


class STTProvider(Protocol):
    """The speech recognition interface used by all callers."""

    name: str

    def transcribe(self, request: STTRequest) -> STTResponse:
        """Transcribe a single overlapped 16 kHz mono FLAC segment into local segments."""
        ...


class HighlightEvidenceItem(BaseModel):
    """A grounded multimodal evidence item supporting a clip explanation."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    source_type: str = Field(min_length=1)
    timestamp_sec: float = Field(ge=0.0)
    quote: str = Field(min_length=1)
    label: str | None = None


class HighlightExplanation(BaseModel):
    """Structured explanation of why a highlight clip was selected and bounded."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    highlight_type: str = Field(min_length=1)
    summary: str = Field(min_length=1)
    special_reason: str = Field(min_length=1)
    call_to_action: str | None = None
    evidence: list[HighlightEvidenceItem] = Field(default_factory=list)
    boundary_reason_start: str | None = None
    boundary_reason_end: str | None = None
    uncertainties: list[str] = Field(default_factory=list)
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)


class VLMKeyframeInput(BaseModel):
    """A single JPEG keyframe supplied to a post-clip VLM provider."""

    model_config = ConfigDict(extra="forbid")

    frame_index: int = Field(ge=0)
    image_bytes: bytes
    mime_type: str = "image/jpeg"


class VLMExtractRequest(BaseModel):
    """Transcript, shopping context, and keyframes for one finalized clip."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    session_id: UuidText
    clip_id: UuidText
    highlight_id: UuidText
    start_sec: float = Field(ge=0.0)
    end_sec: float = Field(gt=0.0)
    transcript: str
    shopping_snapshots: list[dict[str, object]] = Field(default_factory=list)
    keyframes: list[VLMKeyframeInput] = Field(min_length=1)
    clip_start_sec: float | None = Field(default=None, ge=0.0)
    clip_end_sec: float | None = Field(default=None, gt=0.0)
    interaction_stats: dict[str, Any] | None = None
    boundary_context: dict[str, Any] | None = None
    transcript_segments: list[dict[str, Any]] | None = None

    @model_validator(mode="after")
    def _interval(self) -> Self:
        if self.end_sec <= self.start_sec:
            raise ValueError("end_sec must exceed start_sec")
        if (
            self.clip_start_sec is not None
            and self.clip_end_sec is not None
            and self.clip_end_sec <= self.clip_start_sec
        ):
            raise ValueError("clip_end_sec must exceed clip_start_sec")
        return self


class VLMExtractResponse(BaseModel):
    """Structured product enrichment extracted from one finalized clip."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    provider: str
    model: str
    latency_ms: int = Field(ge=0)
    product_name: str | None = None
    price_text: str | None = None
    promo_text: str | None = None
    product_confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    best_frame_index: int = Field(ge=0)
    visual_summary: str | None = None
    explanation: HighlightExplanation | None = None


class VLMProvider(Protocol):
    """The async post-clip product extraction interface used by VLM workers."""

    name: str

    def extract_product(self, request: VLMExtractRequest) -> VLMExtractResponse:
        """Extract structured product name, price, promo text, and best frame from a clip."""
        ...


class HighlightExplanationRequest(BaseModel):
    """Step 1 VLM visual metadata plus clip context for Step 2 Vietnamese explanation."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    session_id: UuidText
    clip_id: UuidText
    highlight_id: UuidText
    start_sec: float = Field(ge=0.0)
    end_sec: float = Field(gt=0.0)
    clip_start_sec: float | None = Field(default=None, ge=0.0)
    clip_end_sec: float | None = Field(default=None, gt=0.0)
    product_name: str | None = None
    price_text: str | None = None
    promo_text: str | None = None
    product_confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    best_frame_index: int = Field(default=0, ge=0)
    visual_summary: str | None = None
    transcript: str = ""
    transcript_segments: list[dict[str, Any]] | None = None
    shopping_snapshots: list[dict[str, object]] = Field(default_factory=list)
    interaction_stats: dict[str, Any] | None = None
    boundary_context: dict[str, Any] | None = None

    @model_validator(mode="after")
    def _interval(self) -> Self:
        if self.end_sec <= self.start_sec:
            raise ValueError("end_sec must exceed start_sec")
        if (
            self.clip_start_sec is not None
            and self.clip_end_sec is not None
            and self.clip_end_sec <= self.clip_start_sec
        ):
            raise ValueError("clip_end_sec must exceed clip_start_sec")
        return self


class HighlightExplanationResponse(BaseModel):
    """Structured highlight explanation generated by Step 2 explanation LLM."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    provider: str
    model: str
    latency_ms: int = Field(ge=0)
    explanation: HighlightExplanation | None = None


class HighlightExplanationProvider(Protocol):
    """The async post-clip highlight explanation interface used by VLM workers."""

    name: str

    def explain(self, request: HighlightExplanationRequest) -> HighlightExplanationResponse:
        """Generate a grounded highlight explanation from Step 1 VLM and clip context."""
        ...
