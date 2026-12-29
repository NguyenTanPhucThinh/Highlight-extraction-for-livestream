"""Shared HTTP and embedded inference contracts for encode, model2, and expansion."""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Literal, Protocol, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .storage import S3Reference, UuidText

if TYPE_CHECKING:
    import numpy as np

ENCODER_EMBEDDING_DIM = 768
MODEL2_BRANCHES: tuple[str, ...] = ("vision", "speech", "audio", "comment", "events")
AUDIO_STAT_DIM: int = 7
AUDIO_FEATURE_DIM: int = 8
EVENTS_FEATURE_DIM: int = 8
CANONICAL_EXPANSION_FEATURES: tuple[str, ...] = (
    "image_same",
    "word_same",
    "word_cut",
    "cue_count",
    "minutes_before",
    "minutes_after",
)


class ComponentHealth(BaseModel):
    """Health, runtime mode, and artifact identity of one model component."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["ok", "degraded", "error"] = "ok"
    model_version: str = Field(min_length=1)
    mode: str = Field(min_length=1)


ModelsHealthMap = dict[str, ComponentHealth]


class ModelHealthResponse(BaseModel):
    """Independent readiness status for the encoder, model2, and expansion components."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["ok", "degraded", "error"] = "ok"
    models: ModelsHealthMap


class ExpansionHeadManifest(BaseModel):
    """Validated 6-feature linear expansion head shared with offline training."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    schema_version: Literal["1.0"] = "1.0"
    head_version: str = Field(min_length=1)
    mode: Literal["learned", "fixed"]
    frame_sec: int = Field(default=5, ge=1)
    back_frames: int = Field(default=24, ge=0)
    ahead_frames: int = Field(default=36, ge=0)
    reference_frames: int = Field(default=3, ge=1)
    fallback_sec: list[int] = Field(default_factory=lambda: [60, 120])
    image_encoder: str = Field(min_length=1)
    images_per_frame: int = Field(default=1, ge=1)
    features: list[str]
    mean: list[float]
    std: list[float]
    weight: list[float]
    bias: float

    @model_validator(mode="after")
    def _validate_manifest(self) -> Self:
        if self.features != list(CANONICAL_EXPANSION_FEATURES):
            raise ValueError("features must match the 6 canonical expansion features in order")
        expected_len = len(CANONICAL_EXPANSION_FEATURES)
        for name in ("mean", "std", "weight"):
            values = getattr(self, name)
            if len(values) != expected_len:
                raise ValueError(f"{name} must contain exactly {expected_len} values")
            if any(not math.isfinite(value) for value in values):
                raise ValueError(f"{name} values must be finite")
        if any(value <= 0.0 for value in self.std):
            raise ValueError("std values must be strictly positive")
        if not math.isfinite(self.bias):
            raise ValueError("bias must be finite")
        if len(self.fallback_sec) != 2:
            raise ValueError("fallback_sec must contain [before_sec, after_sec]")
        before_sec, after_sec = self.fallback_sec
        if before_sec <= 0 or after_sec <= 0 or before_sec >= after_sec:
            raise ValueError("fallback_sec must contain two positive values in ascending order")
        return self


class ExpandRequest(BaseModel):
    """Request for Pipeline 2 O(1) 6-feature same-product expansion."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    schema_version: Literal["2.0"] = "2.0"
    session_id: UuidText
    seed_frame: int = Field(ge=0)
    available_frames: int = Field(ge=1)
    total_frames: int = Field(ge=1)
    features_uri: S3Reference
    running_img_mean: list[float] | None = None
    running_df_counts: dict[str, int] = Field(default_factory=dict)

    @field_validator("running_img_mean")
    @classmethod
    def _validate_img_mean(cls, value: list[float] | None) -> list[float] | None:
        if value is None:
            return value
        if len(value) != ENCODER_EMBEDDING_DIM:
            raise ValueError(f"running_img_mean must contain exactly {ENCODER_EMBEDDING_DIM} values")
        if any(not math.isfinite(item) for item in value):
            raise ValueError("running_img_mean values must be finite")
        return value

    @field_validator("running_df_counts")
    @classmethod
    def _validate_df_counts(cls, value: dict[str, int]) -> dict[str, int]:
        for token, count in value.items():
            if isinstance(count, bool) or not isinstance(count, int) or count < 0:
                raise ValueError(f"running_df_counts[{token!r}] must be a non-negative integer")
        return value

    @model_validator(mode="after")
    def _validate_horizon(self) -> Self:
        if self.seed_frame >= self.total_frames:
            raise ValueError("seed_frame must be smaller than total_frames")
        if self.total_frames > self.available_frames:
            raise ValueError("total_frames must not exceed available_frames")
        return self


class ExpandResponse(BaseModel):
    """Expanded highlight interval and the head mode actually used."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    schema_version: Literal["2.0"] = "2.0"
    session_id: UuidText
    seed_frame: int = Field(ge=0)
    start_sec: float = Field(ge=0.0)
    end_sec: float = Field(gt=0.0)
    mode: Literal["learned", "fixed"]
    head_version: str = Field(min_length=1)
    inference_latency_ms: int = Field(ge=0)

    @model_validator(mode="after")
    def _interval(self) -> Self:
        if self.end_sec <= self.start_sec:
            raise ValueError("end_sec must exceed start_sec")
        return self


class EncodeFrameInput(BaseModel):
    """One 5-second frame entry inside a segment frame tar."""

    model_config = ConfigDict(extra="forbid")

    frame_index: int = Field(ge=0)
    frame_entry: str = Field(min_length=1)


class EncodeRequest(BaseModel):
    """Request to extract SigLIP and audio features for one rolling segment."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    schema_version: Literal["2.0"] = "2.0"
    session_id: UuidText
    segment_index: int = Field(ge=0)
    frames_tar_uri: S3Reference
    audio_flac_uri: S3Reference
    frames: list[EncodeFrameInput] = Field(min_length=1)
    actual_start_sec: float | None = Field(default=None, ge=0.0)
    audio_overlap_sec: float = Field(default=0.0, ge=0.0)
    events_jsonl_uri: S3Reference | None = None
    enable_comment_embedding: bool = True


class EncodeResponse(BaseModel):
    """Location and flags of the immutable Parquet frame-embedding artifact."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["2.0"] = "2.0"
    session_id: UuidText
    model_version: str = Field(min_length=1)
    artifact_uri: S3Reference
    has_image_flags: list[bool]
    has_comment_flags: list[bool] | None = None
    inference_latency_ms: int = Field(ge=0)


class EncodeTextFrameInput(BaseModel):
    """One 5-second frame transcript text for PhoBERT speech embedding."""

    model_config = ConfigDict(extra="forbid")

    frame_index: int = Field(ge=0)
    text: str = ""


class EncodeTextRequest(BaseModel):
    """Request to encode per-frame speech transcripts into speech Parquet."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["2.0"] = "2.0"
    session_id: UuidText
    segment_index: int = Field(ge=0)
    frames: list[EncodeTextFrameInput] = Field(min_length=1)


class EncodeTextResponse(BaseModel):
    """Location and flags of the immutable Parquet speech-embedding artifact."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["2.0"] = "2.0"
    session_id: UuidText
    model_version: str = Field(min_length=1)
    artifact_uri: S3Reference
    has_speech_flags: list[bool]
    inference_latency_ms: int = Field(ge=0)


class Model2FrameInput(BaseModel):
    """One 5-second frame with explicit missing-modality flags and causal context."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    frame_index: int = Field(ge=0)
    has_image: bool
    has_audio: bool
    has_text: bool
    has_chat: bool
    has_comment: bool | None = None
    text: str = ""
    chat_counts_z: dict[str, float] = Field(default_factory=dict)
    audio_features_z: list[float] = Field(default_factory=list)
    events_features_z: list[float] = Field(default_factory=list)

    @field_validator("audio_features_z")
    @classmethod
    def _validate_audio_features_z(cls, value: list[float]) -> list[float]:
        if value and len(value) != AUDIO_FEATURE_DIM:
            raise ValueError(f"audio_features_z must be empty or contain {AUDIO_FEATURE_DIM} values")
        return value

    @field_validator("events_features_z")
    @classmethod
    def _validate_events_features_z(cls, value: list[float]) -> list[float]:
        if value and len(value) != EVENTS_FEATURE_DIM:
            raise ValueError(f"events_features_z must be empty or contain {EVENTS_FEATURE_DIM} values")
        return value


class Model2PredictRequest(BaseModel):
    """A batched causal model2 scoring request across ready frames."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["2.0"] = "2.0"
    session_id: UuidText
    features_uri: S3Reference
    context_frames: list[Model2FrameInput] = Field(default_factory=list)
    frames: list[Model2FrameInput] = Field(min_length=1)


class Model2FramePrediction(BaseModel):
    """Predicted highlight probability for one 5-second frame."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    frame_index: int = Field(ge=0)
    score: float = Field(ge=0.0, le=1.0)
    is_positive: bool


class Model2PredictResponse(BaseModel):
    """Versioned model2 scores returned in the same order as the request frames."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["2.0"] = "2.0"
    session_id: UuidText
    model_version: str = Field(min_length=1)
    inference_latency_ms: int = Field(ge=0)
    predictions: list[Model2FramePrediction]


class FrameEncoder(Protocol):
    """The encoder interface shared by served and embedded inference."""

    model_version: str

    def encode(self, request: EncodeRequest) -> EncodeResponse:
        """Encode every requested 5-second frame exactly once."""
        ...


class TextEncoder(Protocol):
    """The PhoBERT text encoder interface shared by served and embedded inference."""

    model_version: str
    mode: str

    def encode_texts(self, texts: list[str]) -> tuple[np.ndarray, list[bool]]:
        """Encode a batch of texts into float32/float16 [N, 768] embeddings and non-empty flags."""
        ...

    def encode_speech(self, request: EncodeTextRequest) -> EncodeTextResponse:
        """Encode per-frame speech transcripts and persist immutable speech Parquet."""
        ...


class Model2Predictor(Protocol):
    """The causal 5-second detector interface shared by served and embedded inference."""

    model_version: str

    def predict(self, request: Model2PredictRequest) -> Model2PredictResponse:
        """Score every requested frame in [0.0, 1.0] using only causal history."""
        ...


class ClipExpander(Protocol):
    """The 6-feature expansion interface shared by served and embedded inference."""

    head_version: str

    def expand(self, request: ExpandRequest) -> ExpandResponse:
        """Expand a seed into a same-product interval in seconds."""
        ...
