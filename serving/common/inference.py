"""Shared HTTP and embedded highlight inference types."""

from typing import Literal, Protocol, Self

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from .storage import S3Reference, UuidText


class PredictSegmentInput(BaseModel):
    """Timestamped transcript text provided to the model."""

    model_config = ConfigDict(allow_inf_nan=False)

    segment_index: int = Field(ge=0)
    start_sec: float = Field(ge=0)
    end_sec: float = Field(ge=0)
    text: str

    @model_validator(mode="after")
    def _interval(self) -> Self:
        if self.end_sec <= self.start_sec:
            raise ValueError("end_sec must exceed start_sec")
        return self


class PredictContext(BaseModel):
    """Optional context supplied alongside the transcript."""

    candidate_products: list[JsonValue] = Field(default_factory=list)


class PredictRequest(BaseModel):
    """One sliding window of transcript segments to score."""

    schema_version: Literal["1.0"] = "1.0"
    job_id: UuidText
    window_index: int = Field(ge=0)
    segments: list[PredictSegmentInput] = Field(min_length=1)
    context: PredictContext = Field(default_factory=PredictContext)


class SegmentScore(BaseModel):
    """A probability and label with optional model-specific metadata."""

    segment_index: int = Field(ge=0)
    score: float = Field(ge=0, le=1)
    label: str
    metadata: dict[str, JsonValue] = Field(default_factory=dict)


class PredictResponse(BaseModel):
    """Versioned scores returned for a transcript window."""

    schema_version: Literal["1.0"] = "1.0"
    job_id: UuidText
    model_version: str = Field(min_length=1)
    inference_latency_ms: int = Field(ge=0)
    segment_scores: list[SegmentScore]


class ModelHealthResponse(BaseModel):
    """Health, runtime mode, and artifact identity of the active model."""

    status: Literal["ok"] = "ok"
    model_version: str = Field(min_length=1)
    mode: Literal["mock", "pytorch", "onnx"]
    artifact_uri: S3Reference


class HighlightPredictor(Protocol):
    """The predictor interface shared by served and embedded inference."""

    model_version: str

    def predict_window(self, request: PredictRequest) -> PredictResponse:
        """Score every segment in a transcript sliding window in [0.0, 1.0]."""
        ...
