"""Public inference types and the configuration shipped with a model artifact."""

from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, Field, model_validator

from serving.common.inference import (
    MODEL2_BRANCHES,
    ClipExpander,
    ComponentHealth,
    EncodeRequest,
    EncodeResponse,
    EncodeTextFrameInput,
    EncodeTextRequest,
    EncodeTextResponse,
    ExpandRequest,
    ExpandResponse,
    FrameEncoder,
    Model2FramePrediction,
    Model2Predictor,
    Model2PredictRequest,
    Model2PredictResponse,
    ModelHealthResponse,
    TextEncoder,
)

__all__ = [
    "ClipExpander", "ComponentHealth", "EncodeRequest", "EncodeResponse", "EncodeTextFrameInput",
    "EncodeTextRequest", "EncodeTextResponse", "ExpandRequest", "ExpandResponse", "FrameEncoder",
    "Model2FramePrediction", "Model2Predictor", "Model2PredictRequest", "Model2PredictResponse",
    "ModelArtifactConfig", "ModelHealthResponse", "ModelInferenceError", "ModelLoadError",
    "TextEncoder", "TransientModelStorageError",
]


class ModelLoadError(Exception):
    """The configured artifact could not be prepared for inference."""


class TransientModelStorageError(ModelLoadError):
    """Object storage is temporarily unavailable and the load may be retried."""


class ModelInferenceError(Exception):
    """A loaded predictor failed to produce one valid score per segment."""


class ModelArtifactConfig(BaseModel):
    """Manifest located beside the exported model file."""

    model_version: str = Field(min_length=1)
    model_format: Literal["pytorch", "onnx"]
    artifact_filename: str = Field(min_length=1)
    window_segments: int = Field(default=12, ge=1)
    window_stride: int = Field(default=12, ge=1)
    tokenizer_or_encoder: Literal["embedded", "external_feature_store"] = "embedded"
    requires_word_segmentation: bool = True
    ctx_frames: int = Field(default=12, ge=1)
    branches: list[str] | None = None
    threshold: float | None = Field(default=None, ge=0.0, le=1.0)
    onnx_extension: Literal["sentencepiece"] | None = None
    artifact_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def _validate_artifact(self) -> Self:
        suffix = ".pt" if self.model_format == "pytorch" else ".onnx"
        if (Path(self.artifact_filename).name != self.artifact_filename
                or "\\" in self.artifact_filename or not self.artifact_filename.endswith(suffix)):
            raise ValueError("artifact_filename must be a basename matching model_format")
        if self.onnx_extension and (self.model_format != "onnx" or not self.artifact_sha256):
            raise ValueError("SentencePiece requires a hash-pinned ONNX artifact")
        if self.window_stride > self.window_segments:
            raise ValueError("window_stride must not exceed window_segments")
        if (self.tokenizer_or_encoder == "external_feature_store"
                and self.branches is not None and self.branches != list(MODEL2_BRANCHES)):
            raise ValueError("branches must match MODEL2_BRANCHES in canonical order")
        return self
