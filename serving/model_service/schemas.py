"""Public inference types and the configuration shipped with a model artifact."""

from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, Field, model_validator

from serving.common.inference import (
    ClipExpander,
    ComponentHealth,
    EncodeRequest,
    EncodeResponse,
    ExpandRequest,
    ExpandResponse,
    FrameEncoder,
    Model2FramePrediction,
    Model2Predictor,
    Model2PredictRequest,
    Model2PredictResponse,
    ModelHealthResponse,
)

__all__ = [
    "ClipExpander", "ComponentHealth", "EncodeRequest", "EncodeResponse", "ExpandRequest", "ExpandResponse",
    "FrameEncoder", "Model2FramePrediction", "Model2Predictor", "Model2PredictRequest", "Model2PredictResponse",
    "ModelArtifactConfig", "ModelHealthResponse", "ModelInferenceError", "ModelLoadError", "TransientModelStorageError",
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
    window_segments: int = Field(ge=1)
    window_stride: int = Field(ge=1)
    tokenizer_or_encoder: Literal["embedded"]
    requires_word_segmentation: bool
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
        return self
