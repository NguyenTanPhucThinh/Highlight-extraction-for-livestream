"""Deterministic mock and CPU artifact-backed implementations of HighlightPredictor."""

import re
import unicodedata
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from hashlib import file_digest
from math import isfinite
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Literal, Protocol

from boto3.exceptions import RetriesExceededError
from botocore.exceptions import ClientError, ConnectionError, HTTPClientError

from serving.common.config import Settings, get_settings
from serving.common.storage import create_s3_client, parse_s3_uri

from .schemas import (
    HighlightPredictor,
    ModelArtifactConfig,
    ModelInferenceError,
    ModelLoadError,
    PredictRequest,
    PredictResponse,
    SegmentScore,
    TransientModelStorageError,
)

_HIGHLIGHT_CUE = re.compile(
    r"\b(?:chot don|giam gia|flash sale|tang mot|tang kem|uu dai|mien phi van chuyen|voucher|ma giam)\b",
)


class ArtifactStorage(Protocol):
    """Subset of the object storage client required by model serving."""

    def download_file(self, bucket: str, key: str, filename: str) -> None: ...


@contextmanager
def _local_artifact(artifact_uri: str, s3_client: ArtifactStorage | None) -> Iterator[Path]:
    if not artifact_uri.startswith("s3://"):
        yield Path(artifact_uri)
        return
    if s3_client is None:
        raise ModelLoadError("S3 model artifacts require a storage client")
    bucket, key = parse_s3_uri(artifact_uri)
    object_path = PurePosixPath(key)
    with TemporaryDirectory(prefix="highlight-model-") as directory:
        artifact = Path(directory) / object_path.name
        config = artifact.with_name("config.json")
        try:
            s3_client.download_file(bucket, str(object_path.with_name(config.name)), str(config))
            s3_client.download_file(bucket, key, str(artifact))
        except (ConnectionError, HTTPClientError, RetriesExceededError):
            raise TransientModelStorageError("unable to reach S3 model storage") from None
        except ClientError as error:
            status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
            if status in {408, 429, 500, 502, 503, 504}:
                raise TransientModelStorageError("S3 model storage is temporarily unavailable") from None
            raise ModelLoadError("S3 model artifact or manifest could not be downloaded") from None
        yield artifact


def _word_segmenter() -> Callable[[str], str]:
    try:
        from pyvi import ViTokenizer
    except ImportError:
        raise ModelLoadError("this model requires the optional pyvi tokenizer") from None
    return ViTokenizer.tokenize


def _score_values(raw_scores: object, count: int) -> list[float]:
    if not isinstance(raw_scores, (list, tuple)) or len(raw_scores) != count:
        raise ModelInferenceError("model returned the wrong number of scores")
    scores = []
    for value in raw_scores:
        if (not isinstance(value, (int, float)) or isinstance(value, bool)
                or not 0.0 <= value <= 1.0 or not isfinite(value)):
            raise ModelInferenceError("model must return a finite probability for each segment")
        scores.append(float(value))
    return scores


class _TextHighlightPredictor(ABC):
    model_version: str

    def __init__(self, threshold: float) -> None:
        if not 0.0 <= threshold <= 1.0:
            raise ValueError("confidence threshold must be in [0, 1]")
        self._threshold = threshold

    @abstractmethod
    def _score(self, texts: list[str]) -> object: ...

    def predict_window(self, request: PredictRequest) -> PredictResponse:
        """Return one probability per segment, in ascending segment-index order."""
        started = perf_counter()
        segments = sorted(request.segments, key=lambda segment: segment.segment_index)
        try:
            scores = _score_values(self._score([segment.text for segment in segments]), len(segments))
        except ModelInferenceError:
            raise
        except Exception as error:
            raise ModelInferenceError(f"model execution failed ({type(error).__name__})") from None
        return PredictResponse(
            job_id=request.job_id, model_version=self.model_version,
            inference_latency_ms=int((perf_counter() - started) * 1000),
            segment_scores=[SegmentScore(
                segment_index=segment.segment_index, score=score,
                label="highlight" if score >= self._threshold else "non_highlight",
            ) for segment, score in zip(segments, scores, strict=True)],
        )


class MockHighlightPredictor(_TextHighlightPredictor):
    """Score common Vietnamese e-commerce cues with no model or network dependencies."""

    def __init__(self, model_version: str = "v1-mock", threshold: float = 0.50) -> None:
        super().__init__(threshold)
        self.model_version = model_version

    def _score(self, texts: list[str]) -> list[float]:
        scores = []
        for text in texts:
            normalized = unicodedata.normalize("NFKD", text.casefold().replace("đ", "d"))
            folded = "".join(char for char in normalized if not unicodedata.combining(char))
            scores.append(0.95 if _HIGHLIGHT_CUE.search(folded) else 0.05)
        return scores


class _ArtifactHighlightPredictor(_TextHighlightPredictor):
    runtime_mode: Literal["pytorch", "onnx"]

    def __init__(
        self, artifact_uri: str, *, threshold: float = 0.50, s3_client: ArtifactStorage | None = None,
        word_segmenter: Callable[[str], str] | None = None,
    ) -> None:
        super().__init__(threshold)
        self.artifact_uri = artifact_uri
        try:
            with _local_artifact(artifact_uri, s3_client) as artifact:
                config = ModelArtifactConfig.model_validate_json(artifact.with_name("config.json").read_bytes())
                if config.model_format != self.runtime_mode or config.artifact_filename != artifact.name:
                    raise ModelLoadError("model artifact and runtime do not match config.json")
                if not artifact.is_file():
                    raise ModelLoadError("configured model file is missing")
                if config.artifact_sha256:
                    with artifact.open("rb") as stream:
                        if file_digest(stream, "sha256").hexdigest() != config.artifact_sha256:
                            raise ModelLoadError("model artifact SHA-256 mismatch")
                self._onnx_extension = config.onnx_extension
                self._segment = (word_segmenter or _word_segmenter()) if config.requires_word_segmentation else None
                self._run = self._load(artifact)
        except ModelLoadError:
            raise
        except Exception as error:
            raise ModelLoadError(f"unable to load {self.runtime_mode} artifact ({type(error).__name__})") from None
        self.model_version = config.model_version

    @abstractmethod
    def _load(self, artifact: Path) -> Callable[[list[str]], object]: ...

    def _score(self, texts: list[str]) -> object:
        if self._segment is not None:
            texts = [self._segment(text) for text in texts]
        return self._run(texts)


class TorchHighlightPredictor(_ArtifactHighlightPredictor):
    """Load a trusted CPU TorchScript export accepting a batch of strings."""

    runtime_mode = "pytorch"

    def _load(self, artifact: Path) -> Callable[[list[str]], object]:
        import torch

        model = torch.jit.load(str(artifact), map_location="cpu")
        model.eval()
        schema = model.forward.schema
        arguments = [str(argument.type) for argument in schema.arguments if argument.name != "self"]
        if arguments != ["List[str]"] or [str(result.type) for result in schema.returns] != ["Tensor"]:
            raise ModelLoadError("TorchScript forward must accept List[str] and return a probability Tensor")

        def batch_scores(texts: list[str]) -> torch.Tensor:
            with torch.inference_mode():
                output = model(texts)
            if (not isinstance(output, torch.Tensor) or output.ndim != 1 or len(output) != len(texts)
                    or not output.is_floating_point()):
                raise ModelInferenceError("TorchScript must return one floating-point score per input string")
            return output

        try:
            batch_scores(["warmup"])
            batch_scores(["warmup", "warmup"])
        except Exception:
            raise ModelLoadError("TorchScript output must be a rank-one floating-point tensor of batch size") from None

        def run(texts: list[str]) -> object:
            return batch_scores(texts).tolist()

        return run


class OnnxHighlightPredictor(_ArtifactHighlightPredictor):
    """Load a CPU ONNX export with a single string input and probability output."""

    runtime_mode = "onnx"

    def _load(self, artifact: Path) -> Callable[[list[str]], object]:
        import numpy as np
        import onnxruntime

        options = {}
        if self._onnx_extension == "sentencepiece":
            from onnxruntime_extensions import get_library_path

            session_options = onnxruntime.SessionOptions()
            session_options.intra_op_num_threads = 2
            session_options.register_custom_ops_library(get_library_path())
            options["sess_options"] = session_options
        session = onnxruntime.InferenceSession(str(artifact), providers=["CPUExecutionProvider"], **options)
        inputs, outputs = session.get_inputs(), session.get_outputs()
        if (len(inputs) != 1 or inputs[0].type != "tensor(string)" or len(inputs[0].shape) != 1
                or isinstance(inputs[0].shape[0], int)):
            raise ModelLoadError("ONNX model must expose one tensor(string) input with shape [batch]")
        if (len(outputs) != 1 or outputs[0].type not in {"tensor(float)", "tensor(double)", "tensor(float16)"}
                or len(outputs[0].shape) != 1 or isinstance(outputs[0].shape[0], int)):
            raise ModelLoadError("ONNX model must expose one floating-point output with shape [batch]")

        def run(texts: list[str]) -> object:
            values = np.array(texts, dtype=object)
            return session.run([outputs[0].name], {inputs[0].name: values})[0].tolist()

        return run


def create_predictor(
    settings: Settings | None = None, *, s3_client: ArtifactStorage | None = None,
    word_segmenter: Callable[[str], str] | None = None,
) -> HighlightPredictor:
    """Select the configured predictor without falling back from a failed real model."""
    settings = settings or get_settings()
    threshold = settings.model_confidence_threshold
    if settings.model_inference_mode == "mock":
        return MockHighlightPredictor(settings.model_version, threshold)
    uri = settings.model_artifact_uri
    suffix = Path(uri).suffix
    if suffix == ".pt":
        predictor: type[_ArtifactHighlightPredictor] = TorchHighlightPredictor
    elif suffix == ".onnx":
        predictor = OnnxHighlightPredictor
    else:
        raise ModelLoadError("model artifact URI must end in .pt or .onnx")
    if uri.startswith("s3://") and s3_client is None:
        try:
            s3_client = create_s3_client(settings)
        except Exception as error:
            raise ModelLoadError(f"unable to initialize model storage ({type(error).__name__})") from None
    return predictor(uri, s3_client=s3_client, threshold=threshold, word_segmenter=word_segmenter)
