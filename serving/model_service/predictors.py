"""Batched causal detectors and integrity-checked CPU artifact loading."""

import re
import unicodedata
from collections.abc import Iterator
from contextlib import contextmanager
from hashlib import file_digest
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Any

import numpy as np
from botocore.exceptions import ClientError, ConnectionError, HTTPClientError

from serving.common.config import Settings, get_settings
from serving.common.inference import Model2FramePrediction, Model2Predictor, Model2PredictRequest, Model2PredictResponse
from serving.common.storage import create_s3_client, parse_s3_uri

from .schemas import ModelArtifactConfig, ModelInferenceError, ModelLoadError, TransientModelStorageError


@contextmanager
def validated_artifact(uri: str, mode: str, s3_client: Any | None = None) -> Iterator[tuple[Path, ModelArtifactConfig]]:
    """Validate the manifest and digest before importing or invoking a runtime."""
    with TemporaryDirectory(prefix="highlight-model-") as directory:
        try:
            if uri.startswith("s3://"):
                bucket, key = parse_s3_uri(uri)
                if s3_client is None:
                    raise ModelLoadError("S3 artifact requires a storage client")
                artifact = Path(directory) / PurePosixPath(key).name
                s3_client.download_file(bucket, key, str(artifact))
                s3_client.download_file(bucket, str(PurePosixPath(key).with_name("config.json")),
                                        str(artifact.with_name("config.json")))
            else:
                artifact = Path(uri)
            if not artifact.is_file():
                raise ModelLoadError("model artifact is missing")
            manifest = artifact.with_name("config.json")
            if not manifest.is_file():
                raise ModelLoadError("model config manifest is missing")
            config = ModelArtifactConfig.model_validate_json(manifest.read_bytes())
            if config.model_format != mode or config.artifact_filename != artifact.name:
                raise ModelLoadError("model manifest format or filename does not match artifact")
            if config.artifact_sha256:
                with artifact.open("rb") as source:
                    digest = file_digest(source, "sha256").hexdigest()
                if digest != config.artifact_sha256:
                    raise ModelLoadError("model artifact SHA-256 digest mismatch")
            yield artifact, config
        except ModelLoadError:
            raise
        except (ConnectionError, HTTPClientError) as error:
            raise TransientModelStorageError("model storage is unavailable") from error
        except ClientError as error:
            code = str(error.response.get("Error", {}).get("Code", ""))
            if code in {"SlowDown", "RequestTimeout", "ServiceUnavailable", "InternalError"}:
                raise TransientModelStorageError("model storage is temporarily unavailable") from error
            raise ModelLoadError("model artifact or config manifest not found") from error
        except Exception as error:
            raise ModelLoadError(f"unable to load {mode} artifact ({type(error).__name__}): {error}") from error


def folded_text(text: str) -> str:
    """Normalize Vietnamese text for stable mock detection."""
    return "".join(character for character in unicodedata.normalize("NFD", text.lower().replace("đ", "d"))
                   if unicodedata.category(character) != "Mn")


_SALES_CUE = re.compile(r"\b(?:chot don|giam gia|giam soc|flash sale|tang mot|uu dai|mien phi|voucher|\d+k)\b")
_CHAT_FIELDS = ("comments_count", "sales_keywords_count", "likes_count", "gift_diamonds", "viewer_count",
                "shopping_events_count")


class MockModel2Predictor:
    """Deterministic, missing-modality-aware sales and chat baseline."""

    def __init__(self, model_version: str = "model2-v1-mock", threshold: float = 0.5) -> None:
        self.model_version = model_version
        self.threshold = threshold

    def predict(self, request: Model2PredictRequest) -> Model2PredictResponse:
        """Score frames without sorting or consuming absent-modality payloads."""
        started = perf_counter()
        logits = []
        for frame in request.frames:
            cues = len(_SALES_CUE.findall(folded_text(frame.text))) if frame.has_text else 0
            chat = sum(np.clip(value, -5, 5) for value in frame.chat_counts_z.values()) if frame.has_chat else 0
            logits.append(-1.5 + min(cues, 5) * 0.7 + float(chat) * 0.15)
        scores = 1 / (1 + np.exp(-np.asarray(logits)))
        return self._response(request, scores, started)

    def _response(self, request: Model2PredictRequest, scores: np.ndarray, started: float) -> Model2PredictResponse:
        if (scores.shape != (len(request.frames),) or not np.isfinite(scores).all()
                or np.any((scores < 0) | (scores > 1))):
            raise ModelInferenceError("model must return one finite probability per frame")
        return Model2PredictResponse(
            session_id=request.session_id, model_version=self.model_version,
            inference_latency_ms=int((perf_counter() - started) * 1000),
            predictions=[Model2FramePrediction(frame_index=frame.frame_index, score=float(score),
                                                is_positive=bool(score >= self.threshold))
                         for frame, score in zip(request.frames, scores, strict=True)],
        )


class _ArtifactModel2Predictor(MockModel2Predictor):
    mode: str

    def __init__(self, uri: str, *, threshold: float, s3_client: Any) -> None:
        self._store = s3_client
        with validated_artifact(uri, self.mode, s3_client) as (artifact, manifest):
            super().__init__(manifest.model_version, threshold)
            self._load(artifact, manifest)

    def _load(self, artifact: Path, manifest: ModelArtifactConfig) -> None:
        raise NotImplementedError

    def predict(self, request: Model2PredictRequest) -> Model2PredictResponse:
        """Run the exported multimodal detector with explicit masked input arrays."""
        started = perf_counter()
        try:
            scores = np.asarray(self._run(self._inputs(request)), dtype=np.float64)
            return self._response(request, scores, started)
        except ModelInferenceError:
            raise
        except Exception as error:
            raise ModelInferenceError(f"model2 execution failed ({type(error).__name__})") from error

    def _inputs(self, request: Model2PredictRequest) -> dict[str, np.ndarray]:
        from .expansion import load_feature_slice

        first = min(frame.frame_index for frame in request.frames)
        end = max(frame.frame_index for frame in request.frames) + 1
        rows, _ = load_feature_slice(self._store, request.features_uri, first, end, load_segments=False)
        images, audio = [], []
        audio_width = max((len(row.get("audio_vector") or []) for row in rows.values()), default=0)
        for frame in request.frames:
            row = rows.get(frame.frame_index, {})
            images.append(row.get("image_vector", [0.0] * 768)
                          if frame.has_image and row.get("has_image") else [0.0] * 768)
            vector = row.get("audio_vector") or []
            audio.append(vector if frame.has_audio and len(vector) == audio_width else [0.0] * audio_width)
        return {
            "image_vector": np.asarray(images, dtype=np.float32),
            "audio_vector": np.asarray(audio, dtype=np.float32),
            "text": np.asarray([frame.text if frame.has_text else "" for frame in request.frames], dtype=object),
            "chat_counts_z": np.asarray([[frame.chat_counts_z.get(field, 0.0) if frame.has_chat else 0.0
                                           for field in _CHAT_FIELDS] for frame in request.frames], dtype=np.float32),
            "modality_mask": np.asarray([[frame.has_image, frame.has_audio, frame.has_text, frame.has_chat]
                                          for frame in request.frames], dtype=np.float32),
        }


class TorchModel2Predictor(_ArtifactModel2Predictor):
    """CPU TorchScript detector accepting a dictionary of named modalities."""

    mode = "pytorch"

    def _load(self, artifact: Path, manifest: ModelArtifactConfig) -> None:
        import torch

        model = torch.jit.load(str(artifact), map_location="cpu").eval()

        def run(arrays: dict[str, np.ndarray]) -> np.ndarray:
            tensors = {name: torch.from_numpy(array) for name, array in arrays.items() if name != "text"}
            with torch.inference_mode():
                output = model(tensors, arrays["text"].tolist())
            return output.detach().cpu().numpy()

        self._run = run


class OnnxModel2Predictor(_ArtifactModel2Predictor):
    """CPU ONNX detector with named text, feature, and missing-modality inputs."""

    mode = "onnx"

    def _load(self, artifact: Path, manifest: ModelArtifactConfig) -> None:
        import onnxruntime

        options = onnxruntime.SessionOptions()
        options.intra_op_num_threads = 2
        if manifest.onnx_extension == "sentencepiece":
            from onnxruntime_extensions import get_library_path

            options.register_custom_ops_library(get_library_path())
        model = onnxruntime.InferenceSession(str(artifact), sess_options=options, providers=["CPUExecutionProvider"])
        names = {item.name for item in model.get_inputs()}
        allowed = {"text", "image_vector", "audio_vector", "chat_counts_z", "modality_mask"}
        if not names or not names <= allowed or len(model.get_outputs()) != 1:
            raise ModelLoadError("ONNX detector must expose named modalities and one probability output")
        self._run = lambda arrays: model.run(None, {name: arrays[name] for name in names})[0]


def create_model2_predictor(settings: Settings | None = None, *, s3_client: Any | None = None) -> Model2Predictor:
    """Build a detector without silently substituting mocks for broken artifacts."""
    settings = settings or get_settings()
    if settings.model2_mode == "mock":
        return MockModel2Predictor(settings.model2_model_version, settings.highlight_seed_threshold)
    s3_client = s3_client if s3_client is not None else create_s3_client(settings)
    implementation = TorchModel2Predictor if settings.model2_mode == "pytorch" else OnnxModel2Predictor
    return implementation(settings.model2_artifact_uri, threshold=settings.highlight_seed_threshold,
                          s3_client=s3_client)
