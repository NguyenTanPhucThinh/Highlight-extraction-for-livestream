"""Batched causal detectors and integrity-checked CPU artifact loading."""

from __future__ import annotations

import re
import unicodedata
from collections import defaultdict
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
from serving.common.inference import (
    AUDIO_FEATURE_DIM,
    ENCODER_EMBEDDING_DIM,
    EVENTS_FEATURE_DIM,
    MODEL2_BRANCHES,
    Model2FrameInput,
    Model2FramePrediction,
    Model2Predictor,
    Model2PredictRequest,
    Model2PredictResponse,
)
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
            if code in {
                "SlowDown",
                "SlowDownWrite",
                "SlowDownRead",
                "RequestTimeout",
                "ServiceUnavailable",
                "InternalError",
            }:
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
_FIVE_BRANCH_INPUTS = frozenset((*MODEL2_BRANCHES, "missing_flags"))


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

    def __init__(
        self,
        uri: str,
        *,
        threshold: float,
        s3_client: Any,
        enable_speech_embedding: bool = True,
        enable_comment_embedding: bool = True,
    ) -> None:
        self._store = s3_client
        self._enable_speech_embedding = enable_speech_embedding
        self._enable_comment_embedding = enable_comment_embedding
        self._is_five_branch = False
        with validated_artifact(uri, self.mode, s3_client) as (artifact, manifest):
            effective_threshold = manifest.threshold if manifest.threshold is not None else threshold
            super().__init__(manifest.model_version, effective_threshold)
            self._manifest = manifest
            self._load(artifact, manifest)

    def _load(self, artifact: Path, manifest: ModelArtifactConfig) -> None:
        raise NotImplementedError

    def predict(self, request: Model2PredictRequest) -> Model2PredictResponse:
        """Run the exported multimodal detector with explicit masked input arrays."""
        started = perf_counter()
        try:
            if self._is_five_branch:
                scores = self._predict_five_branch(request)
            else:
                scores = np.asarray(self._run(self._inputs(request)), dtype=np.float64)
            return self._response(request, scores, started)
        except ModelInferenceError:
            raise
        except Exception as error:
            raise ModelInferenceError(f"model2 execution failed ({type(error).__name__})") from error

    def _frame_five_branch_vectors(
        self,
        frame: Model2FrameInput,
        row: dict[str, Any],
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        vision_ok = bool(frame.has_image and row.get("has_image") and row.get("image_vector") is not None)
        vision = (
            np.asarray(row["image_vector"], dtype=np.float32)
            if vision_ok
            else np.zeros(ENCODER_EMBEDDING_DIM, dtype=np.float32)
        )
        if vision.shape != (ENCODER_EMBEDDING_DIM,) or not np.isfinite(vision).all():
            vision_ok = False
            vision = np.zeros(ENCODER_EMBEDDING_DIM, dtype=np.float32)

        speech_ok = bool(
            self._enable_speech_embedding
            and frame.has_text
            and row.get("has_speech")
            and row.get("speech_vector") is not None
        )
        speech = (
            np.asarray(row["speech_vector"], dtype=np.float32)
            if speech_ok
            else np.zeros(ENCODER_EMBEDDING_DIM, dtype=np.float32)
        )
        if speech.shape != (ENCODER_EMBEDDING_DIM,) or not np.isfinite(speech).all():
            speech_ok = False
            speech = np.zeros(ENCODER_EMBEDDING_DIM, dtype=np.float32)

        has_audio_vec = len(frame.audio_features_z) == AUDIO_FEATURE_DIM
        audio_ok = bool(frame.has_audio and row.get("has_audio", True) and has_audio_vec)
        audio = (
            np.asarray(frame.audio_features_z, dtype=np.float32)
            if audio_ok
            else np.zeros(AUDIO_FEATURE_DIM, dtype=np.float32)
        )
        if not np.isfinite(audio).all():
            audio_ok = False
            audio = np.zeros(AUDIO_FEATURE_DIM, dtype=np.float32)

        comment_present_flag = frame.has_comment if frame.has_comment is not None else True
        comment_ok = bool(
            self._enable_comment_embedding
            and comment_present_flag
            and row.get("has_comment")
            and row.get("comment_vector") is not None
        )
        comment = (
            np.asarray(row["comment_vector"], dtype=np.float32)
            if comment_ok
            else np.zeros(ENCODER_EMBEDDING_DIM, dtype=np.float32)
        )
        if comment.shape != (ENCODER_EMBEDDING_DIM,) or not np.isfinite(comment).all():
            comment_ok = False
            comment = np.zeros(ENCODER_EMBEDDING_DIM, dtype=np.float32)

        has_events_vec = len(frame.events_features_z) == EVENTS_FEATURE_DIM
        events_ok = bool(frame.has_chat and has_events_vec)
        events = (
            np.asarray(frame.events_features_z, dtype=np.float32)
            if events_ok
            else np.zeros(EVENTS_FEATURE_DIM, dtype=np.float32)
        )
        if not np.isfinite(events).all():
            events_ok = False
            events = np.zeros(EVENTS_FEATURE_DIM, dtype=np.float32)

        missing_flags = np.asarray(
            [0.0 if ok else 1.0 for ok in (vision_ok, speech_ok, audio_ok, comment_ok, events_ok)],
            dtype=np.float32,
        )
        return vision, speech, audio, comment, events, missing_flags

    def _predict_five_branch(self, request: Model2PredictRequest) -> np.ndarray:
        from .expansion import load_feature_slice

        all_frames = [*request.context_frames, *request.frames]
        first = min(frame.frame_index for frame in all_frames)
        end = max(frame.frame_index for frame in all_frames) + 1
        rows, _ = load_feature_slice(
            self._store,
            request.features_uri,
            first,
            end,
            load_segments=False,
            load_speech=True,
        )

        frame_vectors: dict[int, tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]] = {}
        for frame in all_frames:
            frame_vectors[frame.frame_index] = self._frame_five_branch_vectors(
                frame,
                rows.get(frame.frame_index, {}),
            )

        sorted_timeline = sorted(frame_vectors)
        ctx_frames = max(1, self._manifest.ctx_frames)
        by_window_len: dict[int, list[tuple[int, list[int]]]] = defaultdict(list)
        for req_pos, target in enumerate(request.frames):
            causal_indices = [idx for idx in sorted_timeline if idx <= target.frame_index][-ctx_frames:]
            by_window_len[len(causal_indices)].append((req_pos, causal_indices))

        out_scores = np.zeros(len(request.frames), dtype=np.float64)
        for seq_len, items in by_window_len.items():
            batch_size = len(items)
            vision_b = np.zeros((batch_size, seq_len, ENCODER_EMBEDDING_DIM), dtype=np.float32)
            speech_b = np.zeros((batch_size, seq_len, ENCODER_EMBEDDING_DIM), dtype=np.float32)
            audio_b = np.zeros((batch_size, seq_len, AUDIO_FEATURE_DIM), dtype=np.float32)
            comment_b = np.zeros((batch_size, seq_len, ENCODER_EMBEDDING_DIM), dtype=np.float32)
            events_b = np.zeros((batch_size, seq_len, EVENTS_FEATURE_DIM), dtype=np.float32)
            flags_b = np.zeros((batch_size, seq_len, len(MODEL2_BRANCHES)), dtype=np.float32)

            for b_idx, (_, window_indices) in enumerate(items):
                for t_idx, frame_idx in enumerate(window_indices):
                    v, s, a, c, e, fl = frame_vectors[frame_idx]
                    vision_b[b_idx, t_idx] = v
                    speech_b[b_idx, t_idx] = s
                    audio_b[b_idx, t_idx] = a
                    comment_b[b_idx, t_idx] = c
                    events_b[b_idx, t_idx] = e
                    flags_b[b_idx, t_idx] = fl

            batch_scores = np.asarray(
                self._run({
                    "vision": vision_b,
                    "speech": speech_b,
                    "audio": audio_b,
                    "comment": comment_b,
                    "events": events_b,
                    "missing_flags": flags_b,
                }),
                dtype=np.float64,
            )
            if batch_scores.shape != (batch_size, seq_len):
                raise ModelInferenceError("5-branch model2 must return [batch, seq_len] probabilities")
            last_scores = batch_scores[:, -1]
            for b_idx, (req_pos, _) in enumerate(items):
                out_scores[req_pos] = last_scores[b_idx]
        return out_scores

    def _inputs(self, request: Model2PredictRequest) -> dict[str, np.ndarray]:
        from .expansion import load_feature_slice

        first = min(frame.frame_index for frame in request.frames)
        end = max(frame.frame_index for frame in request.frames) + 1
        rows, _ = load_feature_slice(self._store, request.features_uri, first, end, load_segments=False)
        images, audio = [], []
        audio_width = max((len(row.get("audio_vector") or []) for row in rows.values()), default=0)
        for frame in request.frames:
            row = rows.get(frame.frame_index, {})
            images.append(row.get("image_vector", [0.0] * ENCODER_EMBEDDING_DIM)
                          if frame.has_image and row.get("has_image") else [0.0] * ENCODER_EMBEDDING_DIM)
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
    """CPU TorchScript detector accepting legacy or 5-branch external feature store inputs."""

    mode = "pytorch"

    def _load(self, artifact: Path, manifest: ModelArtifactConfig) -> None:
        import torch

        model = torch.jit.load(str(artifact), map_location="cpu").eval()
        self._is_five_branch = manifest.tokenizer_or_encoder == "external_feature_store"

        if self._is_five_branch:
            def run_five(arrays: dict[str, np.ndarray]) -> np.ndarray:
                args = [torch.from_numpy(arrays[name]) for name in (*MODEL2_BRANCHES, "missing_flags")]
                with torch.inference_mode():
                    output = model(*args)
                return output.detach().cpu().numpy()

            self._run = run_five
            return

        def run(arrays: dict[str, np.ndarray]) -> np.ndarray:
            tensors = {name: torch.from_numpy(array) for name, array in arrays.items() if name != "text"}
            with torch.inference_mode():
                output = model(tensors, arrays["text"].tolist())
            return output.detach().cpu().numpy()

        self._run = run


class OnnxModel2Predictor(_ArtifactModel2Predictor):
    """CPU ONNX detector supporting both 5-branch causal CTX=12 and legacy contracts."""

    mode = "onnx"

    def _load(self, artifact: Path, manifest: ModelArtifactConfig) -> None:
        import onnxruntime

        if hasattr(onnxruntime, "SessionOptions"):
            options = onnxruntime.SessionOptions()
            options.intra_op_num_threads = 2
            if manifest.onnx_extension == "sentencepiece":
                from onnxruntime_extensions import get_library_path

                options.register_custom_ops_library(get_library_path())
            model = onnxruntime.InferenceSession(
                str(artifact), sess_options=options, providers=["CPUExecutionProvider"],
            )
        else:
            model = onnxruntime.InferenceSession(str(artifact), providers=["CPUExecutionProvider"])
        names = {item.name for item in model.get_inputs()}
        if len(model.get_outputs()) != 1:
            raise ModelLoadError("ONNX detector must expose one probability output")

        if manifest.tokenizer_or_encoder == "external_feature_store" or names == _FIVE_BRANCH_INPUTS:
            if names != _FIVE_BRANCH_INPUTS:
                raise ModelLoadError(
                    "5-branch ONNX detector must accept vision, speech, audio, comment, events, missing_flags"
                )
            self._is_five_branch = True
            self._run = lambda arrays: model.run(None, {name: arrays[name] for name in _FIVE_BRANCH_INPUTS})[0]
            return

        allowed = {"text", "image_vector", "audio_vector", "chat_counts_z", "modality_mask"}
        if not names or not names <= allowed:
            raise ModelLoadError("ONNX detector must expose named modalities and one probability output")
        self._is_five_branch = False
        self._run = lambda arrays: model.run(None, {name: arrays[name] for name in names})[0]


def create_model2_predictor(settings: Settings | None = None, *, s3_client: Any | None = None) -> Model2Predictor:
    """Build a detector without silently substituting mocks for broken artifacts."""
    settings = settings or get_settings()
    if settings.model2_mode == "mock":
        return MockModel2Predictor(settings.model2_model_version, settings.highlight_seed_threshold)
    s3_client = s3_client if s3_client is not None else create_s3_client(settings)
    implementation = TorchModel2Predictor if settings.model2_mode == "pytorch" else OnnxModel2Predictor
    return implementation(
        settings.model2_artifact_uri,
        threshold=settings.highlight_seed_threshold,
        s3_client=s3_client,
        enable_speech_embedding=settings.enable_speech_embedding,
        enable_comment_embedding=settings.enable_comment_embedding,
    )
