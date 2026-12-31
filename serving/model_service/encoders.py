"""Single-pass frame, acoustic, and PhoBERT text encoding into immutable Feature Store Parquet."""

from __future__ import annotations

import io
import json
import re
import subprocess
import tarfile
from hashlib import sha256
from pathlib import Path, PurePosixPath
from time import perf_counter
from typing import Any
from urllib.parse import unquote

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from PIL import Image, UnidentifiedImageError

from serving.common.config import Settings, get_settings
from serving.common.inference import (
    AUDIO_STAT_DIM,
    ENCODER_EMBEDDING_DIM,
    EncodeRequest,
    EncodeResponse,
    EncodeTextRequest,
    EncodeTextResponse,
    FrameEncoder,
    TextEncoder,
)
from serving.common.storage import (
    build_s3_uri,
    create_s3_client,
    features_frames_parquet_key,
    features_speech_parquet_key,
    parse_s3_uri,
)

from .predictors import validated_artifact
from .schemas import ModelArtifactConfig, ModelInferenceError, ModelLoadError

_FRAME_ENTRY_SAMPLE_RE = re.compile(r"^frame_(\d{6})(?:_(\d+))?\.jpg$")
_FRAME_SAMPLE_ONLY_RE = re.compile(r"^frame_(\d{6})_(\d+)\.jpg$")
_CONFLICT_CODES = {"PreconditionFailed", "412", "ConditionalRequestConflict"}
_MAX_JPEG_BYTES = 20 * 1024 * 1024
_SPEECH_BERT_MAX = 64
_COMMENT_BERT_MAX = 256
_SR = 16000
_HOP = 160
_RMS_FRAME = 400
_FFT_N = 512
_YIN_FRAME = 1024
_YIN_FMIN = 70.0
_YIN_FMAX = 400.0


def checked_s3_uri(uri: str) -> tuple[str, str]:
    """Reject ambiguous or traversal-like object paths before storage access."""
    bucket, key = parse_s3_uri(uri)
    decoded = unquote(key)
    if any(part in {".", "..", ""} for part in decoded.rstrip("/").split("/")) or "\\" in decoded:
        raise ValueError("invalid object path")
    return bucket, key


def read_object(store: Any, bucket: str, key: str) -> bytes:
    """Read an object completely and release its HTTP response body."""
    body = store.get_object(Bucket=bucket, Key=key)["Body"]
    try:
        return body.read()
    finally:
        body.close()


def _not_found(error: ClientError) -> bool:
    return str(error.response.get("Error", {}).get("Code")) in {"404", "NoSuchKey", "NotFound"}


def _unit(vector: np.ndarray) -> np.ndarray:
    norm = np.linalg.norm(vector)
    if not np.isfinite(vector).all() or not np.isfinite(norm) or norm <= 0:
        raise ModelInferenceError("encoder produced an invalid embedding")
    return (vector / norm).astype(np.float16)


def _decode_audio_pcm(content: bytes) -> np.ndarray:
    """Decode audio bytes into 16 kHz mono float32 PCM via FFmpeg."""
    process = subprocess.run(
        ["ffmpeg", "-nostdin", "-v", "error", "-i", "pipe:0", "-f", "f32le", "-ac", "1", "-ar", str(_SR), "pipe:1"],
        input=content,
        capture_output=True,
        timeout=30,
        check=True,
    )
    return np.frombuffer(process.stdout, dtype="<f4").copy()


def _yin_f0_hz(y: np.ndarray, total_steps: int) -> np.ndarray:
    """Pure-NumPy vectorized YIN pitch estimator over 70..400 Hz."""
    if total_steps <= 0:
        return np.zeros(0, dtype=np.float64)
    tau_min = max(1, int(_SR // _YIN_FMAX))
    tau_max = min(_YIN_FRAME // 2, int(np.ceil(_SR / _YIN_FMIN)))
    integration_len = _YIN_FRAME - tau_max
    n_fft = 2048

    padded = np.pad(y.astype(np.float64), (_YIN_FRAME // 2, _YIN_FRAME // 2), mode="constant")
    needed = (total_steps - 1) * _HOP + _YIN_FRAME
    if len(padded) < needed:
        padded = np.pad(padded, (0, needed - len(padded)), mode="constant")
    frames = np.lib.stride_tricks.sliding_window_view(padded, _YIN_FRAME)[::_HOP][:total_steps]

    x_head = frames[:, :integration_len]
    cross = np.fft.irfft(
        np.conj(np.fft.rfft(x_head, n=n_fft, axis=1)) * np.fft.rfft(frames, n=n_fft, axis=1),
        n=n_fft,
        axis=1,
    )[:, : tau_max + 1]
    sq_cumsum = np.cumsum(frames * frames, axis=1)
    head_energy = sq_cumsum[:, integration_len - 1 : integration_len]
    taus = np.arange(1, tau_max + 1)
    shifted_energy = sq_cumsum[:, integration_len - 1 + taus] - sq_cumsum[:, taus - 1]

    diff = np.empty((total_steps, tau_max + 1), dtype=np.float64)
    diff[:, 0] = 0.0
    diff[:, 1:] = np.maximum(0.0, head_energy + shifted_energy - 2.0 * cross[:, 1 : tau_max + 1])

    cmndf = np.ones_like(diff)
    running = np.cumsum(diff[:, 1:], axis=1)
    cmndf[:, 1:] = np.where(running > 1e-12, diff[:, 1:] * taus / np.maximum(running, 1e-12), 1.0)

    f0 = np.full(total_steps, np.nan, dtype=np.float64)
    search_slice = cmndf[:, tau_min : tau_max + 1]
    for step in range(total_steps):
        row = cmndf[step]
        tau = -1
        candidate = tau_min
        while candidate <= tau_max:
            if row[candidate] < 0.1:
                while candidate + 1 <= tau_max and row[candidate + 1] < row[candidate]:
                    candidate += 1
                tau = candidate
                break
            candidate += 1
        if tau < 0:
            tau = int(np.argmin(search_slice[step])) + tau_min
        if 0 < tau < tau_max:
            s0, s1, s2 = row[tau - 1], row[tau], row[tau + 1]
            denom = 2.0 * (2.0 * s1 - s2 - s0)
            delta = (s0 - s2) / denom if abs(denom) > 1e-12 else 0.0
            tau_refined = tau + max(-0.5, min(0.5, delta))
        else:
            tau_refined = float(tau)
        if tau_refined > 0.0:
            f0[step] = _SR / tau_refined
    return f0


def _rms_db_chunk(chunk: np.ndarray, steps: int) -> np.ndarray:
    padded = np.pad(chunk, (_RMS_FRAME // 2, _RMS_FRAME // 2), mode="constant")
    needed = (steps - 1) * _HOP + _RMS_FRAME
    if len(padded) < needed:
        padded = np.pad(padded, (0, needed - len(padded)), mode="constant")
    frames = np.lib.stride_tricks.sliding_window_view(padded, _RMS_FRAME)[::_HOP][:steps]
    rms = np.sqrt(np.mean(frames * frames, axis=1))
    return 20.0 * np.log10(rms + 1e-5)


def _centroid_chunk(chunk: np.ndarray, steps: int) -> np.ndarray:
    padded = np.pad(chunk, (_FFT_N // 2, _FFT_N // 2), mode="constant")
    needed = (steps - 1) * _HOP + _FFT_N
    if len(padded) < needed:
        padded = np.pad(padded, (0, needed - len(padded)), mode="constant")
    frames = np.lib.stride_tricks.sliding_window_view(padded, _FFT_N)[::_HOP][:steps]
    hann = np.hanning(_FFT_N + 1)[:-1]
    mag = np.abs(np.fft.rfft(frames * hann, axis=1))
    freqs = np.fft.rfftfreq(_FFT_N, d=1.0 / _SR)
    mag_sum = mag.sum(axis=1)
    return np.where(mag_sum > 1e-12, (mag * freqs).sum(axis=1) / np.maximum(mag_sum, 1e-12), 0.0)


def compute_acoustic_stats_from_pcm(
    samples: np.ndarray,
    frame_indices: list[int],
    *,
    audio_overlap_sec: float = 0.0,
    frame_sec: int = 5,
) -> tuple[dict[int, bool], dict[int, list[float]]]:
    """Strip leading overlap and compute per-5s 7-dim pure-NumPy acoustic statistics."""
    if not frame_indices:
        return {}, {}
    sorted_indices = sorted(frame_indices)
    base_frame = sorted_indices[0]
    n_slots = sorted_indices[-1] - base_frame + 1

    overlap_samples = max(0, int(round(audio_overlap_sec * _SR)))
    y = samples[overlap_samples:].astype(np.float64, copy=False)
    orig_len = int(len(y))
    if orig_len <= 0:
        return ({idx: False for idx in frame_indices}, {idx: [0.0] * AUDIO_STAT_DIM for idx in frame_indices})

    per_frame_samples = frame_sec * _SR
    steps_per_frame = per_frame_samples // _HOP
    target_samples = n_slots * per_frame_samples
    if len(y) < target_samples:
        y = np.pad(y, (0, target_samples - len(y)), mode="constant")
    else:
        y = y[:target_samples]

    # Compute per-5s window features independently so adjacent frames do not bleed across 5s boundaries.
    chunks = y.reshape(n_slots, per_frame_samples)
    db = np.stack([_rms_db_chunk(chunks[slot], steps_per_frame) for slot in range(n_slots)], axis=0)
    cen = np.stack([_centroid_chunk(chunks[slot], steps_per_frame) for slot in range(n_slots)], axis=0)
    f0 = np.stack([_yin_f0_hz(chunks[slot], steps_per_frame) for slot in range(n_slots)], axis=0)

    threshold_db = max(-80.0, float(np.percentile(db, 95)) - 35.0)
    voiced = db > threshold_db
    f0_voiced = np.where(voiced, f0, np.nan)

    has_audio_map: dict[int, bool] = {}
    stats_map: dict[int, list[float]] = {}
    for idx in frame_indices:
        slot = idx - base_frame
        has_audio = (slot * per_frame_samples) < orig_len
        has_audio_map[idx] = has_audio
        if not has_audio:
            stats_map[idx] = [0.0] * AUDIO_STAT_DIM
            continue
        db_row = db[slot]
        valid_f0 = f0_voiced[slot][np.isfinite(f0_voiced[slot])]
        f0_mean = float(valid_f0.mean()) if valid_f0.size else 0.0
        f0_std = float(valid_f0.std()) if valid_f0.size else 0.0
        vec = np.asarray(
            [
                float(db_row.mean()),
                float(db_row.max()),
                float(db_row.std()),
                f0_mean,
                f0_std,
                float(1.0 - voiced[slot].mean()),
                float(cen[slot].mean()),
            ],
            dtype=np.float32,
        )
        vec = np.nan_to_num(vec, nan=0.0, posinf=0.0, neginf=0.0)
        stats_map[idx] = [float(v) for v in vec]
    return has_audio_map, stats_map


def _segment_text_for_pyvi(text: str, *, use_word_segmentation: bool) -> str:
    if not use_word_segmentation:
        return text
    try:
        from pyvi import ViTokenizer

        return ViTokenizer.tokenize(text)
    except ImportError:
        return text


def pack_comments(segmented_comments: list[str], token_lengths: list[int], cap: int) -> list[str]:
    """Pack word-segmented comments into chunks of at most ``cap`` tokens."""
    chunks: list[str] = []
    current: list[str] = []
    used = 0
    for segment, length in zip(segmented_comments, token_lengths, strict=True):
        bounded = min(length, cap)
        if current and used + bounded > cap:
            chunks.append(" ".join(current))
            current, used = [], 0
        current.append(segment)
        used += bounded
    if current:
        chunks.append(" ".join(current))
    return chunks


class MockTextEncoder:
    """Deterministic PhoBERT-compatible text encoder for speech and comment embeddings."""

    mode = "mock"

    def __init__(self, settings: Settings, s3_client: Any) -> None:
        self.model_version = settings.text_encoder_model_version
        self._bucket = settings.minio_bucket
        self._store = s3_client

    def encode_texts(
        self,
        texts: list[str],
        *,
        max_length: int = _SPEECH_BERT_MAX,
    ) -> tuple[np.ndarray, list[bool]]:
        """Encode texts into finite float16[N, 768] vectors and non-empty presence flags."""
        del max_length
        vectors = np.zeros((len(texts), ENCODER_EMBEDDING_DIM), dtype=np.float16)
        flags: list[bool] = []
        for idx, raw_text in enumerate(texts):
            normalized = " ".join(raw_text.split())
            if not normalized:
                flags.append(False)
                continue
            seed = int.from_bytes(sha256(normalized.encode("utf-8")).digest(), "big")
            vec = np.random.default_rng(seed).standard_normal(ENCODER_EMBEDDING_DIM).astype(np.float32)
            vectors[idx] = vec.astype(np.float16)
            flags.append(True)
        return vectors, flags

    def encode_comment_lists(
        self,
        comments_by_frame: list[list[str]],
        *,
        max_length: int = _COMMENT_BERT_MAX,
    ) -> tuple[np.ndarray, list[bool]]:
        """Pack all comments per frame into bounded chunks and mean-pool their embeddings."""
        vectors = np.zeros((len(comments_by_frame), ENCODER_EMBEDDING_DIM), dtype=np.float16)
        flags: list[bool] = []
        cap = max(1, max_length - 2)
        for idx, comments in enumerate(comments_by_frame):
            normalized = [" ".join(comment.split()) for comment in comments if comment and comment.strip()]
            if not normalized:
                flags.append(False)
                continue
            lengths = [len(comment.split()) for comment in normalized]
            chunks = pack_comments(normalized, lengths, cap)
            chunk_vecs, _ = self.encode_texts(chunks, max_length=max_length)
            if len(chunk_vecs) == 1:
                vectors[idx] = chunk_vecs[0]
            else:
                vectors[idx] = np.mean(chunk_vecs.astype(np.float32), axis=0).astype(np.float16)
            flags.append(True)
        return vectors, flags

    def _existing_speech(self, key: str, request: EncodeTextRequest, started: float) -> EncodeTextResponse | None:
        try:
            table = pq.read_table(io.BytesIO(read_object(self._store, self._bucket, key)))
        except ClientError as error:
            if _not_found(error):
                return None
            raise
        flags = {row["frame_index"]: bool(row["has_speech"]) for row in table.to_pylist()}
        if set(flags) != {frame.frame_index for frame in request.frames}:
            raise ModelInferenceError("immutable speech artifact frame indices conflict with request")
        return EncodeTextResponse(
            session_id=request.session_id,
            model_version=self.model_version,
            artifact_uri=build_s3_uri(self._bucket, key),
            has_speech_flags=[flags[frame.frame_index] for frame in request.frames],
            inference_latency_ms=int((perf_counter() - started) * 1000),
        )

    def encode_speech(self, request: EncodeTextRequest) -> EncodeTextResponse:
        """Encode frame texts once and persist immutable speech_<from>_<to>.parquet."""
        started = perf_counter()
        indices = [frame.frame_index for frame in request.frames]
        key = features_speech_parquet_key(request.session_id, min(indices), max(indices))
        existing = self._existing_speech(key, request, started)
        if existing is not None:
            return existing

        vectors, has_flags = self.encode_texts([frame.text for frame in request.frames])
        rows = [
            {
                "frame_index": frame.frame_index,
                "has_speech": has_flag,
                "speech_vector": vectors[pos].tolist(),
            }
            for pos, (frame, has_flag) in enumerate(zip(request.frames, has_flags, strict=True))
        ]
        schema = pa.schema([
            ("frame_index", pa.int64()),
            ("has_speech", pa.bool_()),
            ("speech_vector", pa.list_(pa.float16(), ENCODER_EMBEDDING_DIM)),
        ])
        output = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), output)
        try:
            self._store.put_object(
                Bucket=self._bucket,
                Key=key,
                Body=output.getvalue(),
                ContentType="application/vnd.apache.parquet",
                IfNoneMatch="*",
            )
        except ClientError as error:
            if str(error.response.get("Error", {}).get("Code")) not in _CONFLICT_CODES:
                raise
        result = self._existing_speech(key, request, started)
        if result is None:
            raise ModelInferenceError("speech feature artifact was not persisted")
        return result


class _PhobertTextEncoder(MockTextEncoder):
    """Base artifact-validated PhoBERT text encoder."""

    def __init__(self, settings: Settings, s3_client: Any) -> None:
        super().__init__(settings, s3_client)
        self._tokenizer: Any = None
        with validated_artifact(settings.text_encoder_artifact_uri, self.mode, s3_client) as (artifact, manifest):
            self.model_version = manifest.model_version
            self._requires_word_seg = manifest.requires_word_segmentation
            self._load(artifact, manifest)

    def _load(self, artifact: Path, manifest: ModelArtifactConfig) -> None:
        raise NotImplementedError

    def _load_tokenizer(self, artifact: Path) -> Any:
        from transformers import AutoTokenizer

        tokenizer_dir = artifact.parent / "tokenizer"
        if tokenizer_dir.is_dir():
            return AutoTokenizer.from_pretrained(str(tokenizer_dir), local_files_only=True)
        local_dir = artifact.parent
        if any((local_dir / name).is_file() for name in ("tokenizer.json", "vocab.txt", "bpe.codes")):
            return AutoTokenizer.from_pretrained(str(local_dir), local_files_only=True)
        return AutoTokenizer.from_pretrained("vinai/phobert-base")

    def encode_texts(
        self,
        texts: list[str],
        *,
        max_length: int = _SPEECH_BERT_MAX,
    ) -> tuple[np.ndarray, list[bool]]:
        vectors = np.zeros((len(texts), ENCODER_EMBEDDING_DIM), dtype=np.float16)
        non_empty_indices: list[int] = []
        non_empty_texts: list[str] = []
        flags: list[bool] = []
        for idx, raw_text in enumerate(texts):
            normalized = " ".join(raw_text.split())
            if normalized:
                non_empty_indices.append(idx)
                non_empty_texts.append(
                    _segment_text_for_pyvi(normalized, use_word_segmentation=self._requires_word_seg)
                )
                flags.append(True)
            else:
                flags.append(False)

        if non_empty_texts:
            encoded = np.asarray(self._run_batch(non_empty_texts, max_length=max_length), dtype=np.float32)
            if encoded.shape != (len(non_empty_texts), ENCODER_EMBEDDING_DIM) or not np.isfinite(encoded).all():
                raise ModelInferenceError("text encoder must return finite [batch, 768] embeddings")
            for pos, target_idx in enumerate(non_empty_indices):
                vectors[target_idx] = encoded[pos].astype(np.float16)
        return vectors, flags

    def encode_comment_lists(
        self,
        comments_by_frame: list[list[str]],
        *,
        max_length: int = _COMMENT_BERT_MAX,
    ) -> tuple[np.ndarray, list[bool]]:
        """Pack all comments per frame up to ``max_length`` PhoBERT tokens and mean-pool chunks."""
        count = len(comments_by_frame)
        vectors = np.zeros((count, ENCODER_EMBEDDING_DIM), dtype=np.float16)
        cleaned_frames = [
            [" ".join(comment.split()) for comment in comments if comment and comment.strip()]
            for comments in comments_by_frame
        ]
        flat = [comment for comments in cleaned_frames for comment in comments]
        if not flat:
            return vectors, [False] * count

        segs = [
            _segment_text_for_pyvi(comment, use_word_segmentation=self._requires_word_seg)
            for comment in flat
        ]
        lens = [len(ids) for ids in self._tokenizer(segs, add_special_tokens=False)["input_ids"]]
        cap = max(1, max_length - 2)
        chunks: list[str] = []
        owner: list[int] = []
        cursor = 0
        for frame_pos, comments in enumerate(cleaned_frames):
            frame_len = len(comments)
            if frame_len:
                for chunk in pack_comments(segs[cursor : cursor + frame_len], lens[cursor : cursor + frame_len], cap):
                    chunks.append(chunk)
                    owner.append(frame_pos)
            cursor += frame_len

        encoded = np.asarray(self._run_batch(chunks, max_length=max_length), dtype=np.float32)
        if encoded.shape != (len(chunks), ENCODER_EMBEDDING_DIM) or not np.isfinite(encoded).all():
            raise ModelInferenceError("text encoder must return finite [batch, 768] embeddings")

        sums = np.zeros((count, ENCODER_EMBEDDING_DIM), dtype=np.float32)
        counts = np.zeros(count, dtype=np.float32)
        np.add.at(sums, owner, encoded)
        np.add.at(counts, owner, 1.0)
        has = counts > 0
        vectors[has] = (sums[has] / counts[has, None]).astype(np.float16)
        return vectors, [bool(flag) for flag in has]


class PyTorchPhobertTextEncoder(_PhobertTextEncoder):
    """CPU TorchScript PhoBERT [CLS] text encoder."""

    mode = "pytorch"

    def _load(self, artifact: Path, manifest: ModelArtifactConfig) -> None:
        import torch

        tokenizer = self._load_tokenizer(artifact)
        self._tokenizer = tokenizer
        model = torch.jit.load(str(artifact), map_location="cpu").eval()

        def run_batch(batch_texts: list[str], *, max_length: int = _SPEECH_BERT_MAX) -> np.ndarray:
            parts: list[np.ndarray] = []
            for start in range(0, len(batch_texts), 64):
                encoded = tokenizer(
                    batch_texts[start : start + 64],
                    padding=True,
                    truncation=True,
                    max_length=max_length,
                    return_tensors="pt",
                )
                with torch.inference_mode():
                    out = model(encoded["input_ids"], encoded["attention_mask"])
                    if hasattr(out, "last_hidden_state"):
                        out = out.last_hidden_state[:, 0]
                    elif isinstance(out, (tuple, list)):
                        out = out[0]
                    if out.ndim == 3:
                        out = out[:, 0]
                    parts.append(out.detach().cpu().numpy().astype(np.float32, copy=False))
            return np.concatenate(parts, axis=0) if parts else np.zeros((0, ENCODER_EMBEDDING_DIM), dtype=np.float32)

        self._run_batch = run_batch


class OnnxPhobertTextEncoder(_PhobertTextEncoder):
    """CPU ONNX Runtime PhoBERT [CLS] text encoder."""

    mode = "onnx"

    def _load(self, artifact: Path, manifest: ModelArtifactConfig) -> None:
        import onnxruntime

        tokenizer = self._load_tokenizer(artifact)
        self._tokenizer = tokenizer
        if hasattr(onnxruntime, "SessionOptions"):
            options = onnxruntime.SessionOptions()
            options.intra_op_num_threads = 2
            session = onnxruntime.InferenceSession(
                str(artifact), sess_options=options, providers=["CPUExecutionProvider"],
            )
        else:
            session = onnxruntime.InferenceSession(str(artifact), providers=["CPUExecutionProvider"])
        input_names = [item.name for item in session.get_inputs()]

        def run_batch(batch_texts: list[str], *, max_length: int = _SPEECH_BERT_MAX) -> np.ndarray:
            parts: list[np.ndarray] = []
            for start in range(0, len(batch_texts), 64):
                encoded = tokenizer(
                    batch_texts[start : start + 64],
                    padding=True,
                    truncation=True,
                    max_length=max_length,
                    return_tensors="np",
                )
                feed = {name: encoded[name].astype(np.int64) for name in input_names if name in encoded}
                out = np.asarray(session.run(None, feed)[0], dtype=np.float32)
                if out.ndim == 3:
                    out = out[:, 0, :]
                parts.append(out)
            return np.concatenate(parts, axis=0) if parts else np.zeros((0, ENCODER_EMBEDDING_DIM), dtype=np.float32)

        self._run_batch = run_batch


def create_text_encoder(settings: Settings | None = None, *, s3_client: Any | None = None) -> TextEncoder:
    """Create the configured PhoBERT text encoder with explicit object-storage injection."""
    settings = settings or get_settings()
    store = s3_client if s3_client is not None else create_s3_client(settings)
    implementation = {
        "mock": MockTextEncoder,
        "pytorch": PyTorchPhobertTextEncoder,
        "onnx": OnnxPhobertTextEncoder,
    }
    return implementation[settings.text_encoder_mode](settings, store)


def _extract_comment_texts_by_frame(
    events_bytes: bytes,
    frame_indices: set[int],
    *,
    frame_sec: int,
) -> dict[int, list[str]]:
    """Read synchronized JSONL comments from MinIO and keep all non-empty comments per frame."""
    per_frame: dict[int, list[str]] = {idx: [] for idx in frame_indices}
    for raw_line in events_bytes.decode("utf-8", errors="ignore").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue
        raw_type = str(event.get("event_type") or event.get("type") or event.get("event") or "").strip().lower()
        if "comment" not in raw_type and "chat" not in raw_type:
            continue
        raw_sec = event.get("synced_sec")
        if raw_sec is None:
            raw_sec = event.get("event_sec")
        if raw_sec is None:
            raw_sec = event.get("elapsed_sec")
        try:
            frame_idx = int(float(raw_sec if raw_sec is not None else 0.0) // frame_sec)
        except (TypeError, ValueError):
            continue
        if frame_idx not in per_frame:
            continue
        data = event.get("data")
        comment = ""
        if isinstance(data, dict):
            comment = str(data.get("comment") or data.get("content") or "").strip()
        if not comment and event.get("comment") is not None:
            comment = str(event.get("comment") or "").strip()
        if comment:
            per_frame[frame_idx].append(comment)
    return per_frame


class MockFrameEncoder:
    """Stable frame-dependent embeddings with JPEG validation, pure-NumPy audio stats, and Parquet I/O."""

    mode = "mock"
    _allow_mock_audio_fallback = True

    def __init__(
        self,
        settings: Settings,
        s3_client: Any,
        *,
        text_encoder: TextEncoder | None = None,
    ) -> None:
        self.model_version = settings.encoder_model_version
        self._bucket = settings.minio_bucket
        self._store = s3_client
        self._frame_sec = settings.frame_sec
        self._text_encoder = text_encoder if text_encoder is not None else MockTextEncoder(settings, s3_client)

    def _image(self, image: Image.Image, content: bytes, identity: str) -> np.ndarray:
        seed = int.from_bytes(sha256(identity.encode() + b"\0" + content).digest(), "big")
        return np.random.default_rng(seed).standard_normal(ENCODER_EMBEDDING_DIM).astype(np.float16)

    def _audio(self, content: bytes) -> np.ndarray:
        if not content:
            return np.zeros(64, dtype=np.float16)
        seed = int.from_bytes(sha256(content).digest(), "big")
        return _unit(np.random.default_rng(seed).standard_normal(64))

    def _mock_audio_stats(
        self, content: bytes, frame_indices: list[int],
    ) -> tuple[dict[int, bool], dict[int, list[float]]]:
        if not content:
            return ({idx: False for idx in frame_indices}, {idx: [0.0] * AUDIO_STAT_DIM for idx in frame_indices})
        has_audio: dict[int, bool] = {}
        stats: dict[int, list[float]] = {}
        for idx in frame_indices:
            seed = int.from_bytes(sha256(content + f":{idx}".encode()).digest(), "big")
            rng = np.random.default_rng(seed)
            vec = np.asarray(
                [
                    float(rng.uniform(-45.0, -10.0)),
                    float(rng.uniform(-10.0, 0.0)),
                    float(rng.uniform(0.5, 10.0)),
                    float(rng.uniform(90.0, 280.0)),
                    float(rng.uniform(2.0, 40.0)),
                    float(rng.uniform(0.05, 0.6)),
                    float(rng.uniform(180.0, 1800.0)),
                ],
                dtype=np.float32,
            )
            has_audio[idx] = True
            stats[idx] = [float(v) for v in vec]
        return has_audio, stats

    def _extract_audio(
        self,
        audio_bytes: bytes | None,
        frame_indices: list[int],
        *,
        audio_overlap_sec: float,
    ) -> tuple[dict[int, bool], dict[int, list[float]], list[float]]:
        if audio_bytes is None:
            return (
                {idx: False for idx in frame_indices},
                {idx: [0.0] * AUDIO_STAT_DIM for idx in frame_indices},
                [],
            )
        try:
            samples = _decode_audio_pcm(audio_bytes)
            has_audio_map, stats_map = compute_acoustic_stats_from_pcm(
                samples,
                frame_indices,
                audio_overlap_sec=audio_overlap_sec,
                frame_sec=self._frame_sec,
            )
            audio_vec = self._audio(audio_bytes).tolist()
            return has_audio_map, stats_map, audio_vec
        except (subprocess.CalledProcessError, OSError):
            if self._allow_mock_audio_fallback:
                has_audio_map, stats_map = self._mock_audio_stats(audio_bytes, frame_indices)
                return has_audio_map, stats_map, self._audio(audio_bytes).tolist()
            return (
                {idx: False for idx in frame_indices},
                {idx: [0.0] * AUDIO_STAT_DIM for idx in frame_indices},
                [],
            )

    def _existing(self, key: str, request: EncodeRequest, started: float) -> EncodeResponse | None:
        try:
            table = pq.read_table(io.BytesIO(read_object(self._store, self._bucket, key)))
        except ClientError as error:
            if _not_found(error):
                return None
            raise
        rows = table.to_pylist()
        flags = {row["frame_index"]: bool(row["has_image"]) for row in rows}
        if set(flags) != {frame.frame_index for frame in request.frames}:
            raise ModelInferenceError("immutable artifact frame indices conflict with request")
        comment_flags = (
            [bool(next(r for r in rows if r["frame_index"] == frame.frame_index).get("has_comment", False))
             for frame in request.frames]
            if "has_comment" in table.column_names
            else None
        )
        return EncodeResponse(
            session_id=request.session_id,
            model_version=self.model_version,
            artifact_uri=build_s3_uri(self._bucket, key),
            has_image_flags=[flags[frame.frame_index] for frame in request.frames],
            has_comment_flags=comment_flags,
            inference_latency_ms=int((perf_counter() - started) * 1000),
        )

    def encode(self, request: EncodeRequest) -> EncodeResponse:
        """Encode each requested frame once, tolerating independently missing images."""
        started = perf_counter()
        tar_bucket, tar_key = checked_s3_uri(request.frames_tar_uri)
        audio_bucket, audio_key = checked_s3_uri(request.audio_flac_uri)
        events_loc = checked_s3_uri(request.events_jsonl_uri) if request.events_jsonl_uri is not None else None
        for frame in request.frames:
            match = _FRAME_ENTRY_SAMPLE_RE.fullmatch(frame.frame_entry)
            if match is None or int(match.group(1)) != frame.frame_index:
                raise ValueError("frame_entry must match the canonical frame index")
        indices = [frame.frame_index for frame in request.frames]
        key = features_frames_parquet_key(request.session_id, min(indices), max(indices))
        existing = self._existing(key, request, started)
        if existing is not None:
            return existing

        archive_bytes = read_object(self._store, tar_bucket, tar_key)
        try:
            audio_bytes: bytes | None = read_object(self._store, audio_bucket, audio_key)
        except ClientError as error:
            if not _not_found(error):
                raise
            audio_bytes = None

        has_audio_map, audio_stats_map, audio_vec = self._extract_audio(
            audio_bytes,
            indices,
            audio_overlap_sec=request.audio_overlap_sec,
        )

        if request.enable_comment_embedding and events_loc is not None:
            try:
                events_bytes = read_object(self._store, *events_loc)
            except ClientError as error:
                if not _not_found(error):
                    raise
                events_bytes = b""
            comments_by_frame = _extract_comment_texts_by_frame(
                events_bytes,
                set(indices),
                frame_sec=self._frame_sec,
            )
            frame_comment_lists = [comments_by_frame[frame.frame_index] for frame in request.frames]
            if hasattr(self._text_encoder, "encode_comment_lists"):
                comment_vectors, comment_flags = self._text_encoder.encode_comment_lists(
                    frame_comment_lists,
                    max_length=_COMMENT_BERT_MAX,
                )
            else:
                comment_vectors, comment_flags = self._text_encoder.encode_texts(
                    [" ".join(cs) for cs in frame_comment_lists]
                )
        else:
            comment_vectors = np.zeros((len(request.frames), ENCODER_EMBEDDING_DIM), dtype=np.float16)
            comment_flags = [False] * len(request.frames)

        single_members: dict[int, tarfile.TarInfo] = {}
        sample_members: dict[int, dict[int, tarfile.TarInfo]] = {}
        with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:*") as archive:
            for member in archive.getmembers():
                if not member.isfile() or member.size > _MAX_JPEG_BYTES or member.name.startswith("/"):
                    continue
                parts = PurePosixPath(member.name).parts
                if ".." in parts or len(parts) > 2 or (len(parts) == 2 and parts[0] != "."):
                    continue
                entry_match = _FRAME_ENTRY_SAMPLE_RE.fullmatch(parts[-1])
                if entry_match is None:
                    continue
                idx = int(entry_match.group(1))
                if entry_match.group(2) is None:
                    single_members[idx] = member
                else:
                    sample_members.setdefault(idx, {})[int(entry_match.group(2))] = member

            rows = []
            for pos, frame in enumerate(request.frames):
                vector = np.zeros(ENCODER_EMBEDDING_DIM, dtype=np.float16)
                present = False
                samples = sample_members.get(frame.frame_index, {})
                use_samples = bool(samples) and (
                    _FRAME_SAMPLE_ONLY_RE.fullmatch(frame.frame_entry) is not None
                    or frame.frame_index not in single_members
                )
                candidates = (
                    [samples[sample_idx] for sample_idx in sorted(samples)]
                    if use_samples
                    else ([single_members[frame.frame_index]] if frame.frame_index in single_members else [])
                )
                sample_vectors: list[np.ndarray] = []
                for member in candidates:
                    try:
                        source = archive.extractfile(member)
                        if source is None:
                            continue
                        with source:
                            content = source.read()
                        with Image.open(io.BytesIO(content)) as image:
                            image.load()
                            emb = self._image(
                                image.convert("RGB"),
                                content,
                                f"{request.session_id}:{frame.frame_index}",
                            )
                        emb32 = np.asarray(emb, dtype=np.float32)
                        if emb32.shape != (ENCODER_EMBEDDING_DIM,) or not np.isfinite(emb32).all():
                            raise ModelInferenceError("image embedding must be finite float16[768]")
                        sample_vectors.append(emb32)
                    except (KeyError, UnidentifiedImageError, OSError, ValueError):
                        continue
                if sample_vectors:
                    avg = np.mean(sample_vectors, axis=0).astype(np.float16)
                    if avg.shape != (ENCODER_EMBEDDING_DIM,) or not np.isfinite(avg).all():
                        raise ModelInferenceError("image embedding must be finite float16[768]")
                    vector = avg
                    present = True

                rows.append({
                    "frame_index": frame.frame_index,
                    "has_image": present,
                    "image_vector": vector.tolist(),
                    "has_audio": has_audio_map[frame.frame_index],
                    "audio_stats": audio_stats_map[frame.frame_index],
                    "audio_vector": audio_vec,
                    "has_comment": comment_flags[pos],
                    "comment_vector": comment_vectors[pos].tolist(),
                })

        schema = pa.schema([
            ("frame_index", pa.int64()),
            ("has_image", pa.bool_()),
            ("image_vector", pa.list_(pa.float16(), ENCODER_EMBEDDING_DIM)),
            ("has_audio", pa.bool_()),
            ("audio_stats", pa.list_(pa.float32(), AUDIO_STAT_DIM)),
            ("audio_vector", pa.list_(pa.float16())),
            ("has_comment", pa.bool_()),
            ("comment_vector", pa.list_(pa.float16(), ENCODER_EMBEDDING_DIM)),
        ])
        output = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), output)
        try:
            self._store.put_object(
                Bucket=self._bucket,
                Key=key,
                Body=output.getvalue(),
                ContentType="application/vnd.apache.parquet",
                IfNoneMatch="*",
            )
        except ClientError as error:
            if str(error.response.get("Error", {}).get("Code")) not in _CONFLICT_CODES:
                raise
        result = self._existing(key, request, started)
        if result is None:
            raise ModelInferenceError("feature artifact was not persisted")
        return result


class _SiglipFrameEncoder(MockFrameEncoder):
    mode: str
    _allow_mock_audio_fallback = False

    def __init__(
        self,
        settings: Settings,
        s3_client: Any,
        *,
        text_encoder: TextEncoder | None = None,
    ) -> None:
        super().__init__(settings, s3_client, text_encoder=text_encoder)
        with validated_artifact(settings.encoder_artifact_uri, self.mode, s3_client) as (artifact, manifest):
            self.model_version = manifest.model_version
            self._load(artifact)

    def _load(self, artifact: Path) -> None:
        raise NotImplementedError

    def _image(self, image: Image.Image, content: bytes, identity: str) -> np.ndarray:
        pixels = np.asarray(image.resize((224, 224), Image.Resampling.BICUBIC), dtype=np.float32) / 127.5 - 1
        batch = pixels.transpose(2, 0, 1)[None, ...]
        vectors = np.asarray(self._run(batch), dtype=np.float32)
        if vectors.shape != (1, ENCODER_EMBEDDING_DIM) or not np.isfinite(vectors).all():
            raise ModelInferenceError("SigLIP export must return finite [batch, 768]")
        return vectors[0].astype(np.float16)

    def _audio(self, content: bytes) -> np.ndarray:
        samples = _decode_audio_pcm(content)
        if not samples.size:
            return np.zeros(64, dtype=np.float16)
        spectrum = np.abs(np.fft.rfft(samples)) ** 2
        bands = np.asarray([np.log1p(band.mean()) for band in np.array_split(spectrum, 64)])
        return _unit(bands) if np.any(bands) else np.zeros(64, dtype=np.float16)


class SiglipPyTorchFrameEncoder(_SiglipFrameEncoder):
    """Load a CPU SigLIP TorchScript image export."""

    mode = "pytorch"

    def _load(self, artifact: Path) -> None:
        import torch

        model = torch.jit.load(str(artifact), map_location="cpu").eval()

        def run(batch: np.ndarray) -> np.ndarray:
            with torch.inference_mode():
                return model(torch.from_numpy(batch)).detach().cpu().numpy()

        self._run = run


class SiglipOnnxFrameEncoder(_SiglipFrameEncoder):
    """Load a CPU SigLIP ONNX image export."""

    mode = "onnx"

    def _load(self, artifact: Path) -> None:
        import onnxruntime

        if hasattr(onnxruntime, "SessionOptions"):
            options = onnxruntime.SessionOptions()
            options.intra_op_num_threads = 2
            model = onnxruntime.InferenceSession(
                str(artifact), sess_options=options, providers=["CPUExecutionProvider"],
            )
        else:
            model = onnxruntime.InferenceSession(str(artifact), providers=["CPUExecutionProvider"])
        inputs, outputs = model.get_inputs(), model.get_outputs()
        if len(inputs) != 1 or len(outputs) != 1 or inputs[0].type != "tensor(float)":
            raise ModelLoadError("SigLIP ONNX must accept one float pixel tensor and return one embedding tensor")
        self._run = lambda batch: model.run(None, {inputs[0].name: batch})[0]


def create_encoder(
    settings: Settings | None = None,
    *,
    s3_client: Any | None = None,
    text_encoder: TextEncoder | None = None,
) -> FrameEncoder:
    """Create the selected encoder with explicit object-storage and text-encoder injection."""
    settings = settings or get_settings()
    store = s3_client if s3_client is not None else create_s3_client(settings)
    resolved_text_encoder = text_encoder if text_encoder is not None else create_text_encoder(settings, s3_client=store)
    implementation = {"mock": MockFrameEncoder, "pytorch": SiglipPyTorchFrameEncoder, "onnx": SiglipOnnxFrameEncoder}
    return implementation[settings.encoder_mode](settings, store, text_encoder=resolved_text_encoder)
