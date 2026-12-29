"""Bounded six-feature same-product expansion with checkpointed sufficient stats."""

import io
import logging
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter
from typing import Any, Literal

import numpy as np
import pyarrow.parquet as pq
from botocore.exceptions import ClientError, ConnectionError, HTTPClientError

from serving.common.config import Settings, get_settings
from serving.common.inference import (
    CANONICAL_EXPANSION_FEATURES,
    ExpandRequest,
    ExpandResponse,
    ExpansionHeadManifest,
)
from serving.common.storage import create_s3_client, expansion_head_key
from serving.common.stt import TranscriptSegment

from .encoders import _not_found, checked_s3_uri, read_object
from .schemas import ModelLoadError, TransientModelStorageError

logger = logging.getLogger(__name__)
_FRAME_SHARD = re.compile(r"frames_(\d+)_(\d+)\.parquet$")
_SPEECH_SHARD = re.compile(r"speech_(\d+)_(\d+)\.parquet$")
_SEGMENT_SHARD = re.compile(r"segments_(\d+)\.jsonl$")
_CUES = ("qua mã", "qua mà", "hoa mã", "hết mã", "tiếp tục", "tiếp theo")


def default_sample_expansion_head() -> ExpansionHeadManifest:
    """Return the canonical contract sample for an unconfigured local mock stack."""
    return ExpansionHeadManifest(
        head_version="thu-nghiem-2026-12-28", mode="learned", image_encoder="siglip-base-patch16-224",
        features=list(CANONICAL_EXPANSION_FEATURES),
        mean=[0.2899, 0.1306, 0.96, 0.1271, 0.4261, 0.8452],
        std=[0.2954, 0.2144, 0.0624, 0.3988, 0.63, 0.9695],
        weight=[0.7076, 1.3145, -1.562, -0.6879, -0.8154, -1.0782], bias=2.306,
    )


def load_expansion_head(settings: Settings, *, s3_client: Any) -> ExpansionHeadManifest:
    """Fail closed on explicit missing or invalid heads, including malformed defaults."""
    path = settings.expansion_head_path
    default_missing = False
    try:
        if path.startswith("s3://"):
            content = read_object(s3_client, *checked_s3_uri(path))
        elif Path(path).is_file():
            content = Path(path).read_bytes()
        elif path == expansion_head_key():
            try:
                content = read_object(s3_client, settings.minio_bucket, expansion_head_key())
            except ClientError as error:
                if not _not_found(error):
                    raise
                default_missing = True
                content = b""
        else:
            raise ModelLoadError("explicit expansion manifest is missing")
        if default_missing and settings.encoder_mode == settings.model2_mode == "mock":
            return default_sample_expansion_head()
        return ExpansionHeadManifest.model_validate_json(content)
    except ModelLoadError:
        raise
    except (ConnectionError, HTTPClientError) as error:
        if path == expansion_head_key() and settings.encoder_mode == settings.model2_mode == "mock":
            return default_sample_expansion_head()
        raise TransientModelStorageError("expansion manifest storage is unavailable") from error
    except Exception as error:
        raise ModelLoadError(f"expansion manifest is missing or invalid ({type(error).__name__})") from error


def _object_keys(store: Any, bucket: str, prefix: str) -> list[str]:
    keys = []
    parameters: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
    while True:
        page = store.list_objects_v2(**parameters)
        keys.extend(item["Key"] for item in page.get("Contents", []))
        if not page.get("IsTruncated"):
            break
        token = page.get("NextContinuationToken")
        if not token or token == parameters.get("ContinuationToken"):
            raise ValueError("invalid object listing continuation")
        parameters["ContinuationToken"] = token
    return sorted(keys)


def load_feature_slice(
    store: Any, uri: str, first: int, end: int, *, frame_sec: int = 5,
    available_frames: int | None = None, load_segments: bool = True,
    load_speech: bool = False,
) -> tuple[dict[int, dict[str, Any]], list[TranscriptSegment]]:
    """Read bounded feature bodies and optionally speech embeddings or transcript cadence."""
    bucket, prefix = checked_s3_uri(uri)
    prefix = prefix.rstrip("/") + "/"
    keys = _object_keys(store, bucket, prefix)
    shards = []
    speech_shards = []
    for key in keys:
        rel = key.removeprefix(prefix)
        match = _FRAME_SHARD.fullmatch(rel)
        if match:
            lower, upper = int(match[1]), int(match[2])
            if upper >= first and lower < end:
                shards.append((lower, upper, key))
            continue
        if load_speech:
            speech_match = _SPEECH_SHARD.fullmatch(rel)
            if speech_match:
                lower, upper = int(speech_match[1]), int(speech_match[2])
                if upper >= first and lower < end:
                    speech_shards.append((lower, upper, key))
    shards.sort()
    rows: dict[int, dict[str, Any]] = {}
    for _lower, _upper, key in shards:
        table = pq.read_table(io.BytesIO(read_object(store, bucket, key)),
                              filters=[("frame_index", ">=", first), ("frame_index", "<", end)])
        for row in table.to_pylist():
            if first <= row["frame_index"] < end:
                rows[row["frame_index"]] = row
    if load_speech:
        speech_shards.sort()
        for _lower, _upper, key in speech_shards:
            table = pq.read_table(io.BytesIO(read_object(store, bucket, key)),
                                  filters=[("frame_index", ">=", first), ("frame_index", "<", end)])
            for row in table.to_pylist():
                idx = row["frame_index"]
                if first <= idx < end:
                    target = rows.setdefault(idx, {"frame_index": idx})
                    target["has_speech"] = bool(row.get("has_speech"))
                    target["speech_vector"] = row.get("speech_vector")
    segments = []
    if load_segments:
        canonical_cadence = max(1, 10 // frame_sec)
        width_counts = Counter(upper - lower + 1 for lower, upper, _ in shards)
        frames_per_segment = max(width_counts,
                                 key=lambda width: (width_counts[width], width == canonical_cadence, -width),
                                 default=canonical_cadence)
        shard_bounds = {lower: upper + 1 for lower, upper, _ in shards}
        time_lo = max(0.0, first * frame_sec - 7.5)
        time_hi = min((available_frames if available_frames is not None else end) * frame_sec,
                      (end - 1) * frame_sec + 12.5)
        for key in keys:
            match = _SEGMENT_SHARD.fullmatch(key.removeprefix(prefix))
            if match is None:
                continue
            index = int(match[1])
            lower = index * frames_per_segment
            upper = shard_bounds.get(lower, lower + frames_per_segment)
            object_start, object_end = lower * frame_sec, upper * frame_sec
            if object_end <= time_lo or object_start >= time_hi:
                continue
            for line in read_object(store, bucket, key).decode("utf-8").splitlines():
                if line.strip():
                    segment = TranscriptSegment.model_validate_json(line)
                    if segment.end_sec > time_lo and segment.start_sec < time_hi:
                        segments.append(segment)
    segments.sort(key=lambda segment: (segment.start_sec, segment.end_sec))
    return rows, segments


def _normalized(matrix: np.ndarray) -> np.ndarray:
    norms = np.linalg.norm(matrix, axis=-1, keepdims=True)
    return np.divide(matrix, norms, out=np.zeros_like(matrix), where=norms > 1e-12)


@dataclass(frozen=True)
class ExpansionTrace:
    """Immutable numerical observation seam shared by HTTP and embedded inference."""

    frame_indices: list[int]
    features: list[list[float]]
    log_odds: list[float]
    start_sec: float
    end_sec: float
    mode: Literal["learned", "fixed"]


class LinearClipExpander:
    """Expand around a seed using the canonical six-feature linear head."""

    def __init__(self, head: ExpansionHeadManifest, s3_client: Any) -> None:
        self.head = head
        self.head_version = head.head_version
        self.model_version = head.head_version
        self.mode = head.mode
        self._store = s3_client

    def fixed_trace(self, request: ExpandRequest) -> ExpansionTrace:
        """Return the configured fallback clamped to the frozen expansion horizon."""
        end = min(request.total_frames, request.available_frames, request.seed_frame + self.head.ahead_frames + 1)
        seed_sec = request.seed_frame * self.head.frame_sec
        before, after = self.head.fallback_sec
        return ExpansionTrace([], [], [], float(max(0, seed_sec - before)),
                              float(min(end * self.head.frame_sec, seed_sec + after)), "fixed")

    def feature_trace(self, request: ExpandRequest) -> ExpansionTrace:
        """Compute the exact local matrix and Kadane span, falling back on runtime faults."""
        checked_s3_uri(request.features_uri)
        if self.head.mode == "fixed":
            return self.fixed_trace(request)
        try:
            return self._learned_trace(request)
        except Exception as error:
            logger.warning("Expansion uses fixed fallback (%s)", type(error).__name__)
            return self.fixed_trace(request)

    def _learned_trace(self, request: ExpandRequest) -> ExpansionTrace:
        head = self.head
        seed = request.seed_frame
        end = min(request.total_frames, request.available_frames, seed + head.ahead_frames + 1)
        first = max(0, seed - head.back_frames)
        last = max(seed + 1, min(end, seed + head.ahead_frames))
        local_first = max(0, first - 9)
        read_first = 0 if request.running_img_mean is None else local_first
        rows, segments = load_feature_slice(self._store, request.features_uri, read_first, end,
                                            frame_sec=head.frame_sec, available_frames=request.available_frames)
        present = np.asarray([bool(rows.get(index, {}).get("has_image")) for index in range(read_first, end)])
        if np.count_nonzero(~present[first - read_first:last - read_first]) / (last - first) > 0.20:
            return self.fixed_trace(request)
        images = np.asarray([rows[index]["image_vector"] if present[index - read_first] else [0.0] * 768
                             for index in range(read_first, end)], dtype=np.float64)
        if images.shape != (end - read_first, 768) or not np.isfinite(images).all() or not np.any(present):
            raise ValueError("no valid probe images")
        global_mean = (images[present].mean(axis=0) if request.running_img_mean is None
                       else np.asarray(request.running_img_mean))
        images = images[local_first - read_first:].copy()
        local_present = present[local_first - read_first:]
        valid = np.flatnonzero(local_present)
        if not valid.size:
            raise ValueError("no local images")
        images[:valid[0]] = images[valid[0]]
        for offset in range(valid[0] + 1, len(images)):
            if not local_present[offset]:
                images[offset] = images[offset - 1]
        images = _normalized(images - global_mean)
        words = []
        cues = np.zeros(end - local_first)
        for segment in segments:
            tokens = segment.text.lower().split()
            if not tokens or segment.end_sec <= segment.start_sec:
                continue
            width = (segment.end_sec - segment.start_sec) / len(tokens)
            words.extend((segment.start_sec + (offset + 0.5) * width, token)
                         for offset, token in enumerate(tokens))
            text = " ".join(segment.text.lower().split())
            cue_frame = int(segment.start_sec // head.frame_sec)
            if local_first <= cue_frame < end:
                cues[cue_frame - local_first] += sum(text.count(cue) for cue in _CUES)
        windows = []
        counts = []
        for index in range(read_first, end):
            tokens = [token for timestamp, token in words
                      if index * head.frame_sec - 7.5 <= timestamp < index * head.frame_sec + 12.5]
            grams = Counter(tokens)
            grams.update(f"{left} {right}" for left, right in zip(tokens, tokens[1:], strict=False))
            windows.append(grams)
            counts.append(len(tokens))
        df_counts = request.running_df_counts
        if request.running_img_mean is None and not df_counts:
            df_counts = Counter(gram for window in windows for gram in window)
        vocabulary = sorted(gram for gram, count in df_counts.items() if 4 <= count <= 0.25 * request.total_frames)
        tfidf = np.zeros((end - local_first, len(vocabulary)))
        for offset, window in enumerate(windows[local_first - read_first:]):
            if counts[offset + local_first - read_first] >= 5:
                tfidf[offset] = [window[gram] * np.log(request.total_frames / df_counts[gram]) for gram in vocabulary]
        tfidf = _normalized(tfidf)
        ref_start = max(0, seed - head.reference_frames - local_first)
        ref_end = min(end - local_first, seed + head.reference_frames + 1 - local_first)
        image_ref = _normalized(images[ref_start:ref_end].mean(axis=0))
        word_ref = _normalized(tfidf[ref_start:ref_end].mean(axis=0))
        image_same = images @ image_ref
        word_same = tfidf @ word_ref
        cut = np.zeros(end - local_first)
        for index in range(first, last):
            offset = index - local_first
            left = tfidf[max(0, offset - 9):max(0, offset - 1)]
            right = tfidf[offset + 1:offset + 9]
            if len(left) and len(right):
                cut[offset] = 1 - np.dot(_normalized(left.mean(axis=0)), _normalized(right.mean(axis=0)))
        features = []
        for index in range(first, last):
            offset = index - local_first
            smooth_start, smooth_end = max(0, offset - 2), min(len(images), offset + 3)
            between_start = min(index, seed) - local_first
            between_end = max(index, seed) - local_first + 1
            features.append([
                float(image_same[smooth_start:smooth_end].mean()),
                float(word_same[smooth_start:smooth_end].mean()),
                float(cut[between_start:between_end].max()),
                float(min(2, cues[between_start:between_end].sum())),
                max(0, seed - index) * head.frame_sec / 60,
                max(0, index - seed) * head.frame_sec / 60,
            ])
        matrix = np.asarray(features)
        odds = ((matrix - np.asarray(head.mean)) / np.asarray(head.std)) @ np.asarray(head.weight) + head.bias
        if not np.isfinite(odds).all():
            raise ValueError("nonfinite expansion log odds")
        at = seed - first
        start = seed - int(np.argmax(np.cumsum(odds[at::-1])))
        stop = seed + int(np.argmax(np.cumsum(odds[at:])))
        return ExpansionTrace(list(range(first, last)), matrix.tolist(), odds.tolist(),
                              float(start * head.frame_sec), float((stop + 1) * head.frame_sec), "learned")

    def expand(self, request: ExpandRequest) -> ExpandResponse:
        """Use the same trace computation for embedded and served interval predictions."""
        started = perf_counter()
        trace = self.feature_trace(request)
        return ExpandResponse(session_id=request.session_id, seed_frame=request.seed_frame,
                              start_sec=trace.start_sec, end_sec=trace.end_sec, mode=trace.mode,
                              head_version=self.head.head_version,
                              inference_latency_ms=int((perf_counter() - started) * 1000))


def create_clip_expander(settings: Settings | None = None, *, s3_client: Any | None = None) -> LinearClipExpander:
    """Load the validated head and create a stateless expander."""
    settings = settings or get_settings()
    store = s3_client if s3_client is not None else create_s3_client(settings)
    return LinearClipExpander(load_expansion_head(settings, s3_client=store), store)
