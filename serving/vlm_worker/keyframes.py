"""SigLIP-guided keyframe selection and filter-free Python tarfile JPEG extraction."""

from __future__ import annotations

import logging
import math
import re
import tarfile
from collections.abc import Mapping, Sequence
from io import BytesIO
from pathlib import PurePosixPath
from typing import Any

import numpy as np
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from serving.common.storage import parse_s3_uri
from serving.common.stt import VLMKeyframeInput

logger = logging.getLogger(__name__)

_PARQUET_RANGE_RE = re.compile(r"(?:^|/)frames_(\d+)_(\d+)\.parquet$")
_FRAME_JPG_RE = re.compile(r"frame_(\d{6})\.jpg$")
_FRAME_SAMPLE_JPG_RE = re.compile(r"frame_(\d{6})_(\d+)\.jpg$")


def _is_not_found(exc: ClientError) -> bool:
    code = exc.response.get("Error", {}).get("Code")
    status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in {"404", "NoSuchKey", "NotFound"} or status == 404


def _list_keys(s3_client: Any, bucket: str, prefix: str) -> list[str]:
    keys: list[str] = []
    token: str | None = None
    while True:
        kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if token is not None:
            kwargs["ContinuationToken"] = token
        resp = s3_client.list_objects_v2(**kwargs)
        for item in resp.get("Contents", []):
            key = item.get("Key")
            if isinstance(key, str):
                keys.append(key)
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
        if not token:
            break
    return sorted(keys)


def _overlapping_frame_bounds(start_sec: float, end_sec: float, frame_sec: int) -> tuple[int, int]:
    if frame_sec <= 0:
        raise ValueError("frame_sec must be positive")
    if end_sec <= start_sec:
        return (0, -1)
    min_frame = max(0, math.floor(start_sec / frame_sec))
    max_frame = math.ceil(end_sec / frame_sec) - 1
    while (min_frame + 1) * frame_sec <= start_sec:
        min_frame += 1
    while max_frame >= 0 and max_frame * frame_sec >= end_sec:
        max_frame -= 1
    return min_frame, max_frame


def load_clip_siglip_vectors(
    s3_client: Any,
    features_uri: str,
    start_sec: float,
    end_sec: float,
    *,
    frame_sec: int = 5,
) -> dict[int, np.ndarray]:
    """Load L2-valid SigLIP float32 vectors from Parquet files overlapping ``[start_sec, end_sec)``."""
    min_frame, max_frame = _overlapping_frame_bounds(start_sec, end_sec, frame_sec)
    if max_frame < min_frame:
        return {}

    bucket, raw_prefix = parse_s3_uri(features_uri)
    prefix = raw_prefix.rstrip("/") + "/"
    keys = _list_keys(s3_client, bucket, prefix)

    vectors: dict[int, np.ndarray] = {}
    for key in keys:
        if not key.endswith(".parquet"):
            continue
        match = _PARQUET_RANGE_RE.search(key)
        if match is not None:
            file_from, file_to = int(match.group(1)), int(match.group(2))
            if file_to < min_frame or file_from > max_frame:
                continue
        try:
            body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
        except ClientError as exc:
            if _is_not_found(exc):
                continue
            raise
        table = pq.read_table(BytesIO(body), columns=["frame_index", "has_image", "image_vector"])
        indices = table["frame_index"].to_pylist()
        has_images = table["has_image"].to_pylist()
        raw_vecs = table["image_vector"].to_pylist()
        for frame_idx, has_img, raw_vec in zip(indices, has_images, raw_vecs, strict=True):
            if frame_idx is None or not has_img or raw_vec is None:
                continue
            idx = int(frame_idx)
            if not (min_frame <= idx <= max_frame):
                continue
            arr = np.asarray(raw_vec, dtype=np.float32)
            if arr.ndim != 1 or arr.size == 0 or not np.all(np.isfinite(arr)):
                continue
            if float(np.linalg.norm(arr)) <= 0.0:
                continue
            vectors[idx] = arr
    return vectors


def _normalize_vectors(
    available: Sequence[int],
    siglip_vectors: Mapping[int, np.ndarray],
) -> dict[int, np.ndarray]:
    normalized: dict[int, np.ndarray] = {}
    for idx in available:
        vec = siglip_vectors.get(idx)
        if vec is None:
            continue
        arr = np.asarray(vec, dtype=np.float32)
        if arr.ndim != 1 or arr.size == 0 or not np.all(np.isfinite(arr)):
            continue
        norm = float(np.linalg.norm(arr))
        if norm > 0.0:
            normalized[idx] = arr / norm
    return normalized


def select_keyframe_indices(
    available_frame_indices: Sequence[int],
    siglip_vectors: Mapping[int, np.ndarray],
    *,
    seed_sec: float,
    frame_sec: int = 5,
    min_keyframes: int = 4,
    max_keyframes: int = 6,
) -> list[int]:
    """Select 4-6 diverse keyframes placing the seed-proximal frame first."""
    if min_keyframes < 1 or max_keyframes < min_keyframes:
        raise ValueError("min_keyframes must be >= 1 and <= max_keyframes")
    if frame_sec <= 0:
        raise ValueError("frame_sec must be positive")

    available = sorted(set(available_frame_indices))
    if not available:
        return []

    def _seed_sort_key(frame_idx: int) -> tuple[float, int, int]:
        midpoint = (frame_idx + 0.5) * frame_sec
        contains = 0 if (frame_idx * frame_sec <= seed_sec < (frame_idx + 1) * frame_sec) else 1
        return (abs(midpoint - seed_sec), contains, frame_idx)

    seed_frame = min(available, key=_seed_sort_key)
    target_count = min(len(available), max_keyframes)
    if len(available) <= min_keyframes:
        rest = [idx for idx in available if idx != seed_frame]
        return [seed_frame, *rest]

    selected: list[int] = [seed_frame]
    selected_set: set[int] = {seed_frame}
    norm_vecs = _normalize_vectors(available, siglip_vectors)

    # Reserve at least 2 slots for diversity picks when target_count >= 4.
    reserve_diversity = min(2, max(0, target_count - 1))
    anchor_cap = max(1, target_count - reserve_diversity)
    for anchor in (available[0], available[-1]):
        if anchor not in selected_set and len(selected) < anchor_cap:
            selected.append(anchor)
            selected_set.add(anchor)

    mid_frame = available[len(available) // 2]
    while len(selected) < target_count:
        remaining = [idx for idx in available if idx not in selected_set]
        if not remaining:
            break

        selected_vecs = [norm_vecs[idx] for idx in selected if idx in norm_vecs]
        cand_with_vecs = [idx for idx in remaining if idx in norm_vecs]
        picked: int | None = None

        if selected_vecs and cand_with_vecs:
            best_score: tuple[float, int] | None = None
            best_dist = -1.0
            for cand in cand_with_vecs:
                cvec = norm_vecs[cand]
                min_cos_dist = min(1.0 - float(np.dot(cvec, svec)) for svec in selected_vecs)
                score = (round(min_cos_dist, 6), -cand)
                if best_score is None or score > best_score:
                    best_score = score
                    best_dist = min_cos_dist
                    picked = cand
            if best_dist <= 1e-6:
                picked = None

        if picked is None:
            if mid_frame not in selected_set:
                picked = mid_frame
            else:
                picked = max(
                    remaining,
                    key=lambda cand: (min(abs(cand - sel) for sel in selected), -cand),
                )

        selected.append(picked)
        selected_set.add(picked)

    return selected


def extract_keyframes_from_tars(
    s3_client: Any,
    frames_tar_uris: Sequence[str],
    target_frame_indices: Sequence[int] | None = None,
) -> dict[int, bytes]:
    """Extract canonical ``frame_XXXXXX.jpg`` or middle sample JPEG bytes safely using Python ``tarfile``."""
    target_set = set(target_frame_indices) if target_frame_indices is not None else None
    extracted: dict[int, bytes] = {}
    samples: dict[int, dict[int, bytes]] = {}

    for uri in frames_tar_uris:
        bucket, key = parse_s3_uri(uri)
        try:
            body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
        except ClientError as exc:
            if _is_not_found(exc):
                logger.warning("Skipping missing frames tar %s", uri)
                continue
            raise

        with tarfile.open(fileobj=BytesIO(body), mode="r:*") as tf:
            for member in tf.getmembers():
                if not member.isreg():
                    continue
                if member.name.startswith("/"):
                    continue
                posix_parts = PurePosixPath(member.name).parts
                if ".." in posix_parts:
                    continue
                if len(posix_parts) > 2 or (len(posix_parts) == 2 and posix_parts[0] != "."):
                    continue
                filename = posix_parts[-1]
                single_match = _FRAME_JPG_RE.fullmatch(filename)
                sample_match = None if single_match is not None else _FRAME_SAMPLE_JPG_RE.fullmatch(filename)
                if single_match is None and sample_match is None:
                    continue
                frame_idx = int((single_match or sample_match).group(1))
                if target_set is not None and frame_idx not in target_set:
                    continue
                handle = tf.extractfile(member)
                if handle is None:
                    continue
                data = handle.read()
                if not data:
                    continue
                if single_match is not None:
                    extracted[frame_idx] = data
                else:
                    assert sample_match is not None
                    samples.setdefault(frame_idx, {})[int(sample_match.group(2))] = data

    for frame_idx, per_sample in samples.items():
        if frame_idx in extracted or not per_sample:
            continue
        ordered = [per_sample[idx] for idx in sorted(per_sample)]
        extracted[frame_idx] = ordered[len(ordered) // 2]
    return extracted


def select_keyframes(
    s3_client: Any,
    *,
    features_uri: str,
    frames_tar_uris: Sequence[str],
    start_sec: float,
    end_sec: float,
    seed_sec: float,
    frame_sec: int = 5,
    min_keyframes: int = 4,
    max_keyframes: int = 6,
) -> list[VLMKeyframeInput]:
    """Select 4-6 diverse seed-proximal keyframes and extract JPEG bytes from tar bundles."""
    min_frame, max_frame = _overlapping_frame_bounds(start_sec, end_sec, frame_sec)
    target_range = range(min_frame, max_frame + 1) if max_frame >= min_frame else None
    jpegs = extract_keyframes_from_tars(s3_client, frames_tar_uris, target_frame_indices=target_range)
    if not jpegs:
        jpegs = extract_keyframes_from_tars(s3_client, frames_tar_uris, target_frame_indices=None)
    if not jpegs:
        return []

    siglip_vectors = load_clip_siglip_vectors(
        s3_client, features_uri, start_sec, end_sec, frame_sec=frame_sec,
    )
    chosen = select_keyframe_indices(
        sorted(jpegs),
        siglip_vectors,
        seed_sec=seed_sec,
        frame_sec=frame_sec,
        min_keyframes=min_keyframes,
        max_keyframes=max_keyframes,
    )
    return [VLMKeyframeInput(frame_index=idx, image_bytes=jpegs[idx]) for idx in chosen]
