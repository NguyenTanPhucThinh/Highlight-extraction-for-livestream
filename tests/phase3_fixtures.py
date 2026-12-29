"""Spec-owned Phase 3 fixtures independent of serving business logic."""

from __future__ import annotations

import importlib
import io
import json
import subprocess
import tarfile
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from PIL import Image

from serving.common.config import Settings
from serving.common.inference import CANONICAL_EXPANSION_FEATURES

SESSION_ID = str(UUID(int=303))
BUCKET = "highlight-lake"
FEATURE_PREFIX = f"features/{SESSION_ID}/"
FEATURE_URI = f"s3://{BUCKET}/{FEATURE_PREFIX}"


def public_module(name):
    """Require usable v2 exports without blocking independent test collection."""
    try:
        return importlib.import_module(name)
    except ImportError as error:
        raise AssertionError(f"Required v2 entrypoint {name} is not implemented: {error}") from error


class MemoryS3:
    """External S3 DI port; serialization and the SUT remain real."""

    def __init__(self):
        self.objects = {}
        self.read_keys = []
        self.write_keys = []

    def put_object(self, *, Bucket, Key, Body, **kwargs):
        if kwargs.get("IfNoneMatch") == "*" and (Bucket, Key) in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.objects[Bucket, Key] = Body.read() if hasattr(Body, "read") else bytes(Body)
        self.write_keys.append(Key)
        return {"ETag": '"fixture"'}

    def get_object(self, *, Bucket, Key, **kwargs):
        self.read_keys.append(Key)
        if (Bucket, Key) not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Bucket, Key])}

    def head_object(self, *, Bucket, Key, **kwargs):
        if (Bucket, Key) not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentLength": len(self.objects[Bucket, Key])}

    def list_objects_v2(self, *, Bucket, Prefix="", **kwargs):
        return {"Contents": [{"Key": key} for bucket, key in sorted(self.objects)
                             if bucket == Bucket and key.startswith(Prefix)], "IsTruncated": False}

    def download_file(self, Bucket, Key, Filename, **kwargs):
        Path(Filename).write_bytes(self.get_object(Bucket=Bucket, Key=Key)["Body"].read())

    def upload_file(self, Filename, Bucket, Key, **kwargs):
        return self.put_object(Bucket=Bucket, Key=Key, Body=Path(Filename).read_bytes())


def sample_head(**overrides):
    """Independent copy of contract Section 5.2, not the SUT default helper."""
    return {
        "schema_version": "1.0", "head_version": "phase3-spec-fixture", "mode": "learned",
        "frame_sec": 5, "back_frames": 24, "ahead_frames": 36, "reference_frames": 3,
        "fallback_sec": [60, 120], "image_encoder": "siglip-base-patch16-224", "images_per_frame": 1,
        "features": list(CANONICAL_EXPANSION_FEATURES),
        "mean": [0.2899, 0.1306, 0.96, 0.1271, 0.4261, 0.8452],
        "std": [0.2954, 0.2144, 0.0624, 0.3988, 0.63, 0.9695],
        "weight": [0.7076, 1.3145, -1.562, -0.6879, -0.8154, -1.0782], "bias": 2.306, **overrides,
    }


def configured_settings(tmp_path, *, head=None, **overrides):
    """Use an explicit valid head so readiness does not mask other assertions."""
    path = tmp_path / "expansion_head.json"
    path.write_text(json.dumps(sample_head() if head is None else head), encoding="utf-8")
    values = {"encoder_mode": "mock", "model2_mode": "mock", "expansion_head_path": str(path),
              "minio_bucket": BUCKET, "stt_provider": "mock", "vlm_provider": "mock", **overrides}
    return Settings(_env_file=None, **values)


def service_client(settings, store, **ports):
    """Exercise the real app and routes through the declared external I/O port."""
    module = public_module("serving.model_service.app")
    return TestClient(module.create_app(settings, s3_client=store, **ports))


def jpeg_bytes(color="red"):
    """Generate a real JPEG without checking in media."""
    output = io.BytesIO()
    Image.new("RGB", (16, 16), color=color).save(output, format="JPEG")
    return output.getvalue()


def silent_flac(duration=2):
    """Generate real 16 kHz mono audio at the external FFmpeg boundary."""
    with TemporaryDirectory(prefix="phase3-audio-") as directory:
        path = Path(directory) / "speech.flac"
        subprocess.run(
            ["ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono",
             "-t", str(duration), str(path)], check=True, capture_output=True,
        )
        return path.read_bytes()


def encode_payload(store, *, entries=None):
    """Seed actual tar/JPEG/FLAC inputs for a valid request."""
    if entries is None:
        entries = {"frame_000000.jpg": jpeg_bytes(), "frame_000001.jpg": jpeg_bytes("blue")}
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        for name, content in entries.items():
            member = tarfile.TarInfo(name)
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))
    tar_key = f"sessions/{SESSION_ID}/frames/seg_00000_frames.tar"
    audio_key = f"sessions/{SESSION_ID}/audio/seg_00000.flac"
    store.objects[BUCKET, tar_key] = output.getvalue()
    store.objects[BUCKET, audio_key] = silent_flac()
    return {"session_id": SESSION_ID, "segment_index": 0,
            "frames_tar_uri": f"s3://{BUCKET}/{tar_key}", "audio_flac_uri": f"s3://{BUCKET}/{audio_key}",
            "frames": [{"frame_index": index, "frame_entry": f"frame_{index:06d}.jpg"} for index in range(2)]}


def parquet_rows(store, uri):
    """Read actual persisted bytes rather than mocking Parquet serialization."""
    bucket, key = uri.removeprefix("s3://").split("/", 1)
    return pq.read_table(io.BytesIO(store.objects[bucket, key]))


def detector_frame(index=0, **overrides):
    """An otherwise-valid all-modalities-present detector frame."""
    return {"frame_index": index, "has_image": True, "has_audio": True, "has_text": True,
            "has_chat": True, "text": "Áo cotton chốt đơn ngay giảm giá chỉ 99k",
            "chat_counts_z": {"comments_count": 3.0, "sales_keywords_count": 4.0}, **overrides}


def detector_payload(frames=None):
    """Build a valid v2 micro-batch."""
    return {"session_id": SESSION_ID, "features_uri": FEATURE_URI,
            "frames": [detector_frame()] if frames is None else frames}


def feature_store(store, *, count=181, missing=(), span=(80, 120), transcripts=True):
    """Seed actual per-frame float16 Parquet shards and Vietnamese transcript JSONL."""
    schema = pa.schema([("frame_index", pa.int64()), ("has_image", pa.bool_()),
                        ("image_vector", pa.list_(pa.float16(), 768)), ("audio_vector", pa.list_(pa.float16()))])
    vectors = []
    for index in range(count):
        vector = np.zeros(768, dtype=np.float16)
        vector[1 if span[0] <= index < span[1] else 0] = 1
        present = index not in missing
        vectors.append(vector.astype(np.float64) if present else np.zeros(768))
        table = pa.Table.from_pylist([{"frame_index": index, "has_image": present,
                                      "image_vector": vector.tolist() if present else [0.0] * 768,
                                      "audio_vector": [0.0, 0.0]}], schema=schema)
        output = io.BytesIO()
        pq.write_table(table, output)
        store.objects[BUCKET, f"{FEATURE_PREFIX}frames_{index:06d}_{index:06d}.parquet"] = output.getvalue()
        if transcripts:
            text = "áo cotton mềm giá rẻ chốt đơn" if span[0] <= index < span[1] else "nồi inox bền đẹp dùng bếp"
            if index in span:
                text = "QUA   MÃ tiếp theo " + text
            segment = {"start_sec": index * 5.0, "end_sec": (index + 1) * 5.0, "text": text}
            store.objects[BUCKET, f"{FEATURE_PREFIX}segments_{index:05d}.jsonl"] = (
                json.dumps(segment, ensure_ascii=False) + "\n").encode()
    return np.asarray(vectors)


def expansion_payload(*, seed=96, available=135, total=133, **overrides):
    """Represent the spec's explicit end snapshot, not latest available history."""
    return {"session_id": SESSION_ID, "seed_frame": seed, "available_frames": available,
            "total_frames": total, "features_uri": FEATURE_URI, **overrides}


def vlm_payload(**overrides):
    """Use non-contiguous keyframe indices so list-position bugs cannot pass."""
    from serving.common.stt import VLMExtractRequest

    return VLMExtractRequest.model_validate({
        "session_id": SESSION_ID, "clip_id": str(UUID(int=304)), "highlight_id": str(UUID(int=305)),
        "start_sec": 400.0, "end_sec": 500.0, "transcript": "Áo cotton giá 99k miễn phí vận chuyển",
        "keyframes": [{"frame_index": index, "image_bytes": jpeg_bytes()} for index in [83, 91, 98]], **overrides,
    })
