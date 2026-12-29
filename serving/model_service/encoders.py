"""Single-pass frame encoding and immutable float16 Feature Store writes."""

import io
import subprocess
import tarfile
from hashlib import sha256
from pathlib import Path
from time import perf_counter
from typing import Any
from urllib.parse import unquote

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from PIL import Image, UnidentifiedImageError

from serving.common.config import Settings, get_settings
from serving.common.inference import EncodeRequest, EncodeResponse, FrameEncoder
from serving.common.storage import (
    build_s3_uri,
    create_s3_client,
    features_frames_parquet_key,
    frame_entry_name,
    parse_s3_uri,
)

from .predictors import validated_artifact
from .schemas import ModelInferenceError, ModelLoadError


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


class MockFrameEncoder:
    """Stable frame-dependent embeddings with actual JPEG validation and Parquet I/O."""

    def __init__(self, settings: Settings, s3_client: Any) -> None:
        self.model_version = settings.encoder_model_version
        self._bucket = settings.minio_bucket
        self._store = s3_client

    def _image(self, image: Image.Image, content: bytes, identity: str) -> np.ndarray:
        seed = int.from_bytes(sha256(identity.encode() + b"\0" + content).digest(), "big")
        return _unit(np.random.default_rng(seed).standard_normal(768))

    def _audio(self, content: bytes) -> np.ndarray:
        if not content:
            return np.zeros(64, dtype=np.float16)
        seed = int.from_bytes(sha256(content).digest(), "big")
        return _unit(np.random.default_rng(seed).standard_normal(64))

    def _existing(self, key: str, request: EncodeRequest, started: float) -> EncodeResponse | None:
        try:
            table = pq.read_table(io.BytesIO(read_object(self._store, self._bucket, key)))
        except ClientError as error:
            if _not_found(error):
                return None
            raise
        flags = {row["frame_index"]: row["has_image"] for row in table.to_pylist()}
        if set(flags) != {frame.frame_index for frame in request.frames}:
            raise ModelInferenceError("immutable artifact frame indices conflict with request")
        return EncodeResponse(session_id=request.session_id, model_version=self.model_version,
                              artifact_uri=build_s3_uri(self._bucket, key),
                              has_image_flags=[flags[frame.frame_index] for frame in request.frames],
                              inference_latency_ms=int((perf_counter() - started) * 1000))

    def encode(self, request: EncodeRequest) -> EncodeResponse:
        """Encode each requested frame once, tolerating independently missing images."""
        started = perf_counter()
        tar_bucket, tar_key = checked_s3_uri(request.frames_tar_uri)
        audio_bucket, audio_key = checked_s3_uri(request.audio_flac_uri)
        for frame in request.frames:
            if frame.frame_entry != frame_entry_name(frame.frame_index):
                raise ValueError("frame_entry must match the canonical frame index")
        indices = [frame.frame_index for frame in request.frames]
        key = features_frames_parquet_key(request.session_id, min(indices), max(indices))
        existing = self._existing(key, request, started)
        if existing is not None:
            return existing
        archive_bytes = read_object(self._store, tar_bucket, tar_key)
        try:
            audio = self._audio(read_object(self._store, audio_bucket, audio_key)).tolist()
        except ClientError as error:
            if not _not_found(error):
                raise
            audio = []
        rows = []
        with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:*") as archive:
            for frame in request.frames:
                vector = np.zeros(768, dtype=np.float16)
                present = False
                try:
                    member = archive.getmember(frame.frame_entry)
                    if not member.isfile() or member.size > 20 * 1024 * 1024:
                        raise ValueError("invalid JPEG archive member")
                    source = archive.extractfile(member)
                    if source is None:
                        raise ValueError("missing JPEG archive member")
                    with source:
                        content = source.read()
                    with Image.open(io.BytesIO(content)) as image:
                        image.load()
                        vector = self._image(image.convert("RGB"), content,
                                             f"{request.session_id}:{frame.frame_index}")
                    if vector.shape != (768,) or not np.isfinite(vector).all():
                        raise ModelInferenceError("image embedding must be finite float16[768]")
                    present = True
                except (KeyError, UnidentifiedImageError, OSError, ValueError):
                    pass
                rows.append({"frame_index": frame.frame_index, "has_image": present,
                             "image_vector": vector.tolist(), "audio_vector": audio})
        schema = pa.schema([("frame_index", pa.int64()), ("has_image", pa.bool_()),
                            ("image_vector", pa.list_(pa.float16(), 768)), ("audio_vector", pa.list_(pa.float16()))])
        output = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), output)
        try:
            self._store.put_object(Bucket=self._bucket, Key=key, Body=output.getvalue(),
                                   ContentType="application/vnd.apache.parquet", IfNoneMatch="*")
        except ClientError as error:
            conflict_codes = {"PreconditionFailed", "412", "ConditionalRequestConflict"}
            if str(error.response.get("Error", {}).get("Code")) not in conflict_codes:
                raise
        result = self._existing(key, request, started)
        if result is None:
            raise ModelInferenceError("feature artifact was not persisted")
        return result


class _SiglipFrameEncoder(MockFrameEncoder):
    mode: str

    def __init__(self, settings: Settings, s3_client: Any) -> None:
        super().__init__(settings, s3_client)
        with validated_artifact(settings.encoder_artifact_uri, self.mode, s3_client) as (artifact, manifest):
            self.model_version = manifest.model_version
            self._load(artifact)

    def _load(self, artifact: Path) -> None:
        raise NotImplementedError

    def _image(self, image: Image.Image, content: bytes, identity: str) -> np.ndarray:
        pixels = np.asarray(image.resize((224, 224), Image.Resampling.BICUBIC), dtype=np.float32) / 127.5 - 1
        batch = pixels.transpose(2, 0, 1)[None, ...]
        vectors = np.asarray(self._run(batch))
        if vectors.shape != (1, 768):
            raise ModelInferenceError("SigLIP export must return [batch, 768]")
        return _unit(vectors[0])

    def _audio(self, content: bytes) -> np.ndarray:
        process = subprocess.run(
            ["ffmpeg", "-nostdin", "-v", "error", "-i", "pipe:0", "-t", "12", "-f", "f32le",
             "-ac", "1", "-ar", "16000", "pipe:1"],
            input=content, capture_output=True, timeout=30, check=True,
        )
        samples = np.frombuffer(process.stdout, dtype="<f4")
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

        options = onnxruntime.SessionOptions()
        options.intra_op_num_threads = 2
        model = onnxruntime.InferenceSession(str(artifact), sess_options=options, providers=["CPUExecutionProvider"])
        inputs, outputs = model.get_inputs(), model.get_outputs()
        if len(inputs) != 1 or len(outputs) != 1 or inputs[0].type != "tensor(float)":
            raise ModelLoadError("SigLIP ONNX must accept one float pixel tensor and return one embedding tensor")
        self._run = lambda batch: model.run(None, {inputs[0].name: batch})[0]


def create_encoder(settings: Settings | None = None, *, s3_client: Any | None = None) -> FrameEncoder:
    """Create the selected encoder with explicit object-storage injection."""
    settings = settings or get_settings()
    store = s3_client if s3_client is not None else create_s3_client(settings)
    implementation = {"mock": MockFrameEncoder, "pytorch": SiglipPyTorchFrameEncoder, "onnx": SiglipOnnxFrameEncoder}
    return implementation[settings.encoder_mode](settings, store)
