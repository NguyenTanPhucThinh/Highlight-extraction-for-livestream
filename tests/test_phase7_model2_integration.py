"""Phase 7 blind spec-first tests for real 5-branch causal CTX=12 Model2 integration."""

from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import math
import subprocess
import sys
import tarfile
from pathlib import Path
from types import ModuleType, SimpleNamespace

import httpx
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from phase3_fixtures import (
    BUCKET,
    FEATURE_PREFIX,
    FEATURE_URI,
    SESSION_ID,
    MemoryS3,
    configured_settings,
    detector_frame,
    detector_payload,
    encode_payload,
    jpeg_bytes,
    parquet_rows,
    public_module,
    service_client,
)
from phase4_fixtures import SESSION as SPARK_SESSION
from phase4_fixtures import Features as SparkFeatures
from phase4_fixtures import Models as SparkModels
from phase4_fixtures import Speech as SparkSpeech
from phase4_fixtures import api as spark_api
from phase4_fixtures import media as spark_media
from phase4_fixtures import ready as spark_ready
from phase4_fixtures import settings as spark_settings
from phase4_fixtures import state as spark_state
from phase4_fixtures import step as spark_step
from phase4_fixtures import uri as spark_uri
from PIL import Image
from pydantic import ValidationError

from serving.common import inference, storage
from serving.common.config import Settings
from serving.common.events import FramesReadyEvent
from serving.common.inference import (
    EncodeRequest,
    EncodeResponse,
    Model2PredictRequest,
    Model2PredictResponse,
)
from serving.common.stt import TranscriptSegment

ROOT = Path(__file__).resolve().parents[1]
EXPORTER_PATH = ROOT / "scripts" / "export_model2_onnx.py"


def _load_exporter_module():
    if not EXPORTER_PATH.exists():
        pytest.fail(f"Phase 7 exporter script missing: {EXPORTER_PATH}", pytrace=False)
    spec = importlib.util.spec_from_file_location("export_model2_onnx_under_test", EXPORTER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _install_fake_torch_and_ort(
    monkeypatch: pytest.MonkeyPatch,
    *,
    ort_offset: float = 0.0,
    expected_onnx_bytes: bytes = b"fake-onnx-model2-bytes",
) -> dict[str, object]:
    """Install lightweight torch + onnxruntime boundaries for exporter contract tests."""
    records: dict[str, object] = {"loads": [], "exports": [], "ort_calls": []}

    class _FakeTensor:
        def __init__(self, array: np.ndarray) -> None:
            self.data = np.asarray(array, dtype=np.float32)
            self.shape = self.data.shape

        def float(self) -> _FakeTensor:
            return _FakeTensor(self.data.astype(np.float32))

        def cpu(self) -> _FakeTensor:
            return self

        def numpy(self) -> np.ndarray:
            return self.data

        def detach(self) -> _FakeTensor:
            return self

        def squeeze(self, dim: int = -1) -> _FakeTensor:
            return _FakeTensor(np.squeeze(self.data, axis=dim))

        def expand(self, *sizes: int) -> _FakeTensor:
            target = tuple(s if s != -1 else self.data.shape[i] for i, s in enumerate(sizes))
            return _FakeTensor(np.broadcast_to(self.data, target).copy())

        def __add__(self, other: object) -> _FakeTensor:
            rhs = other.data if isinstance(other, _FakeTensor) else np.asarray(other, dtype=np.float32)
            return _FakeTensor(self.data + rhs)

        def __mul__(self, other: object) -> _FakeTensor:
            rhs = other.data if isinstance(other, _FakeTensor) else np.asarray(other, dtype=np.float32)
            return _FakeTensor(self.data * rhs)

        def __getitem__(self, item: object) -> _FakeTensor:
            return _FakeTensor(self.data[item])

        def to(self, *_args: object, **_kwargs: object) -> _FakeTensor:
            return self

    class _Module:
        def __init__(self) -> None:
            self._training = False

        def eval(self) -> _Module:
            self._training = False
            return self

        def to(self, *_args: object, **_kwargs: object) -> _Module:
            return self

        def load_state_dict(self, state_dict: dict[str, object], strict: bool = True) -> SimpleNamespace:
            records["strict"] = strict
            if not isinstance(state_dict, dict) or not state_dict.get("valid_net", False):
                raise RuntimeError("Invalid state_dict for 5-branch Net")
            return SimpleNamespace(missing_keys=[], unexpected_keys=[])

        def __call__(self, *args: object, **kwargs: object) -> object:
            return self.forward(*args, **kwargs)

    class _Linear(_Module):
        def __init__(self, in_f: int, out_f: int) -> None:
            super().__init__()
            self.in_f = in_f
            self.out_f = out_f

        def forward(self, x: _FakeTensor) -> _FakeTensor:
            batch, seq = x.shape[:2]
            seed = float(np.mean(x.data)) if x.data.size else 0.0
            return _FakeTensor(np.full((batch, seq, self.out_f), seed * 0.1, dtype=np.float32))

    class _LayerNorm(_Module):
        def __init__(self, dim: int) -> None:
            super().__init__()
            self.dim = dim

        def forward(self, x: _FakeTensor) -> _FakeTensor:
            return x

    class _ReLU(_Module):
        def forward(self, x: _FakeTensor) -> _FakeTensor:
            return _FakeTensor(np.maximum(0.0, x.data))

    class _Sequential(_Module):
        def __init__(self, *layers: _Module) -> None:
            super().__init__()
            self.layers = layers

        def forward(self, x: _FakeTensor) -> _FakeTensor:
            cur = x
            for layer in self.layers:
                cur = layer(cur)
            return cur

    class _ModuleList(_Module):
        def __init__(self, modules: list[_Module]) -> None:
            super().__init__()
            self._modules_list = list(modules)

        def __iter__(self):
            return iter(self._modules_list)

        def __len__(self) -> int:
            return len(self._modules_list)

    class _TransformerEncoderLayer(_Module):
        def __init__(self, d_model: int, *_args: object, **_kwargs: object) -> None:
            super().__init__()
            self.d_model = d_model

    class _TransformerEncoder(_Module):
        def __init__(self, layer: _TransformerEncoderLayer, num_layers: int) -> None:
            super().__init__()
            self.layer = layer
            self.num_layers = num_layers

        def forward(self, x: _FakeTensor, mask: object = None) -> _FakeTensor:
            return x

    class _NoGrad:
        def __enter__(self) -> None:
            return None

        def __exit__(self, *_args: object) -> bool:
            return False

    def _torch_load(path: object, map_location: object = None, weights_only: object = None) -> dict[str, object]:
        records["loads"].append({"path": str(path), "map_location": map_location, "weights_only": weights_only})
        data = json.loads(Path(str(path)).read_text(encoding="utf-8"))
        return data

    def _onnx_export(
        model: _Module,
        args: tuple[object, ...],
        f: object,
        *,
        input_names: list[str] | None = None,
        output_names: list[str] | None = None,
        dynamic_axes: dict[str, dict[int, str]] | None = None,
        opset_version: int | None = None,
        **_kwargs: object,
    ) -> None:
        records["exports"].append({
            "input_names": input_names,
            "output_names": output_names,
            "dynamic_axes": dynamic_axes,
            "opset_version": opset_version,
            "n_args": len(args),
        })
        Path(str(f)).write_bytes(expected_onnx_bytes)

    torch_mod = ModuleType("torch")
    nn_mod = ModuleType("torch.nn")
    onnx_mod = ModuleType("torch.onnx")
    nn_mod.Module = _Module
    nn_mod.ModuleList = _ModuleList
    nn_mod.Sequential = _Sequential
    nn_mod.Linear = _Linear
    nn_mod.LayerNorm = _LayerNorm
    nn_mod.ReLU = _ReLU
    nn_mod.TransformerEncoder = _TransformerEncoder
    nn_mod.TransformerEncoderLayer = _TransformerEncoderLayer
    nn_mod.Parameter = lambda t: t

    torch_mod.nn = nn_mod
    torch_mod.onnx = onnx_mod
    torch_mod.bool = np.bool_
    torch_mod.float32 = np.float32
    torch_mod.load = _torch_load
    torch_mod.no_grad = lambda: _NoGrad()
    torch_mod.manual_seed = lambda _seed: None
    torch_mod.zeros = lambda *shape, **_kw: _FakeTensor(np.zeros(shape, dtype=np.float32))
    torch_mod.ones = lambda *shape, dtype=np.float32, **_kw: _FakeTensor(np.ones(shape, dtype=dtype))
    torch_mod.triu = lambda x, diagonal=0: _FakeTensor(np.triu(x.data, k=diagonal))
    torch_mod.cat = lambda tensors, dim=-1: _FakeTensor(np.concatenate([t.data for t in tensors], axis=dim))
    torch_mod.sigmoid = lambda x: _FakeTensor(1.0 / (1.0 + np.exp(-np.clip(x.data, -30.0, 30.0))))
    torch_mod.randn = lambda *shape, **_kw: _FakeTensor(np.full(shape, 0.25, dtype=np.float32))
    torch_mod.rand = lambda *shape, **_kw: _FakeTensor(np.full(shape, 0.25, dtype=np.float32))
    torch_mod.from_numpy = lambda arr: _FakeTensor(arr)
    onnx_mod.export = _onnx_export

    class _FakeOrtSession:
        def __init__(self, path: str, providers: list[str] | None = None) -> None:
            self.path = path
            self.providers = providers

        def get_inputs(self) -> list[SimpleNamespace]:
            return [
                SimpleNamespace(name=name)
                for name in ("vision", "speech", "audio", "comment", "events", "missing_flags")
            ]

        def get_outputs(self) -> list[SimpleNamespace]:
            return [SimpleNamespace(name="scores")]

        def run(self, _out_names: object, feed: dict[str, np.ndarray]) -> list[np.ndarray]:
            records["ort_calls"].append({k: v.shape for k, v in feed.items()})
            vision = feed["vision"]
            batch, seq_len = vision.shape[:2]
            # Base deterministic score aligned with fake Net forward + optional offset for mismatch check
            mean_val = float(np.mean(vision)) * 0.1
            logits = np.full((batch, seq_len), mean_val, dtype=np.float32)
            probs = 1.0 / (1.0 + np.exp(-logits)) + ort_offset
            return [probs.astype(np.float32)]

    ort_mod = ModuleType("onnxruntime")
    ort_mod.InferenceSession = _FakeOrtSession

    monkeypatch.setitem(sys.modules, "torch", torch_mod)
    monkeypatch.setitem(sys.modules, "torch.nn", nn_mod)
    monkeypatch.setitem(sys.modules, "torch.onnx", onnx_mod)
    monkeypatch.setitem(sys.modules, "onnxruntime", ort_mod)
    return records


def _five_branch_manifest(artifact_bytes: bytes, **overrides: object) -> dict[str, object]:
    return {
        "model_version": "model2-5branch-v1",
        "model_format": "onnx",
        "artifact_filename": "model2.onnx",
        "tokenizer_or_encoder": "external_feature_store",
        "requires_word_segmentation": True,
        "ctx_frames": 12,
        "branches": ["vision", "speech", "audio", "comment", "events"],
        "threshold": 0.5,
        "artifact_sha256": hashlib.sha256(artifact_bytes).hexdigest(),
        **overrides,
    }


def _seed_five_branch_feature_store(
    store: MemoryS3,
    *,
    count: int = 16,
    missing_vision: set[int] = frozenset(),
    missing_comment: set[int] = frozenset(),
    missing_speech: set[int] = frozenset(),
) -> None:
    """Populate Feature Store with 8-col frames_*.parquet, speech_*.parquet, and poison segments_*.jsonl."""
    frame_schema = pa.schema([
        ("frame_index", pa.int64()),
        ("has_image", pa.bool_()),
        ("image_vector", pa.list_(pa.float16(), 768)),
        ("has_audio", pa.bool_()),
        ("audio_stats", pa.list_(pa.float32(), 7)),
        ("audio_vector", pa.list_(pa.float16())),
        ("has_comment", pa.bool_()),
        ("comment_vector", pa.list_(pa.float16(), 768)),
    ])
    speech_schema = pa.schema([
        ("frame_index", pa.int64()),
        ("has_speech", pa.bool_()),
        ("speech_vector", pa.list_(pa.float16(), 768)),
    ])
    for idx in range(count):
        has_img = idx not in missing_vision
        has_cmt = idx not in missing_comment
        has_sp = idx not in missing_speech
        img_vec = ([float((idx % 5) + 1) * 0.1] * 768) if has_img else [0.0] * 768
        cmt_vec = ([float((idx % 3) + 2) * 0.1] * 768) if has_cmt else [0.0] * 768
        sp_vec = ([float((idx % 4) + 3) * 0.1] * 768) if has_sp else [0.0] * 768

        f_buf = io.BytesIO()
        pq.write_table(
            pa.Table.from_pylist([{
                "frame_index": idx,
                "has_image": has_img,
                "image_vector": img_vec,
                "has_audio": True,
                "audio_stats": [-20.0, -10.0, 2.0, 200.0, 5.0, 0.1, 250.0],
                "audio_vector": [0.0, 0.0],
                "has_comment": has_cmt,
                "comment_vector": cmt_vec,
            }], schema=frame_schema),
            f_buf,
        )
        store.objects[BUCKET, f"{FEATURE_PREFIX}frames_{idx:06d}_{idx:06d}.parquet"] = f_buf.getvalue()

        s_buf = io.BytesIO()
        pq.write_table(
            pa.Table.from_pylist([{
                "frame_index": idx,
                "has_speech": has_sp,
                "speech_vector": sp_vec,
            }], schema=speech_schema),
            s_buf,
        )
        store.objects[BUCKET, f"{FEATURE_PREFIX}speech_{idx:06d}_{idx:06d}.parquet"] = s_buf.getvalue()

        # Poison transcript JSONL: predictor must use load_segments=False and never touch segments_*.jsonl
        store.objects[BUCKET, f"{FEATURE_PREFIX}segments_{idx:05d}.jsonl"] = b"{not-json-must-not-be-read"


def _tar_from_entries(entries: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as archive:
        for name, data in entries.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def _ffmpeg_three_band_ts(path: Path) -> None:
    """Create a 10s MPEG-TS video: [0..3.3s)=red, [3.3..6.6s)=green, [6.6..10s)=blue."""
    cmd = [
        "ffmpeg", "-nostdin", "-v", "error", "-y",
        "-f", "lavfi", "-i", "color=c=red:s=64x64:r=10:d=3.3",
        "-f", "lavfi", "-i", "color=c=green:s=64x64:r=10:d=3.3",
        "-f", "lavfi", "-i", "color=c=blue:s=64x64:r=10:d=3.4",
        "-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono:d=10.0",
        "-filter_complex", "[0:v][1:v][2:v]concat=n=3:v=1:a=0[v]",
        "-map", "[v]", "-map", "3:a",
        "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p", "-c:a", "aac",
        str(path),
    ]
    subprocess.run(cmd, check=True, capture_output=True)


def _ffmpeg_overlap_silence_sine_flac(path: Path) -> None:
    """Create 12s 16 kHz mono FLAC: [0..2s) 350Hz overlap, [2..7s) silence, [7..12s) 200Hz sine."""
    cmd = [
        "ffmpeg", "-nostdin", "-v", "error", "-y",
        "-f", "lavfi", "-i", "sine=frequency=350:sample_rate=16000:duration=2.0",
        "-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono:d=5.0",
        "-f", "lavfi", "-i", "sine=frequency=200:sample_rate=16000:duration=5.0",
        "-filter_complex", "[2:a]volume=4.0[sine200];[0:a][1:a][sine200]concat=n=3:v=0:a=1[a]",
        "-map", "[a]", "-ac", "1", "-ar", "16000",
        str(path),
    ]
    subprocess.run(cmd, check=True, capture_output=True)


# ===========================================================================
# AC 1: Standalone ONNX Exporter Parity & Manifest
# ===========================================================================


def test_ac1_exporter_cli_help_and_location() -> None:
    assert EXPORTER_PATH.exists(), f"Missing standalone exporter at {EXPORTER_PATH}"
    proc = subprocess.run([sys.executable, str(EXPORTER_PATH), "--help"], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr
    for flag in ("--checkpoint", "--out-dir", "--skip-verify"):
        assert flag in proc.stdout


def test_ac1_exporter_missing_checkpoint_fails(tmp_path: Path) -> None:
    assert EXPORTER_PATH.exists(), f"Missing standalone exporter at {EXPORTER_PATH}"
    proc = subprocess.run(
        [sys.executable, str(EXPORTER_PATH), "--checkpoint", str(tmp_path / "missing.pt"), "--out-dir", str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode != 0


def test_ac1_exporter_exports_opset17_dynamic_onnx_verifies_t12_t4_and_writes_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    exporter = _load_exporter_module()
    expected_bytes = b"phase7-exported-onnx-bytes"
    records = _install_fake_torch_and_ort(monkeypatch, ort_offset=0.0, expected_onnx_bytes=expected_bytes)

    ckpt = tmp_path / "model.pt"
    ckpt.write_text(json.dumps({"valid_net": True}), encoding="utf-8")
    out_dir = tmp_path / "exported"

    exporter.main(["--checkpoint", str(ckpt), "--out-dir", str(out_dir)])

    assert records["loads"] and records["loads"][0]["weights_only"] is True
    assert records["loads"][0]["map_location"] == "cpu"
    assert records.get("strict") is True

    assert len(records["exports"]) == 1
    export_call = records["exports"][0]
    assert export_call["opset_version"] == 17
    assert export_call["input_names"] == ["vision", "speech", "audio", "comment", "events", "missing_flags"]
    assert export_call["output_names"] == ["scores"]
    for tensor_name in [*export_call["input_names"], "scores"]:
        assert export_call["dynamic_axes"][tensor_name][0] == "batch"
        assert export_call["dynamic_axes"][tensor_name][1] == "seq_len"

    # Must verify parity on both T=12 and T=4
    ort_seq_lengths = {feed["vision"][1] for feed in records["ort_calls"]}
    assert {12, 4} <= ort_seq_lengths

    onnx_path = out_dir / "model2.onnx"
    config_path = out_dir / "config.json"
    assert onnx_path.read_bytes() == expected_bytes
    assert config_path.exists()

    schema_cls = public_module("serving.model_service.schemas").ModelArtifactConfig
    manifest = schema_cls.model_validate(json.loads(config_path.read_text(encoding="utf-8")))
    assert manifest.model_format == "onnx"
    assert manifest.artifact_filename == "model2.onnx"
    assert manifest.tokenizer_or_encoder == "external_feature_store"
    assert manifest.ctx_frames == 12
    assert manifest.branches == ["vision", "speech", "audio", "comment", "events"]
    assert manifest.threshold is not None and 0.0 <= manifest.threshold <= 1.0
    assert manifest.artifact_sha256 == hashlib.sha256(expected_bytes).hexdigest()


def test_ac1_exporter_fails_on_ort_parity_mismatch_unless_skip_verify(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    exporter = _load_exporter_module()
    records = _install_fake_torch_and_ort(monkeypatch, ort_offset=0.05)

    ckpt = tmp_path / "model.pt"
    ckpt.write_text(json.dumps({"valid_net": True}), encoding="utf-8")

    with pytest.raises((AssertionError, RuntimeError, ValueError, SystemExit)):
        exporter.main(["--checkpoint", str(ckpt), "--out-dir", str(tmp_path / "fail_out")])

    records["ort_calls"].clear()
    skip_out = tmp_path / "skip_out"
    exporter.main(["--checkpoint", str(ckpt), "--out-dir", str(skip_out), "--skip-verify"])
    assert records["ort_calls"] == []
    assert (skip_out / "model2.onnx").exists()
    assert (skip_out / "config.json").exists()


# ===========================================================================
# AC 2: Config, Storage Keys, Events & DTO Backward Compatibility
# ===========================================================================


def test_ac2_env_example_and_settings_text_encoder_and_images_per_frame() -> None:
    env_text = (ROOT / ".env.example").read_text(encoding="utf-8")
    env_map = {}
    for raw in env_text.splitlines():
        line = raw.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env_map[k] = v

    for key in (
        "TEXT_ENCODER_MODE",
        "TEXT_ENCODER_MODEL_VERSION",
        "TEXT_ENCODER_ARTIFACT_URI",
        "ENABLE_SPEECH_EMBEDDING",
        "ENABLE_COMMENT_EMBEDDING",
        "MODEL2_CTX_FRAMES",
    ):
        assert key in env_map
    assert env_map["IMAGES_PER_FRAME"] == "1"
    assert env_map["ENCODER_MODE"] == "mock"
    assert env_map["MODEL2_MODE"] == "mock"
    assert env_map["TEXT_ENCODER_MODE"] == "mock"
    assert env_map["MODEL2_CTX_FRAMES"] == "12"

    for valid_ipf in (1, 3, 5):
        assert Settings(_env_file=None, images_per_frame=valid_ipf).images_per_frame == valid_ipf
    for bad_ipf in (0, 6):
        with pytest.raises(ValidationError):
            Settings(_env_file=None, images_per_frame=bad_ipf)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, text_encoder_mode="invalid")
    with pytest.raises(ValidationError):
        Settings(_env_file=None, model2_ctx_frames=0)


def test_ac2_storage_keys_and_active_components() -> None:
    assert "text_encoder" in storage.MODEL_ACTIVE_COMPONENTS
    assert storage.model_active_key("text_encoder", "phobert.onnx") == "models/active/text_encoder/phobert.onnx"

    assert hasattr(storage, "features_speech_parquet_key")
    expected_speech_key = f"features/{SESSION_ID}/speech_000004_000005.parquet"
    assert storage.features_speech_parquet_key(SESSION_ID, 4, 5) == expected_speech_key
    for bad_args in [("not-a-uuid", 0, 1), (SESSION_ID, -1, 1), (SESSION_ID, 5, 4)]:
        with pytest.raises(ValueError):
            storage.features_speech_parquet_key(*bad_args)

    assert hasattr(storage, "frame_sample_entry_name")
    assert storage.frame_sample_entry_name(4, 0, 1) == "frame_000004.jpg"
    assert storage.frame_sample_entry_name(4, 2, 3) == "frame_000004_2.jpg"
    for bad_args in [(-1, 0, 1), (4, 0, 0), (4, -1, 3), (4, 3, 3)]:
        with pytest.raises(ValueError):
            storage.frame_sample_entry_name(*bad_args)


def test_ac2_frames_ready_speech_artifact_uri_contract() -> None:
    base_ready = spark_ready(0)
    stt_event = [ev for ev in base_ready if ev.modality == "stt"][0]
    enc_event = [ev for ev in base_ready if ev.modality == "encode"][0]
    speech_uri = f"s3://{BUCKET}/{storage.features_speech_parquet_key(SPARK_SESSION, 0, 1)}"

    valid_stt = FramesReadyEvent.model_validate({**stt_event.model_dump(), "speech_artifact_uri": speech_uri})
    assert valid_stt.speech_artifact_uri == speech_uri

    # Rejected on encode modality even when status=OK
    with pytest.raises(ValidationError):
        FramesReadyEvent.model_validate({**enc_event.model_dump(), "speech_artifact_uri": speech_uri})

    # Rejected on stt DEGRADED
    with pytest.raises(ValidationError):
        FramesReadyEvent.model_validate({
            **stt_event.model_dump(),
            "status": "DEGRADED",
            "has_text": False,
            "artifact_uri": None,
            "speech_artifact_uri": speech_uri,
        })

    # Rejected on invalid S3 URI
    with pytest.raises(ValidationError):
        FramesReadyEvent.model_validate({**stt_event.model_dump(), "speech_artifact_uri": "http://bad/speech.parquet"})


def test_ac2_inference_constants_and_dto_backward_compatibility() -> None:
    assert inference.MODEL2_BRANCHES == ("vision", "speech", "audio", "comment", "events")
    assert inference.AUDIO_STAT_DIM == 7
    assert inference.AUDIO_FEATURE_DIM == 8
    assert inference.EVENTS_FEATURE_DIM == 8

    schemas = public_module("serving.model_service.schemas")
    for name in ("EncodeTextRequest", "EncodeTextResponse", "TextEncoder"):
        assert name in schemas.__all__

    # Legacy payloads without new fields must still validate
    enc_req = EncodeRequest.model_validate({
        "session_id": SESSION_ID,
        "segment_index": 0,
        "frames_tar_uri": f"s3://{BUCKET}/sessions/{SESSION_ID}/frames/seg_00000_frames.tar",
        "audio_flac_uri": f"s3://{BUCKET}/sessions/{SESSION_ID}/audio/seg_00000.flac",
        "frames": [{"frame_index": 0, "frame_entry": "frame_000000.jpg"}],
    })
    assert enc_req.session_id == SESSION_ID

    enc_resp = EncodeResponse.model_validate({
        "session_id": SESSION_ID,
        "model_version": "siglip-base-patch16-224",
        "artifact_uri": f"{FEATURE_URI}frames_000000_000000.parquet",
        "has_image_flags": [True],
        "inference_latency_ms": 10,
    })
    assert enc_resp.has_image_flags == [True]

    m2_req = Model2PredictRequest.model_validate(detector_payload())
    assert len(m2_req.frames) == 1

    legacy_manifest = schemas.ModelArtifactConfig.model_validate({
        "model_version": "legacy-v1",
        "model_format": "onnx",
        "artifact_filename": "model2.onnx",
        "window_segments": 64,
        "window_stride": 32,
        "tokenizer_or_encoder": "embedded",
        "requires_word_segmentation": False,
    })
    assert legacy_manifest.model_version == "legacy-v1"

    ext_manifest = schemas.ModelArtifactConfig.model_validate(_five_branch_manifest(b"abc"))
    assert ext_manifest.tokenizer_or_encoder == "external_feature_store"
    assert ext_manifest.ctx_frames == 12

    # EncodeTextRequest single-fault validation
    EncodeTextReq = inference.EncodeTextRequest
    valid_text_req = {
        "session_id": SESSION_ID,
        "segment_index": 0,
        "frames": [{"frame_index": 0, "text": "chot don"}],
    }
    assert EncodeTextReq.model_validate(valid_text_req).segment_index == 0
    for field, bad_val in [
        ("session_id", "bad-uuid"),
        ("segment_index", -1),
        ("frames", []),
        ("frames", [{"frame_index": -1, "text": "x"}]),
    ]:
        bad = dict(valid_text_req)
        bad[field] = bad_val
        with pytest.raises(ValidationError):
            EncodeTextReq.model_validate(bad)

    # Single-fault validation on new EncodeRequest and Model2FrameInput vector fields
    base_enc = {
        "session_id": SESSION_ID,
        "segment_index": 0,
        "frames_tar_uri": f"s3://{BUCKET}/sessions/{SESSION_ID}/frames/seg_00000_frames.tar",
        "audio_flac_uri": f"s3://{BUCKET}/sessions/{SESSION_ID}/audio/seg_00000.flac",
        "frames": [{"frame_index": 0, "frame_entry": "frame_000000.jpg"}],
    }
    for field, bad_val in [("actual_start_sec", -0.1), ("audio_overlap_sec", -0.1)]:
        with pytest.raises(ValidationError):
            EncodeRequest.model_validate({**base_enc, field: bad_val})

    base_m2_frame = detector_frame(0)
    for field, bad_val in [("audio_features_z", [0.1] * 7), ("events_features_z", [0.1] * 9)]:
        with pytest.raises(ValidationError):
            inference.Model2FrameInput.model_validate({**base_m2_frame, field: bad_val})


# ===========================================================================
# AC 3: Flexible IMAGES_PER_FRAME Collection, Averaging & VLM Keyframes
# ===========================================================================


def test_ac3_extract_frame_tar_images_per_frame_3_and_1_timestamps(tmp_path: Path) -> None:
    recorder_mod = public_module("serving.collector.recorder")
    seg_ts = tmp_path / "seg_00000.ts"
    _ffmpeg_three_band_ts(seg_ts)

    tar3 = tmp_path / "frames_3.tar"
    entries3 = recorder_mod.extract_frame_tar(
        seg_ts, tar3, [0, 1], actual_start_sec=0.0, actual_end_sec=10.0, frame_sec=5, images_per_frame=3,
    )
    expected_names = [
        "frame_000000_0.jpg",
        "frame_000000_1.jpg",
        "frame_000000_2.jpg",
        "frame_000001_0.jpg",
        "frame_000001_1.jpg",
        "frame_000001_2.jpg",
    ]
    assert [name for _, name in entries3] == expected_names
    with tarfile.open(tar3, "r:*") as tf:
        assert [m.name for m in tf.getmembers() if m.isfile()] == expected_names
        # Verify sampling timestamps: 0.83s (R), 2.5s (R), 4.17s (G), 5.83s (G), 7.5s (B), 9.17s (B)
        means = {}
        for name in expected_names:
            raw = tf.extractfile(name).read()
            arr = np.asarray(Image.open(io.BytesIO(raw)).convert("RGB"))
            means[name] = arr.mean(axis=(0, 1))
        assert np.argmax(means["frame_000000_0.jpg"]) == 0
        assert np.argmax(means["frame_000000_1.jpg"]) == 0
        assert np.argmax(means["frame_000000_2.jpg"]) == 1
        assert np.argmax(means["frame_000001_0.jpg"]) == 1
        assert np.argmax(means["frame_000001_1.jpg"]) == 2
        assert np.argmax(means["frame_000001_2.jpg"]) == 2

    tar1 = tmp_path / "frames_1.tar"
    entries1 = recorder_mod.extract_frame_tar(
        seg_ts, tar1, [0, 1], actual_start_sec=0.0, actual_end_sec=10.0, frame_sec=5, images_per_frame=1,
    )
    assert [name for _, name in entries1] == ["frame_000000.jpg", "frame_000001.jpg"]


def test_ac3_encoder_averages_multi_sample_frames_without_l2_normalization(tmp_path: Path) -> None:
    colors = ["red", "green", "blue"]
    single_vecs = []
    settings = configured_settings(tmp_path)
    for color in colors:
        store = MemoryS3()
        payload = encode_payload(store, entries={"frame_000000.jpg": jpeg_bytes(color)})
        payload["frames"] = [{"frame_index": 0, "frame_entry": "frame_000000.jpg"}]
        with service_client(settings, store) as client:
            resp = client.post("/v1/encode", json=payload)
        assert resp.status_code == 200, resp.text
        vec_list = parquet_rows(store, resp.json()["artifact_uri"])["image_vector"].to_pylist()[0]
        vec = np.asarray(vec_list, dtype=np.float32)
        assert vec.shape == (768,) and np.all(np.isfinite(vec))
        single_vecs.append(vec)

    multi_store = MemoryS3()
    multi_entries = {f"frame_000000_{i}.jpg": jpeg_bytes(c) for i, c in enumerate(colors)}
    multi_payload = encode_payload(multi_store, entries=multi_entries)
    multi_payload["frames"] = [{"frame_index": 0, "frame_entry": "frame_000000_0.jpg"}]

    with service_client(settings, multi_store) as client:
        http_resp = client.post("/v1/encode", json=multi_payload)
    assert http_resp.status_code == 200, http_resp.text
    http_vec = np.asarray(
        parquet_rows(multi_store, http_resp.json()["artifact_uri"])["image_vector"].to_pylist()[0], dtype=np.float32,
    )
    expected_avg = np.mean(single_vecs, axis=0).astype(np.float16).astype(np.float32)
    np.testing.assert_allclose(http_vec, expected_avg, atol=2e-2, rtol=0)
    assert abs(float(np.linalg.norm(http_vec)) - 1.0) > 1e-3

    # Entrypoint parity with EmbeddedModelServiceClient
    emb_store = MemoryS3()
    emb_payload = encode_payload(emb_store, entries=multi_entries)
    emb_payload["frames"] = [{"frame_index": 0, "frame_entry": "frame_000000_0.jpg"}]
    embedded_client = spark_api("model_client", "EmbeddedModelServiceClient")(settings=settings, s3_client=emb_store)
    emb_resp = embedded_client.encode(EncodeRequest.model_validate(emb_payload))
    emb_vec_list = parquet_rows(emb_store, emb_resp.artifact_uri)["image_vector"].to_pylist()[0]
    emb_vec = np.asarray(emb_vec_list, dtype=np.float32)
    np.testing.assert_array_equal(emb_vec, http_vec)


def test_ac3_vlm_keyframes_prefers_single_sample_and_falls_back_to_middle_sample() -> None:
    keyframes_mod = public_module("serving.vlm_worker.keyframes")
    store = MemoryS3()
    tar_uri = f"s3://{BUCKET}/sessions/{SESSION_ID}/frames/seg_00000_frames.tar"
    store.objects[BUCKET, f"sessions/{SESSION_ID}/frames/seg_00000_frames.tar"] = _tar_from_entries({
        "frame_000000.jpg": b"single-0",
        "frame_000000_0.jpg": b"multi-0-0",
        "frame_000000_1.jpg": b"multi-0-1",
        "frame_000001_0.jpg": b"multi-1-0",
        "frame_000001_1.jpg": b"multi-1-1",
        "frame_000001_2.jpg": b"multi-1-2",
        "frame_000002_0.jpg": b"multi-2-0",
        "frame_000002_2.jpg": b"multi-2-2",
        "../evil.jpg": b"bad",
    })
    extracted = keyframes_mod.extract_keyframes_from_tars(store, [tar_uri], target_frame_indices=[0, 1, 2])
    assert extracted[0] == b"single-0"
    assert extracted[1] == b"multi-1-1"
    assert extracted[2] in {b"multi-2-0", b"multi-2-2"}


# ===========================================================================
# AC 4: Pure-NumPy Per-5s Acoustic Stats & Parquet Schema
# ===========================================================================


def test_ac4_acoustic_stats_strips_overlap_and_distinguishes_silence_vs_200hz_sine(tmp_path: Path) -> None:
    flac_path = tmp_path / "overlap_silence_sine.flac"
    _ffmpeg_overlap_silence_sine_flac(flac_path)

    store = MemoryS3()
    payload = encode_payload(store)
    audio_key = f"sessions/{SESSION_ID}/audio/seg_00000.flac"
    store.objects[BUCKET, audio_key] = flac_path.read_bytes()
    payload["actual_start_sec"] = 0.0
    payload["audio_overlap_sec"] = 2.0

    with service_client(configured_settings(tmp_path), store) as client:
        resp = client.post("/v1/encode", json=payload)
    assert resp.status_code == 200, resp.text

    table = parquet_rows(store, resp.json()["artifact_uri"])
    assert table.column_names == [
        "frame_index",
        "has_image",
        "image_vector",
        "has_audio",
        "audio_stats",
        "audio_vector",
        "has_comment",
        "comment_vector",
    ]
    assert table.schema.field("audio_stats").type == pa.list_(pa.float32(), 7)
    assert table.schema.field("image_vector").type == pa.list_(pa.float16(), 768)
    assert table.schema.field("comment_vector").type == pa.list_(pa.float16(), 768)

    rows = table.to_pylist()
    assert rows[0]["has_audio"] is True and rows[1]["has_audio"] is True
    # [db_mean, db_max, db_std, f0_mean, f0_std, silence_ratio, spectral_centroid_mean]
    silent_stats = np.asarray(rows[0]["audio_stats"], dtype=np.float32)
    sine_stats = np.asarray(rows[1]["audio_stats"], dtype=np.float32)
    assert np.all(np.isfinite(silent_stats)) and np.all(np.isfinite(sine_stats))

    # Overlap [0..2s) 350Hz was stripped -> frame 0 is pure silence
    assert silent_stats[5] > 0.8
    assert silent_stats[0] < -50.0
    assert silent_stats[3] == pytest.approx(0.0, abs=1e-3)

    # Frame 1 is 200Hz sine
    assert 190.0 <= sine_stats[3] <= 210.0
    assert sine_stats[5] < 0.2
    assert sine_stats[0] > -20.0
    assert 150.0 <= sine_stats[6] <= 300.0


def test_ac4_mock_encoder_falls_back_deterministically_on_non_audio_bytes(tmp_path: Path) -> None:
    results = []
    settings = configured_settings(tmp_path)
    for _ in range(2):
        store = MemoryS3()
        payload = encode_payload(store)
        store.objects[BUCKET, f"sessions/{SESSION_ID}/audio/seg_00000.flac"] = b"not-a-real-flac"
        with service_client(settings, store) as client:
            resp = client.post("/v1/encode", json=payload)
        assert resp.status_code == 200, resp.text
        rows = parquet_rows(store, resp.json()["artifact_uri"]).to_pylist()
        for row in rows:
            stats = np.asarray(row["audio_stats"], dtype=np.float32)
            assert stats.shape == (7,) and np.all(np.isfinite(stats))
        results.append(rows)
    assert results[0] == results[1]


# ===========================================================================
# AC 5: Comment & Speech Text Embedding + Privacy + Toggle Degradation
# ===========================================================================


def test_ac5_encode_comment_embeddings_reads_all_comments_packs_chunks_and_respects_toggle(tmp_path: Path) -> None:
    events_key = f"sessions/{SESSION_ID}/events/seg_00000.jsonl"
    events_uri = f"s3://{BUCKET}/{events_key}"
    # 7 non-empty comments + 1 blank + 1 truncated trailing line in frame 0; none in frame 1
    lines = [
        json.dumps({"event_type": "comment", "elapsed_sec": 0.5, "data": {"comment": f"binh luan {i}"}})
        for i in range(7)
    ]
    lines.append(json.dumps({"event_type": "comment", "elapsed_sec": 1.0, "data": {"comment": "   "}}))
    lines.append('{"event_type": "comment", "truncated": ')

    store_on = MemoryS3()
    payload_on = encode_payload(store_on)
    store_on.objects[BUCKET, events_key] = "\n".join(lines).encode("utf-8")
    payload_on.update({"events_jsonl_uri": events_uri, "enable_comment_embedding": True, "actual_start_sec": 0.0})

    # Separate 7-comment fixture matching all non-empty comments (COMMENT_V=2)
    store_all7 = MemoryS3()
    payload_all7 = encode_payload(store_all7)
    store_all7.objects[BUCKET, events_key] = "\n".join(
        json.dumps({"type": "comment", "event_sec": 1.5, "data": {"comment": f"binh luan {i}"}})
        for i in range(7)
    ).encode("utf-8")
    payload_all7.update({"events_jsonl_uri": events_uri, "enable_comment_embedding": True, "actual_start_sec": 0.0})

    # Separate 5-comment fixture to verify last-5 truncation is removed
    store_last5 = MemoryS3()
    payload_last5 = encode_payload(store_last5)
    store_last5.objects[BUCKET, events_key] = "\n".join(
        json.dumps({"type": "comment", "event_sec": 1.5, "data": {"comment": f"binh luan {i}"}})
        for i in range(2, 7)
    ).encode("utf-8")
    payload_last5.update({"events_jsonl_uri": events_uri, "enable_comment_embedding": True, "actual_start_sec": 0.0})

    settings = configured_settings(tmp_path)
    with (
        service_client(settings, store_on) as c_on,
        service_client(settings, store_all7) as c_all7,
        service_client(settings, store_last5) as c_last5,
    ):
        r_on = c_on.post("/v1/encode", json=payload_on)
        r_all7 = c_all7.post("/v1/encode", json=payload_all7)
        r_last5 = c_last5.post("/v1/encode", json=payload_last5)
    assert r_on.status_code == 200 and r_all7.status_code == 200 and r_last5.status_code == 200
    assert "binh luan" not in r_on.text

    rows_on = parquet_rows(store_on, r_on.json()["artifact_uri"]).to_pylist()
    rows_all7 = parquet_rows(store_all7, r_all7.json()["artifact_uri"]).to_pylist()
    rows_last5 = parquet_rows(store_last5, r_last5.json()["artifact_uri"]).to_pylist()
    assert [r["has_comment"] for r in rows_on] == [True, False]
    assert rows_on[0]["comment_vector"] == rows_all7[0]["comment_vector"]
    assert rows_on[0]["comment_vector"] != rows_last5[0]["comment_vector"]
    assert any(v != 0.0 for v in rows_on[0]["comment_vector"])
    assert rows_on[1]["comment_vector"] == [0.0] * 768

    # Multi-chunk packing + mean-pooling when frame comments exceed token budget
    encoders_mod = public_module("serving.model_service.encoders")
    chunks = encoders_mod.pack_comments(["a", "b", "c", "d"], [120, 120, 120, 300], 254)
    assert chunks == ["a b", "c", "d"]

    text_encoder = encoders_mod.MockTextEncoder(settings, MemoryS3())
    c1 = " ".join(f"w{i}" for i in range(150))
    c2 = " ".join(f"x{i}" for i in range(150))
    pooled_vecs, pooled_flags = text_encoder.encode_comment_lists([[c1, c2], []], max_length=256)
    chunk_vecs, _ = text_encoder.encode_texts([c1, c2], max_length=256)
    expected_pooled = np.mean(chunk_vecs.astype(np.float32), axis=0).astype(np.float16)
    assert pooled_flags == [True, False]
    np.testing.assert_array_equal(pooled_vecs[0], expected_pooled)
    np.testing.assert_array_equal(pooled_vecs[1], np.zeros(768, dtype=np.float16))

    # Toggle disabled skips comment embedding cleanly
    store_off = MemoryS3()
    payload_off = encode_payload(store_off)
    store_off.objects[BUCKET, events_key] = "\n".join(lines).encode("utf-8")
    payload_off.update({"events_jsonl_uri": events_uri, "enable_comment_embedding": False})
    with service_client(settings, store_off) as c_off:
        r_off = c_off.post("/v1/encode", json=payload_off)
    assert r_off.status_code == 200, r_off.text
    rows_off = parquet_rows(store_off, r_off.json()["artifact_uri"]).to_pylist()
    assert [r["has_comment"] for r in rows_off] == [False, False]
    assert all(r["comment_vector"] == [0.0] * 768 for r in rows_off)

    # Traversal URI rejected before any S3 read
    bad_store = MemoryS3()
    bad_payload = encode_payload(bad_store)
    bad_payload["events_jsonl_uri"] = f"s3://{BUCKET}/sessions/../secret.jsonl"
    with service_client(settings, bad_store) as c_bad:
        r_bad = c_bad.post("/v1/encode", json=bad_payload)
    assert r_bad.status_code == 422
    assert bad_store.read_keys == []


def test_ac5_encode_text_endpoint_clients_and_immutable_speech_parquet(tmp_path: Path) -> None:
    settings = configured_settings(tmp_path)
    store = MemoryS3()
    req_payload = {
        "session_id": SESSION_ID,
        "segment_index": 0,
        "frames": [
            {"frame_index": 0, "text": "Chốt đơn 99k ngay hôm nay"},
            {"frame_index": 1, "text": "   "},
        ],
    }

    with service_client(settings, store) as client:
        first = client.post("/v1/encode-text", json=req_payload)
        assert first.status_code == 200, first.text
        parsed = inference.EncodeTextResponse.model_validate(first.json())
        assert parsed.artifact_uri == f"{FEATURE_URI}speech_000000_000001.parquet"
        assert parsed.has_speech_flags == [True, False]
        key = parsed.artifact_uri.removeprefix(f"s3://{BUCKET}/")
        original_bytes = store.objects[BUCKET, key]

        # Idempotent IfNoneMatch="*": different retry payload must not overwrite immutable Parquet
        retry_payload = {
            **req_payload,
            "frames": [{"frame_index": 0, "text": "khac biet"}, {"frame_index": 1, "text": "co chu"}],
        }
        second = client.post("/v1/encode-text", json=retry_payload)
        assert second.status_code == 200, second.text
        assert store.objects[BUCKET, key] == original_bytes

        # Single-fault 422 check
        bad = {**req_payload, "frames": []}
        assert client.post("/v1/encode-text", json=bad).status_code == 422

    table = parquet_rows(store, parsed.artifact_uri)
    assert table.column_names == ["frame_index", "has_speech", "speech_vector"]
    assert table.schema.field("speech_vector").type == pa.list_(pa.float16(), 768)
    rows = table.to_pylist()
    assert rows[0]["has_speech"] is True and any(v != 0.0 for v in rows[0]["speech_vector"])
    assert rows[1]["has_speech"] is False and rows[1]["speech_vector"] == [0.0] * 768

    # Entrypoint parity: HttpModelServiceClient & EmbeddedModelServiceClient
    def _http_handler(wire: httpx.Request) -> httpx.Response:
        assert wire.url.path == "/v1/encode-text"
        return httpx.Response(200, json=first.json())

    http_client = spark_api("model_client", "HttpModelServiceClient")(
        "http://model-service:8001", client=httpx.Client(transport=httpx.MockTransport(_http_handler)),
    )
    req_dto = inference.EncodeTextRequest.model_validate(req_payload)
    assert http_client.encode_text(req_dto).artifact_uri == parsed.artifact_uri

    emb_store = MemoryS3()
    emb_client = spark_api("model_client", "EmbeddedModelServiceClient")(settings=settings, s3_client=emb_store)
    emb_resp = emb_client.encode_text(req_dto)
    assert emb_resp.model_copy(update={"inference_latency_ms": 0}) == parsed.model_copy(
        update={"inference_latency_ms": 0},
    )
    assert emb_store.objects[BUCKET, key] == original_bytes


# ===========================================================================
# AC 6: 5-Branch Causal CTX=12 Predictor & Sliding-Window Batching
# ===========================================================================


def _install_fake_ort_predictor(
    monkeypatch: pytest.MonkeyPatch,
    *,
    fixed_score: float = 0.70,
) -> list[dict[str, np.ndarray]]:
    """Capture every batched InferenceSession.run call for 5-branch ONNX predictor tests."""
    captured: list[dict[str, np.ndarray]] = []

    class _Session:
        def __init__(self, path: str, providers: list[str] | None = None) -> None:
            self.path = path
            self.providers = providers

        def get_inputs(self) -> list[SimpleNamespace]:
            return [
                SimpleNamespace(name=name)
                for name in ("vision", "speech", "audio", "comment", "events", "missing_flags")
            ]

        def get_outputs(self) -> list[SimpleNamespace]:
            return [SimpleNamespace(name="scores")]

        def run(self, _out: object, feed: dict[str, np.ndarray]) -> list[np.ndarray]:
            captured.append({k: v.copy() for k, v in feed.items()})
            batch, seq_len = feed["vision"].shape[:2]
            scores = np.full((batch, seq_len), fixed_score, dtype=np.float32)
            return [scores]

    ort_mod = ModuleType("onnxruntime")
    ort_mod.InferenceSession = _Session
    monkeypatch.setitem(sys.modules, "onnxruntime", ort_mod)
    return captured


def test_ac6_onnx_5branch_sliding_window_batching_and_threshold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _install_fake_ort_predictor(monkeypatch, fixed_score=0.70)
    artifact = tmp_path / "model2.onnx"
    artifact_bytes = b"onnx-5branch-artifact"
    artifact.write_bytes(artifact_bytes)
    artifact.with_name("config.json").write_text(
        json.dumps(_five_branch_manifest(artifact_bytes, threshold=0.72)), encoding="utf-8",
    )

    store = MemoryS3()
    _seed_five_branch_feature_store(store, count=14)
    settings = configured_settings(
        tmp_path,
        model2_mode="onnx",
        model2_artifact_uri=str(artifact),
        highlight_seed_threshold=0.5,
    )
    predictor = public_module("serving.model_service").create_model2_predictor(settings, s3_client=store)

    def _frame(i: int) -> dict[str, object]:
        return {
            **detector_frame(i),
            "audio_features_z": [0.1] * 8,
            "events_features_z": [0.2] * 8,
        }

    req = Model2PredictRequest.model_validate({
        "session_id": SESSION_ID,
        "features_uri": FEATURE_URI,
        "context_frames": [_frame(i) for i in range(10)],
        "frames": [_frame(13), _frame(10), _frame(11), _frame(12)],
    })
    resp = predictor.predict(req)
    assert [p.frame_index for p in resp.predictions] == [13, 10, 11, 12]
    assert all(p.score == pytest.approx(0.70, abs=1e-5) for p in resp.predictions)
    # manifest.threshold=0.72 overrides settings.highlight_seed_threshold=0.5
    assert all(p.is_positive is False for p in resp.predictions)

    # Grouped by window length T: T=11 (B=1 for frame 10) and T=12 (B=3 for frames 11, 12, 13)
    batch_shapes = sorted((call["vision"].shape[0], call["vision"].shape[1]) for call in captured)
    assert batch_shapes == [(1, 11), (3, 12)]

    # Fallback to settings.highlight_seed_threshold when manifest.threshold is None
    artifact.with_name("config.json").write_text(
        json.dumps(_five_branch_manifest(artifact_bytes, threshold=None)), encoding="utf-8",
    )
    fallback_predictor = public_module("serving.model_service").create_model2_predictor(settings, s3_client=store)
    fallback_resp = fallback_predictor.predict(req)
    assert all(p.is_positive is True for p in fallback_resp.predictions)

    # Entrypoint parity: HTTP POST /v1/model2/predict & EmbeddedModelServiceClient.predict_model2
    with service_client(settings, store) as client:
        http_resp = client.post("/v1/model2/predict", json=req.model_dump())
    assert http_resp.status_code == 200, http_resp.text
    http_parsed = Model2PredictResponse.model_validate(http_resp.json())
    assert [p.model_dump() for p in http_parsed.predictions] == [p.model_dump() for p in fallback_resp.predictions]

    emb_client = spark_api("model_client", "EmbeddedModelServiceClient")(settings=settings, s3_client=store)
    emb_resp = emb_client.predict_model2(req)
    assert [p.model_dump() for p in emb_resp.predictions] == [p.model_dump() for p in fallback_resp.predictions]


@pytest.mark.parametrize(
    ("fault_case", "branch_idx"),
    [
        ("vision_missing", 0),
        ("speech_missing", 1),
        ("speech_disabled", 1),
        ("audio_missing", 2),
        ("comment_missing", 3),
        ("comment_disabled", 3),
        ("events_missing", 4),
    ],
)
def test_ac6_onnx_5branch_missing_flags_zeroing_and_toggles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault_case: str, branch_idx: int,
) -> None:
    captured = _install_fake_ort_predictor(monkeypatch, fixed_score=0.80)
    artifact = tmp_path / "model2.onnx"
    artifact_bytes = b"onnx-5branch-artifact"
    artifact.write_bytes(artifact_bytes)
    artifact.with_name("config.json").write_text(json.dumps(_five_branch_manifest(artifact_bytes)), encoding="utf-8")

    store = MemoryS3()
    _seed_five_branch_feature_store(
        store,
        count=3,
        missing_vision={1} if fault_case == "vision_missing" else frozenset(),
        missing_speech={1} if fault_case == "speech_missing" else frozenset(),
        missing_comment={1} if fault_case == "comment_missing" else frozenset(),
    )
    settings = configured_settings(
        tmp_path,
        model2_mode="onnx",
        model2_artifact_uri=str(artifact),
        enable_speech_embedding=(fault_case != "speech_disabled"),
        enable_comment_embedding=(fault_case != "comment_disabled"),
    )
    predictor = public_module("serving.model_service").create_model2_predictor(settings, s3_client=store)

    frame_overrides: dict[str, object] = {}
    if fault_case == "vision_missing":
        frame_overrides["has_image"] = False
    elif fault_case == "speech_missing":
        frame_overrides["has_text"] = False
    elif fault_case == "audio_missing":
        frame_overrides["has_audio"] = False
    elif fault_case == "events_missing":
        frame_overrides["has_chat"] = False

    req = Model2PredictRequest.model_validate({
        "session_id": SESSION_ID,
        "features_uri": FEATURE_URI,
        "frames": [
            {**detector_frame(1), **frame_overrides, "audio_features_z": [0.5] * 8, "events_features_z": [0.6] * 8},
        ],
    })
    predictor.predict(req)
    assert len(captured) == 1
    feed = captured[0]
    flags = feed["missing_flags"][0, -1]
    branch_name = inference.MODEL2_BRANCHES[branch_idx]
    assert flags[branch_idx] == pytest.approx(1.0)
    np.testing.assert_array_equal(feed[branch_name][0, -1], np.zeros_like(feed[branch_name][0, -1]))
    for sibling_idx, sibling_name in enumerate(inference.MODEL2_BRANCHES):
        if sibling_idx != branch_idx:
            assert flags[sibling_idx] == pytest.approx(0.0)
            assert np.any(feed[sibling_name][0, -1] != 0.0)


def test_ac6_mock_model2_compatible_with_context_frames_and_new_fields(tmp_path: Path) -> None:
    settings = configured_settings(tmp_path)
    payload = {
        "session_id": SESSION_ID,
        "features_uri": FEATURE_URI,
        "context_frames": [{**detector_frame(0), "audio_features_z": [0.0] * 8, "events_features_z": [0.0] * 8}],
        "frames": [{**detector_frame(1), "audio_features_z": [0.5] * 8, "events_features_z": [0.5] * 8}],
    }
    with service_client(settings, MemoryS3()) as client:
        resp = client.post("/v1/model2/predict", json=payload)
    assert resp.status_code == 200, resp.text
    parsed = Model2PredictResponse.model_validate(resp.json())
    assert [p.frame_index for p in parsed.predictions] == [1]


# ===========================================================================
# AC 7: Spark Tier 0B Fan-Out & Stateful Pipeline 1 Causal Features
# ===========================================================================


def test_ac7_fanout_forwards_encode_fields_and_computes_speech_embeddings() -> None:
    event = spark_media(1)
    store = MemoryS3()
    store.objects[BUCKET, event.audio_flac_uri.split(f"{BUCKET}/")[1]] = b"synthetic-flac"
    speech = SparkSpeech([TranscriptSegment(start_sec=2.0, end_sec=5.0, text="Chot don ngay ao cotton 99k")])

    class _TrackingModels(SparkModels):
        def __init__(self) -> None:
            super().__init__()
            self.encode_text_requests: list[inference.EncodeTextRequest] = []

        def encode_text(self, request: inference.EncodeTextRequest) -> inference.EncodeTextResponse:
            self.encode_text_requests.append(request)
            return inference.EncodeTextResponse(
                session_id=request.session_id,
                model_version="phobert-mock",
                artifact_uri=spark_uri(storage.features_speech_parquet_key(SPARK_SESSION, 2, 3)),
                has_speech_flags=[bool(f.text.strip()) for f in request.frames],
                inference_latency_ms=4,
            )

    models_on = _TrackingModels()
    res_on = spark_api("feature_fanout", "process_media_segment")(
        event,
        settings=spark_settings().model_copy(update={"enable_speech_embedding": True}),
        stt_provider=speech,
        model_client=models_on,
        s3_client=store,
    )
    assert len(models_on.encode_requests) == 1
    enc_req = models_on.encode_requests[0]
    assert enc_req.actual_start_sec == event.actual_start_sec
    assert enc_req.audio_overlap_sec == event.audio_overlap_sec
    assert enc_req.events_jsonl_uri == event.events_jsonl_uri
    assert len(models_on.encode_text_requests) == 1
    stt_ready = [e for e in res_on.frames_ready_events if e.modality == "stt"][0]
    assert stt_ready.status == "OK" and stt_ready.speech_artifact_uri is not None

    # Toggle disabled: encode_text skipped and speech_artifact_uri is None
    models_off = _TrackingModels()
    res_off = spark_api("feature_fanout", "process_media_segment")(
        event,
        settings=spark_settings().model_copy(update={"enable_speech_embedding": False}),
        stt_provider=speech,
        model_client=models_off,
        s3_client=store,
    )
    assert models_off.encode_text_requests == []
    assert [e for e in res_off.frames_ready_events if e.modality == "stt"][0].speech_artifact_uri is None

    # Clean degradation when encode_text fails: STT remains OK with speech_artifact_uri=None
    err_cls = spark_api("model_client", "ModelClientError")

    class _FailingTextModels(_TrackingModels):
        def encode_text(self, request: inference.EncodeTextRequest) -> inference.EncodeTextResponse:
            raise err_cls("text encoder unavailable", status_code=503, retryable=True)

    res_deg = spark_api("feature_fanout", "process_media_segment")(
        event,
        settings=spark_settings().model_copy(update={"enable_speech_embedding": True}),
        stt_provider=speech,
        model_client=_FailingTextModels(),
        s3_client=store,
    )
    stt_deg = [e for e in res_deg.frames_ready_events if e.modality == "stt"][0]
    assert stt_deg.status == "OK" and stt_deg.speech_artifact_uri is None


def test_ac7_load_segment_features_and_causal_8col_features_and_context_window() -> None:
    decoder_mod = spark_api("interval_decoder", "SessionStreamState").__module__
    decoder = public_module(decoder_mod)
    assert len(decoder.EVENTS_FEATURE_NAMES) == 8
    assert len(decoder.AUDIO_FEATURE_NAMES) == 8

    # Positional 2-arg SegmentFeaturePayload compatibility
    legacy_payload = decoder.SegmentFeaturePayload({}, [])
    assert legacy_payload.frame_vectors == {}

    store = MemoryS3()
    frame_schema = pa.schema([
        ("frame_index", pa.int64()),
        ("has_image", pa.bool_()),
        ("image_vector", pa.list_(pa.float16(), 768)),
        ("has_audio", pa.bool_()),
        ("audio_stats", pa.list_(pa.float32(), 7)),
        ("audio_vector", pa.list_(pa.float16())),
        ("has_comment", pa.bool_()),
        ("comment_vector", pa.list_(pa.float16(), 768)),
    ])
    speech_schema = pa.schema([
        ("frame_index", pa.int64()),
        ("has_speech", pa.bool_()),
        ("speech_vector", pa.list_(pa.float16(), 768)),
    ])
    loader_fn = spark_api("streaming_job", "_load_segment_features")

    def _loader(stt_ev: FramesReadyEvent | None, enc_ev: FramesReadyEvent | None):
        seg_idx = (stt_ev or enc_ev).segment_index
        f0, f1 = seg_idx * 2, seg_idx * 2 + 1
        f_buf = io.BytesIO()
        pq.write_table(
            pa.Table.from_pylist([
                {
                    "frame_index": f,
                    "has_image": True,
                    "image_vector": [0.1] * 768,
                    "has_audio": True,
                    "audio_stats": [-30.0 + f, -10.0, 2.0, 180.0, 4.0, 0.2, 220.0],
                    "audio_vector": [0.0, 0.0],
                    "has_comment": True,
                    "comment_vector": [0.2] * 768,
                }
                for f in (f0, f1)
            ], schema=frame_schema),
            f_buf,
        )
        store.objects[BUCKET, storage.features_frames_parquet_key(SPARK_SESSION, f0, f1)] = f_buf.getvalue()

        s_buf = io.BytesIO()
        pq.write_table(
            pa.Table.from_pylist([
                {"frame_index": f, "has_speech": True, "speech_vector": [0.3] * 768}
                for f in (f0, f1)
            ], schema=speech_schema),
            s_buf,
        )
        store.objects[BUCKET, storage.features_speech_parquet_key(SPARK_SESSION, f0, f1)] = s_buf.getvalue()

        t_seg = TranscriptSegment(start_sec=seg_idx * 10.0, end_sec=seg_idx * 10.0 + 4.0, text="ao thun cotton 99k")
        store.objects[BUCKET, storage.features_segments_jsonl_key(SPARK_SESSION, seg_idx)] = (
            json.dumps(t_seg.model_dump()) + "\n"
        ).encode("utf-8")

        if stt_ev is not None and stt_ev.status == "OK":
            stt_ev = stt_ev.model_copy(
                update={"speech_artifact_uri": spark_uri(storage.features_speech_parquet_key(SPARK_SESSION, f0, f1))},
            )
        return loader_fn(stt_ev, enc_ev, store=store)

    current = spark_state()
    models = SparkModels()
    for seg_idx in range(15):
        events = spark_ready(seg_idx, counts=[seg_idx + 1, seg_idx + 3])
        events = [
            ev.model_copy(
                update={"speech_artifact_uri": spark_uri(
                    storage.features_speech_parquet_key(SPARK_SESSION, seg_idx * 2, seg_idx * 2 + 1),
                )},
            )
            if ev.modality == "stt"
            else ev
            for ev in events
        ]
        spark_step(current, events, models=models, loader=_loader)

    last_req = models.predict_requests[-1]
    assert last_req.context_frames is not None
    assert len(last_req.context_frames) == 11
    assert [f.frame_index for f in last_req.context_frames] == list(range(17, 28))
    assert [f.frame_index for f in last_req.frames] == [28, 29]
    for frame in last_req.frames:
        assert len(frame.events_features_z) == 8
        assert len(frame.audio_features_z) == 8
        assert all(-5.0 <= v <= 5.0 and math.isfinite(v) for v in frame.events_features_z)
        assert all(-5.0 <= v <= 5.0 and math.isfinite(v) for v in frame.audio_features_z)
        assert frame.chat_counts_z


def test_ac7_checkpoint_roundtrip_legacy_migration_and_3h_memory_budget() -> None:
    current = spark_state()
    models = SparkModels()
    for seg_idx in range(8):
        spark_step(current, spark_ready(seg_idx), models=models, loader=SparkFeatures())

    raw_json = current.to_json()
    payload = json.loads(raw_json)
    assert "last_viewer_count" in payload
    assert "events_zscore" in payload
    assert "audio_zscore" in payload
    assert any("model2_input" in entry for entry in payload["hot_frames"].values())

    # Roundtrip parity
    restored = spark_api("interval_decoder", "SessionStreamState").from_json(raw_json)
    direct_models, restored_models = SparkModels(), SparkModels()
    spark_step(current, spark_ready(8), models=direct_models, loader=SparkFeatures())
    spark_step(restored, spark_ready(8), models=restored_models, loader=SparkFeatures())
    assert restored_models.predict_requests[0].model_dump() == direct_models.predict_requests[0].model_dump()

    # Legacy checkpoint migration (missing Phase 7 fields)
    legacy_payload = json.loads(raw_json)
    for key in ("last_viewer_count", "events_zscore", "audio_zscore"):
        legacy_payload.pop(key, None)
    for entry in legacy_payload["hot_frames"].values():
        entry.pop("model2_input", None)
    legacy_restored = spark_api("interval_decoder", "SessionStreamState").from_json(json.dumps(legacy_payload))
    spark_step(legacy_restored, spark_ready(8), models=SparkModels(), loader=SparkFeatures())

    # 3-hour session (1080 segments) remains < 2 MB and <= 100 hot_frames
    long_state = spark_state()
    long_models = SparkModels()
    long_loader = SparkFeatures()
    for seg_idx in range(1080):
        spark_step(long_state, spark_ready(seg_idx, final=seg_idx == 1079), models=long_models, loader=long_loader)
        assert len(long_state.hot_frames) <= 100
    assert len(long_state.to_json().encode("utf-8")) < 2_000_000


# ===========================================================================
# AC 8: Health Contract, Compose Wiring & Fail-Closed TextEncoder
# ===========================================================================


def test_ac7_observe_inclusive_matches_causal_z_warmup_and_clipping() -> None:
    decoder_mod = spark_api("interval_decoder", "OnlineZScoreStats").__module__
    stats_cls = public_module(decoder_mod).OnlineZScoreStats

    values = np.array(
        [1.0, 2.0, 1.5, 3.0, 2.0, 2.5, 1.0, 0.5, 2.0, 1.5, 2.2, 1.8, 4.0, 3.5, 100.0, 2.0, 2.1, -100.0, 2.0, 2.2],
        dtype=np.float64,
    )
    warm = 12
    # Reference formula matching pipeline(1).py causal_z(x, warm=12)
    n = np.arange(1, len(values) + 1)
    m = np.cumsum(values) / n
    sd = np.sqrt(np.maximum(np.cumsum(values ** 2) / n - m ** 2, 0.0))
    ref = np.clip((values - m) / np.where(sd < 1e-6, 1.0, sd), -5.0, 5.0)
    ref[:warm] = 0.0

    stats = stats_cls()
    got = np.array([stats.observe_inclusive(float(v), warm=warm) for v in values], dtype=np.float64)
    assert np.all(got[:warm] == 0.0)
    np.testing.assert_allclose(got, ref, atol=1e-5, rtol=0.0)

    # Constant series (sd < 1e-6) must return 0.0 without exploding
    const_stats = stats_cls()
    const_got = [const_stats.observe_inclusive(7.5, warm=warm) for _ in range(20)]
    assert all(v == pytest.approx(0.0) for v in const_got)


def test_ac7_viewer_delta_cold_start_and_degraded_ws_has_comment() -> None:
    decoder = public_module(spark_api("interval_decoder", "SessionStreamState").__module__)
    current = spark_state()
    models = SparkModels()

    # 7 segments (14 frames) with viewer_count=0 initially, then first positive viewer_count=500 at frame 14, then 600
    for seg_idx in range(7):
        events = spark_ready(seg_idx, counts=[1, 1])
        patched = [
            ev.model_copy(update={
                "segment_metadata": ev.segment_metadata.model_copy(update={
                    "frames_5s": [f.model_copy(update={"viewer_count": 0}) for f in ev.segment_metadata.frames_5s],
                }),
            })
            for ev in events
        ]
        spark_step(current, patched, models=models, loader=SparkFeatures())

    # First 6 segments (frames 0..11) are in warm-up and have zeroed events_features_z
    for req in models.predict_requests[:6]:
        for frame in req.frames:
            assert all(v == 0.0 for v in frame.events_features_z)

    # Segment 7: frame 14 jumps 0 -> 500 (must NOT spike viewer_delta), frame 15 jumps 500 -> 600 (positive delta)
    events_7 = spark_ready(7, counts=[1, 1])
    patched_7 = [
        ev.model_copy(update={
            "segment_metadata": ev.segment_metadata.model_copy(update={
                "frames_5s": [
                    f.model_copy(update={"viewer_count": 500 if pos == 0 else 600})
                    for pos, f in enumerate(ev.segment_metadata.frames_5s)
                ],
            }),
        })
        for ev in events_7
    ]
    spark_step(current, patched_7, models=models, loader=SparkFeatures())
    frame_14, frame_15 = models.predict_requests[-1].frames
    viewer_delta_idx = decoder.EVENTS_FEATURE_NAMES.index("viewer_delta")
    assert frame_14.events_features_z[viewer_delta_idx] == pytest.approx(0.0)
    assert frame_15.events_features_z[viewer_delta_idx] > 0.0

    # WS DEGRADED segment forces has_comment=False even if feature store reports has_comment=True
    events_8 = spark_ready(8, counts=[2, 2])
    degraded_8 = [
        ev.model_copy(update={
            "segment_metadata": ev.segment_metadata.model_copy(update={"ws_status": "DEGRADED"}),
        })
        for ev in events_8
    ]

    def _loader_with_comment(_stt: FramesReadyEvent | None, _enc: FramesReadyEvent | None):
        return decoder.SegmentFeaturePayload(
            {16: (True, [0.1] * 768, True), 17: (True, [0.1] * 768, True)},
            [],
            audio_stats={16: [-25.0, -5.0, 2.0, 180.0, 5.0, 0.2, 250.0],
                         17: [-25.0, -5.0, 2.0, 180.0, 5.0, 0.2, 250.0]},
            has_comment={16: True, 17: True},
        )

    spark_step(current, degraded_8, models=models, loader=_loader_with_comment)
    for frame in models.predict_requests[-1].frames:
        assert frame.has_chat is False
        assert frame.has_comment is False


def test_ac8_health_keeps_exact_3_models_and_fails_closed_on_text_encoder_error(tmp_path: Path) -> None:
    with service_client(configured_settings(tmp_path), MemoryS3()) as client:
        ok_resp = client.get("/health")
    assert ok_resp.status_code == 200
    assert set(ok_resp.json()["models"]) == {"encoder", "model2", "expansion"}

    bad_settings = configured_settings(
        tmp_path,
        text_encoder_mode="onnx",
        text_encoder_artifact_uri=str(tmp_path / "missing_phobert.onnx"),
    )
    store = MemoryS3()
    encode_req = encode_payload(store)
    text_req = {"session_id": SESSION_ID, "segment_index": 0, "frames": [{"frame_index": 0, "text": "test"}]}
    with service_client(bad_settings, store) as client:
        assert client.get("/health").status_code == 503
        assert client.post("/v1/encode", json=encode_req).status_code == 503
        assert client.post("/v1/encode-text", json=text_req).status_code == 503
        assert client.post("/v1/model2/predict", json=detector_payload()).status_code == 503
        assert client.post(
            "/v1/expand",
            json={"session_id": SESSION_ID, "seed_frame": 0, "available_frames": 2, "total_frames": 2,
                  "features_uri": FEATURE_URI},
        ).status_code == 503


def test_ac8_compose_wiring_and_mem_limits_preserved() -> None:
    services = yaml.safe_load((ROOT / "serving" / "docker-compose.yml").read_text(encoding="utf-8"))["services"]
    assert "ENABLE_SPEECH_EMBEDDING" in services["feature-fanout"]["environment"]
    assert "MODEL2_CTX_FRAMES" in services["spark-streaming"]["environment"]
    assert "environment" not in services["model-service"]
    assert services["model-service"]["mem_limit"] == "1024m"


def test_exporter_infers_variable_arch_and_validates_drop_branches() -> None:
    exporter = _load_exporter_module()
    inferred_dim64 = exporter._infer_arch_from_state_dict({
        "pos": np.zeros((12, 64), dtype=np.float32),
        "tr.layers.0.linear1.weight": np.zeros((128, 64), dtype=np.float32),
    })
    assert inferred_dim64 == (64, 128, 12)
    assert exporter._infer_arch_from_state_dict({"valid_net": True}) == (256, 512, 12)

    # Canonical ordering regardless of input order, deduplicated
    assert exporter._parse_drop_branches("comment,vision,vision,speech,audio") == (
        "vision", "speech", "audio", "comment",
    )
    assert exporter._parse_drop_branches("") == ()
    with pytest.raises(ValueError, match="Unknown branch"):
        exporter._parse_drop_branches("vision,bogus")

    # _apply_drop_branches zeros dropped branches and forces their missing_flags column to 1.0
    xs = [np.full((2, 3, 4), 2.0, dtype=np.float32) for _ in range(5)]
    flags = np.zeros((2, 3, 5), dtype=np.float32)
    keep = np.array([[[0.0, 0.0, 0.0, 0.0, 1.0]]], dtype=np.float32)
    drop = 1.0 - keep
    masked_xs, masked_flags = exporter._apply_drop_branches(xs, flags, (0, 1, 2, 3), keep, drop)
    for idx in range(4):
        assert np.all(masked_xs[idx] == 0.0)
        assert np.all(masked_flags[:, :, idx] == 1.0)
    assert np.all(masked_xs[4] == 2.0)
    assert np.all(masked_flags[:, :, 4] == 0.0)
