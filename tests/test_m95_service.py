"""M9.5 manifest guardrails and opt-in local ONNX service smoke tests."""

import json
import math
import os
from pathlib import Path
from unittest.mock import Mock
from uuid import UUID

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from serving.common.config import Settings
from serving.model_service.app import create_app
from serving.model_service.predictors import OnnxHighlightPredictor
from serving.model_service.schemas import ModelArtifactConfig


def _manifest(**overrides):
    return {
        "model_version": "m95-r1-dev",
        "model_format": "onnx",
        "artifact_filename": "model.onnx",
        "window_segments": 64,
        "window_stride": 32,
        "tokenizer_or_encoder": "embedded",
        "requires_word_segmentation": False,
        **overrides,
    }


def test_manifest_extension_and_hash_are_optional():
    config = ModelArtifactConfig.model_validate(_manifest())
    assert config.onnx_extension is None
    assert config.artifact_sha256 is None


def test_manifest_accepts_hash_pinned_sentencepiece_onnx():
    config = ModelArtifactConfig.model_validate(_manifest(
        onnx_extension="sentencepiece", artifact_sha256="0123456789abcdef" * 4,
    ))
    assert config.onnx_extension == "sentencepiece"
    assert config.artifact_sha256 == "0123456789abcdef" * 4


@pytest.mark.parametrize("overrides", [
    {"onnx_extension": "sentencepiece"},
    {"onnx_extension": "sentencepiece", "artifact_sha256": None},
    {"onnx_extension": "sentencepiece", "artifact_sha256": "a" * 64,
     "model_format": "pytorch", "artifact_filename": "model.pt"},
    {"onnx_extension": "unknown", "artifact_sha256": "a" * 64},
])
def test_manifest_rejects_invalid_extension_configuration(overrides):
    with pytest.raises(ValidationError):
        ModelArtifactConfig.model_validate(_manifest(**overrides))


@pytest.mark.parametrize("digest", ["A" * 64, "g" * 64, "a" * 63, "a" * 65, "", " a" * 32])
def test_manifest_requires_lowercase_sha256(digest):
    with pytest.raises(ValidationError):
        ModelArtifactConfig.model_validate(_manifest(artifact_sha256=digest))


def test_bad_artifact_hash_leaves_service_unready(tmp_path, monkeypatch):
    artifact = tmp_path / "model.onnx"
    artifact.write_bytes(b"not the hash-pinned ONNX artifact")
    artifact.with_name("config.json").write_text(json.dumps(_manifest(
        onnx_extension="sentencepiece", artifact_sha256="0" * 64,
    )), encoding="utf-8")
    load = Mock(side_effect=AssertionError("hash must be checked before runtime loading"))
    monkeypatch.setattr(OnnxHighlightPredictor, "_load", load)

    settings = Settings(model_inference_mode="http", model_artifact_uri=str(artifact))
    with TestClient(create_app(settings)) as client:
        response = client.get("/health")
        assert response.status_code == 503
        assert response.json() == {"detail": "Model is not ready"}
    load.assert_not_called()


@pytest.fixture(scope="module")
def real_m95_client():
    configured = os.environ.get("M95_ARTIFACT")
    if not configured:
        pytest.skip("Set M95_ARTIFACT to a local model.onnx with adjacent config.json")
    artifact = Path(configured).expanduser().resolve()
    assert artifact.name == "model.onnx", "M95_ARTIFACT must point to model.onnx"
    assert artifact.is_file(), f"Missing local artifact: {artifact}"
    assert artifact.with_name("config.json").is_file(), "Missing adjacent config.json"
    settings = Settings(model_inference_mode="http", model_artifact_uri=str(artifact))
    with TestClient(create_app(settings)) as client:
        yield client


def test_real_m95_health(real_m95_client):
    response = real_m95_client.get("/health")
    assert response.status_code == 200, response.text
    health = response.json()
    assert health["status"] == "ok"
    assert health["mode"] == "onnx"
    assert health["model_version"] == "m95-r1-dev"


@pytest.mark.parametrize("batch_size", [1, 3, 8])
def test_real_m95_predicts_variable_vietnamese_batches(real_m95_client, batch_size):
    texts = [
        "Xin chào mọi người, hôm nay mình giới thiệu sản phẩm mới.",
        "Chốt đơn ngay để nhận ưu đãi giảm giá và miễn phí vận chuyển!",
        "Mình đọc bình luận rồi trả lời câu hỏi của các bạn nhé.",
    ]
    job_id = str(UUID(int=95))
    response = real_m95_client.post("/v1/predict", json={
        "job_id": job_id,
        "window_index": 0,
        "segments": [
            {"segment_index": index, "start_sec": index * 2,
             "end_sec": index * 2 + 2, "text": texts[index % len(texts)]}
            for index in range(batch_size)
        ],
    })
    assert response.status_code == 200, response.text
    prediction = response.json()
    assert prediction["job_id"] == job_id
    assert prediction["model_version"] == "m95-r1-dev"
    assert prediction["inference_latency_ms"] >= 0
    scores = prediction["segment_scores"]
    assert [score["segment_index"] for score in scores] == list(range(batch_size))
    for score in scores:
        assert math.isfinite(score["score"])
        assert 0 <= score["score"] <= 1
        assert score["label"] in {"highlight", "non_highlight"}
