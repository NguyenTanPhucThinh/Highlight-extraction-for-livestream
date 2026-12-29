"""V2 artifact manifest validation and fail-closed model component readiness."""

import hashlib
import json

import pytest
from phase3_fixtures import MemoryS3, configured_settings, detector_payload, public_module, service_client
from pydantic import ValidationError


def _manifest(**overrides):
    return {"model_version": "phase3-artifact", "model_format": "onnx", "artifact_filename": "model.onnx",
            "window_segments": 64, "window_stride": 32, "tokenizer_or_encoder": "embedded",
            "requires_word_segmentation": False, **overrides}


def test_manifest_extension_and_hash_are_optional():
    config = public_module("serving.model_service.schemas").ModelArtifactConfig.model_validate(_manifest())
    assert config.onnx_extension is None
    assert config.artifact_sha256 is None


def test_manifest_accepts_hash_pinned_sentencepiece_onnx():
    config = public_module("serving.model_service.schemas").ModelArtifactConfig.model_validate(
        _manifest(onnx_extension="sentencepiece", artifact_sha256="0123456789abcdef" * 4),
    )
    assert config.onnx_extension == "sentencepiece"
    assert config.artifact_sha256 == "0123456789abcdef" * 4


@pytest.mark.parametrize("fault", ["missing_hash", "wrong_format", "unknown_extension"])
def test_manifest_rejects_one_invalid_extension_condition(fault):
    manifest = _manifest(onnx_extension="sentencepiece", artifact_sha256="a" * 64)
    if fault == "missing_hash":
        manifest["artifact_sha256"] = None
    elif fault == "wrong_format":
        manifest.update(model_format="pytorch", artifact_filename="model.pt")
    else:
        manifest["onnx_extension"] = "unknown"
    model = public_module("serving.model_service.schemas").ModelArtifactConfig
    with pytest.raises(ValidationError):
        model.model_validate(manifest)


@pytest.mark.parametrize("digest", ["A" * 64, "g" * 64, "a" * 63, "a" * 65, "", " a" * 32])
def test_manifest_rejects_each_malformed_digest_in_isolation(digest):
    model = public_module("serving.model_service.schemas").ModelArtifactConfig
    with pytest.raises(ValidationError):
        model.model_validate(_manifest(artifact_sha256=digest))


@pytest.mark.parametrize("component", ["encoder", "model2"])
@pytest.mark.parametrize("mode", ["onnx", "pytorch"])
@pytest.mark.parametrize(("fault", "diagnostic"), [
    ("missing_artifact", "(?i)(not found|missing|does not exist|no such file)"),
    ("missing_manifest", "(?i)(config|manifest)"),
    ("bad_hash", "(?i)(sha|hash|digest)"),
])
def test_ac07_artifact_validation_fails_before_runtime_loading(tmp_path, component, mode, fault, diagnostic):
    artifact = tmp_path / ("model.onnx" if mode == "onnx" else "model.pt")
    artifact_bytes = b"opaque bytes must not reach a runtime before integrity validation"
    if fault != "missing_artifact":
        artifact.write_bytes(artifact_bytes)
    digest = "0" * 64 if fault == "bad_hash" else hashlib.sha256(artifact_bytes).hexdigest()
    manifest = _manifest(model_format=mode, artifact_filename=artifact.name, artifact_sha256=digest)
    if fault != "missing_manifest":
        artifact.with_name("config.json").write_text(json.dumps(manifest), encoding="utf-8")
    settings = configured_settings(tmp_path, **{f"{component}_mode": mode, f"{component}_artifact_uri": str(artifact)})
    module = public_module("serving.model_service")
    error_type = public_module("serving.model_service.schemas").ModelLoadError
    factory = module.create_encoder if component == "encoder" else module.create_model2_predictor
    with pytest.raises(error_type, match=diagnostic):
        factory(settings, s3_client=MemoryS3())
    with service_client(settings, MemoryS3()) as client:
        health = client.get("/health")
        prediction = client.post("/v1/model2/predict", json=detector_payload())
    assert health.status_code == 503, health.text
    assert prediction.status_code == 503, prediction.text
