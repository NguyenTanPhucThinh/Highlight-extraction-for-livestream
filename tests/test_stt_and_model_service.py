import io
import json
import sys
import wave
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import UUID

import httpx
import pytest
import yaml
from fastapi.testclient import TestClient

from serving.common.config import Settings
from serving.model_service.app import create_app
from serving.model_service.predictors import (
    MockHighlightPredictor,
    OnnxHighlightPredictor,
    TorchHighlightPredictor,
    create_predictor,
)
from serving.model_service.schemas import ModelInferenceError, ModelLoadError, PredictRequest
from serving.stt import STTRequest, create_stt_provider
from serving.stt.contracts import STTConfigurationError, STTError, STTRetryableError, TranscriptWord
from serving.stt.factory import RetryingSTTProvider
from serving.stt.grouping import group_words_into_segments
from serving.stt.providers import AzureSTTProvider, DeepgramSTTProvider, GoogleSTTProvider, MockSTTProvider

ARTIFACT_URI = "s3://highlight-lake/models/active/model.pt"


@pytest.fixture
def stt_request():
    return STTRequest(job_id="test-job", chunk_index=1, audio_bytes=b"fixture")


@pytest.fixture
def window():
    return PredictRequest(job_id=str(UUID(int=5)), window_index=0, segments=[
        {"segment_index": 4, "start_sec": 3, "end_sec": 4, "text": "Mình đọc bình luận nhé."},
        {"segment_index": 2, "start_sec": 1, "end_sec": 2, "text": "CHỐT ĐƠN, miễn phí vận chuyển!"},
    ])


@pytest.mark.parametrize(("offset", "text", "kwargs"), [
    (1.9, "chào", {}),
    (1.1, "chào.", {}),
    (1.1, "chào", {"max_duration_sec": 1.5}),
    (1.1, "chào", {"max_words": 1}),
])
def test_group_words_splits_and_preserves_alignment(offset, text, kwargs):
    words = [
        TranscriptWord(start_sec=0, end_sec=1, text=f" {text} ", confidence=0.8),
        TranscriptWord(start_sec=offset, end_sec=2.1, text="mọi người", confidence=None),
    ]
    result = group_words_into_segments(list(reversed(words)), **kwargs)
    assert [(item.start_sec, item.end_sec, item.text, item.confidence, item.words) for item in result] == [
        (0, 1, text, 0.8, words[:1]), (offset, 2.1, "mọi người", None, words[1:]),
    ]


def test_group_words_handles_overlap_empty_input_and_mean():
    words = [
        TranscriptWord(start_sec=0, end_sec=0.4, text="xin", confidence=0.4),
        TranscriptWord(start_sec=0.4, end_sec=1, text="chào!", confidence=0.8),
        TranscriptWord(start_sec=0.8, end_sec=2, text="đây"),
        TranscriptWord(start_sec=1.3, end_sec=1.3, text="invalid"),
    ]
    first, second = group_words_into_segments(words)
    assert first.confidence == pytest.approx(0.6)
    assert first.end_sec == second.start_sec == second.words[0].start_sec
    assert second.end_sec == 2
    assert group_words_into_segments([]) == []


def test_group_words_does_not_split_at_exact_gap_limit():
    words = [TranscriptWord(start_sec=0.5, end_sec=0.9, text="xin"),
             TranscriptWord(start_sec=1.6, end_sec=2.0, text="chào")]
    assert [segment.text for segment in group_words_into_segments(words)] == ["xin chào"]


def test_mock_stt_matches_short_audio_and_mock_inference(stt_request):
    audio = io.BytesIO()
    with wave.open(audio, "wb") as writer:
        writer.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        writer.writeframes(b"\0\0" * 3200)
    request = stt_request.model_copy(update={"audio_bytes": audio.getvalue(), "mime_type": "audio/wav"})
    provider = create_stt_provider(Settings(stt_provider="mock"), wrap_retries=False)
    assert isinstance(provider, MockSTTProvider)
    response = provider.transcribe(request)
    assert response == provider.transcribe(request)
    assert response.provider == "mock" and response.language == "vi" and response.latency_ms >= 0
    assert len(response.segments) == 3 and response.segments[-1].end_sec == pytest.approx(0.2)
    scores = create_predictor(Settings(model_inference_mode="mock")).predict_window(PredictRequest(
        job_id=str(UUID(int=5)), window_index=0,
        segments=[{"segment_index": index, **segment.model_dump()} for index, segment in enumerate(response.segments)],
    )).segment_scores
    assert [score.label for score in scores] == ["non_highlight", "highlight", "non_highlight"]


@pytest.mark.parametrize("prefer_utterances", [True, False])
def test_deepgram_maps_utterances_and_word_fallback(stt_request, prefer_utterances):
    words = [{"start": 0.1, "end": 0.5, "word": "chào", "punctuated_word": "Chào!", "confidence": 0.8}]

    def handler(request):
        assert request.url.path == "/v1/listen"
        assert dict(request.url.params) == {"model": "nova-2", "language": "vi", "punctuate": "true",
                                            "utterances": "true", "smart_format": "true"}
        assert request.headers["authorization"] == "Token fixture"
        assert request.headers["content-type"] == "audio/flac" and request.content == stt_request.audio_bytes
        results = {"channels": [{"alternatives": [{"words": words}]}]}
        if prefer_utterances:
            results["utterances"] = [{"start": 0.1, "end": 0.5, "transcript": "  Xin chào! ", "words": words}]
        return httpx.Response(200, json={"results": results})

    provider = create_stt_provider(Settings(stt_provider="deepgram", deepgram_api_key="fixture"),
                                   wrap_retries=False, transport=httpx.MockTransport(handler))
    response = provider.transcribe(stt_request)
    segment, = response.segments
    assert response.provider == "deepgram" and response.language == "vi" and response.latency_ms >= 0
    assert (segment.start_sec, segment.end_sec) == (0.1, 0.5)
    assert segment.text == ("Xin chào!" if prefer_utterances else "Chào!")
    assert segment.words[0].text == "Chào!"


@pytest.mark.parametrize("status", [400, 401, 403, 429, 502, 503, 504])
def test_deepgram_http_errors_preserve_status_without_leaking_response(stt_request, status):
    transport = httpx.MockTransport(lambda request: httpx.Response(status, headers={"Retry-After": "4"},
                                                                 text="sensitive details"))
    error_type = STTRetryableError if status >= 429 else STTError
    with pytest.raises(error_type) as caught:
        DeepgramSTTProvider("fixture", transport=transport).transcribe(stt_request)
    assert type(caught.value) is error_type
    assert caught.value.status_code == status and caught.value.provider == "deepgram"
    assert "sensitive details" not in str(caught.value)
    if isinstance(caught.value, STTRetryableError):
        assert caught.value.retry_after_sec == 4


def test_deepgram_timeout_is_retryable_and_bad_response_is_not(stt_request):
    def timeout(request):
        raise httpx.ReadTimeout("timeout", request=request)

    with pytest.raises(STTRetryableError):
        DeepgramSTTProvider("fixture", transport=httpx.MockTransport(timeout)).transcribe(stt_request)
    with pytest.raises(STTError, match="invalid JSON"):
        DeepgramSTTProvider("fixture", transport=httpx.MockTransport(
            lambda request: httpx.Response(200, text="not JSON"),
        )).transcribe(stt_request)


@pytest.mark.parametrize("provider", ["deepgram", "google", "azure"])
def test_provider_factory_requires_credentials(provider):
    config = Settings(stt_provider=provider, deepgram_api_key="", google_application_credentials="",
                      azure_speech_key="", azure_speech_region="")
    with pytest.raises(STTConfigurationError) as caught:
        create_stt_provider(config)
    assert caught.value.provider == provider


def test_google_maps_top_alternative_word_offsets(stt_request):
    def handler(request):
        assert request.url.path == "/v1/speech:recognize"
        assert request.headers["authorization"] == "Bearer fixture"
        config = json.loads(request.content)["config"]
        assert config["languageCode"] == "vi-VN" and config["enableWordTimeOffsets"] is True
        words = [{"startTime": "0s", "endTime": "0.250s", "word": "Xin"},
                 {"startTime": "0.250s", "endTime": "0.500s", "word": "chào."}]
        return httpx.Response(200, json={"results": [{"alternatives": [{"words": words}]}]})

    provider = GoogleSTTProvider(
        "fixture.json", token_provider=lambda: "fixture", transport=httpx.MockTransport(handler),
    )
    response = provider.transcribe(stt_request)
    segment, = response.segments
    assert response.provider == "google" and response.language == "vi-VN"
    assert (segment.start_sec, segment.end_sec, segment.text) == (0, 0.5, "Xin chào.")


def test_azure_maps_multipart_phrases_and_words(stt_request):
    def handler(request):
        assert request.url.path.endswith("/transcriptions:transcribe")
        assert request.headers["ocp-apim-subscription-key"] == "fixture"
        assert b'"vi-VN"' in request.read() and stt_request.audio_bytes in request.content
        return httpx.Response(200, json={"phrases": [
            {"offsetMilliseconds": 100, "durationMilliseconds": 700, "text": "Xin chào.", "words": [
                {"offsetMilliseconds": 100, "durationMilliseconds": 200, "text": "Xin"},
            ]},
            {"offsetMilliseconds": 600, "durationMilliseconds": 500, "text": "Mọi người?"},
        ]})

    response = AzureSTTProvider("fixture", "eastus", transport=httpx.MockTransport(handler)).transcribe(stt_request)
    first, second = response.segments
    assert response.provider == "azure" and response.language == "vi-VN"
    assert (first.start_sec, first.end_sec, second.start_sec, second.end_sec) == (0.1, 0.8, 0.8, 1.1)
    assert (first.words[0].text, first.words[0].end_sec) == ("Xin", 0.3)


def test_retry_respects_retry_after_and_bounds_fallback(stt_request):
    response = MockSTTProvider().transcribe(stt_request)
    provider = SimpleNamespace(name="fixture", transcribe=Mock(side_effect=[
        STTRetryableError("busy", retry_after_sec=4), STTRetryableError("timeout"), response,
    ]))
    delays = []
    retrying = RetryingSTTProvider(provider, max_retries=2, max_delay_sec=1.25,
                                  sleep_fn=delays.append, jitter_fn=lambda low, high: high)
    assert retrying.transcribe(stt_request) == response
    assert provider.transcribe.call_count == 3 and delays == [4, 1.25]


@pytest.mark.parametrize(("error", "attempts"), [(STTError("permanent"), 1), (STTRetryableError("busy"), 3)])
def test_retry_stops_at_budget_and_fails_fast_for_permanent_errors(stt_request, error, attempts):
    provider = SimpleNamespace(name="fixture", transcribe=Mock(side_effect=error))
    sleep = Mock()
    with pytest.raises(type(error)) as caught:
        RetryingSTTProvider(provider, max_retries=2, sleep_fn=sleep).transcribe(stt_request)
    assert caught.value is error
    assert provider.transcribe.call_count == attempts and sleep.call_count == attempts - 1


def test_http_mock_predictions_match_embedded_predictions(window):
    config = Settings(model_inference_mode="mock", model_version="test-v1", model_artifact_uri=ARTIFACT_URI)
    with TestClient(create_app(config)) as client:
        health = client.get("/health")
        served = client.post("/v1/predict", json=window.model_dump())
        repeated = client.post("/v1/predict", json=window.model_dump())
    assert health.status_code == 200
    assert health.json() == {"status": "ok", "mode": "mock", "model_version": "test-v1", "artifact_uri": ARTIFACT_URI}
    assert served.status_code == repeated.status_code == 200
    scores = served.json()["segment_scores"]
    assert scores == repeated.json()["segment_scores"]
    assert scores == MockHighlightPredictor("test-v1").predict_window(window).model_dump()["segment_scores"]
    assert [(item["segment_index"], item["label"]) for item in scores] == [(2, "highlight"), (4, "non_highlight")]
    assert served.json()["inference_latency_ms"] >= 0 and all(0 <= item["score"] <= 1 for item in scores)


@pytest.mark.parametrize("invalid", ["empty", "bad-timing", "bad-uuid"])
def test_predict_rejects_invalid_requests(window, invalid):
    payload = window.model_dump()
    if invalid == "empty":
        payload["segments"] = []
    elif invalid == "bad-timing":
        payload["segments"][0]["end_sec"] = payload["segments"][0]["start_sec"]
    else:
        payload["job_id"] = "invalid-id"
    with TestClient(create_app(Settings(model_inference_mode="mock"))) as client:
        assert client.post("/v1/predict", json=payload).status_code == 422


def test_missing_model_is_unready_without_mock_fallback(window, tmp_path):
    config = Settings(model_inference_mode="http", model_artifact_uri=str(tmp_path / "model.pt"))
    with TestClient(create_app(config)) as client:
        assert client.get("/health").status_code == 503
        assert client.post("/v1/predict", json=window.model_dump()).status_code == 503


def _manifest(model_format, filename, *, segmentation=False):
    return {"model_version": "exported-v1", "model_format": model_format, "artifact_filename": filename,
            "window_segments": 64, "window_stride": 32, "tokenizer_or_encoder": "embedded",
            "requires_word_segmentation": segmentation}


def _torch_runtime(monkeypatch, scores):
    model = Mock(return_value=scores)
    load = Mock(return_value=model)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(
        jit=SimpleNamespace(load=load), inference_mode=nullcontext, Tensor=type("FixtureTensor", (), {}),
    ))
    return model, load


def test_torch_loads_local_artifact_and_applies_segmentation(window, tmp_path, monkeypatch):
    artifact = tmp_path / "model.pt"
    artifact.touch()
    artifact.with_name("config.json").write_text(json.dumps(_manifest("pytorch", artifact.name, segmentation=True)))
    model, load = _torch_runtime(monkeypatch, [0.9, 0.1])
    predictor = TorchHighlightPredictor(str(artifact), word_segmenter=lambda text: text.replace(" ", "_"))
    response = predictor.predict_window(window)
    load.assert_called_once_with(str(artifact), map_location="cpu")
    model.eval.assert_called_once()
    model.assert_called_once_with([segment.text.replace(" ", "_") for segment in reversed(window.segments)])
    assert response.model_version == "exported-v1"
    assert [item.score for item in response.segment_scores] == [0.9, 0.1]
    with TestClient(create_app(Settings(model_artifact_uri=ARTIFACT_URI), predictor)) as client:
        assert client.get("/health").json()["mode"] == "pytorch"
        assert client.get("/health").json()["artifact_uri"] == ARTIFACT_URI


@pytest.mark.parametrize("bad_scores", [[float("nan"), 0.1], [0.9, 1.01], [0.9], [[0.1, 0.9], [0.9, 0.1]]])
def test_torch_invalid_probabilities_raise_inference_error(window, tmp_path, monkeypatch, bad_scores):
    artifact = tmp_path / "model.pt"
    artifact.touch()
    artifact.with_name("config.json").write_text(json.dumps(_manifest("pytorch", artifact.name)))
    _torch_runtime(monkeypatch, bad_scores)
    predictor = TorchHighlightPredictor(str(artifact))
    with pytest.raises(ModelInferenceError):
        predictor.predict_window(window)
    with TestClient(create_app(Settings(model_artifact_uri=ARTIFACT_URI), predictor)) as client:
        assert client.post("/v1/predict", json=window.model_dump()).status_code == 503


def test_onnx_factory_downloads_artifact_and_manifest_from_s3(window, monkeypatch):
    downloads = []

    def download(bucket, key, filename):
        downloads.append((bucket, key, filename))
        Path(filename).write_bytes(json.dumps(_manifest("onnx", "model.onnx")).encode()
                                   if key.endswith("config.json") else b"fixture")

    def session_factory(path, *, providers):
        assert Path(path).read_bytes() == b"fixture" and providers == ["CPUExecutionProvider"]
        return SimpleNamespace(
            get_inputs=lambda: [SimpleNamespace(name="texts", type="tensor(string)", shape=[None])],
            get_outputs=lambda: [SimpleNamespace(name="scores")],
            run=run_model,
        )

    def run_model(outputs, inputs):
        assert outputs == ["scores"] and inputs["texts"] == [segment.text for segment in reversed(window.segments)]
        return [SimpleNamespace(tolist=lambda: [[0.7], [0.4]])]

    monkeypatch.setitem(sys.modules, "numpy", SimpleNamespace(array=lambda values, dtype: values))
    monkeypatch.setitem(sys.modules, "onnxruntime", SimpleNamespace(InferenceSession=session_factory))
    config = Settings(model_inference_mode="http", model_artifact_uri="s3://fixtures/models/v1/model.onnx")
    predictor = create_predictor(config, s3_client=SimpleNamespace(download_file=download))
    assert isinstance(predictor, OnnxHighlightPredictor)
    assert [item.score for item in predictor.predict_window(window).segment_scores] == [0.7, 0.4]
    assert [(bucket, key) for bucket, key, _ in downloads] == [
        ("fixtures", "models/v1/config.json"), ("fixtures", "models/v1/model.onnx"),
    ]
    assert all(not Path(filename).exists() for _, _, filename in downloads)
    with TestClient(create_app(config, predictor)) as client:
        assert client.get("/health").json()["mode"] == "onnx"


def test_corrupt_or_missing_artifact_fails_with_model_load_error(tmp_path):
    artifact = tmp_path / "model.pt"
    with pytest.raises(ModelLoadError):
        TorchHighlightPredictor(str(artifact))
    artifact.with_name("config.json").write_text(json.dumps(_manifest("pytorch", artifact.name)))
    with pytest.raises(ModelLoadError, match="model file is missing"):
        TorchHighlightPredictor(str(artifact))


def test_compose_exposes_model_and_gates_spark_on_model_readiness():
    compose = yaml.safe_load((Path(__file__).parents[1] / "serving/docker-compose.yml").read_text())
    model = compose["services"]["model-service"]
    assert model["ports"] == ["127.0.0.1:8001:8001"]
    assert model["mem_limit"] == "1536m" and model["profiles"] == ["app"]
    assert any("http://127.0.0.1:8001/health" in part for part in model["healthcheck"]["test"])
    assert compose["services"]["spark-streaming"]["depends_on"]["model-service"] == {"condition": "service_healthy"}
