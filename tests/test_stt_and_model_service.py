import io
import json
import subprocess
import sys
import wave
from contextlib import nullcontext
from itertools import pairwise
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import UUID

import httpx
import pytest
import yaml
from botocore.exceptions import ClientError, EndpointConnectionError
from fastapi.testclient import TestClient

from serving.common.config import Settings
from serving.model_service.app import create_app
from serving.model_service.predictors import (
    OnnxHighlightPredictor,
    TorchHighlightPredictor,
    create_predictor,
)
from serving.model_service.schemas import ModelInferenceError, ModelLoadError, PredictRequest
from serving.stt import STTRequest, create_stt_provider
from serving.stt.contracts import STTConfigurationError, STTError, STTRetryableError, TranscriptWord
from serving.stt.factory import RetryingSTTProvider
from serving.stt.grouping import group_words_into_segments
from serving.stt.providers import DeepgramSTTProvider, MockSTTProvider

ARTIFACT_URI = "s3://highlight-lake/models/active/model.pt"


def _make_silent_flac(path, duration):
    subprocess.run(["ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono",
                    "-t", str(duration), str(path)], check=True, capture_output=True)
    return path.read_bytes()


@pytest.fixture(scope="module")
def stt_request(tmp_path_factory):
    path = tmp_path_factory.mktemp("stt") / "speech.flac"
    return STTRequest(job_id="test-job", chunk_index=1, audio_bytes=_make_silent_flac(path, 2))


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


def test_group_words_preserves_non_overlapping_segments_and_mean():
    words = [
        TranscriptWord(start_sec=0, end_sec=0.4, text="xin", confidence=0.4),
        TranscriptWord(start_sec=0.4, end_sec=1, text="chào!", confidence=0.8),
        TranscriptWord(start_sec=0.8, end_sec=2, text="đây"),
    ]
    first, second = group_words_into_segments(words)
    assert first.confidence == pytest.approx(0.6)
    assert first.end_sec == second.start_sec == second.words[0].start_sec
    assert second.end_sec == 2


def test_group_words_excludes_zero_length_word():
    words = [TranscriptWord(start_sec=0, end_sec=1, text="xin"),
             TranscriptWord(start_sec=1.3, end_sec=1.3, text="invalid")]
    result, = group_words_into_segments(words)
    assert result.words == words[:1]


def test_group_words_returns_no_segments_for_empty_input():
    assert group_words_into_segments([]) == []


def test_group_words_does_not_split_at_exact_gap_limit():
    words = [TranscriptWord(start_sec=0.5, end_sec=0.9, text="xin"),
             TranscriptWord(start_sec=1.6, end_sec=2.0, text="chào")]
    assert [segment.text for segment in group_words_into_segments(words)] == ["xin chào"]


@pytest.mark.parametrize(("text", "max_words"), [("chào", 2), ("chào!", 32)])
def test_group_words_splits_contained_timestamps_at_count_or_punctuation_boundary(text, max_words):
    words = [TranscriptWord(start_sec=0.0, end_sec=0.5, text="xin"),
             TranscriptWord(start_sec=0.6, end_sec=1.2, text=text),
             TranscriptWord(start_sec=0.8, end_sec=1.1, text="bạn")]
    first, second = group_words_into_segments(words, max_words=max_words)
    assert [word.text for word in first.words] == ["xin", text]
    assert [word.text for word in second.words] == ["bạn"]
    assert first.end_sec == second.start_sec == 0.8
    assert first.words[-1].end_sec == first.end_sec and second.end_sec == 1.1


@pytest.mark.parametrize(("end_sec", "expected_texts"), [
    (12.0, ["xin chào"]),
    (12.01, ["xin", "chào"]),
])
def test_group_words_uses_default_duration_limit(end_sec, expected_texts):
    words = [TranscriptWord(start_sec=0, end_sec=6, text="xin"),
             TranscriptWord(start_sec=6, end_sec=end_sec, text="chào")]
    assert [segment.text for segment in group_words_into_segments(words)] == expected_texts


@pytest.mark.parametrize("audio_format", ["wav", "flac"])
def test_mock_stt_matches_short_audio_and_mock_inference(stt_request, audio_format, tmp_path):
    if audio_format == "wav":
        audio = io.BytesIO()
        with wave.open(audio, "wb") as writer:
            writer.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
            writer.writeframes(b"\0\0" * 3200)
        audio_bytes = audio.getvalue()
    else:
        audio_bytes = _make_silent_flac(tmp_path / "short.flac", 0.2)
    request = stt_request.model_copy(update={"audio_bytes": audio_bytes, "mime_type": f"audio/{audio_format}"})
    provider = create_stt_provider(Settings(stt_provider="mock"))
    response = provider.transcribe(request)
    assert response.segments == provider.transcribe(request).segments
    assert response.provider == "mock" and response.language == "vi" and response.latency_ms >= 0
    assert all(0 <= segment.start_sec < segment.end_sec <= 0.2 for segment in response.segments)
    assert all(first.end_sec <= second.start_sec for first, second in pairwise(response.segments))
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


def test_deepgram_timeout_is_retryable(stt_request):
    def timeout(request):
        raise httpx.ReadTimeout("timeout", request=request)

    with pytest.raises(STTRetryableError):
        DeepgramSTTProvider("fixture", transport=httpx.MockTransport(timeout)).transcribe(stt_request)


def test_deepgram_invalid_json_is_permanent(stt_request):
    with pytest.raises(STTError, match="invalid JSON") as caught:
        DeepgramSTTProvider("fixture", transport=httpx.MockTransport(
            lambda request: httpx.Response(200, text="not JSON"),
        )).transcribe(stt_request)
    assert type(caught.value) is STTError


@pytest.mark.parametrize(("provider", "missing_setting"), [
    ("deepgram", "deepgram_api_key"),
    ("google", "google_application_credentials"),
    ("azure", "azure_speech_key"),
    ("azure", "azure_speech_region"),
])
def test_provider_factory_requires_credentials(provider, missing_setting):
    settings = {"deepgram_api_key": "fixture", "google_application_credentials": "fixture.json",
                "azure_speech_key": "fixture", "azure_speech_region": "eastus"}
    settings[missing_setting] = ""
    with pytest.raises(STTConfigurationError) as caught:
        create_stt_provider(Settings(stt_provider=provider, **settings))
    assert caught.value.provider == provider


@pytest.mark.parametrize(("status", "retries"), [(429, 1), (503, 1), (503, 0)])
def test_deepgram_factory_retries_transient_http_failure(stt_request, status, retries):
    requests = []

    def handler(request):
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(status, headers={"Retry-After": "0"})
        utterance = {"start": 0.0, "end": 1.0, "transcript": "Xin chào!"}
        return httpx.Response(200, json={"results": {"utterances": [utterance]}})

    settings = Settings(stt_provider="deepgram", deepgram_api_key="fixture", stt_max_retries=retries)
    provider = create_stt_provider(settings, transport=httpx.MockTransport(handler))
    if retries:
        response = provider.transcribe(stt_request)
        assert [segment.text for segment in response.segments] == ["Xin chào!"]
    else:
        with pytest.raises(STTRetryableError) as caught:
            provider.transcribe(stt_request)
        assert caught.value.status_code == status
    assert len(requests) == retries + 1
    assert all(request.content == stt_request.audio_bytes for request in requests)


def test_google_maps_top_alternative_word_offsets(stt_request):
    def handler(request):
        assert request.url.path == "/v1/speech:recognize"
        assert request.headers["authorization"] == "Bearer fixture"
        config = json.loads(request.content)["config"]
        assert config["languageCode"] == "vi-VN" and config["enableWordTimeOffsets"] is True
        words = [{"startTime": "0s", "endTime": "0.250s", "word": "Xin"},
                 {"startTime": "0.250s", "endTime": "0.500s", "word": "chào."}]
        return httpx.Response(200, json={"results": [{"alternatives": [{"words": words}]}]})

    provider = create_stt_provider(
        Settings(stt_provider="google", google_application_credentials="fixture.json"),
        token_provider=lambda: "fixture", transport=httpx.MockTransport(handler),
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

    settings = Settings(stt_provider="azure", azure_speech_key="fixture", azure_speech_region="eastus")
    provider = create_stt_provider(settings, transport=httpx.MockTransport(handler))
    response = provider.transcribe(stt_request)
    first, second = response.segments
    assert response.provider == "azure" and response.language == "vi-VN"
    assert (first.start_sec, first.end_sec, second.start_sec, second.end_sec) == (0.1, 0.8, 0.8, 1.1)
    assert (first.words[0].text, first.words[0].end_sec) == ("Xin", 0.3)


@pytest.mark.parametrize("path", ["deepgram-utterance", "deepgram-words", "google", "azure"])
@pytest.mark.parametrize("starts_outside", [False, True])
def test_commercial_stt_bounds_vendor_timestamps_to_actual_flac(stt_request, path, starts_outside):
    start = 2.1 if starts_outside else 1.8
    end = 2.2
    text = "chào"
    provider_name = path.split("-")[0]
    settings = Settings(stt_provider=provider_name, deepgram_api_key="fixture", azure_speech_key="fixture",
                        azure_speech_region="eastus", google_application_credentials="fixture.json")
    if path == "deepgram-utterance":
        payload = {"results": {"utterances": [
            {"start": start, "end": end, "transcript": text, "words": [{"start": start, "end": end, "word": text}]},
        ]}}
    elif path == "deepgram-words":
        payload = {"results": {"channels": [{"alternatives": [{"words": [
            {"start": start, "end": end, "word": text},
        ]}]}]}}
    elif path == "google":
        payload = {"results": [{"alternatives": [{"words": [
            {"startTime": f"{start}s", "endTime": f"{end}s", "word": text},
        ]}]}]}
    else:
        phrase = {"offsetMilliseconds": round(start * 1000),
                  "durationMilliseconds": round((end - start) * 1000), "text": text}
        payload = {"phrases": [{**phrase, "words": [phrase]}]}
    handler = Mock(side_effect=lambda request: httpx.Response(200, json=payload))
    options = {"token_provider": lambda: "fixture"} if provider_name == "google" else {}
    provider = create_stt_provider(settings, transport=httpx.MockTransport(handler), **options)
    if starts_outside:
        with pytest.raises(STTError) as caught:
            provider.transcribe(stt_request)
        assert type(caught.value) is STTError and caught.value.provider == provider_name
    else:
        segment, = provider.transcribe(stt_request).segments
        word, = segment.words
        assert (segment.start_sec, segment.end_sec, segment.text) == (1.8, 2.0, text)
        assert (word.start_sec, word.end_sec, word.text) == (1.8, 2.0, text)
    handler.assert_called_once()


def test_deepgram_uses_actual_wav_frames_for_duration(stt_request):
    audio = io.BytesIO()
    with wave.open(audio, "wb") as writer:
        writer.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        writer.writeframes(b"\0\0" * 16000)
    request = stt_request.model_copy(update={"audio_bytes": audio.getvalue(), "mime_type": "audio/wav"})
    payload = {"results": {"utterances": [{"start": 0.8, "end": 1.2, "transcript": "chào"}]}}
    provider = create_stt_provider(Settings(stt_provider="deepgram", deepgram_api_key="fixture"),
                                   transport=httpx.MockTransport(lambda request: httpx.Response(200, json=payload)))
    segment, = provider.transcribe(request).segments
    assert (segment.start_sec, segment.end_sec) == (0.8, 1.0)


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


@pytest.mark.parametrize(("error", "attempts"), [
    (STTError("permanent"), 1), (STTConfigurationError("missing"), 1), (STTRetryableError("busy"), 3),
])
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
    assert scores == create_predictor(config).predict_window(window).model_dump()["segment_scores"]
    assert [(item["segment_index"], item["label"]) for item in scores] == [(2, "highlight"), (4, "non_highlight")]
    assert scores[0]["score"] > config.model_confidence_threshold > scores[1]["score"]
    assert served.json()["inference_latency_ms"] >= 0 and all(0 <= item["score"] <= 1 for item in scores)


@pytest.mark.parametrize(("invalid", "location"), [
    ("empty", ["body", "segments"]),
    ("equal-timing", ["body", "segments", 0]),
    ("reversed-timing", ["body", "segments", 0]),
    ("bad-uuid", ["body", "job_id"]),
])
def test_predict_rejects_invalid_requests(window, invalid, location):
    payload = window.model_dump()
    if invalid == "empty":
        payload["segments"] = []
    elif invalid == "equal-timing":
        payload["segments"][0]["end_sec"] = payload["segments"][0]["start_sec"]
    elif invalid == "reversed-timing":
        payload["segments"][0]["end_sec"] = payload["segments"][0]["start_sec"] - 1
    else:
        payload["job_id"] = "invalid-id"
    with TestClient(create_app(Settings(model_inference_mode="mock"))) as client:
        assert client.post("/v1/predict", json=window.model_dump()).status_code == 200
        rejected = client.post("/v1/predict", json=payload)
    assert rejected.status_code == 422
    assert [item["loc"] for item in rejected.json()["detail"]] == [location]


def test_missing_model_is_unready_without_mock_fallback(window, tmp_path):
    artifact = tmp_path / "model.pt"
    artifact.with_name("config.json").write_text(json.dumps(_manifest("pytorch", artifact.name)))
    config = Settings(model_inference_mode="http", model_artifact_uri=str(artifact))
    with TestClient(create_app(config)) as client:
        assert client.get("/health").status_code == 503
        assert client.post("/v1/predict", json=window.model_dump()).status_code == 503


def _manifest(model_format, filename, *, segmentation=False):
    return {"model_version": "exported-v1", "model_format": model_format, "artifact_filename": filename,
            "window_segments": 64, "window_stride": 32, "tokenizer_or_encoder": "embedded",
            "requires_word_segmentation": segmentation}


def _torch_runtime(monkeypatch, scores, *, input_type="List[str]", warmup_rank=1):
    class FixtureTensor:
        def __init__(self, values, rank):
            self._values = values
            self.ndim = rank

        def is_floating_point(self):
            return True

        def __len__(self):
            return len(self._values)

        def tolist(self):
            return self._values

    def run(texts):
        if all(text == "warmup" for text in texts):
            return FixtureTensor([0.5] * len(texts), warmup_rank)
        return FixtureTensor(scores, 2 if any(isinstance(score, list) for score in scores) else 1)

    model = Mock(side_effect=run)
    model.forward.schema = SimpleNamespace(
        arguments=[SimpleNamespace(name="self", type="Module"), SimpleNamespace(name="texts", type=input_type)],
        returns=[SimpleNamespace(type="Tensor")],
    )
    load = Mock(return_value=model)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(
        jit=SimpleNamespace(load=load), inference_mode=nullcontext, Tensor=FixtureTensor,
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
    assert model.call_count == 3
    model.assert_called_with([segment.text.replace(" ", "_") for segment in reversed(window.segments)])
    assert response.model_version == "exported-v1"
    assert [item.score for item in response.segment_scores] == [0.9, 0.1]
    with TestClient(create_app(Settings(model_artifact_uri=ARTIFACT_URI), predictor)) as client:
        health = client.get("/health")
        served = client.post("/v1/predict", json=window.model_dump())
    assert health.status_code == 200
    assert health.json()["mode"] == "pytorch" and health.json()["artifact_uri"] == ARTIFACT_URI
    assert served.status_code == 200
    assert served.json()["segment_scores"] == response.model_dump()["segment_scores"]


def _write_torch_fixture(path, *, encoder="embedded"):
    path.write_bytes(b"fixture")
    manifest = _manifest("pytorch", path.name)
    manifest["tokenizer_or_encoder"] = encoder
    path.with_name("config.json").write_text(json.dumps(manifest))


def test_torch_artifact_loads_through_configured_http_startup(window, tmp_path, monkeypatch):
    artifact = tmp_path / "model.pt"
    _write_torch_fixture(artifact)
    _, load = _torch_runtime(monkeypatch, [0.9, 0.1])
    config = Settings(model_inference_mode="http", model_artifact_uri=str(artifact))
    with TestClient(create_app(config)) as client:
        health = client.get("/health")
        scores = client.post("/v1/predict", json=window.model_dump())
    load.assert_called_once_with(str(artifact), map_location="cpu")
    assert health.status_code == scores.status_code == 200
    assert health.json()["mode"] == "pytorch" and health.json()["model_version"] == "exported-v1"
    assert [item["score"] for item in scores.json()["segment_scores"]] == [0.9, 0.1]


@pytest.mark.parametrize(("encoder", "input_type", "rank", "error"), [
    ("external", "List[str]", 1, "ValidationError"),
    ("embedded", "Tensor", 1, "forward must accept List"),
    ("embedded", "List[str]", 2, "rank-one"),
])
def test_incompatible_torch_artifact_is_unready(window, tmp_path, monkeypatch, encoder, input_type, rank, error):
    artifact = tmp_path / "model.pt"
    _write_torch_fixture(artifact, encoder=encoder)
    _torch_runtime(monkeypatch, [0.9, 0.1], input_type=input_type, warmup_rank=rank)
    with pytest.raises(ModelLoadError, match=error):
        TorchHighlightPredictor(str(artifact))
    config = Settings(model_inference_mode="http", model_artifact_uri=str(artifact))
    with TestClient(create_app(config)) as client:
        assert client.get("/health").status_code == 503
        assert client.post("/v1/predict", json=window.model_dump()).status_code == 503


@pytest.mark.parametrize("outcome", ["recovers", "exhausted", "absent"])
def test_s3_startup_retries_only_transient_failures(window, monkeypatch, outcome):
    _, load = _torch_runtime(monkeypatch, [0.9, 0.1])
    sleeps = []
    manifest_attempts = []

    async def record_sleep(seconds):
        sleeps.append(seconds)

    def download(bucket, key, filename):
        assert bucket == "highlight-lake"
        path = Path(filename)
        if key.endswith("config.json"):
            manifest_attempts.append(key)
            if outcome == "absent":
                raise ClientError({"Error": {"Code": "404"}, "ResponseMetadata": {"HTTPStatusCode": 404}}, "HeadObject")
            if len(manifest_attempts) == 1 or outcome == "exhausted":
                raise EndpointConnectionError(endpoint_url="http://minio:9000")
            path.write_text(json.dumps(_manifest("pytorch", "model.pt")))
        else:
            path.write_bytes(b"fixture")

    monkeypatch.setattr("serving.model_service.app.sleep", record_sleep)
    monkeypatch.setattr("serving.model_service.app._S3_STARTUP_BACKOFF_SEC", (0.5, 1.0))
    storage = Mock(download_file=download)
    monkeypatch.setattr("serving.model_service.predictors.create_s3_client", lambda settings: storage)
    config = Settings(model_inference_mode="http", model_artifact_uri=ARTIFACT_URI)
    with TestClient(create_app(config)) as client:
        health = client.get("/health")
        scores = client.post("/v1/predict", json=window.model_dump())
    if outcome == "recovers":
        assert health.status_code == scores.status_code == 200
        assert health.json()["artifact_uri"] == ARTIFACT_URI
        assert sleeps == [0.5] and len(manifest_attempts) == 2
        load.assert_called_once()
    else:
        assert health.status_code == scores.status_code == 503
        assert sleeps == ([0.5, 1.0] if outcome == "exhausted" else [])
        assert len(manifest_attempts) == len(sleeps) + 1
        load.assert_not_called()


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


def _onnx_runtime(monkeypatch, run_model, *, output_shape=(None,)):
    def session_factory(path, *, providers):
        assert Path(path).read_bytes() == b"fixture" and providers == ["CPUExecutionProvider"]
        return SimpleNamespace(
            get_inputs=lambda: [SimpleNamespace(name="texts", type="tensor(string)", shape=[None])],
            get_outputs=lambda: [SimpleNamespace(name="scores", type="tensor(float)", shape=output_shape)],
            run=run_model,
        )

    monkeypatch.setitem(sys.modules, "numpy", SimpleNamespace(array=lambda values, dtype: values))
    monkeypatch.setitem(sys.modules, "onnxruntime", SimpleNamespace(InferenceSession=session_factory))


def test_onnx_factory_downloads_artifact_and_manifest_from_s3(window, monkeypatch):
    downloads = []

    def download(bucket, key, filename):
        downloads.append((bucket, key, filename))
        Path(filename).write_bytes(json.dumps(_manifest("onnx", "model.onnx")).encode()
                                   if key.endswith("config.json") else b"fixture")

    def run_model(outputs, inputs):
        assert outputs == ["scores"] and inputs["texts"] == [segment.text for segment in reversed(window.segments)]
        return [SimpleNamespace(tolist=lambda: [0.7, 0.4])]

    _onnx_runtime(monkeypatch, run_model)
    config = Settings(model_inference_mode="http", model_artifact_uri="s3://fixtures/models/v1/model.onnx")
    predictor = create_predictor(config, s3_client=SimpleNamespace(download_file=download))
    assert isinstance(predictor, OnnxHighlightPredictor)
    embedded = predictor.predict_window(window)
    assert [item.score for item in embedded.segment_scores] == [0.7, 0.4]
    assert [(bucket, key) for bucket, key, _ in downloads] == [
        ("fixtures", "models/v1/config.json"), ("fixtures", "models/v1/model.onnx"),
    ]
    assert all(not Path(filename).exists() for _, _, filename in downloads)
    with TestClient(create_app(config, predictor)) as client:
        assert client.get("/health").json()["mode"] == "onnx"
        served = client.post("/v1/predict", json=window.model_dump())
    assert served.status_code == 200
    assert served.json()["segment_scores"] == embedded.model_dump()["segment_scores"]


@pytest.mark.parametrize("rejected_score", [-0.01, 1.01, float("inf")])
def test_onnx_invalid_probability_raises_inference_error(window, tmp_path, monkeypatch, rejected_score):
    artifact = tmp_path / "model.onnx"
    artifact.write_bytes(b"fixture")
    artifact.with_name("config.json").write_text(json.dumps(_manifest("onnx", artifact.name)))
    _onnx_runtime(monkeypatch, lambda outputs, inputs: [SimpleNamespace(tolist=lambda: [0.7, rejected_score])])
    config = Settings(model_inference_mode="http", model_artifact_uri=str(artifact))
    predictor = create_predictor(config)
    with pytest.raises(ModelInferenceError):
        predictor.predict_window(window)
    with TestClient(create_app(config)) as client:
        health = client.get("/health")
        rejected = client.post("/v1/predict", json=window.model_dump())
    assert health.status_code == 200 and health.json()["mode"] == "onnx"
    assert rejected.status_code == 503


def test_onnx_rejects_column_probability_output_before_readiness(window, tmp_path, monkeypatch):
    artifact = tmp_path / "model.onnx"
    artifact.write_bytes(b"fixture")
    artifact.with_name("config.json").write_text(json.dumps(_manifest("onnx", artifact.name)))
    run_model = Mock()
    _onnx_runtime(monkeypatch, run_model, output_shape=(None, 1))
    with pytest.raises(ModelLoadError, match="floating-point output"):
        OnnxHighlightPredictor(str(artifact))
    with TestClient(create_app(Settings(model_inference_mode="http", model_artifact_uri=str(artifact)))) as client:
        assert client.get("/health").status_code == 503
        assert client.post("/v1/predict", json=window.model_dump()).status_code == 503
    run_model.assert_not_called()


def test_missing_manifest_fails_with_model_load_error(window, tmp_path, monkeypatch):
    artifact = tmp_path / "model.pt"
    artifact.touch()
    _, load = _torch_runtime(monkeypatch, [0.9, 0.1])
    with pytest.raises(ModelLoadError):
        TorchHighlightPredictor(str(artifact))
    load.assert_not_called()
    artifact.with_name("config.json").write_text(json.dumps(_manifest("pytorch", artifact.name)))
    scores = TorchHighlightPredictor(str(artifact)).predict_window(window).segment_scores
    assert [item.score for item in scores] == [0.9, 0.1]


@pytest.mark.parametrize(("predictor", "model_format", "filename"), [
    (TorchHighlightPredictor, "pytorch", "model.pt"),
    (OnnxHighlightPredictor, "onnx", "model.onnx"),
])
def test_missing_model_file_fails_with_model_load_error(tmp_path, predictor, model_format, filename):
    artifact = tmp_path / filename
    artifact.with_name("config.json").write_text(json.dumps(_manifest(model_format, filename)))
    with pytest.raises(ModelLoadError, match="model file is missing"):
        predictor(str(artifact))


def test_mock_prediction_works_without_artifact_runtimes(window):
    script = """
import sys
sys.modules['torch'] = sys.modules['onnxruntime'] = None
from serving.common.config import Settings
from serving.model_service.predictors import create_predictor
from serving.model_service.schemas import PredictRequest
predictor = create_predictor(Settings(model_inference_mode='mock'))
print(predictor.predict_window(PredictRequest.model_validate_json(sys.stdin.read())).model_dump_json())
"""
    result = subprocess.run([sys.executable, "-c", script], input=window.model_dump_json(),
                            text=True, capture_output=True, check=True)
    response = json.loads(result.stdout)
    assert [(score["segment_index"], score["label"]) for score in response["segment_scores"]] == [
        (2, "highlight"), (4, "non_highlight"),
    ]


def test_compose_exposes_model_and_gates_spark_on_model_readiness():
    compose = yaml.safe_load((Path(__file__).parents[1] / "serving/docker-compose.yml").read_text())
    model = compose["services"]["model-service"]
    assert model["ports"] == ["127.0.0.1:${MODEL_SERVICE_HOST_PORT:-8001}:8001"]
    assert model["mem_limit"] == "1536m" and model["profiles"] == ["app"]
    assert model["depends_on"]["minio-init"] == {"condition": "service_completed_successfully"}
    assert any("http://127.0.0.1:8001/health" in part for part in model["healthcheck"]["test"])
    assert compose["services"]["spark-streaming"]["depends_on"]["model-service"] == {"condition": "service_healthy"}
