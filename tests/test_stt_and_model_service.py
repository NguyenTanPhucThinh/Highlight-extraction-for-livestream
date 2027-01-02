"""Blind v2 acceptance tests from Phase 3 specifications and locked contracts."""

from __future__ import annotations

import base64
import io
import json
import math
import wave
from collections import Counter
from pathlib import Path

import httpx
import numpy as np
import pyarrow as pa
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
    expansion_payload,
    feature_store,
    jpeg_bytes,
    parquet_rows,
    public_module,
    sample_head,
    service_client,
    silent_flac,
    vlm_payload,
)

from serving.common.config import Settings
from serving.common.inference import (
    EncodeRequest,
    EncodeResponse,
    ExpandRequest,
    ExpandResponse,
    Model2PredictRequest,
    Model2PredictResponse,
    ModelHealthResponse,
)
from serving.common.stt import STTRequest, STTResponse, TranscriptSegment, TranscriptWord, VLMExtractResponse


def _segment(text, start=0.0, end=1.0):
    return TranscriptSegment(start_sec=start, end_sec=end, text=text)


def _filter():
    return public_module("serving.stt.hallucination_filter")


@pytest.mark.parametrize("text", ["", "   \t\n", "...", "?!  ,.", "♪ ♫ ★"])
def test_ac01_empty_punctuation_and_symbols_have_one_drop_reason(text):
    result = _filter().filter_hallucinated_segments([_segment(text)])
    assert result.segments == []
    assert result.dropped_count == 1
    assert result.dropped_by_reason.get("empty_or_punctuation") == 1
    assert sum(result.dropped_by_reason.values()) == 1


@pytest.mark.parametrize("text", ["mua mua mua", "cảm ơn cảm ơn cảm ơn", "mua ngay mua ngay mua ngay"])
def test_ac02_repeated_tokens_and_ngrams_are_rejected_in_isolation(text):
    result = _filter().filter_hallucinated_segments([_segment(text)])
    assert result.segments == []
    assert result.dropped_count == result.dropped_by_reason.get("repetitive_loop") == 1
    assert sum(result.dropped_by_reason.values()) == 1


@pytest.mark.parametrize("text", ["mua ngay mua ngay", "Áo thun cotton 99k chốt đơn ngay hôm nay"])
def test_ac02_below_repeat_threshold_and_normal_vietnamese_are_preserved(text):
    segment = _segment(text)
    result = _filter().filter_hallucinated_segments([segment])
    assert result.segments == [segment]
    assert result.dropped_count == sum(result.dropped_by_reason.values()) == 0


def test_ac02_repeat_threshold_is_configurable():
    module = _filter()
    segments = [_segment("mua ngay mua ngay mua ngay")]
    below = module.filter_hallucinated_segments(segments, module.HallucinationFilterConfig(max_repeat=4))
    boundary = module.filter_hallucinated_segments(segments, module.HallucinationFilterConfig(max_repeat=3))
    assert below.segments == segments
    assert boundary.dropped_count == 1


@pytest.mark.parametrize("text", ["Hãy Đăng Ký Kênh ngay!", "La La School", "Cảm ơn các bạn đã xem video"])
def test_ac03_default_blocklist_folds_case_and_diacritics(text):
    result = _filter().filter_hallucinated_segments([_segment(text)])
    assert result.segments == []
    assert result.dropped_count == result.dropped_by_reason.get("blocklist") == 1
    assert sum(result.dropped_by_reason.values()) == 1


def test_ac03_custom_blocklist_and_disabled_filter():
    module = _filter()
    segment = _segment("NỘI DUNG TỰ ĐỘNG")
    result = module.filter_hallucinated_segments(
        [segment], module.HallucinationFilterConfig(blocklist=("noi dung tu dong",)),
    )
    assert result.dropped_by_reason.get("blocklist") == 1
    segments = [_segment("..."), _segment("mua mua mua"), segment]
    disabled = module.filter_hallucinated_segments(segments, module.HallucinationFilterConfig(enabled=False))
    assert disabled.segments == segments
    assert disabled.dropped_count == sum(disabled.dropped_by_reason.values()) == 0


@pytest.mark.parametrize(("midpoint", "kept"), [(8.999, False), (9.0, True), (18.999, True), (19.0, False)])
def test_ac04_midpoint_seam_is_left_closed_right_open(midpoint, kept):
    local = midpoint - 8.0
    segment = TranscriptSegment(start_sec=local - 0.1, end_sec=local + 0.1, text="Áo cotton",
                                words=[TranscriptWord(start_sec=local - 0.1, end_sec=local + 0.1, text="Áo")])
    original = segment.model_dump()
    result = _filter().prepare_segment_transcripts(
        [segment], segment_index=1, audio_start_sec=8.0, actual_start_sec=10.0, actual_end_sec=20.0,
    )
    assert len(result.segments) == int(kept)
    assert segment.model_dump() == original
    if kept:
        shifted, = result.segments
        assert shifted.start_sec == pytest.approx(midpoint - 0.1)
        assert shifted.end_sec == pytest.approx(midpoint + 0.1)
        assert shifted.words[0].start_sec == pytest.approx(midpoint - 0.1)


def test_ac04_first_final_segments_filter_order_and_jsonl():
    module = _filter()
    first = module.prepare_segment_transcripts(
        [_segment("Xin chào", 0, 0.5)], segment_index=0, audio_start_sec=0,
        actual_start_sec=0, actual_end_sec=10,
    )
    assert [(segment.start_sec, segment.end_sec) for segment in first.segments] == [(0, 0.5)]
    final = module.prepare_segment_transcripts(
        [_segment("...", 0, 0.2), _segment("Áo cotton", 11, 12)], segment_index=1,
        audio_start_sec=8, actual_start_sec=10, actual_end_sec=20, is_final_segment=True,
    )
    assert final.dropped_by_reason.get("empty_or_punctuation") == 1
    assert [(segment.start_sec, segment.end_sec) for segment in final.segments] == [(19, 20)]
    serialized = module.serialize_segments_jsonl(first.segments + final.segments)
    assert [json.loads(line) for line in serialized.splitlines()] == [
        {"start_sec": 0.0, "end_sec": 0.5, "text": "Xin chào"},
        {"start_sec": 19.0, "end_sec": 20.0, "text": "Áo cotton"},
    ]


@pytest.fixture(scope="module")
def stt_request():
    return STTRequest(session_id=SESSION_ID, segment_index=1, audio_bytes=silent_flac(), mime_type="audio/flac")


def test_ac05_mock_provider_v2_deterministic_and_bounded_by_real_audio(stt_request):
    provider = public_module("serving.stt").create_stt_provider(Settings(_env_file=None, stt_provider="mock"))
    first = STTResponse.model_validate(provider.transcribe(stt_request))
    second = STTResponse.model_validate(provider.transcribe(stt_request))
    assert first.model_dump_json() == second.model_dump_json()
    assert first.provider == "mock" and first.language == "vi"
    assert first.segments
    assert all(0 <= segment.start_sec < segment.end_sec <= 2.0 for segment in first.segments)
    assert any(any(character.isalpha() for character in segment.text) for segment in first.segments)
    assert set(stt_request.model_dump()) == {"session_id", "segment_index", "audio_bytes", "mime_type", "language"}


@pytest.mark.parametrize(("provider_name", "language", "expected"), [
    ("deepgram", "vi", "vi"), ("deepgram", "en", "en"),
    ("google", "vi", "vi-VN"), ("google", "en-US", "en-US"),
    ("azure", "vi", "vi-VN"), ("azure", "en-US", "en-US"),
])
def test_ac05_commercial_adapters_honor_request_language_and_audio(stt_request, provider_name, language, expected):
    seen = []

    def handler(request):
        seen.append(request)
        if provider_name == "deepgram":
            assert request.url.params["model"] == "nova-3"
            assert request.url.params["language"] == expected
            assert request.headers["content-type"] == stt_request.mime_type
            assert request.content == stt_request.audio_bytes
            return httpx.Response(200, json={"results": {"utterances": [
                {"start": 0.1, "end": 0.8, "transcript": "Áo cotton"},
            ]}})
        if provider_name == "google":
            payload = json.loads(request.content)
            assert payload["config"]["languageCode"] == expected
            assert base64.b64decode(payload["audio"]["content"]) == stt_request.audio_bytes
            return httpx.Response(200, json={"results": [{"alternatives": [{"words": [
                {"startTime": "0.1s", "endTime": "0.8s", "word": "Áo cotton"},
            ]}]}]})
        assert expected.encode() in request.content
        assert stt_request.audio_bytes in request.content
        return httpx.Response(200, json={"phrases": [
            {"offsetMilliseconds": 100, "durationMilliseconds": 700, "text": "Áo cotton"},
        ]})

    settings = Settings(_env_file=None, stt_provider=provider_name, deepgram_api_key="fixture",
                        google_application_credentials="fixture.json", azure_speech_key="fixture",
                        azure_speech_region="eastus")
    options = {"token_provider": lambda: "fixture"} if provider_name == "google" else {}
    provider = public_module("serving.stt").create_stt_provider(
        settings, wrap_retries=False, transport=httpx.MockTransport(handler), **options,
    )
    response = provider.transcribe(stt_request.model_copy(update={"language": language}))
    assert len(seen) == 1
    assert response.provider == provider_name
    assert [segment.text for segment in response.segments] == ["Áo cotton"]


@pytest.mark.parametrize("enabled", [True, False])
def test_ac03_factory_applies_shared_filter_before_return(stt_request, enabled):
    payload = {"results": {"utterances": [
        {"start": 0.0, "end": 0.5, "transcript": "Hãy Đăng Ký Kênh ngay!"},
        {"start": 0.6, "end": 1.0, "transcript": "Áo cotton 99k"},
    ]}}
    settings = Settings(_env_file=None, stt_provider="deepgram", deepgram_api_key="fixture",
                        stt_hallucination_filter_enabled=enabled)
    provider = public_module("serving.stt").create_stt_provider(
        settings, wrap_retries=False, transport=httpx.MockTransport(lambda request: httpx.Response(200, json=payload)),
    )
    assert [segment.text for segment in provider.transcribe(stt_request).segments] == (
        ["Áo cotton 99k"] if enabled else ["Hãy Đăng Ký Kênh ngay!", "Áo cotton 99k"])


def test_ac06_health_has_exact_locked_component_contract(tmp_path):
    with service_client(configured_settings(tmp_path), MemoryS3()) as client:
        response = client.get("/health")
    assert response.status_code == 200, response.text
    health = ModelHealthResponse.model_validate(response.json())
    assert health.status == "ok" and set(health.models) == {"encoder", "model2", "expansion"}
    for name, component in health.models.items():
        assert component.status == "ok" and component.model_version
        assert component.mode == ("learned" if name == "expansion" else "mock")


def test_ac06_default_mock_deployment_uses_sample_when_head_missing(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    settings = Settings(_env_file=None, encoder_mode="mock", model2_mode="mock",
                        expansion_head_path="models/active/expansion/expansion_head.json")
    with service_client(settings, MemoryS3()) as client:
        response = client.get("/health")
    assert response.status_code == 200, response.text
    assert response.json()["models"]["expansion"]["mode"] == "learned"


@pytest.mark.parametrize("invalid", [
    {"features": ["wrong", "word_same", "word_cut", "cue_count", "minutes_before", "minutes_after"]},
    {"features": ["word_same", "image_same", "word_cut", "cue_count", "minutes_before", "minutes_after"]},
    {"mean": [0.0] * 5}, {"std": [1.0] * 5}, {"weight": [1.0] * 5},
    {"std": [0.0, 1, 1, 1, 1, 1]}, {"std": [-1.0, 1, 1, 1, 1, 1]},
    {"mean": [float("nan"), 0, 0, 0, 0, 0]}, {"weight": [float("inf"), 0, 0, 0, 0, 0]},
    {"mean": [float("inf"), 0, 0, 0, 0, 0]}, {"std": [float("nan"), 1, 1, 1, 1, 1]},
    {"std": [float("inf"), 1, 1, 1, 1, 1]}, {"weight": [float("nan"), 0, 0, 0, 0, 0]},
    {"bias": float("inf")}, {"bias": float("nan")}, {"mode": "unknown"}, {"fallback_sec": [120, 60]},
    {"fallback_sec": [0, 120]}, {"fallback_sec": [60]}, {"fallback_sec": [60, 60]},
])
@pytest.mark.parametrize("location", ["local", "s3"])
def test_ac07_invalid_expansion_manifest_is_unready_one_fault(tmp_path, invalid, location):
    store = MemoryS3()
    settings = configured_settings(tmp_path, head=sample_head(**invalid))
    if location == "s3":
        key = "models/active/expansion/expansion_head.json"
        store.objects[BUCKET, key] = json.dumps(sample_head(**invalid)).encode()
        settings = settings.model_copy(update={"expansion_head_path": f"s3://{BUCKET}/{key}"})
    with service_client(settings, store) as client:
        response = client.get("/health")
    assert response.status_code == 503, response.text


@pytest.mark.parametrize("fault", ["missing_explicit", "malformed_explicit", "malformed_default"])
def test_ac07_missing_explicit_or_malformed_manifest_never_uses_fallback(tmp_path, monkeypatch, fault):
    monkeypatch.chdir(tmp_path)
    relative = "models/active/expansion/expansion_head.json" if fault == "malformed_default" else "explicit.json"
    path = tmp_path / relative
    if fault != "missing_explicit":
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{broken json", encoding="utf-8")
    settings = Settings(_env_file=None, encoder_mode="mock", model2_mode="mock",
                        expansion_head_path=relative if fault == "malformed_default" else str(path))
    with service_client(settings, MemoryS3()) as client:
        response = client.get("/health")
    assert response.status_code == 503, response.text


def test_ac08_encode_persists_float16_parquet_and_is_deterministic(tmp_path):
    store = MemoryS3()
    payload = encode_payload(store)
    with service_client(configured_settings(tmp_path), store) as client:
        first = client.post("/v1/encode", json=payload)
        assert first.status_code == 200, first.text
        parsed = EncodeResponse.model_validate(first.json())
        original_bytes = dict(store.objects)
        second = client.post("/v1/encode", json=payload)
        assert second.status_code == 200, second.text
    assert parsed.artifact_uri == f"{FEATURE_URI}frames_000000_000001.parquet"
    assert parsed.session_id == SESSION_ID and parsed.has_image_flags == [True, True]
    assert second.json()["artifact_uri"] == parsed.artifact_uri
    assert store.objects == original_bytes
    table = parquet_rows(store, parsed.artifact_uri)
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
    assert table.schema.field("frame_index").type == pa.int64()
    assert table.schema.field("has_image").type == pa.bool_()
    assert table.schema.field("has_audio").type == pa.bool_()
    assert table.schema.field("audio_stats").type == pa.list_(pa.float32(), 7)
    assert table.schema.field("has_comment").type == pa.bool_()
    for name in ["image_vector", "audio_vector", "comment_vector"]:
        assert table.schema.field(name).type.value_type == pa.float16()
    assert table["frame_index"].to_pylist() == [0, 1]
    for row in table.to_pylist():
        vector = np.asarray(row["image_vector"], dtype=np.float64)
        assert vector.shape == (768,) and np.all(np.isfinite(vector))
        assert np.linalg.norm(vector) > 0.0


@pytest.mark.parametrize("fault", ["missing", "corrupt"])
def test_ac09_one_bad_frame_does_not_mask_valid_sibling(tmp_path, fault):
    store = MemoryS3()
    entries = {"frame_000000.jpg": jpeg_bytes()}
    if fault == "corrupt":
        entries["frame_000001.jpg"] = b"not an image"
    payload = encode_payload(store, entries=entries)
    with service_client(configured_settings(tmp_path), store) as client:
        response = client.post("/v1/encode", json=payload)
    assert response.status_code == 200, response.text
    assert response.json()["has_image_flags"] == [True, False]
    rows = parquet_rows(store, response.json()["artifact_uri"]).to_pylist()
    assert rows[0]["has_image"]
    assert np.all(np.isfinite(rows[0]["image_vector"]))
    assert np.linalg.norm(rows[0]["image_vector"]) > 0.0
    assert rows[1]["has_image"] is False
    assert rows[1]["image_vector"] == [0.0] * 768


def test_ac10_model2_batch_order_threshold_and_strong_sales_signal(tmp_path):
    payload = detector_payload([detector_frame(9), detector_frame(2, text="Mình đang đọc sách", chat_counts_z={}),
                                detector_frame(7)])
    settings = configured_settings(tmp_path, highlight_seed_threshold=0.6)
    with service_client(settings, MemoryS3()) as client:
        response = client.post("/v1/model2/predict", json=payload)
    assert response.status_code == 200, response.text
    result = Model2PredictResponse.model_validate(response.json())
    assert result.session_id == SESSION_ID
    assert [prediction.frame_index for prediction in result.predictions] == [9, 2, 7]
    assert result.predictions[0].score > result.predictions[1].score
    for prediction in result.predictions:
        assert math.isfinite(prediction.score) and 0 <= prediction.score <= 1
        assert prediction.is_positive == (prediction.score >= 0.6)


@pytest.mark.parametrize("absent", ["image", "audio", "text", "chat"])
def test_ac11_each_missing_modality_is_independently_resilient(tmp_path, absent):
    overrides = {f"has_{absent}": False}
    if absent == "chat":
        overrides["chat_counts_z"] = {}
    if absent == "text":
        overrides["text"] = ""
    with service_client(configured_settings(tmp_path), MemoryS3()) as client:
        response = client.post("/v1/model2/predict", json=detector_payload([detector_frame(**overrides)]))
    assert response.status_code == 200, response.text
    prediction, = Model2PredictResponse.model_validate(response.json()).predictions
    assert math.isfinite(prediction.score) and 0 <= prediction.score <= 1


@pytest.mark.parametrize(("flag", "field", "first", "second"), [
    ("has_text", "text", "chốt đơn giảm sốc 99k", "không có gì"),
    ("has_chat", "chat_counts_z", {"comments_count": 1000.0}, {"comments_count": -1000.0}),
])
def test_ac11_absent_modality_payload_cannot_influence_scores(tmp_path, flag, field, first, second):
    with service_client(configured_settings(tmp_path), MemoryS3()) as client:
        scores = []
        for value in [first, second]:
            response = client.post("/v1/model2/predict", json=detector_payload([
                detector_frame(**{flag: False, field: value}),
            ]))
            assert response.status_code == 200, response.text
            scores.append(response.json()["predictions"][0]["score"])
    assert scores[0] == scores[1]


@pytest.mark.parametrize("kind", ["encoder", "model2", "expansion"])
def test_public_embedded_factories_match_http_entrypoints(tmp_path, kind):
    module = public_module("serving.model_service")
    store = MemoryS3()
    settings = configured_settings(tmp_path)
    if kind == "encoder":
        payload = encode_payload(store)
        component = module.create_encoder(settings, s3_client=store)
        embedded = component.encode(EncodeRequest.model_validate(payload))
        path = "/v1/encode"
    elif kind == "model2":
        payload = detector_payload()
        component = module.create_model2_predictor(settings)
        embedded = component.predict(Model2PredictRequest.model_validate(payload))
        path = "/v1/model2/predict"
    else:
        feature_store(store, count=40)
        payload = expansion_payload(seed=12, available=40, total=40)
        component = module.create_clip_expander(settings, s3_client=store)
        embedded = component.expand(ExpandRequest.model_validate(payload))
        path = "/v1/expand"
    with service_client(settings, store) as client:
        served = client.post(path, json=payload)
    assert served.status_code == 200, served.text
    expected = embedded.model_dump(mode="json", exclude={"inference_latency_ms"})
    actual = {key: value for key, value in served.json().items() if key != "inference_latency_ms"}
    assert actual == expected


@pytest.mark.parametrize(("path", "field", "invalid"), [
    ("/v1/model2/predict", "frames", []), ("/v1/model2/predict", "session_id", "not-a-uuid"),
    ("/v1/model2/predict", "features_uri", "s3://highlight-lake/../outside"),
    ("/v1/expand", "seed_frame", -1), ("/v1/expand", "seed_frame", 133),
    ("/v1/expand", "total_frames", 136), ("/v1/expand", "running_img_mean", [0.0] * 767),
    ("/v1/expand", "running_df_counts", {"cotton": -1}),
    ("/v1/encode", "segment_index", -1), ("/v1/encode", "frames", []),
    ("/v1/encode", "frames_tar_uri", "http://example.invalid/frames.tar"),
])
def test_http_validation_rejects_exactly_one_invalid_field(tmp_path, path, field, invalid):
    store = MemoryS3()
    if path == "/v1/encode":
        payload = encode_payload(store)
    elif path == "/v1/expand":
        payload = expansion_payload()
    else:
        payload = detector_payload()
    payload[field] = invalid
    with service_client(configured_settings(tmp_path), store) as client:
        response = client.post(path, json=payload)
    assert response.status_code == 422, response.text


@pytest.mark.parametrize("path", ["/health", "/v1/encode", "/v1/model2/predict", "/v1/expand"])
def test_startup_failure_blocks_every_http_entrypoint(tmp_path, path):
    store = MemoryS3()
    payloads = {"/v1/encode": encode_payload(store), "/v1/model2/predict": detector_payload(),
                "/v1/expand": expansion_payload()}
    with service_client(configured_settings(tmp_path), store, startup_error="fixture startup failure") as client:
        response = client.get(path) if path == "/health" else client.post(path, json=payloads[path])
    assert response.status_code == 503, response.text


@pytest.mark.parametrize("span", [(80, 120), (60, 150)])
def test_ac12_simulated_same_product_and_sharp_switch_bounds(tmp_path, span):
    store = MemoryS3()
    vectors = feature_store(store, span=span)
    head = sample_head(mean=[0.0] * 6, std=[1.0] * 6, weight=[4.0, 0, 0, 0, 0, 0], bias=-1.0)
    payload = expansion_payload(running_img_mean=vectors[:133].mean(axis=0).tolist())
    with service_client(configured_settings(tmp_path, head=head), store) as client:
        response = client.post("/v1/expand", json=payload)
    assert response.status_code == 200, response.text
    result = ExpandResponse.model_validate(response.json())
    assert result.mode == "learned"
    if span == (80, 120):
        assert abs(result.start_sec - 400) <= 10
        assert abs(result.end_sec - 600) <= 10
    else:
        assert (result.start_sec, result.end_sec) == (360.0, 660.0)
    assert 360 <= result.start_sec <= 480 < result.end_sec <= 665


@pytest.mark.parametrize("missing", [[], [72], list(range(72, 84))])
def test_ac15_up_to_twenty_percent_missing_images_stay_learned(tmp_path, missing):
    store = MemoryS3()
    vectors = feature_store(store, missing=missing)
    valid = [index for index in range(133) if index not in missing]
    payload = expansion_payload(running_img_mean=vectors[valid].mean(axis=0).tolist())
    with service_client(configured_settings(tmp_path), store) as client:
        response = client.post("/v1/expand", json=payload)
    assert response.status_code == 200, response.text
    result = ExpandResponse.model_validate(response.json())
    assert result.mode == "learned"
    assert result.start_sec <= 480 < result.end_sec <= 665


def test_ac15_forward_fill_and_leading_backfill_match_explicitly_filled_images(tmp_path):
    missing_store = MemoryS3()
    feature_store(missing_store, missing=[72, 90])
    filled_store = MemoryS3()
    feature_store(filled_store)
    payload = expansion_payload(running_img_mean=[0.6, 0.4] + [0.0] * 766)
    settings = configured_settings(tmp_path)
    results = []
    for store in [missing_store, filled_store]:
        with service_client(settings, store) as client:
            response = client.post("/v1/expand", json=payload)
        assert response.status_code == 200, response.text
        results.append(response.json())
    assert results[0]["mode"] == results[1]["mode"] == "learned"
    assert (results[0]["start_sec"], results[0]["end_sec"]) == (results[1]["start_sec"], results[1]["end_sec"])


@pytest.mark.parametrize("reason", ["over_twenty_percent", "fixed_head", "corrupt_parquet", "no_images"])
@pytest.mark.parametrize(("seed", "total", "expected"), [(3, 25, (0.0, 125.0)), (96, 133, (420.0, 600.0))])
def test_ac15_fixed_fallback_is_exact_and_clamped(tmp_path, reason, seed, total, expected):
    store = MemoryS3()
    first = max(0, seed - 24)
    last = min(total, seed + 36)
    missing = list(range(first, first + int((last - first) * 0.2) + 1))
    if reason == "no_images":
        missing = list(range(total))
    elif reason != "over_twenty_percent":
        missing = []
    feature_store(store, count=total, missing=missing)
    if reason == "corrupt_parquet":
        store.objects[BUCKET, f"{FEATURE_PREFIX}frames_{seed:06d}_{seed:06d}.parquet"] = b"corrupt parquet"
    head = sample_head(mode="fixed" if reason == "fixed_head" else "learned")
    with service_client(configured_settings(tmp_path, head=head), store) as client:
        response = client.post("/v1/expand", json=expansion_payload(seed=seed, available=total, total=total))
    assert response.status_code == 200, response.text
    result = ExpandResponse.model_validate(response.json())
    assert result.mode == "fixed"
    assert (result.start_sec, result.end_sec) == expected


@pytest.mark.parametrize("feature_axis", list(range(6)))
def test_ac13_o1_and_full_history_outputs_match_for_each_feature_axis(tmp_path, feature_axis):
    store = MemoryS3()
    vectors = feature_store(store, count=200, span=(140, 173), transcripts=False)
    weight = [0.0] * 6
    weight[feature_axis] = 1.0 if feature_axis < 2 else -1.0
    head = sample_head(mean=[0.0] * 6, std=[1.0] * 6, weight=weight, bias=0.5)
    settings = configured_settings(tmp_path, head=head)
    base = expansion_payload(seed=160, available=200, total=197)
    with service_client(settings, store) as client:
        full = client.post("/v1/expand", json=base)
        local = client.post("/v1/expand", json={**base, "running_img_mean": vectors[:197].mean(axis=0).tolist(),
                                              "running_df_counts": {}})
    assert full.status_code == local.status_code == 200
    assert full.json()["mode"] == local.json()["mode"] == "learned"
    assert (full.json()["start_sec"], full.json()["end_sec"]) == (local.json()["start_sec"], local.json()["end_sec"])


@pytest.mark.parametrize("mutation", ["past", "future", "available"])
def test_ac14_o1_snapshot_ignores_outside_slice_and_available(tmp_path, mutation):
    store = MemoryS3()
    vectors = feature_store(store)
    payload = expansion_payload(running_img_mean=vectors[:133].mean(axis=0).tolist(),
                                running_df_counts={"cotton": 43, "áo cotton": 43, "nồi": 93})
    settings = configured_settings(tmp_path)
    with service_client(settings, store) as client:
        before = client.post("/v1/expand", json=payload)
    assert before.status_code == 200, before.text
    factory = public_module("serving.model_service").create_clip_expander
    before_trace = factory(settings, s3_client=store).feature_trace(ExpandRequest.model_validate(payload))
    if mutation in {"past", "future"}:
        for bucket, key in list(store.objects):
            name = key.rsplit("/", 1)[-1]
            index = int(name.split("_")[1].split(".")[0])
            old_frame = name.startswith("frames_") and index < 63
            old_transcript = name.startswith("segments_") and (index + 1) * 5 <= 307.5
            if (mutation == "past" and (old_frame or old_transcript)) or (mutation == "future" and index >= 135):
                store.objects[bucket, key] = b"must never be read"
    else:
        payload["available_frames"] = 181
    store.read_keys.clear()
    with service_client(settings, store) as client:
        after = client.post("/v1/expand", json=payload)
    assert after.status_code == 200, after.text
    after_trace = factory(settings, s3_client=store).feature_trace(ExpandRequest.model_validate(payload))
    assert before.json()["mode"] == after.json()["mode"] == "learned"
    assert (before.json()["start_sec"], before.json()["end_sec"]) == (
        after.json()["start_sec"], after.json()["end_sec"])
    np.testing.assert_array_equal(before_trace.features, after_trace.features)
    np.testing.assert_array_equal(before_trace.log_odds, after_trace.log_odds)
    frame_reads = [int(key.rsplit("/", 1)[-1].split("_")[1]) for key in store.read_keys if key.endswith(".parquet")]
    assert frame_reads and min(frame_reads) >= 63 and max(frame_reads) < 133


def test_test_fixtures_satisfy_locked_v2_dtos_and_float16_storage():
    store = MemoryS3()
    assert EncodeRequest.model_validate(encode_payload(store)).session_id == SESSION_ID
    assert Model2PredictRequest.model_validate(detector_payload()).frames[0].has_chat
    assert ExpandRequest.model_validate(expansion_payload()).total_frames == 133
    assert vlm_payload().keyframes[0].frame_index == 83
    vectors = feature_store(store, count=3)
    table = parquet_rows(store, f"{FEATURE_URI}frames_000001_000001.parquet")
    assert table["frame_index"].to_pylist() == [1]
    assert table.schema.field("image_vector").type == pa.list_(pa.float16(), 768)
    assert vectors.shape == (3, 768)


@pytest.mark.parametrize("snapshot", [
    {"product_id": "fixture-1", "title": "Nồi inox", "price_text": "199k", "pinned_at_sec": 395.0},
    {"event_type": "OecLiveShoppingEvent", "elapsed_sec": 410.0,
     "data": {"product_id": "fixture-1", "title": "Nồi inox", "price_text": "199k"}},
    {"type": "shopping", "raw": {"productSnapShot": {
        "productId": "fixture-1", "title": "Nồi inox", "priceInfo": {"priceText": "199k"},
    }}},
    {"type": "shopping", "raw": {"oecLiveShoppingMessageV2": {"commerceInfo": {"popCardInfo": {
        "popProductId": "fixture-1", "title": "Nồi inox", "priceText": "199k",
    }}}}},
])
def test_ac16_mock_vlm_prioritizes_flat_and_nested_shopping_metadata(snapshot):
    request = vlm_payload(shopping_snapshots=[snapshot])
    provider = public_module("serving.vlm_worker").create_vlm_provider(Settings(_env_file=None, vlm_provider="mock"))
    first = VLMExtractResponse.model_validate(provider.extract_product(request))
    second = VLMExtractResponse.model_validate(provider.extract_product(request))
    assert first == second
    assert first.product_name == "Nồi inox" and first.price_text == "199k"
    assert first.best_frame_index in [frame.frame_index for frame in request.keyframes]
    assert 0 < first.product_confidence <= 1


def test_ac16_mock_vlm_transcript_heuristic_is_deterministic_without_snapshot():
    request = vlm_payload()
    provider = public_module("serving.vlm_worker").create_vlm_provider(Settings(_env_file=None, vlm_provider="mock"))
    first = provider.extract_product(request)
    assert first == provider.extract_product(request)
    assert first.product_name and "cotton" in first.product_name.lower()
    assert first.price_text and "99" in first.price_text
    assert first.best_frame_index in {83, 91, 98}


def _vlm_settings(provider):
    return Settings(_env_file=None, vlm_provider=provider, vlm_api_key="fixture", vlm_model="fixture-model",
                    vlm_base_url="https://vlm.invalid/v1", vlm_max_retries=0)


def _vlm_success(provider, data):
    content = json.dumps(data, ensure_ascii=False)
    if provider == "gemini":
        return {"candidates": [{"content": {"parts": [{"text": content}]}}]}
    return {"choices": [{"message": {"content": content}}]}


@pytest.mark.parametrize("provider_name", ["gemini", "openai_compatible"])
@pytest.mark.parametrize(("field", "value"), [(None, None), ("best_frame_index", 999),
                                               ("product_confidence", 1.5), ("product_confidence", -0.5)])
def test_ac17_commercial_vlm_sends_all_context_and_clamps_one_output_field(provider_name, field, value):
    request = vlm_payload(shopping_snapshots=[{"title": "Nồi inox", "price_text": "199k"}])
    data = {"product_name": "Nồi inox", "price_text": "199k", "promo_text": "giảm giá",
            "product_confidence": 0.8, "best_frame_index": 91}
    if field is not None:
        data[field] = value
    calls = []

    def handler(outgoing):
        calls.append(outgoing)
        serialized = outgoing.content.decode()
        decoded = json.loads(serialized)
        assert request.transcript in json.dumps(decoded, ensure_ascii=False)
        assert "Nồi inox" in json.dumps(decoded, ensure_ascii=False)
        for frame in request.keyframes:
            assert base64.b64encode(frame.image_bytes).decode() in serialized
        return httpx.Response(200, json=_vlm_success(provider_name, data))

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = public_module("serving.vlm_worker").create_vlm_provider(
            _vlm_settings(provider_name), http_client=client,
        )
        result = VLMExtractResponse.model_validate(provider.extract_product(request))
    assert len(calls) == 1
    assert result.provider == provider_name and result.product_name == "Nồi inox"
    assert result.best_frame_index in {83, 91, 98}
    assert result.product_confidence == min(1.0, max(0.0, data["product_confidence"]))


@pytest.mark.parametrize("provider_name", ["gemini", "openai_compatible"])
@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_ac17_vlm_transient_http_errors_preserve_retry_after_without_secret_leaks(provider_name, status):
    module = public_module("serving.vlm_worker")
    transport = httpx.MockTransport(lambda request: httpx.Response(status, headers={"Retry-After": "7"},
                                                                   text="private-provider-response"))
    with httpx.Client(transport=transport) as client:
        provider = module.create_vlm_provider(_vlm_settings(provider_name), http_client=client)
        with pytest.raises(module.VLMRetryableError) as caught:
            provider.extract_product(vlm_payload())
    assert caught.value.retry_after_sec == 7.0
    assert "private-provider-response" not in str(caught.value)
    assert "fixture" not in str(caught.value)


@pytest.mark.parametrize("provider_name", ["gemini", "openai_compatible"])
def test_ac17_vlm_timeout_is_retryable(provider_name):
    module = public_module("serving.vlm_worker")

    def timeout(request):
        raise httpx.ReadTimeout("private-provider-response", request=request)

    with httpx.Client(transport=httpx.MockTransport(timeout)) as client:
        provider = module.create_vlm_provider(_vlm_settings(provider_name), http_client=client)
        with pytest.raises(module.VLMRetryableError) as caught:
            provider.extract_product(vlm_payload())
    assert "private-provider-response" not in str(caught.value)


@pytest.mark.parametrize(("provider", "missing"), [("gemini", "vlm_api_key"), ("openai_compatible", "vlm_api_key"),
                                                    ("openai_compatible", "vlm_base_url")])
def test_ac17_missing_vlm_configuration_has_single_fault(provider, missing):
    module = public_module("serving.vlm_worker")
    settings = _vlm_settings(provider).model_copy(update={missing: ""})
    with pytest.raises(module.VLMConfigurationError):
        module.create_vlm_provider(settings)


def test_ac18_compose_readiness_and_module_asgi_entrypoint():
    compose = yaml.safe_load((Path(__file__).parents[1] / "serving/docker-compose.yml").read_text())
    service = compose["services"]["model-service"]
    assert any("http://127.0.0.1:8001/health" in item for item in service["healthcheck"]["test"])
    assert compose["services"]["spark-streaming"]["depends_on"]["model-service"] == {"condition": "service_healthy"}
    app = public_module("serving.model_service.app").app
    routes = {(method, route.path) for route in app.routes for method in getattr(route, "methods", set())}
    assert {("GET", "/health"), ("POST", "/v1/encode"), ("POST", "/v1/model2/predict"),
            ("POST", "/v1/expand")} <= routes


def test_ac08_fresh_process_inputs_produce_identical_vectors_and_frame_indices_matter(tmp_path):
    settings = configured_settings(tmp_path)
    vectors = []
    for _unused_attempt in range(2):
        store = MemoryS3()
        same_jpeg = jpeg_bytes()
        payload = encode_payload(store, entries={"frame_000000.jpg": same_jpeg, "frame_000001.jpg": same_jpeg})
        with service_client(settings, store) as client:
            response = client.post("/v1/encode", json=payload)
        assert response.status_code == 200, response.text
        vectors.append(parquet_rows(store, response.json()["artifact_uri"])["image_vector"].to_pylist())
    np.testing.assert_array_equal(vectors[0], vectors[1])
    assert not np.array_equal(vectors[0][0], vectors[0][1])


def test_ac08_replayed_encode_never_overwrites_an_immutable_feature_artifact(tmp_path):
    store = MemoryS3()
    settings = configured_settings(tmp_path)
    with service_client(settings, store) as client:
        first = client.post("/v1/encode", json=encode_payload(store))
        assert first.status_code == 200, first.text
        key = first.json()["artifact_uri"].removeprefix(f"s3://{BUCKET}/")
        original = store.objects[BUCKET, key]
        different_input = encode_payload(store, entries={"frame_000000.jpg": jpeg_bytes("green"),
                                                        "frame_000001.jpg": jpeg_bytes("yellow")})
        replay = client.post("/v1/encode", json=different_input)
    assert replay.status_code in {200, 409}, replay.text
    assert store.objects[BUCKET, key] == original


def test_ac10_threshold_includes_exactly_equal_score(tmp_path):
    store = MemoryS3()
    payload = detector_payload()
    settings = configured_settings(tmp_path)
    with service_client(settings, store) as client:
        initial = client.post("/v1/model2/predict", json=payload)
    assert initial.status_code == 200, initial.text
    score = initial.json()["predictions"][0]["score"]
    with service_client(settings.model_copy(update={"highlight_seed_threshold": score}), store) as client:
        boundary = client.post("/v1/model2/predict", json=payload)
    assert boundary.status_code == 200, boundary.text
    assert boundary.json()["predictions"][0] == {"frame_index": 0, "score": score, "is_positive": True}


@pytest.mark.parametrize("cue", ["qua mã", "qua mà", "hoa mã", "hết mã", "tiếp tục", "tiếp theo"])
def test_ac12_canonical_transition_cues_are_case_and_whitespace_insensitive(tmp_path, cue):
    head = sample_head(mean=[0.0] * 6, std=[1.0] * 6, weight=[0, 0, 0, -5.0, 0, 0], bias=1.0)
    settings = configured_settings(tmp_path, head=head)
    payload = expansion_payload(running_img_mean=[0.6, 0.4] + [0.0] * 766)
    results = []
    for text in [None, cue, "  " + cue.upper().replace(" ", "   ") + "  "]:
        store = MemoryS3()
        feature_store(store, transcripts=False)
        if text is not None:
            for index in [90, 104]:
                segment = {"start_sec": index * 5, "end_sec": (index + 1) * 5, "text": text}
                store.objects[BUCKET, f"{FEATURE_PREFIX}segments_{index:05d}.jsonl"] = (
                    json.dumps(segment, ensure_ascii=False) + "\n").encode()
        with service_client(settings, store) as client:
            response = client.post("/v1/expand", json=payload)
        assert response.status_code == 200, response.text
        assert response.json()["mode"] == "learned"
        results.append((response.json()["start_sec"], response.json()["end_sec"]))
    assert results[1] == results[2]
    assert results[0][0] < results[1][0] <= 480 < results[1][1] < results[0][1]
    assert abs(results[1][0] - 450) <= 10 and abs(results[1][1] - 520) <= 10


def _window_grams(segments, total):
    words = []
    for segment in segments:
        tokens = segment["text"].lower().split()
        width = (segment["end_sec"] - segment["start_sec"]) / len(tokens)
        words.extend((segment["start_sec"] + (position + 0.5) * width, token)
                     for position, token in enumerate(tokens))
    windows = []
    for frame_index in range(total):
        tokens = [token for timestamp, token in words if frame_index * 5 - 7.5 <= timestamp < frame_index * 5 + 12.5]
        windows.append(set(tokens) | {f"{left} {right}" for left, right in zip(tokens, tokens[1:], strict=False)})
    return windows


def _textual_expansion_fixture():
    store = MemoryS3()
    vectors = feature_store(store, count=200, span=(140, 173), transcripts=False)
    segments = []
    for index in range(200):
        product_words = 140 <= index < 173 or 8 <= index < 13
        text = "ao cotton mem dep re ben nhe xinh" if product_words else "noi inox bep nau ngon sach bong sang"
        segment = {"start_sec": index * 5, "end_sec": (index + 1) * 5, "text": text}
        segments.append(segment)
        store.objects[BUCKET, f"{FEATURE_PREFIX}segments_{index:05d}.jsonl"] = (json.dumps(segment) + "\n").encode()
    grams = _window_grams(segments, 197)
    global_df = Counter(gram for window in grams for gram in window)
    local_vocabulary = set().union(*grams[127:197])
    pruned_df = {gram: count for gram, count in global_df.items() if gram in local_vocabulary}
    assert any(4 <= count <= 0.25 * 197 for count in pruned_df.values())
    return store, vectors, pruned_df


@pytest.mark.parametrize("axis", [1, 2])
def test_ac13_nonempty_pruned_vocabulary_matches_full_history_reference(tmp_path, axis):
    store, vectors, pruned_df = _textual_expansion_fixture()
    weight = [0.0] * 6
    weight[axis] = 4.0 if axis == 1 else -4.0
    head = sample_head(mean=[0.0] * 6, std=[1.0] * 6, weight=weight, bias=0.5)
    base = expansion_payload(seed=160, available=200, total=197)
    with service_client(configured_settings(tmp_path, head=head), store) as client:
        full = client.post("/v1/expand", json=base)
        local = client.post("/v1/expand", json={**base, "running_img_mean": vectors[:197].mean(axis=0).tolist(),
                                              "running_df_counts": pruned_df})
    assert full.status_code == local.status_code == 200
    assert full.json()["mode"] == local.json()["mode"] == "learned"
    assert (full.json()["start_sec"], full.json()["end_sec"]) == (local.json()["start_sec"], local.json()["end_sec"])


def test_ac13_trace_matches_all_six_features_and_log_odds_with_pruned_running_state(tmp_path):
    store, vectors, pruned_df = _textual_expansion_fixture()
    settings = configured_settings(tmp_path)
    expander = public_module("serving.model_service").create_clip_expander(settings, s3_client=store)
    base = expansion_payload(seed=160, available=200, total=197)
    full = expander.feature_trace(ExpandRequest.model_validate(base))
    store.read_keys.clear()
    local_request = ExpandRequest.model_validate({
        **base, "running_img_mean": vectors[:197].mean(axis=0).tolist(), "running_df_counts": pruned_df,
    })
    local = expander.feature_trace(local_request)
    assert local.mode == full.mode == "learned"
    assert local.frame_indices == full.frame_indices == list(range(136, 196))
    assert (local.start_sec, local.end_sec) == (full.start_sec, full.end_sec)
    local_features = np.asarray(local.features)
    full_features = np.asarray(full.features)
    assert local_features.shape == full_features.shape == (60, 6)
    assert np.all(np.isfinite(local_features)) and np.all(np.isfinite(full_features))
    np.testing.assert_allclose(local_features, full_features, atol=1e-5, rtol=0)
    np.testing.assert_allclose(local.log_odds, full.log_odds, atol=1e-5, rtol=0)
    head = sample_head()
    expected_odds = ((local_features - np.asarray(head["mean"])) / np.asarray(head["std"])) @ np.asarray(
        head["weight"]) + head["bias"]
    np.testing.assert_allclose(local.log_odds, expected_odds, atol=1e-5, rtol=0)
    assert np.any(local_features[:, 0] != 0) and np.any(local_features[:, 1] != 0)
    np.testing.assert_allclose(local_features[:, 4], np.maximum(0, 160 - np.arange(136, 196)) * 5 / 60,
                               atol=1e-5, rtol=0)
    np.testing.assert_allclose(local_features[:, 5], np.maximum(0, np.arange(136, 196) - 160) * 5 / 60,
                               atol=1e-5, rtol=0)
    frame_reads = [int(key.rsplit("/", 1)[-1].split("_")[1]) for key in store.read_keys if key.endswith(".parquet")]
    assert frame_reads and min(frame_reads) >= 127 and max(frame_reads) < 197
    served = expander.expand(local_request)
    assert (served.start_sec, served.end_sec, served.mode) == (local.start_sec, local.end_sec, local.mode)


def test_ac14_total_frames_controls_df_cutoff_independently_of_available_or_probe_end(tmp_path):
    store = MemoryS3()
    vectors = feature_store(store)
    expander = public_module("serving.model_service").create_clip_expander(
        configured_settings(tmp_path), s3_client=store,
    )
    base = expansion_payload(available=181, total=133, running_img_mean=vectors[:133].mean(axis=0).tolist(),
                             running_df_counts={"cotton": 35})
    below_cutoff = expander.feature_trace(ExpandRequest.model_validate(base))
    above_cutoff = expander.feature_trace(ExpandRequest.model_validate({**base, "total_frames": 150}))
    assert below_cutoff.mode == above_cutoff.mode == "learned"
    assert below_cutoff.frame_indices == above_cutoff.frame_indices == list(range(72, 132))
    first_features = np.asarray(below_cutoff.features)
    second_features = np.asarray(above_cutoff.features)
    np.testing.assert_allclose(first_features[:, 1], 0, atol=1e-5, rtol=0)
    assert np.any(second_features[:, 1] > 0)


def test_ac18_phase3_feature_and_delivery_checklists_are_completed():
    root = Path(__file__).parents[1]
    feature_tasks = (root / "docs/features/stt-and-model-serving/tasks.md").read_text()
    assert "- [ ]" not in feature_tasks
    assert feature_tasks.count("- [x]") >= 8
    delivery = (root / "docs/specs/delivery-plan.md").read_text()
    phase3 = delivery.split("## Phase 3", 1)[1].split("## Phase 4", 1)[0]
    assert "- [ ]" not in phase3 and "- [x]" in phase3


@pytest.mark.parametrize("axis", [4, 5])
def test_ac13_minutes_features_follow_independent_kadane_reference(tmp_path, axis):
    store = MemoryS3()
    feature_store(store, count=200, transcripts=False)
    first, last, seed = 136, 196, 160
    positions = np.arange(first, last)
    minutes = np.maximum(0, seed - positions if axis == 4 else positions - seed) * 5 / 60
    odds = 1.0 - minutes
    at_seed = seed - first
    expected_start = (seed - int(np.argmax(np.cumsum(odds[at_seed::-1])))) * 5.0
    expected_end = (seed + int(np.argmax(np.cumsum(odds[at_seed:]))) + 1) * 5.0
    weight = [0.0] * 6
    weight[axis] = -1.0
    head = sample_head(mean=[0.0] * 6, std=[1.0] * 6, weight=weight, bias=1.0)
    payload = expansion_payload(seed=seed, available=200, total=197, running_img_mean=[0.5, 0.5] + [0.0] * 766)
    with service_client(configured_settings(tmp_path, head=head), store) as client:
        response = client.post("/v1/expand", json=payload)
    assert response.status_code == 200, response.text
    assert response.json()["mode"] == "learned"
    assert response.json()["start_sec"] == expected_start
    assert response.json()["end_sec"] == expected_end


def _commercial_provider(provider_name, transport, retries=0):
    settings = Settings(_env_file=None, stt_provider=provider_name, deepgram_api_key="fixture",
                        google_application_credentials="fixture.json", azure_speech_key="fixture",
                        azure_speech_region="eastus", stt_max_retries=retries)
    options = {"token_provider": lambda: "fixture"} if provider_name == "google" else {}
    return public_module("serving.stt").create_stt_provider(settings, transport=transport, **options)


@pytest.mark.parametrize("provider_name", ["deepgram", "google", "azure"])
@pytest.mark.parametrize("status", [400, 401, 403, 429, 502, 503, 504])
def test_ac05_stt_errors_preserve_retry_semantics_and_do_not_leak_payload(stt_request, provider_name, status):
    contracts = public_module("serving.stt.contracts")
    error_type = contracts.STTRetryableError if status in {429, 502, 503, 504} else contracts.STTError
    provider = _commercial_provider(provider_name, httpx.MockTransport(
        lambda request: httpx.Response(status, headers={"Retry-After": "4"}, text="private-provider-response"),
    ))
    with pytest.raises(error_type) as caught:
        provider.transcribe(stt_request)
    assert type(caught.value) is error_type
    assert caught.value.status_code == status and caught.value.provider == provider_name
    assert "private-provider-response" not in str(caught.value)
    if status in {429, 502, 503, 504}:
        assert caught.value.retry_after_sec == 4.0


@pytest.mark.parametrize("provider_name", ["deepgram", "google", "azure"])
def test_ac05_stt_timeout_is_retryable(stt_request, provider_name):
    def timeout(request):
        raise httpx.ReadTimeout("private-provider-response", request=request)

    provider = _commercial_provider(provider_name, httpx.MockTransport(timeout))
    error_type = public_module("serving.stt.contracts").STTRetryableError
    with pytest.raises(error_type) as caught:
        provider.transcribe(stt_request)
    assert caught.value.provider == provider_name
    assert "private-provider-response" not in str(caught.value)


def test_ac05_factory_retries_transport_failure_then_returns_filtered_v2_response(stt_request):
    calls = []

    def handler(request):
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(429, headers={"Retry-After": "0"})
        return httpx.Response(200, json={"results": {"utterances": [
            {"start": 0, "end": 0.5, "transcript": "Hãy Đăng Ký Kênh ngay!"},
            {"start": 0.6, "end": 1.0, "transcript": "Áo cotton 99k"},
        ]}})

    provider = _commercial_provider("deepgram", httpx.MockTransport(handler), retries=1)
    response = provider.transcribe(stt_request)
    assert len(calls) == 2 and all(call.content == stt_request.audio_bytes for call in calls)
    assert [segment.text for segment in response.segments] == ["Áo cotton 99k"]


def test_ac05_deepgram_honors_alternate_wav_mime_type(stt_request):
    audio = io.BytesIO()
    with wave.open(audio, "wb") as writer:
        writer.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        writer.writeframes(b"\0\0" * 16000)
    wav_request = STTRequest(
        session_id=SESSION_ID, segment_index=1, audio_bytes=audio.getvalue(), mime_type="audio/wav",
    )
    calls = []

    def handler(request):
        calls.append(request)
        assert request.headers["content-type"] == "audio/wav"
        assert request.content == wav_request.audio_bytes
        return httpx.Response(200, json={"results": {"utterances": [
            {"start": 0, "end": 0.8, "transcript": "Áo cotton"},
        ]}})

    response = _commercial_provider("deepgram", httpx.MockTransport(handler)).transcribe(wav_request)
    assert len(calls) == 1
    assert [(segment.start_sec, segment.end_sec, segment.text) for segment in response.segments] == [
        (0, 0.8, "Áo cotton"),
    ]


def _make_wav_request(duration_sec: float = 1.0) -> STTRequest:
    audio = io.BytesIO()
    with wave.open(audio, "wb") as writer:
        writer.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        writer.writeframes(b"\0\0" * int(16000 * duration_sec))
    return STTRequest(
        session_id=SESSION_ID, segment_index=1, audio_bytes=audio.getvalue(), mime_type="audio/wav",
    )


def test_deepgram_drops_zero_duration_word_and_keeps_utterance_text():
    req = _make_wav_request(2.0)

    def handler(_request):
        return httpx.Response(200, json={"results": {"utterances": [{
            "start": 0.1, "end": 1.8, "transcript": "Xin chào mọi người ơi",
            "words": [
                {"start": 0.1, "end": 0.5, "word": "xin", "punctuated_word": "Xin"},
                {"start": 1.8, "end": 1.8, "word": "ơi", "punctuated_word": "ơi"},
            ],
        }]}})

    response = _commercial_provider("deepgram", httpx.MockTransport(handler)).transcribe(req)
    assert len(response.segments) == 1
    seg = response.segments[0]
    assert seg.text == "Xin chào mọi người ơi"
    assert seg.start_sec == pytest.approx(0.1)
    assert seg.end_sec == pytest.approx(1.8)
    assert [w.text for w in seg.words] == ["Xin"]


def test_deepgram_clamps_trailing_word_and_utterance_past_chunk_duration():
    req = _make_wav_request(2.0)

    def handler(_request):
        return httpx.Response(200, json={"results": {"utterances": [{
            "start": 0.2, "end": 2.45, "transcript": "Năm mươi nghìn",
            "words": [
                {"start": 0.2, "end": 1.9, "word": "năm", "punctuated_word": "Năm"},
                {"start": 1.9, "end": 2.0, "word": "mươi", "punctuated_word": "mươi"},
                {"start": 2.0, "end": 2.45, "word": "nghìn", "punctuated_word": "nghìn"},
            ],
        }]}})

    response = _commercial_provider("deepgram", httpx.MockTransport(handler)).transcribe(req)
    assert len(response.segments) == 1
    seg = response.segments[0]
    assert seg.text == "Năm mươi nghìn"
    assert seg.end_sec == pytest.approx(2.0)
    assert [w.text for w in seg.words] == ["Năm", "mươi"]
    assert all(w.end_sec <= 2.0 for w in seg.words)


def test_deepgram_word_fallback_skips_zero_and_past_duration_words():
    req = _make_wav_request(2.0)

    def handler(_request):
        return httpx.Response(200, json={"results": {"channels": [{"alternatives": [{"words": [
            {"start": 0.1, "end": 0.6, "word": "chốt", "punctuated_word": "Chốt"},
            {"start": 0.6, "end": 0.6, "word": "ạ", "punctuated_word": "ạ"},
            {"start": 0.7, "end": 2.3, "word": "đơn", "punctuated_word": "đơn"},
            {"start": 2.3, "end": 2.6, "word": "nhé", "punctuated_word": "nhé"},
        ]}]}]}})

    response = _commercial_provider("deepgram", httpx.MockTransport(handler)).transcribe(req)
    assert len(response.segments) == 1
    seg = response.segments[0]
    assert seg.text == "Chốt đơn"
    assert seg.end_sec == pytest.approx(2.0)
    assert [w.text for w in seg.words] == ["Chốt", "đơn"]


@pytest.mark.parametrize("payload", [
    {"results": {"utterances": [{"start": 1.2, "end": 0.8, "transcript": "bad"}]}},
    {"results": {"utterances": [{"start": 0.1, "end": 0.9, "transcript": "bad",
                                  "words": [{"start": 0.5, "end": 0.4, "word": "bad"}]}]}},
    {"results": {"channels": [{"alternatives": [{"words": [{"start": 0.9, "end": 0.3, "word": "bad"}]}]}]}},
])
def test_deepgram_inverted_timestamps_still_raise(payload):
    contracts = public_module("serving.stt.contracts")
    req = _make_wav_request(2.0)
    provider = _commercial_provider("deepgram", httpx.MockTransport(lambda _r: httpx.Response(200, json=payload)))
    with pytest.raises(contracts.STTError, match="deepgram returned invalid timestamps"):
        provider.transcribe(req)
