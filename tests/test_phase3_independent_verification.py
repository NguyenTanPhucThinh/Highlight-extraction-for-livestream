"""Independent Phase 2 adversarial checks against the locked v2 contracts."""

from __future__ import annotations

import io
import json
import math
import unicodedata
from collections import Counter
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import httpx
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from phase3_fixtures import (
    BUCKET,
    FEATURE_PREFIX,
    MemoryS3,
    configured_settings,
    detector_frame,
    detector_payload,
    encode_payload,
    expansion_payload,
    feature_store,
    public_module,
    service_client,
    vlm_payload,
)

from serving.common.config import Settings
from serving.common.inference import ExpandRequest, Model2PredictRequest
from serving.common.stt import TranscriptSegment


@pytest.mark.parametrize("entrypoint", ["http", "factory"])
@pytest.mark.parametrize("value", [-1e308, 1e308])
def test_ac11_extreme_finite_chat_value_preserves_probability(tmp_path, entrypoint, value):
    settings = configured_settings(tmp_path)
    frame = detector_frame()
    frame["chat_counts_z"]["comments_count"] = value
    payload = detector_payload([frame])
    request = Model2PredictRequest.model_validate(payload)
    if entrypoint == "factory":
        result = public_module("serving.model_service").create_model2_predictor(settings).predict(request)
        score = result.predictions[0].score
    else:
        with service_client(settings, MemoryS3()) as client:
            response = client.post("/v1/model2/predict", json=payload)
        assert response.status_code == 200, response.text
        score = response.json()["predictions"][0]["score"]
    assert math.isfinite(score) and 0.0 <= score <= 1.0


@pytest.mark.parametrize("entrypoint", ["http", "factory"])
def test_expansion_corrupt_in_window_parquet_falls_back_without_losing_readiness(tmp_path, entrypoint):
    store = MemoryS3()
    feature_store(store, count=40)
    store.objects[BUCKET, f"{FEATURE_PREFIX}frames_000012_000012.parquet"] = b"invalid parquet"
    settings = configured_settings(tmp_path)
    payload = expansion_payload(seed=12, available=40, total=40)
    if entrypoint == "factory":
        expander = public_module("serving.model_service").create_clip_expander(settings, s3_client=store)
        result = expander.expand(ExpandRequest.model_validate(payload)).model_dump()
    else:
        with service_client(settings, store) as client:
            response = client.post("/v1/expand", json=payload)
            assert response.status_code == 200, response.text
            assert client.get("/health").status_code == 200
        result = response.json()
    assert result["mode"] == "fixed"
    assert (result["start_sec"], result["end_sec"]) == (0.0, 180.0)


@pytest.mark.parametrize("field", ["frames_tar_uri", "audio_flac_uri"])
def test_encoder_rejects_one_traversal_uri_before_external_io(tmp_path, field):
    store = MemoryS3()
    payload = encode_payload(store)
    payload[field] = f"s3://{BUCKET}/sessions/../outside"
    with service_client(configured_settings(tmp_path), store) as client:
        response = client.post("/v1/encode", json=payload)
    assert response.status_code == 422, response.text
    assert store.read_keys == []
    assert store.write_keys == []


def test_ac08_replay_returns_persisted_missing_image_flags(tmp_path):
    store = MemoryS3()
    payload = encode_payload(store, entries={})
    with service_client(configured_settings(tmp_path), store) as client:
        first = client.post("/v1/encode", json=payload)
        assert first.status_code == 200, first.text
        assert first.json()["has_image_flags"] == [False, False]
        key = first.json()["artifact_uri"].removeprefix(f"s3://{BUCKET}/")
        original = store.objects[BUCKET, key]
        replay = client.post("/v1/encode", json=encode_payload(store))
    assert replay.status_code in {200, 409}, replay.text
    assert store.objects[BUCKET, key] == original
    if replay.status_code == 200:
        assert replay.json()["has_image_flags"] == [False, False]


def _paired_shards(store):
    keys = sorted(key for bucket, key in store.objects if bucket == BUCKET and key.endswith(".parquet"))
    for offset in range(0, len(keys), 2):
        group = keys[offset:offset + 2]
        tables = [pq.read_table(io.BytesIO(store.objects.pop((BUCKET, key)))) for key in group]
        combined = pa.concat_tables(tables)
        indices = combined["frame_index"].to_pylist()
        output = io.BytesIO()
        pq.write_table(combined, output)
        key = f"{FEATURE_PREFIX}frames_{min(indices):06d}_{max(indices):06d}.parquet"
        store.objects[BUCKET, key] = output.getvalue()


@pytest.mark.parametrize("mutation", ["before_slice", "at_end"])
def test_ac14_o1_ignores_outside_rows_in_overlapping_two_frame_shards(tmp_path, mutation):
    store = MemoryS3()
    vectors = feature_store(store, count=181, transcripts=False)
    _paired_shards(store)
    settings = configured_settings(tmp_path)
    expander = public_module("serving.model_service").create_clip_expander(settings, s3_client=store)
    request = ExpandRequest.model_validate(expansion_payload(running_img_mean=vectors[:133].mean(axis=0).tolist()))
    before = expander.feature_trace(request)
    assert before.mode == "learned"
    index = 62 if mutation == "before_slice" else 133
    first = index - index % 2
    key = f"{FEATURE_PREFIX}frames_{first:06d}_{first + 1:06d}.parquet"
    table = pq.read_table(io.BytesIO(store.objects[BUCKET, key]))
    rows = table.to_pylist()
    rows[index % 2]["image_vector"] = [100.0] * 768
    output = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), output)
    store.objects[BUCKET, key] = output.getvalue()
    after = expander.feature_trace(request)
    assert after.mode == "learned"
    assert (after.start_sec, after.end_sec) == (before.start_sec, before.end_sec)
    np.testing.assert_array_equal(after.features, before.features)
    np.testing.assert_array_equal(after.log_odds, before.log_odds)


def _textual_expansion_snapshot(frames_per_segment):
    store = MemoryS3()
    vectors = feature_store(store, count=400, span=(140, 173), transcripts=False)
    if frames_per_segment == 2:
        _paired_shards(store)
    timed_words = []
    for segment_index, first_frame in enumerate(range(0, 400, frames_per_segment)):
        product = 140 <= first_frame < 174 or 8 <= first_frame < 14
        text = "ao cotton mem dep re ben nhe xinh" if product else "noi inox bep nau ngon sach bong sang"
        if first_frame in {140, 174}:
            text = "qua mã tiếp theo " + text
        start_sec = first_frame * 5.0
        end_sec = (first_frame + frames_per_segment) * 5.0
        segment = {"start_sec": start_sec, "end_sec": end_sec, "text": text}
        store.objects[BUCKET, f"{FEATURE_PREFIX}segments_{segment_index:05d}.jsonl"] = (
            json.dumps(segment, ensure_ascii=False) + "\n").encode()
        tokens = text.lower().split()
        width = (end_sec - start_sec) / len(tokens)
        timed_words.extend((start_sec + (position + 0.5) * width, token)
                           for position, token in enumerate(tokens))
    windows = []
    for frame_index in range(197):
        tokens = [token for timestamp, token in timed_words
                  if frame_index * 5 - 7.5 <= timestamp < frame_index * 5 + 12.5]
        windows.append(set(tokens) | {f"{left} {right}"
                                     for left, right in zip(tokens, tokens[1:], strict=False)})
    global_df = Counter(gram for window in windows for gram in window)
    local_vocabulary = set().union(*windows[127:197])
    pruned_df = {gram: global_df[gram] for gram in local_vocabulary}
    assert any(4 <= count <= 0.25 * 197 for count in pruned_df.values())
    payload = expansion_payload(seed=160, available=400, total=197,
                                running_img_mean=vectors[:197].mean(axis=0).tolist(),
                                running_df_counts=pruned_df)
    return store, payload


@pytest.mark.parametrize("frames_per_segment", [1, 2])
def test_ac14_removing_old_parquet_preserves_transcript_identity_and_expansion(tmp_path, frames_per_segment):
    store, payload = _textual_expansion_snapshot(frames_per_segment)
    request = ExpandRequest.model_validate(payload)
    settings = configured_settings(tmp_path)
    expander = public_module("serving.model_service").create_clip_expander(settings, s3_client=store)
    before = expander.feature_trace(request)
    assert before.mode == "learned"
    assert np.any(np.asarray(before.features)[:, 1] > 0)
    assert np.any(np.asarray(before.features)[:, 3] > 0)
    with service_client(settings, store) as client:
        before_http = client.post("/v1/expand", json=payload)
        assert before_http.status_code == 200, before_http.text
        removed = []
        for bucket, key in list(store.objects):
            if key.endswith(".parquet"):
                last_frame = int(key.rsplit("_", 1)[1].removesuffix(".parquet"))
                if last_frame < 127:
                    del store.objects[bucket, key]
                    removed.append(key)
        assert len(removed) == 127 // frames_per_segment
        assert any(key.endswith("frames_000398_000399.parquet") or key.endswith("frames_000399_000399.parquet")
                   for _, key in store.objects)
        store.read_keys.clear()
        after = expander.feature_trace(request)
        after_embedded = expander.expand(request)
        after_http = client.post("/v1/expand", json=payload)
    assert after_http.status_code == 200, after_http.text
    assert after.mode == after_embedded.mode == before_http.json()["mode"] == after_http.json()["mode"] == "learned"
    expected_bounds = (before.start_sec, before.end_sec)
    assert (after.start_sec, after.end_sec) == expected_bounds
    assert (after_embedded.start_sec, after_embedded.end_sec) == expected_bounds
    for response in [before_http, after_http]:
        assert (response.json()["start_sec"], response.json()["end_sec"]) == expected_bounds
    np.testing.assert_array_equal(after.features, before.features)
    np.testing.assert_array_equal(after.log_odds, before.log_odds)
    assert not set(removed).intersection(store.read_keys)


@pytest.mark.parametrize("first_frame", [3, 300, 400])
def test_ac14_outside_slice_shard_width_cannot_change_snapshot(tmp_path, first_frame):
    store, payload = _textual_expansion_snapshot(2)
    request = ExpandRequest.model_validate(payload)
    settings = configured_settings(tmp_path)
    expander = public_module("serving.model_service").create_clip_expander(settings, s3_client=store)
    before = expander.feature_trace(request)
    assert before.mode == "learned"
    assert (before.start_sec, before.end_sec) == (700.0, 875.0)
    table = pq.read_table(io.BytesIO(store.objects[BUCKET, f"{FEATURE_PREFIX}frames_000398_000399.parquet"]))
    row = table.to_pylist()[0]
    output = io.BytesIO()
    rows = [{**row, "frame_index": index} for index in range(first_frame, first_frame + 3)]
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), output)
    key = f"{FEATURE_PREFIX}frames_{first_frame:06d}_{first_frame + 2:06d}.parquet"
    with service_client(settings, store) as client:
        before_http = client.post("/v1/expand", json=payload)
        assert before_http.status_code == 200, before_http.text
        original_objects = dict(store.objects)
        store.objects[BUCKET, key] = output.getvalue()
        assert {identity: content for identity, content in store.objects.items()
                if identity != (BUCKET, key)} == original_objects
        store.read_keys.clear()
        after = expander.feature_trace(request)
        after_embedded = expander.expand(request)
        after_http = client.post("/v1/expand", json=payload)
    assert after_http.status_code == 200, after_http.text
    assert after.mode == after_embedded.mode == before_http.json()["mode"] == after_http.json()["mode"] == "learned"
    expected_bounds = (before.start_sec, before.end_sec)
    assert (after.start_sec, after.end_sec) == expected_bounds
    assert (after_embedded.start_sec, after_embedded.end_sec) == expected_bounds
    for response in [before_http, after_http]:
        assert (response.json()["start_sec"], response.json()["end_sec"]) == expected_bounds
    np.testing.assert_array_equal(after.features, before.features)
    np.testing.assert_array_equal(after.log_odds, before.log_odds)
    assert key not in store.read_keys


@pytest.mark.parametrize(("widths", "expected_cadence"), [([2, 2, 3], 2), ([3, 2], 2), ([1, 1, 2], 1)])
def test_transcript_cadence_uses_local_mode_and_canonical_tie_break(widths, expected_cadence):
    store = MemoryS3()
    feature_store(store, count=1, transcripts=False)
    table = pq.read_table(io.BytesIO(next(iter(store.objects.values()))))
    row = table.to_pylist()[0]
    store.objects.clear()
    first_frame = 10
    for width in widths:
        output = io.BytesIO()
        rows = [{**row, "frame_index": index} for index in range(first_frame, first_frame + width)]
        pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), output)
        key = f"{FEATURE_PREFIX}frames_{first_frame:06d}_{first_frame + width - 1:06d}.parquet"
        store.objects[BUCKET, key] = output.getvalue()
        first_frame += width
    segment = {"start_sec": 90.0, "end_sec": 95.0, "text": "áo cotton"}
    segment_key = f"{FEATURE_PREFIX}segments_{18 // expected_cadence:05d}.jsonl"
    store.objects[BUCKET, segment_key] = (json.dumps(segment) + "\n").encode()
    module = public_module("serving.model_service.expansion")
    _, segments = module.load_feature_slice(store, f"s3://{BUCKET}/{FEATURE_PREFIX}", 10, 20, available_frames=20)
    assert [item.model_dump(include={"start_sec", "end_sec", "text"}) for item in segments] == [segment]
    assert segment_key in store.read_keys


def test_ac03_diacritic_folding_handles_decomposed_unicode():
    module = public_module("serving.stt.hallucination_filter")
    text = unicodedata.normalize("NFD", "Hãy ĐĂNG KÝ KÊNH ngay!")
    segment = TranscriptSegment(start_sec=0.0, end_sec=1.0, text=text)
    result = module.filter_hallucinated_segments([segment])
    assert result.segments == []
    assert result.dropped_count == 1
    assert result.dropped_by_reason == {"blocklist": 1}


@pytest.mark.parametrize("provider_name", ["gemini", "openai_compatible"])
def test_ac17_http_date_retry_after_is_preserved(provider_name):
    module = public_module("serving.vlm_worker")
    settings = Settings(_env_file=None, vlm_provider=provider_name, vlm_api_key="phase3-fixture",
                        vlm_model="fixture-model", vlm_base_url="https://vlm.invalid/v1", vlm_max_retries=0)
    retry_at = datetime.now(UTC) + timedelta(seconds=90)
    calls = []

    def throttled(request):
        calls.append(request)
        return httpx.Response(429, headers={"Retry-After": format_datetime(retry_at, usegmt=True)})

    with httpx.Client(transport=httpx.MockTransport(throttled)) as client:
        provider = module.create_vlm_provider(settings, http_client=client)
        with pytest.raises(module.VLMRetryableError) as caught:
            provider.extract_product(vlm_payload())
    assert len(calls) == 1
    assert 80.0 <= caught.value.retry_after_sec <= 90.0


@pytest.mark.parametrize("provider_name", ["gemini", "openai_compatible"])
def test_ac17_negative_best_frame_is_clamped_to_supplied_keyframes(provider_name):
    module = public_module("serving.vlm_worker")
    settings = Settings(_env_file=None, vlm_provider=provider_name, vlm_api_key="phase3-fixture",
                        vlm_model="fixture-model", vlm_base_url="https://vlm.invalid/v1", vlm_max_retries=0)
    content = json.dumps({"product_name": "Áo cotton", "price_text": "99k", "promo_text": None,
                          "product_confidence": 0.8, "best_frame_index": -1})
    if provider_name == "gemini":
        body = {"candidates": [{"content": {"parts": [{"text": content}]}}]}
    else:
        body = {"choices": [{"message": {"content": content}}]}
    with httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=body))) as client:
        result = module.create_vlm_provider(settings, http_client=client).extract_product(vlm_payload())
    assert result.best_frame_index in {83, 91, 98}
    assert result.product_name == "Áo cotton" and result.product_confidence == 0.8
