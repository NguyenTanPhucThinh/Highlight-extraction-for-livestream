"""Independent Phase 2 adversarial checks against the locked v2 contracts."""

from __future__ import annotations

import io
import json
import math
import unicodedata
from collections import Counter
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from uuid import uuid4

import httpx
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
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
from sqlalchemy import create_engine, event, text

from serving.api.main import create_app
from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements
from serving.common.events import make_highlight_id, make_seed_id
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


def _make_archive_app(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'phase4_archive_verify.sqlite'}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    with engine.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)

    settings = Settings(_env_file=None)
    store = MemoryS3()
    app = create_app(
        settings,
        db_engine=engine,
        s3_client=store,
        public_s3_client=object(),
        kafka_producer=object(),
        sse_poll_interval_sec=0.05,
    )
    return engine, settings, store, app


def _seed_archive_clip(
    engine,
    settings: Settings,
    store: MemoryS3,
    *,
    channel_id: str | None,
    unique_id: str,
    session_id: str,
    started_at: str,
    start_sec: float,
    end_sec: float,
    cut_status: str,
    vlm_status: str,
    review_status: str = "UNREVIEWED",
) -> str:
    now_iso = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        if channel_id is not None and conn.execute(
            text("SELECT id FROM channels WHERE id = :id"), {"id": channel_id}
        ).first() is None:
            conn.execute(
                text("""
                    INSERT INTO channels (id, unique_id, display_name, enabled, live_status, poll_interval_sec,
                                          created_at, updated_at)
                    VALUES (:id, :uid, :uid, 1, 'OFFLINE', 30, :at, :at)
                """),
                {"id": channel_id, "uid": unique_id, "at": now_iso},
            )
        if conn.execute(text("SELECT id FROM sessions WHERE id = :id"), {"id": session_id}).first() is None:
            conn.execute(
                text("""
                    INSERT INTO sessions (
                        id, channel_id, source_mode, room_title, status, ws_status,
                        total_segments, processed_segments, processed_minutes, duration_sec,
                        highlights_finalized, started_at, updated_at
                    ) VALUES (:id, :cid, 'replay', 'Archive Live', 'READY', 'REPLAY',
                              2, 2, 1.0, 300.0, 1, :started, :at)
                """),
                {"id": session_id, "cid": channel_id, "started": started_at, "at": now_iso},
            )
        seed_id = make_seed_id(session_id, int(start_sec // 5), int(start_sec // 5) + 1)
        if conn.execute(text("SELECT id FROM highlight_seeds WHERE id = :id"), {"id": seed_id}).first() is None:
            conn.execute(
                text("""
                    INSERT INTO highlight_seeds (
                        id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec,
                        run_frame_count, confidence, model_version, status
                    ) VALUES (:id, :sid, :rf, :re, :re, :ss, 2, 0.9, 'model2-v1', 'EXPANDED')
                """),
                {
                    "id": seed_id,
                    "sid": session_id,
                    "rf": int(start_sec // 5),
                    "re": int(start_sec // 5) + 1,
                    "ss": start_sec,
                },
            )
        hid = make_highlight_id(session_id, start_sec, end_sec)
        conn.execute(
            text("""
                INSERT INTO highlights (
                    id, session_id, batch_seq, source_seed_id, start_sec, end_sec,
                    confidence, expansion_mode, head_version, created_at
                ) VALUES (:id, :sid, 0, :seed_id, :s, :e, 0.9, 'learned', 'head-v2', :at)
            """),
            {"id": hid, "sid": session_id, "seed_id": seed_id, "s": start_sec, "e": end_sec, "at": now_iso},
        )
        cid = str(uuid4())
        conn.execute(
            text("""
                INSERT INTO clips (
                    id, session_id, highlight_id, cut_status, clip_minio_uri, cut_mode,
                    actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms,
                    vlm_status, product_name, explanation_json, review_status, created_at, updated_at
                ) VALUES (
                    :id, :sid, :hid, :cut_status, :vuri, 'stream_copy',
                    :s, :e, :dur, 1024, 40,
                    :vlm_status, :pname, :expl, :rstatus, :at, :at
                )
            """),
            {
                "id": cid,
                "sid": session_id,
                "hid": hid,
                "cut_status": cut_status,
                "vuri": f"s3://{settings.minio_bucket}/clips/{session_id}/{hid}.mp4" if cut_status == "READY" else None,
                "s": start_sec,
                "e": end_sec,
                "dur": end_sec - start_sec,
                "vlm_status": vlm_status,
                "pname": "Archive Product" if vlm_status == "READY" else None,
                "expl": json.dumps({"highlight_type": "flash_deal", "summary": "Deal", "special_reason": "Spike"})
                if vlm_status == "READY"
                else None,
                "rstatus": review_status,
                "at": now_iso,
            },
        )
    if cut_status == "READY":
        store.objects[BUCKET, f"clips/{session_id}/{hid}.mp4"] = b"MP4"
    return cid


@pytest.mark.parametrize(
    ("cut_status", "vlm_status"),
    [("READY", "PENDING"), ("READY", "FAILED"), ("FAILED", "PENDING"), ("FAILED", "FAILED"), ("FAILED", "READY")],
)
def test_phase4_pure_archive_hides_incomplete_state_across_library_and_exports(tmp_path, cut_status, vlm_status):
    engine, settings, store, app = _make_archive_app(tmp_path)
    try:
        now = datetime.now(UTC).isoformat()
        chan_ready = str(uuid4())
        sid_ready = str(uuid4())
        _seed_archive_clip(
            engine,
            settings,
            store,
            channel_id=chan_ready,
            unique_id="ready_shop",
            session_id=sid_ready,
            started_at=now,
            start_sec=10.0,
            end_sec=40.0,
            cut_status="READY",
            vlm_status="READY",
        )
        chan_inc = str(uuid4())
        sid_inc = str(uuid4())
        cid_inc = _seed_archive_clip(
            engine,
            settings,
            store,
            channel_id=chan_inc,
            unique_id="incomplete_shop",
            session_id=sid_inc,
            started_at=now,
            start_sec=10.0,
            end_sec=40.0,
            cut_status=cut_status,
            vlm_status=vlm_status,
            review_status="APPROVED",
        )

        with TestClient(app) as client:
            channels = client.get("/api/v1/library/channels").json()
            assert [row["channel_id"] for row in channels] == [chan_ready]
            assert client.get(f"/api/v1/library/channels/{chan_inc}/sessions").json() == []
            assert client.get(f"/api/v1/library/clips?channel_id={chan_inc}").json()["total"] == 0
            assert client.get("/api/v1/library/clips?vlm_status=PENDING").json()["total"] == 0
            assert client.get("/api/v1/library/clips?vlm_status=FAILED").json()["total"] == 0
            for export_req in (
                {"scope": "selected", "clip_ids": [cid_inc]},
                {"scope": "session", "session_id": sid_inc},
                {"scope": "channel", "channel_id": chan_inc},
            ):
                resp = client.post("/api/v1/exports", json=export_req)
                assert resp.status_code == 422
                assert resp.json()["error_code"] == "EXPORT_EMPTY_SELECTION"
    finally:
        engine.dispose()


def test_phase4_pure_archive_counts_match_across_channels_sessions_clips_and_exports(tmp_path):
    engine, settings, store, app = _make_archive_app(tmp_path)
    try:
        now = datetime.now(UTC)
        chan = str(uuid4())
        sid_completed = str(uuid4())
        sid_newer_incomplete = str(uuid4())
        _seed_archive_clip(
            engine,
            settings,
            store,
            channel_id=chan,
            unique_id="parity_shop",
            session_id=sid_completed,
            started_at=(now - timedelta(hours=1)).isoformat(),
            start_sec=10.0,
            end_sec=40.0,
            cut_status="READY",
            vlm_status="READY",
            review_status="APPROVED",
        )
        _seed_archive_clip(
            engine,
            settings,
            store,
            channel_id=chan,
            unique_id="parity_shop",
            session_id=sid_completed,
            started_at=(now - timedelta(hours=1)).isoformat(),
            start_sec=50.0,
            end_sec=80.0,
            cut_status="READY",
            vlm_status="READY",
            review_status="REJECTED",
        )
        _seed_archive_clip(
            engine,
            settings,
            store,
            channel_id=chan,
            unique_id="parity_shop",
            session_id=sid_completed,
            started_at=(now - timedelta(hours=1)).isoformat(),
            start_sec=90.0,
            end_sec=120.0,
            cut_status="READY",
            vlm_status="PENDING",
            review_status="APPROVED",
        )
        _seed_archive_clip(
            engine,
            settings,
            store,
            channel_id=chan,
            unique_id="parity_shop",
            session_id=sid_newer_incomplete,
            started_at=now.isoformat(),
            start_sec=10.0,
            end_sec=40.0,
            cut_status="READY",
            vlm_status="FAILED",
        )

        with TestClient(app) as client:
            ch_row = client.get("/api/v1/library/channels").json()[0]
            sess_rows = client.get(f"/api/v1/library/channels/{chan}/sessions").json()
            clips_page = client.get(f"/api/v1/library/clips?channel_id={chan}").json()
            export_job = client.post(
                "/api/v1/exports",
                json={"scope": "channel", "channel_id": chan, "include_rejected": True},
            ).json()

            assert ch_row["session_count"] == 1
            assert ch_row["latest_session_id"] == sid_completed
            assert ch_row["clip_count"] == 2
            assert ch_row["approved_count"] == 1
            assert [s["session_id"] for s in sess_rows] == [sid_completed]
            assert sess_rows[0]["clip_count"] == 2
            assert sess_rows[0]["approved_count"] == 1
            assert clips_page["total"] == 2
            assert export_job["total_clips"] == 2
    finally:
        engine.dispose()
