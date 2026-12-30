"""Focused tests for honest traces, 2-level lineage, SQL logs pagination, and session/library pagination."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, event, text

from serving.api.main import create_app
from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements
from serving.common.events import make_highlight_id, make_seed_id


class _ObjectStore:
    def head_bucket(self, *, Bucket: str) -> dict[str, str]:
        return {"Bucket": Bucket}


@pytest.fixture
def trace_stack(tmp_path: Path) -> Iterator[tuple[Engine, Settings, object]]:
    engine = create_engine(f"sqlite:///{tmp_path / 'trace_lineage.sqlite'}")

    @event.listens_for(engine, "connect")
    def _configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    with engine.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)

    settings = Settings(
        _env_file=None,
        minio_bucket="test-bucket",
        postgres_password="secret-pg-password",
        vlm_api_key="secret-vlm-api-key",
        replay_data_dir=str(tmp_path / "replay"),
    )

    def build_app():
        return create_app(
            settings=settings,
            db_engine=engine,
            s3_client=_ObjectStore(),
            kafka_producer=None,
            replay_launcher=SimpleNamespace(start_replay=lambda **_kw: None, stop_replay=lambda _sid: None),
            kafka_lag_provider=lambda _s: 0,
            operator_kafka_probe=lambda _s: {"probe_status": "ok", "status_reason": "ok", "topics": []},
        )

    yield engine, settings, build_app
    engine.dispose()


def _assert_problem(response, status: int, error_code: str | None = None) -> dict:
    assert response.status_code == status
    assert response.headers["content-type"] == "application/problem+json"
    body = response.json()
    assert body["status"] == status
    if error_code is not None:
        assert body["error_code"] == error_code
    assert "Traceback" not in response.text
    return body


def _insert_channel(engine: Engine, *, unique_id: str) -> str:
    cid = str(uuid4())
    now = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO channels (id, unique_id, display_name, enabled, live_status, created_at, updated_at) "
                "VALUES (:id, :uid, :name, 1, 'OFFLINE', :at, :at)"
            ),
            {"id": cid, "uid": unique_id, "name": unique_id.title(), "at": now},
        )
    return cid


def _insert_session(
    engine: Engine,
    *,
    channel_id: str | None = None,
    status: str = "READY",
    error_message: str | None = None,
    seconds_ago: int = 0,
) -> str:
    sid = str(uuid4())
    ts = (datetime.now(UTC) - timedelta(seconds=seconds_ago)).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO sessions "
                "(id, channel_id, source_mode, status, ws_status, error_message, started_at, updated_at) "
                "VALUES (:id, :cid, 'replay', :status, 'REPLAY', :err, :ts, :ts)"
            ),
            {"id": sid, "cid": channel_id, "status": status, "err": error_message, "ts": ts},
        )
    return sid


def _insert_segment(
    engine: Engine,
    *,
    session_id: str,
    segment_index: int,
    start_sec: float,
    end_sec: float,
    status: str = "SCORED",
) -> str:
    seg_id = str(uuid4())
    now = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO media_segments "
                "(id, session_id, segment_index, actual_start_sec, actual_end_sec, "
                "video_ts_uri, audio_flac_uri, frames_tar_uri, events_jsonl_uri, status, created_at, updated_at) "
                "VALUES (:id, :sid, :idx, :s, :e, :v, :a, :f, :ev, :status, :at, :at)"
            ),
            {
                "id": seg_id,
                "sid": session_id,
                "idx": segment_index,
                "s": start_sec,
                "e": end_sec,
                "v": f"s3://test-bucket/segments/{session_id}/{segment_index}.ts",
                "a": f"s3://test-bucket/audio/{session_id}/{segment_index}.flac",
                "f": f"s3://test-bucket/frames/{session_id}/{segment_index}.tar",
                "ev": f"s3://test-bucket/events/{session_id}/{segment_index}.jsonl",
                "status": status,
                "at": now,
            },
        )
    return seg_id


def _insert_highlight_and_clip(
    engine: Engine,
    *,
    session_id: str,
    run_start_frame: int,
    seed_frame: int,
    start_sec: float,
    end_sec: float,
    confidence: float,
    expansion_mode: str = "learned",
    head_version: str = "head-v1",
    cut_status: str = "READY",
    vlm_status: str = "READY",
    product_name: str | None = "Serum Pro",
    price_text: str | None = "$19",
    promo_text: str | None = "Flash 20%",
    create_clip: bool = True,
) -> tuple[str, str, str | None]:
    seed_id = make_seed_id(session_id, run_start_frame, seed_frame)
    hid = make_highlight_id(session_id, start_sec, end_sec)
    cid = str(uuid4()) if create_clip else None
    now = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO highlight_seeds "
                "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                "run_frame_count, confidence, model_version, status, created_at) "
                "VALUES (:id, :sid, :rs, :re, :sf, :ss, 3, :conf, 'm2-v1', 'EXPANDED', :at)"
            ),
            {
                "id": seed_id,
                "sid": session_id,
                "rs": run_start_frame,
                "re": seed_frame,
                "sf": seed_frame,
                "ss": seed_frame * 5.0,
                "conf": confidence,
                "at": now,
            },
        )
        conn.execute(
            text(
                "INSERT INTO highlights "
                "(id, session_id, batch_seq, source_seed_id, start_sec, end_sec, confidence, "
                "expansion_mode, head_version, created_at) "
                "VALUES (:id, :sid, 0, :seed_id, :s, :e, :conf, :mode, :hv, :at)"
            ),
            {
                "id": hid,
                "sid": session_id,
                "seed_id": seed_id,
                "s": start_sec,
                "e": end_sec,
                "conf": confidence,
                "mode": expansion_mode,
                "hv": head_version,
                "at": now,
            },
        )
        if cid is not None:
            conn.execute(
                text(
                    "INSERT INTO clips "
                    "(id, session_id, highlight_id, cut_status, clip_minio_uri, cut_mode, "
                    "actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms, "
                    "vlm_status, product_name, price_text, promo_text, product_confidence, "
                    "product_image_uri, best_frame_index, created_at, updated_at) "
                    "VALUES (:cid, :sid, :hid, :cs, :uri, 'stream_copy', :s, :e, :dur, 1024, 150, "
                    ":vs, :pname, :price, :promo, 0.91, :img, 1, :at, :at)"
                ),
                {
                    "cid": cid,
                    "sid": session_id,
                    "hid": hid,
                    "cs": cut_status,
                    "uri": f"s3://test-bucket/clips/{session_id}/{hid}.mp4" if cut_status == "READY" else None,
                    "s": start_sec,
                    "e": end_sec,
                    "dur": end_sec - start_sec,
                    "vs": vlm_status,
                    "pname": product_name,
                    "price": price_text,
                    "promo": promo_text,
                    "img": f"s3://test-bucket/clips/{session_id}/{hid}_product.jpg" if vlm_status == "READY" else None,
                    "at": now,
                },
            )
    return seed_id, hid, cid


def _insert_trace(
    engine: Engine,
    *,
    session_id: str,
    entity_type: str,
    entity_id: str,
    stage: str,
    service_name: str,
    status: str,
    worker_id: str | None = "worker-1",
    wait_ms: int = 10,
    processing_ms: int = 100,
    retry_count: int = 0,
    metadata: dict | None = None,
    error_message: str | None = None,
    seconds_ago: int = 0,
) -> int:
    started = datetime.now(UTC) - timedelta(seconds=seconds_ago)
    queued = started - timedelta(milliseconds=wait_ms)
    finished = started + timedelta(milliseconds=processing_ms)
    with engine.begin() as conn:
        res = conn.execute(
            text(
                "INSERT INTO pipeline_trace_events "
                "(session_id, entity_type, entity_id, stage, service_name, worker_id, status, "
                "queued_at, started_at, finished_at, wait_ms, processing_ms, retry_count, "
                "metadata_json, error_message, created_at) "
                "VALUES (:sid, :etype, :eid, :stage, :svc, :wid, :status, "
                ":q_at, :s_at, :f_at, :wms, :pms, :rc, :meta, :err, :c_at)"
            ),
            {
                "sid": session_id,
                "etype": entity_type,
                "eid": entity_id,
                "stage": stage,
                "svc": service_name,
                "wid": worker_id,
                "status": status,
                "q_at": queued.isoformat(),
                "s_at": started.isoformat(),
                "f_at": finished.isoformat(),
                "wms": wait_ms,
                "pms": processing_ms,
                "rc": retry_count,
                "meta": json.dumps(metadata or {}),
                "err": error_message,
                "c_at": started.isoformat(),
            },
        )
        return int(res.lastrowid)


# ===========================================================================
# AC 1 & AC 2: Honest Trace & Pagination
# ===========================================================================


def test_ac1_ac2_honest_trace_empty_and_paginated(trace_stack):
    engine, _, build_app = trace_stack

    # AC 1: Legacy session with segments, seeds, highlights, clips, and 0 trace rows
    legacy_sid = _insert_session(engine)
    _insert_segment(engine, session_id=legacy_sid, segment_index=0, start_sec=0.0, end_sec=10.0)
    _insert_highlight_and_clip(
        engine, session_id=legacy_sid, run_start_frame=0, seed_frame=1, start_sec=0.0, end_sec=10.0, confidence=0.9,
    )

    # AC 2: Session with 35 real trace rows (tests default limit=30 and has_more)
    traced_sid = _insert_session(engine)
    for idx in range(35):
        _insert_trace(
            engine,
            session_id=traced_sid,
            entity_type="segment",
            entity_id=str(idx),
            stage="collect_segment",
            service_name="collector",
            status="SUCCEEDED",
            seconds_ago=40 - idx,
        )

    with TestClient(build_app()) as client:
        legacy_res = client.get(f"/api/v1/operator/sessions/{legacy_sid}/trace")
        assert legacy_res.status_code == 200
        assert legacy_res.json() == {
            "session_id": legacy_sid,
            "has_trace_data": False,
            "spans": [],
            "total": 0,
            "has_more": False,
            "limit": 30,
            "offset": 0,
        }

        page1 = client.get(f"/api/v1/operator/sessions/{traced_sid}/trace")
        assert page1.status_code == 200
        p1 = page1.json()
        assert p1["has_trace_data"] is True
        assert p1["total"] == 35
        assert len(p1["spans"]) == 30
        assert p1["has_more"] is True
        assert p1["limit"] == 30
        assert p1["offset"] == 0

        page2 = client.get(f"/api/v1/operator/sessions/{traced_sid}/trace?offset=30&limit=30")
        p2 = page2.json()
        assert p2["has_trace_data"] is True
        assert p2["total"] == 35
        assert len(p2["spans"]) == 5
        assert p2["has_more"] is False
        assert p2["limit"] == 30
        assert p2["offset"] == 30

        # Filter matching 0 spans still reports has_trace_data=True when real rows exist
        empty_filter = client.get(f"/api/v1/operator/sessions/{traced_sid}/trace?status=FAILED").json()
        assert empty_filter["has_trace_data"] is True
        assert empty_filter["spans"] == []
        assert empty_filter["total"] == 0
        assert empty_filter["has_more"] is False

    with engine.connect() as conn:
        count = conn.execute(
            text("SELECT COUNT(*) FROM pipeline_trace_events WHERE session_id = :sid"),
            {"sid": legacy_sid},
        ).scalar_one()
    assert count == 0


# ===========================================================================
# AC 3: Level-1 Session Funnel Summary
# ===========================================================================


def test_ac3_trace_summary_funnel_stages_and_ranked_highlights(trace_stack):
    engine, _, build_app = trace_stack

    empty_sid = _insert_session(engine)
    _insert_segment(engine, session_id=empty_sid, segment_index=0, start_sec=0.0, end_sec=10.0)
    _insert_highlight_and_clip(
        engine, session_id=empty_sid, run_start_frame=0, seed_frame=1, start_sec=0.0, end_sec=10.0, confidence=0.8,
    )

    sid = _insert_session(engine)
    for idx in range(4):
        _insert_segment(
            engine,
            session_id=sid,
            segment_index=idx,
            start_sec=idx * 10.0,
            end_sec=(idx + 1) * 10.0,
        )

    seed1, hl1, clip1 = _insert_highlight_and_clip(
        engine,
        session_id=sid,
        run_start_frame=0,
        seed_frame=2,
        start_sec=0.0,
        end_sec=20.0,
        confidence=0.95,
        product_name="Glow Cream",
        price_text="$25",
        promo_text="BOGO",
    )
    seed2, hl2, clip2 = _insert_highlight_and_clip(
        engine,
        session_id=sid,
        run_start_frame=4,
        seed_frame=5,
        start_sec=20.0,
        end_sec=35.0,
        confidence=0.72,
        cut_status="READY",
        vlm_status="FAILED",
        product_name=None,
        price_text=None,
        promo_text=None,
    )
    # Highlight #3 without a clip yet
    _seed3, hl3, _clip3 = _insert_highlight_and_clip(
        engine,
        session_id=sid,
        run_start_frame=6,
        seed_frame=7,
        start_sec=30.0,
        end_sec=40.0,
        confidence=0.60,
        create_clip=False,
    )

    # Trace spans covering stages for hl1 (segments 0, 1) and hl2 (segments 2, 3)
    _insert_trace(
        engine, session_id=sid, entity_type="segment", entity_id="0",
        stage="collect_segment", service_name="collector", status="SUCCEEDED", wait_ms=10, processing_ms=100,
    )
    _insert_trace(
        engine, session_id=sid, entity_type="segment", entity_id="1",
        stage="collect_segment", service_name="collector", status="RETRYING", wait_ms=20, processing_ms=200,
    )
    _insert_trace(
        engine, session_id=sid, entity_type="segment", entity_id="2",
        stage="stt_api", service_name="stt", status="SKIPPED", wait_ms=5, processing_ms=50,
    )
    _insert_trace(
        engine, session_id=sid, entity_type="seed", entity_id=seed1,
        stage="model2_predict", service_name="spark", status="SUCCEEDED", wait_ms=15, processing_ms=300,
    )
    _insert_trace(
        engine, session_id=sid, entity_type="seed", entity_id=seed1,
        stage="expand_clip", service_name="spark", status="SUCCEEDED", wait_ms=10, processing_ms=120,
    )
    _insert_trace(
        engine, session_id=sid, entity_type="clip", entity_id=clip1,
        stage="clip_cut", service_name="cutter", status="SUCCEEDED", wait_ms=30, processing_ms=400,
    )
    _insert_trace(
        engine, session_id=sid, entity_type="clip", entity_id=clip2,
        stage="vlm_enrich", service_name="vlm-worker", status="FAILED",
        wait_ms=40, processing_ms=500, error_message="VLM timeout",
    )

    with TestClient(build_app()) as client:
        _assert_problem(client.get(f"/api/v1/operator/sessions/{uuid4()}/trace/summary"), 404, "SESSION_NOT_FOUND")

        empty_summary = client.get(f"/api/v1/operator/sessions/{empty_sid}/trace/summary")
        assert empty_summary.status_code == 200
        eb = empty_summary.json()
        assert eb["has_trace_data"] is False
        assert eb["total_spans"] == 0
        assert [s["stage"] for s in eb["stages"]] == [
            "collect_segment",
            "stt_api",
            "feature_encode",
            "model2_predict",
            "expand_clip",
            "clip_cut",
            "vlm_enrich",
        ]
        assert all(s["total_count"] == 0 and s["p50_ms"] == 0.0 for s in eb["stages"])
        assert len(eb["highlights"]) == 1
        assert eb["highlights"][0]["has_trace_data"] is False

        res = client.get(f"/api/v1/operator/sessions/{sid}/trace/summary")
        assert res.status_code == 200
        body = res.json()
        assert body["session_id"] == sid
        assert body["has_trace_data"] is True
        assert body["total_spans"] == 7
        assert [s["stage"] for s in body["stages"]] == [
            "collect_segment",
            "stt_api",
            "feature_encode",
            "model2_predict",
            "expand_clip",
            "clip_cut",
            "vlm_enrich",
        ]

        by_stage = {s["stage"]: s for s in body["stages"]}
        assert by_stage["collect_segment"]["total_count"] == 2
        assert by_stage["collect_segment"]["succeeded_count"] == 1
        assert by_stage["collect_segment"]["retrying_count"] == 1
        assert by_stage["collect_segment"]["avg_ms"] == 150.0
        assert by_stage["collect_segment"]["avg_wait_ms"] == 15.0
        assert by_stage["collect_segment"]["p50_ms"] == 150.0
        assert by_stage["collect_segment"]["p95_ms"] == 195.0
        assert by_stage["stt_api"]["skipped_count"] == 1
        assert by_stage["vlm_enrich"]["failed_count"] == 1

        highlights = body["highlights"]
        assert [h["highlight_id"] for h in highlights] == [hl1, hl2, hl3]
        assert [h["rank"] for h in highlights] == [1, 2, 3]

        h1_item = highlights[0]
        assert h1_item["clip_id"] == clip1
        assert h1_item["product_name"] == "Glow Cream"
        assert h1_item["price_text"] == "$25"
        assert h1_item["promo_text"] == "BOGO"
        assert h1_item["covered_segment_count"] == 2
        assert h1_item["has_trace_data"] is True
        assert h1_item["failed_stage_count"] == 0
        assert h1_item["total_processing_ms"] == 100 + 200 + 300 + 120 + 400

        h2_item = highlights[1]
        assert h2_item["clip_id"] == clip2
        assert h2_item["covered_segment_count"] == 2
        assert h2_item["has_trace_data"] is True
        assert h2_item["failed_stage_count"] == 1
        assert h2_item["total_processing_ms"] == 50 + 500

        h3_item = highlights[2]
        assert h3_item["clip_id"] is None
        assert h3_item["has_trace_data"] is False


# ===========================================================================
# AC 4: Level-2 Causal 7-Step Highlight Lineage
# ===========================================================================


def test_ac4_highlight_lineage_404_empty_pagination_and_status_precedence(trace_stack):
    engine, _, build_app = trace_stack

    sid = _insert_session(engine)
    other_sid = _insert_session(engine)

    # 12 segments covered by [0, 120) so steps 1-3 paginate cleanly
    for idx in range(12):
        _insert_segment(engine, session_id=sid, segment_index=idx, start_sec=idx * 10.0, end_sec=(idx + 1) * 10.0)

    seed1, hl1, clip1 = _insert_highlight_and_clip(
        engine,
        session_id=sid,
        run_start_frame=2,
        seed_frame=4,
        start_sec=0.0,
        end_sec=120.0,
        confidence=0.92,
        product_name="Lip Tint",
    )
    _seed2, _hl2, clip_other = _insert_highlight_and_clip(
        engine, session_id=other_sid, run_start_frame=0, seed_frame=1, start_sec=0.0, end_sec=10.0, confidence=0.8,
    )
    # Clip in same session with NO matched traces (while sid itself DOES have traces for clip1)
    _seed_untraced, _hl_untraced, clip_untraced = _insert_highlight_and_clip(
        engine, session_id=sid, run_start_frame=24, seed_frame=25, start_sec=130.0, end_sec=140.0, confidence=0.5,
    )

    # Step 1 (collect_segment): 12 segment spans; segment 0 FAILED earlier then SUCCEEDED later -> SUCCEEDED!
    _insert_trace(
        engine, session_id=sid, entity_type="segment", entity_id="0",
        stage="collect_segment", service_name="collector", status="FAILED",
        error_message="transient err", processing_ms=40, seconds_ago=120,
    )
    for idx in range(12):
        _insert_trace(
            engine, session_id=sid, entity_type="segment", entity_id=str(idx),
            stage="collect_segment", service_name="collector", status="SUCCEEDED",
            wait_ms=5, processing_ms=50 + idx, seconds_ago=100 - idx,
        )

    # Step 2 (stt_api): QUEUED -> maps to PENDING
    _insert_trace(
        engine, session_id=sid, entity_type="segment", entity_id="0",
        stage="stt_api", service_name="stt", status="QUEUED", wait_ms=12, processing_ms=0, seconds_ago=90,
    )

    # Step 3 (feature_encode): intentionally left with 0 spans -> status "MISSING"

    # Step 4 (model2_predict): segment-level fallback matching via metadata_json['segment_indices'] & seed_frame
    _insert_trace(
        engine, session_id=sid, entity_type="segment", entity_id="99",
        stage="model2_predict", service_name="spark", status="SUCCEEDED",
        processing_ms=180, metadata={"start_frame": 3, "end_frame": 6, "segment_indices": [1, 2]}, seconds_ago=80,
    )
    # Unrelated segment model2 span must NOT match
    _insert_trace(
        engine, session_id=sid, entity_type="segment", entity_id="999",
        stage="model2_predict", service_name="spark", status="FAILED",
        processing_ms=999, metadata={"start_frame": 100, "end_frame": 105, "segment_indices": [50]}, seconds_ago=79,
    )

    # Step 5 (expand_clip): matched by highlight_id in metadata
    _insert_trace(
        engine, session_id=sid, entity_type="seed", entity_id=seed1,
        stage="expand_clip", service_name="spark", status="SUCCEEDED",
        processing_ms=90, metadata={"highlight_id": hl1}, seconds_ago=70,
    )

    # Step 6 (clip_cut): operator retry span + failed cutter span -> FAILED takes precedence over RETRYING
    _insert_trace(
        engine, session_id=sid, entity_type="seed", entity_id=seed1,
        stage="clip_cut", service_name="api", status="RETRYING",
        processing_ms=5, metadata={"highlight_id": hl1}, seconds_ago=60,
    )
    _insert_trace(
        engine, session_id=sid, entity_type="clip", entity_id=clip1,
        stage="clip_cut", service_name="cutter", status="FAILED",
        processing_ms=250, error_message="ffmpeg mux failed", seconds_ago=50,
    )

    # Step 7 (vlm_enrich): SUCCEEDED
    _insert_trace(
        engine, session_id=sid, entity_type="clip", entity_id=clip1,
        stage="vlm_enrich", service_name="vlm-worker", status="SUCCEEDED",
        processing_ms=1100, seconds_ago=40,
    )

    with TestClient(build_app()) as client:
        _assert_problem(
            client.get(f"/api/v1/operator/sessions/{uuid4()}/highlights/{clip1}/lineage"),
            404,
            "SESSION_NOT_FOUND",
        )
        _assert_problem(
            client.get(f"/api/v1/operator/sessions/{sid}/highlights/{uuid4()}/lineage"),
            404,
            "CLIP_NOT_FOUND",
        )
        # Clip belongs to a different session -> 404 CLIP_NOT_FOUND
        _assert_problem(
            client.get(f"/api/v1/operator/sessions/{sid}/highlights/{clip_other}/lineage"),
            404,
            "CLIP_NOT_FOUND",
        )

        # Validation on pagination params
        _assert_problem(
            client.get(f"/api/v1/operator/sessions/{sid}/highlights/{clip1}/lineage?segment_offset=-1"),
            422,
            "VALIDATION_ERROR",
        )
        _assert_problem(
            client.get(f"/api/v1/operator/sessions/{sid}/highlights/{clip1}/lineage?segment_limit=201"),
            422,
            "VALIDATION_ERROR",
        )

        # Clip with no matched trace spans -> has_trace_data=False, steps=[]
        untraced_res = client.get(f"/api/v1/operator/sessions/{sid}/highlights/{clip_untraced}/lineage")
        assert untraced_res.status_code == 200
        ub = untraced_res.json()
        assert ub["has_trace_data"] is False
        assert ub["steps"] == []
        assert ub["highlight_summary"]["clip_id"] == clip_untraced
        assert ub["highlight_summary"]["rank"] == 2

        # Page 1 (default segment_offset=0, segment_limit=10)
        res = client.get(f"/api/v1/operator/sessions/{sid}/highlights/{clip1}/lineage")
        assert res.status_code == 200
        body = res.json()
        assert body["has_trace_data"] is True
        assert body["segment_offset"] == 0
        assert body["segment_limit"] == 10
        assert body["highlight_summary"]["rank"] == 1
        assert body["highlight_summary"]["covered_segment_count"] == 12
        assert body["highlight_summary"]["covered_segment_indices"] == list(range(12))

        steps = body["steps"]
        assert len(steps) == 7
        assert [s["step_number"] for s in steps] == [1, 2, 3, 4, 5, 6, 7]
        assert [s["is_grouped"] for s in steps] == [True, True, True, False, False, False, False]

        s1, s2, s3, s4, s5, s6, s7 = steps
        assert s1["status"] == "SUCCEEDED"
        assert s1["total_spans"] == 13
        assert len(s1["spans"]) == 10
        assert s1["has_more_spans"] is True
        assert s1["error_message"] is None

        assert s2["status"] == "PENDING"
        assert s3["status"] == "MISSING"
        assert s3["total_spans"] == 0
        assert s4["status"] == "SUCCEEDED"
        assert s4["total_spans"] == 1
        assert s5["status"] == "SUCCEEDED"
        assert s6["status"] == "FAILED"
        assert s6["error_message"] == "ffmpeg mux failed"
        assert s6["has_more_spans"] is False
        assert s7["status"] == "SUCCEEDED"
        assert "Lip Tint" in s7["business_context"]

        # Page 2 for grouped segment spans
        page2 = client.get(
            f"/api/v1/operator/sessions/{sid}/highlights/{clip1}/lineage?segment_offset=10&segment_limit=10"
        ).json()
        p2_s1 = page2["steps"][0]
        assert p2_s1["total_spans"] == 13
        assert len(p2_s1["spans"]) == 3
        assert p2_s1["has_more_spans"] is False
        # Steps 4-7 stay unpaginated regardless of segment_offset
        assert len(page2["steps"][5]["spans"]) == 2


# ===========================================================================
# AC 5: Operator Logs SQL Pagination (>1000 rows, filters, PG dialect)
# ===========================================================================


def test_ac5_operator_logs_sql_pagination_over_1000_rows_and_filters(trace_stack):
    engine, _, build_app = trace_stack
    sid_a = _insert_session(
        engine,
        status="FAILED",
        error_message=(
            "Traceback (most recent call last):\n"
            "  File \"collector.py\", line 42, in run\n"
            "RuntimeError: failed with api_key=secret-vlm-api-key"
        ),
    )
    sid_b = _insert_session(engine, status="READY")

    base_ts = datetime.now(UTC) - timedelta(hours=2)
    with engine.begin() as conn:
        for i in range(1205):
            ev_ts = (base_ts + timedelta(seconds=i)).isoformat()
            sid = sid_a if i % 2 == 0 else sid_b
            status = "FAILED" if i == 50 else ("RETRYING" if i == 60 else "SUCCEEDED")
            svc = "vlm-worker" if i == 50 else "collector"
            err = "100% rate_limit sk-secretkey1234567890" if i == 50 else None
            conn.execute(
                text(
                    "INSERT INTO pipeline_trace_events "
                    "(session_id, entity_type, entity_id, stage, service_name, status, "
                    "finished_at, metadata_json, error_message, created_at) "
                    "VALUES (:sid, 'segment', :eid, 'collect_segment', :svc, :st, :ts, '{}', :err, :ts)"
                ),
                {"sid": sid, "eid": f"seg-{i}", "svc": svc, "st": status, "ts": ev_ts, "err": err},
            )

    with TestClient(build_app()) as client:
        # Default limit=30, total=1206 (1205 traces + 1 failed session), no 1000-row cap
        first = client.get("/api/v1/operator/logs")
        assert first.status_code == 200
        fb = first.json()
        assert fb["total"] == 1206
        assert len(fb["items"]) == 30
        assert fb["has_more"] is True
        assert "secret-vlm-api-key" not in first.text
        assert "Traceback" not in first.text
        err_page = client.get("/api/v1/operator/logs?level=error")
        assert err_page.status_code == 200
        assert err_page.json()["total"] == 2
        assert "sk-secretkey1234567890" not in err_page.text
        assert "secret-vlm-api-key" not in err_page.text
        assert "Traceback" not in err_page.text

        # Offset past 1000 rows reaches the oldest entries cleanly
        tail = client.get("/api/v1/operator/logs?offset=1200&limit=30")
        assert tail.status_code == 200
        tb = tail.json()
        assert tb["total"] == 1206
        assert len(tb["items"]) == 6
        assert tb["has_more"] is False

        # LIKE wildcard escaping for % and _ in q
        wild = client.get("/api/v1/operator/logs?q=100%25%20rate_limit").json()
        assert wild["total"] == 1
        assert wild["items"][0]["entity_id"] == "seg-50"

        # Combined filters
        warn_only = client.get(f"/api/v1/operator/logs?level=warn&session_id={sid_a}").json()
        assert warn_only["total"] == 1
        assert warn_only["items"][0]["entity_id"] == "seg-60"
        assert warn_only["has_more"] is False

        _assert_problem(client.get("/api/v1/operator/logs?offset=-1"), 422, "VALIDATION_ERROR")


def test_ac5_operator_logs_generates_postgresql_dialect_sql():
    from serving.api.routes.operator import get_operator_logs

    executed: list[tuple[str, dict]] = []

    class _FakeResult:
        def __init__(self, scalar_val=None, rows=None):
            self._scalar = scalar_val
            self._rows = rows or []

        def scalar_one(self):
            return self._scalar

        def mappings(self):
            return self

        def all(self):
            return self._rows

    class _FakeConn:
        def execute(self, stmt, params):
            sql_text = str(stmt)
            executed.append((sql_text, dict(params)))
            if "SELECT COUNT(*)" in sql_text:
                return _FakeResult(scalar_val=0)
            return _FakeResult(rows=[])

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    fake_engine = SimpleNamespace(
        dialect=SimpleNamespace(name="postgresql"),
        connect=lambda: _FakeConn(),
    )
    fake_resources = SimpleNamespace(db_engine=fake_engine)
    sid = uuid4()
    res = get_operator_logs(
        fake_resources,
        level="error",
        service="vlm-worker",
        session_id=sid,
        q="100%_fail",
        limit=25,
        offset=50,
    )
    assert res.total == 0
    assert res.has_more is False
    assert len(executed) == 2
    count_sql, count_params = executed[0]
    items_sql, items_params = executed[1]
    assert "ILIKE :q_like ESCAPE '\\'" in count_sql
    assert "julianday" not in items_sql
    assert "ORDER BY event_at DESC, sort_kind DESC, sort_seq DESC, id DESC LIMIT :limit OFFSET :offset" in items_sql
    assert count_params["q_like"] == "%100\\%\\_fail%"
    assert items_params["limit"] == 25
    assert items_params["offset"] == 50
    assert items_params["session_id"] == str(sid)


# ===========================================================================
# AC 6 & AC 7: Sessions Offset Pagination & Library Pagination
# ===========================================================================


def test_ac6_sessions_list_offset_pagination_with_and_without_limit(trace_stack):
    engine, _, build_app = trace_stack
    s1 = _insert_session(engine, status="READY", seconds_ago=40)
    s2 = _insert_session(engine, status="READY", seconds_ago=30)
    s3 = _insert_session(engine, status="FAILED", seconds_ago=20)
    s4 = _insert_session(engine, status="READY", seconds_ago=10)

    with TestClient(build_app()) as client:
        all_rows = client.get("/api/v1/sessions")
        assert all_rows.status_code == 200
        assert [r["session_id"] for r in all_rows.json()] == [s4, s3, s2, s1]

        # offset WITH limit
        paged = client.get("/api/v1/sessions?limit=2&offset=1")
        assert paged.status_code == 200
        assert [r["session_id"] for r in paged.json()] == [s3, s2]

        # offset WITHOUT limit (SQLite LIMIT -1 OFFSET :offset)
        no_limit_offset = client.get("/api/v1/sessions?offset=2")
        assert no_limit_offset.status_code == 200
        assert [r["session_id"] for r in no_limit_offset.json()] == [s2, s1]

        # status + offset without limit
        status_offset = client.get("/api/v1/sessions?status=READY&offset=1")
        assert status_offset.status_code == 200
        assert [r["session_id"] for r in status_offset.json()] == [s2, s1]

        _assert_problem(client.get("/api/v1/sessions?offset=-1"), 422, "VALIDATION_ERROR")


def test_ac6_sessions_list_generates_postgresql_offset_without_limit():
    from serving.api.routes.sessions import list_sessions

    executed: list[tuple[str, dict]] = []

    class _FakeMappings:
        def mappings(self):
            return []

    class _FakeConn:
        dialect = SimpleNamespace(name="postgresql")

        def execute(self, stmt, params):
            executed.append((str(stmt), dict(params)))
            return _FakeMappings()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    fake_resources = SimpleNamespace(db_engine=SimpleNamespace(connect=lambda: _FakeConn()))
    result = list_sessions(fake_resources, status="READY", limit=None, offset=5)
    assert result == []
    assert len(executed) == 1
    sql_text, params = executed[0]
    assert "OFFSET :offset" in sql_text
    assert "LIMIT -1" not in sql_text
    assert params == {"status": "READY", "offset": 5}


def test_ac7_library_endpoints_pagination_verified(trace_stack):
    engine, _, build_app = trace_stack
    ch_id = _insert_channel(engine, unique_id="shop_paginate")
    s1 = _insert_session(engine, channel_id=ch_id, status="READY", seconds_ago=30)
    s2 = _insert_session(engine, channel_id=ch_id, status="READY", seconds_ago=10)
    _insert_highlight_and_clip(
        engine, session_id=s1, run_start_frame=0, seed_frame=1, start_sec=0.0, end_sec=10.0, confidence=0.9,
    )
    _insert_highlight_and_clip(
        engine, session_id=s2, run_start_frame=0, seed_frame=1, start_sec=0.0, end_sec=10.0, confidence=0.8,
    )

    with TestClient(build_app()) as client:
        ch_sessions = client.get(f"/api/v1/library/channels/{ch_id}/sessions?limit=1&offset=1")
        assert ch_sessions.status_code == 200
        assert [row["session_id"] for row in ch_sessions.json()] == [s1]

        clips_page = client.get(f"/api/v1/library/clips?channel_id={ch_id}&limit=1&offset=1")
        assert clips_page.status_code == 200
        body = clips_page.json()
        assert body["total"] == 2
        assert body["limit"] == 1
        assert body["offset"] == 1
        assert len(body["items"]) == 1
