"""Phase 4 blind TDD Red tests for Track C: Operator APIs, SSE stream, and enriched telemetry."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import KafkaException
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, event, text

from serving.api.main import create_app
from serving.common.config import Settings
from serving.common.db import PIPELINE_METRIC_STAGES, sqlite_compat_schema_statements
from serving.common.events import (
    ClipCutEvent,
    HighlightsReadyEvent,
    MediaSegmentEvent,
    clip_cut_key,
    highlights_ready_key,
    make_highlight_id,
    make_seed_id,
    media_segment_key,
)

ALL_7_TOPICS = (
    "livestream.media.segments",
    "livestream.frames.ready",
    "livestream.highlights.seeds",
    "livestream.highlights.ready",
    "livestream.clips.cut",
    "livestream.clips.ready",
    "livestream.pipeline.dlq",
)

ALL_7_NODES = (
    "collector",
    "stt",
    "encoder",
    "spark_p1",
    "spark_p2",
    "cutter",
    "vlm_worker",
)

ALL_7_SERVICES = (
    "api",
    "collector",
    "stt",
    "model-service",
    "spark",
    "cutter",
    "vlm-worker",
)


class _ObjectStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def head_bucket(self, *, Bucket: str) -> dict[str, str]:
        return {"Bucket": Bucket}

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, object]:
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentLength": len(self.objects[Key])}

    def put_object(self, *, Bucket: str, Key: str, Body: object, **_kwargs: object):
        raw = Body.encode("utf-8") if isinstance(Body, str) else bytes(Body)
        self.objects[Key] = raw
        return {"ETag": '"mock"'}

    def get_object(self, *, Bucket: str, Key: str, **_kwargs: object):
        return {"Body": BytesIO(self.objects[Key]), "ContentLength": len(self.objects[Key])}


class _StubProducer:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.messages: list[tuple[str, bytes | None, bytes | None]] = []

    def produce(self, topic: str, *, key=None, value=None, on_delivery=None, **_kwargs) -> None:
        if self.fail:
            raise RuntimeError("Kafka broker unavailable")
        self.messages.append((topic, key, value))
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, _timeout: float = 0) -> int:
        return 0

    def flush(self, _timeout: float = 15.0) -> int:
        return 0


def _sample_topology_ok() -> dict:
    return {
        "probe_status": "ok",
        "status_reason": "ok",
        "topics": [
            {
                "topic": topic,
                "status_reason": "ok" if topic != "livestream.pipeline.dlq" else "ok",
                "partitions": [{"partition": 0, "low_offset": 0, "high_offset": 10, "message_count": 10}],
                "total_messages": 10 if topic != "livestream.pipeline.dlq" else 1,
                "consumer_groups": (
                    [{"group_id": f"grp-{topic.split('.')[-1]}", "committed_offset": 8, "lag": 2}]
                    if topic != "livestream.pipeline.dlq"
                    else []
                ),
            }
            for topic in ALL_7_TOPICS
        ],
        "dlq_count": 1,
        "dlq_preview": [
            {
                "topic": "livestream.pipeline.dlq",
                "partition": 0,
                "offset": 0,
                "timestamp": "2026-12-30T10:20:00+00:00",
                "source_stage": "vlm_enrich",
                "error_code": "VLM_TIMEOUT",
                "error_message": "Timed out",
                "session_id": str(uuid4()),
                "entity_id": "clip-1",
            }
        ],
    }


@pytest.fixture
def operator_stack(tmp_path: Path) -> Iterator[tuple[Engine, Settings, _ObjectStore, object]]:
    engine = create_engine(f"sqlite:///{tmp_path / 'phase4_operator.sqlite'}")

    @event.listens_for(engine, "connect")
    def _configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    with engine.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)

    settings = Settings(
        _env_file=None,
        cors_origins="https://workspace.example",
        vlm_api_key="secret-vlm-key-value",
        stt_api_key="secret-stt-key-value",
    )
    store = _ObjectStore()

    def build_app(**overrides):
        overrides.setdefault("kafka_producer", _StubProducer())
        overrides.setdefault("operator_kafka_probe", lambda _s: _sample_topology_ok())
        return create_app(
            settings,
            db_engine=engine,
            s3_client=store,
            public_s3_client=object(),
            sse_poll_interval_sec=0.02,
            **overrides,
        )

    yield engine, settings, store, build_app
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


def _insert_channel(engine: Engine, unique_id: str = "shop_obs", *, live_status: str = "LIVE") -> str:
    cid = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO channels (id, unique_id, display_name, enabled, live_status, "
                "poll_interval_sec, created_at, updated_at) "
                "VALUES (:id, :uid, :dn, 1, :live, 30, :at, :at)"
            ),
            {"id": cid, "uid": unique_id, "dn": f"Shop {unique_id}", "live": live_status, "at": now_iso},
        )
    return cid


def _insert_session(
    engine: Engine,
    *,
    channel_id: str | None = None,
    status: str = "STREAMING",
    processed_minutes: float = 2.0,
    error_message: str | None = None,
    minutes_ago: int = 1,
) -> str:
    sid = str(uuid4())
    started = (datetime.now(UTC) - timedelta(minutes=minutes_ago)).isoformat()
    completed = started if status in ("READY", "PARTIAL", "FAILED") else None
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO sessions (id, channel_id, source_mode, status, ws_status, "
                "total_segments, processed_segments, processed_minutes, duration_sec, "
                "error_message, started_at, updated_at, completed_at) "
                "VALUES (:id, :cid, 'replay', :status, 'REPLAY', 4, 4, :pmin, 120.0, :err, :at, :at, :comp)"
            ),
            {
                "id": sid,
                "cid": channel_id,
                "status": status,
                "pmin": processed_minutes,
                "err": error_message,
                "at": started,
                "comp": completed,
            },
        )
    return sid


def _insert_trace(
    engine: Engine,
    *,
    session_id: str,
    entity_type: str,
    entity_id: str,
    stage: str,
    service_name: str,
    status: str = "SUCCEEDED",
    worker_id: str | None = "w-1",
    wait_ms: int = 20,
    processing_ms: int = 150,
    retry_count: int = 0,
    metadata: dict | None = None,
    error_message: str | None = None,
    seconds_ago: int = 5,
) -> int:
    finished = datetime.now(UTC) - timedelta(seconds=seconds_ago)
    started = finished - timedelta(milliseconds=processing_ms)
    queued = started - timedelta(milliseconds=wait_ms)
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO pipeline_trace_events "
                "(session_id, entity_type, entity_id, stage, service_name, worker_id, status, "
                "queued_at, started_at, finished_at, wait_ms, processing_ms, retry_count, "
                "metadata_json, error_message, created_at) "
                "VALUES (:sid, :etype, :eid, :stage, :svc, :wid, :status, :q, :s, :f, :wms, :pms, "
                ":rc, :meta, :err, :f)"
            ),
            {
                "sid": session_id,
                "etype": entity_type,
                "eid": entity_id,
                "stage": stage,
                "svc": service_name,
                "wid": worker_id,
                "status": status,
                "q": queued.isoformat(),
                "s": started.isoformat(),
                "f": finished.isoformat(),
                "wms": wait_ms,
                "pms": processing_ms,
                "rc": retry_count,
                "meta": json.dumps(metadata or {}),
                "err": error_message,
            },
        )
        return int(conn.execute(text("SELECT last_insert_rowid()")).scalar_one())


def _seed_segment_highlight_clip(
    engine: Engine,
    settings: Settings,
    *,
    session_id: str,
    cut_status: str = "READY",
    vlm_status: str = "FAILED",
    vlm_error: str | None = "429 Too Many Requests",
    include_segment: bool = True,
    video_ts_uri: str | None = None,
) -> tuple[str, str, str, str]:
    seg_id = str(uuid4())
    seed_id = make_seed_id(session_id, 1, 3)
    hid = make_highlight_id(session_id, 0.0, 25.0)
    cid = str(uuid4())
    ts_uri = video_ts_uri if video_ts_uri is not None else f"s3://{settings.minio_bucket}/sessions/{session_id}/segments/seg_00000.ts"
    with engine.begin() as conn:
        if include_segment:
            conn.execute(
                text(
                    "INSERT INTO media_segments "
                    "(id, session_id, segment_index, actual_start_sec, actual_end_sec, "
                    "video_ts_uri, audio_flac_uri, frames_tar_uri, events_jsonl_uri, status) "
                    "VALUES (:id, :sid, 0, 0.0, 30.0, :vuri, :auri, :furi, :euri, 'SCORED')"
                ),
                {
                    "id": seg_id,
                    "sid": session_id,
                    "vuri": ts_uri,
                    "auri": f"s3://{settings.minio_bucket}/sessions/{session_id}/audio/seg_00000.flac",
                    "furi": f"s3://{settings.minio_bucket}/sessions/{session_id}/frames/seg_00000_frames.tar",
                    "euri": f"s3://{settings.minio_bucket}/sessions/{session_id}/events/seg_00000.jsonl",
                },
            )
        conn.execute(
            text(
                "INSERT INTO highlight_seeds "
                "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                "run_frame_count, confidence, model_version, status) "
                "VALUES (:id, :sid, 1, 3, 3, 15.0, 3, 0.9, 'm2-v1', 'EXPANDED')"
            ),
            {"id": seed_id, "sid": session_id},
        )
        conn.execute(
            text(
                "INSERT INTO highlights "
                "(id, session_id, batch_seq, source_seed_id, start_sec, end_sec, "
                "confidence, expansion_mode, head_version) "
                "VALUES (:id, :sid, 0, :seed_id, 0.0, 25.0, 0.9, 'learned', 'head-v1')"
            ),
            {"id": hid, "sid": session_id, "seed_id": seed_id},
        )
        if cut_status == "READY":
            conn.execute(
                text(
                    "INSERT INTO clips "
                    "(id, session_id, highlight_id, cut_status, clip_minio_uri, cut_mode, "
                    "actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms, "
                    "vlm_status, vlm_error) "
                    "VALUES (:cid, :sid, :hid, 'READY', :curi, 'stream_copy', 0.0, 25.0, 25.0, 4096, 180, "
                    ":vstatus, :verr)"
                ),
                {
                    "cid": cid,
                    "sid": session_id,
                    "hid": hid,
                    "curi": f"s3://{settings.minio_bucket}/clips/{session_id}/{hid}.mp4",
                    "vstatus": vlm_status,
                    "verr": vlm_error,
                },
            )
        else:
            conn.execute(
                text(
                    "INSERT INTO clips "
                    "(id, session_id, highlight_id, cut_status, cut_error, vlm_status, vlm_error) "
                    "VALUES (:cid, :sid, :hid, 'FAILED', 'FFmpeg failed', 'FAILED', 'Cut failed')"
                ),
                {"cid": cid, "sid": session_id, "hid": hid},
            )
    return seg_id, seed_id, hid, cid


# ===========================================================================
# AC 9: GET /api/v1/operator/dataflow
# ===========================================================================


def test_ac9_operator_dataflow_returns_7_nodes_7_edges_and_validates_session_scope(operator_stack):
    engine, settings, _, build_app = operator_stack
    sid1 = _insert_session(engine)
    sid2 = _insert_session(engine)
    _insert_trace(
        engine, session_id=sid1, entity_type="segment", entity_id="0",
        stage="collect_segment", service_name="collector", worker_id="collector-1",
        wait_ms=10, processing_ms=200,
    )
    _insert_trace(
        engine, session_id=sid1, entity_type="segment", entity_id="0",
        stage="stt_api", service_name="spark", worker_id="spark-1",
        wait_ms=50, processing_ms=400, retry_count=1,
    )
    _insert_trace(
        engine, session_id=sid1, entity_type="clip", entity_id="c1",
        stage="vlm_enrich", service_name="vlm-worker", worker_id="vlm-1",
        status="FAILED", wait_ms=100, processing_ms=900, retry_count=2,
        metadata={"model": "gemini-2.5-flash"}, error_message="Timeout",
    )
    _insert_trace(
        engine, session_id=sid2, entity_type="clip", entity_id="c2",
        stage="clip_cut", service_name="cutter", worker_id="cutter-1",
        wait_ms=30, processing_ms=300,
    )

    with TestClient(build_app()) as client:
        global_res = client.get("/api/v1/operator/dataflow?window_minutes=60")
        assert global_res.status_code == 200
        gdata = global_res.json()
        assert gdata["scope"] == "global"
        assert gdata["session_id"] is None
        assert gdata["window_minutes"] == 60
        assert gdata["generated_at"]

        nodes_by_id = {n["node_id"]: n for n in gdata["nodes"]}
        assert set(nodes_by_id) == set(ALL_7_NODES)
        for node in gdata["nodes"]:
            assert node["status"] in {"ok", "degraded", "error", "idle"}
            assert set(node["wait_ms"]) >= {"avg", "p50", "p95"}
            assert set(node["processing_ms"]) >= {"avg", "p50", "p95"}
            assert "p50_ms" in node and "p95_ms" in node
            assert "in_count" in node and "out_count" in node and "queue_depth" in node
            assert "error_count" in node and "retry_count" in node
            assert "worker_ids" in node and "model_version" in node

        vlm_node = nodes_by_id["vlm_worker"]
        assert vlm_node["error_count"] >= 1
        assert vlm_node["retry_count"] >= 2
        assert "vlm-1" in vlm_node["worker_ids"]

        edge_topics = {e["topic"] for e in gdata["edges"]}
        assert set(ALL_7_TOPICS).issubset(edge_topics)

        # Session-scoped excludes sid2 traces
        sess_res = client.get(f"/api/v1/operator/dataflow?session_id={sid1}&window_minutes=60")
        assert sess_res.status_code == 200
        sdata = sess_res.json()
        assert sdata["scope"] == "session"
        assert sdata["session_id"] == sid1
        s_nodes = {n["node_id"]: n for n in sdata["nodes"]}
        assert s_nodes["cutter"]["out_count"] == 0

        _assert_problem(client.get(f"/api/v1/operator/dataflow?session_id={uuid4()}"), 404, "SESSION_NOT_FOUND")
        _assert_problem(client.get("/api/v1/operator/dataflow?session_id=not-a-uuid"), 422, "VALIDATION_ERROR")
        _assert_problem(client.get("/api/v1/operator/dataflow?window_minutes=0"), 422, "VALIDATION_ERROR")


# ===========================================================================
# AC 10: GET /api/v1/operator/sessions/{session_id}/trace + Fallback
# ===========================================================================


def test_ac10_session_trace_filters_isolated_and_returns_total_ms(operator_stack):
    engine, _, _, build_app = operator_stack
    sid = _insert_session(engine)

    _insert_trace(
        engine, session_id=sid, entity_type="segment", entity_id="seg-0",
        stage="collect_segment", service_name="collector", status="SUCCEEDED",
        wait_ms=10, processing_ms=100, metadata={"segment_index": 0}, seconds_ago=30,
    )
    _insert_trace(
        engine, session_id=sid, entity_type="segment", entity_id="seg-1",
        stage="stt_api", service_name="spark", status="SUCCEEDED",
        wait_ms=25, processing_ms=250, metadata={"provider": "whisper"}, seconds_ago=20,
    )
    _insert_trace(
        engine, session_id=sid, entity_type="clip", entity_id="clip-1",
        stage="clip_cut", service_name="cutter", status="SUCCEEDED",
        wait_ms=15, processing_ms=180, seconds_ago=10,
    )
    _insert_trace(
        engine, session_id=sid, entity_type="clip", entity_id="clip-2",
        stage="vlm_enrich", service_name="vlm-worker", status="FAILED",
        wait_ms=40, processing_ms=5000, retry_count=2, error_message="RateLimitError", seconds_ago=5,
    )

    with TestClient(build_app()) as client:
        _assert_problem(client.get(f"/api/v1/operator/sessions/{uuid4()}/trace"), 404, "SESSION_NOT_FOUND")

        base = client.get(f"/api/v1/operator/sessions/{sid}/trace")
        assert base.status_code == 200
        body = base.json()
        assert body["session_id"] == sid
        assert body["has_trace_data"] is True
        assert body["total"] == 4
        assert body["has_more"] is False
        assert body["limit"] == 30
        assert body["offset"] == 0
        assert len(body["spans"]) == 4
        for span in body["spans"]:
            assert span["total_ms"] == (span["wait_ms"] or 0) + (span["processing_ms"] or 0)

        # Single-fault isolated filter checks (vary 1 filter at a time)
        by_etype = client.get(f"/api/v1/operator/sessions/{sid}/trace?entity_type=segment").json()
        assert by_etype["has_trace_data"] is True
        assert by_etype["total"] == 2
        assert all(s["entity_type"] == "segment" for s in by_etype["spans"])

        by_eid = client.get(f"/api/v1/operator/sessions/{sid}/trace?entity_id=clip-1").json()
        assert by_eid["total"] == 1
        assert by_eid["spans"][0]["entity_id"] == "clip-1"

        by_stage = client.get(f"/api/v1/operator/sessions/{sid}/trace?stage=stt_api").json()
        assert by_stage["total"] == 1
        assert by_stage["spans"][0]["stage"] == "stt_api"

        by_status = client.get(f"/api/v1/operator/sessions/{sid}/trace?status=FAILED").json()
        assert by_status["total"] == 1
        assert by_status["spans"][0]["entity_id"] == "clip-2"

        by_slow = client.get(f"/api/v1/operator/sessions/{sid}/trace?only_slow_or_failed=true").json()
        assert by_slow["total"] >= 1
        assert any(s["entity_id"] == "clip-2" for s in by_slow["spans"])

        by_q = client.get(f"/api/v1/operator/sessions/{sid}/trace?q=RateLimitError").json()
        assert by_q["total"] == 1
        assert by_q["spans"][0]["entity_id"] == "clip-2"

        page = client.get(f"/api/v1/operator/sessions/{sid}/trace?limit=2&offset=1").json()
        assert page["has_trace_data"] is True
        assert page["total"] == 4
        assert page["has_more"] is True
        assert page["limit"] == 2
        assert page["offset"] == 1
        assert len(page["spans"]) == 2


def test_ac10_session_trace_returns_honest_empty_for_historical_sessions(operator_stack):
    engine, settings, _, build_app = operator_stack
    sid = _insert_session(engine, status="READY")
    _seed_segment_highlight_clip(
        engine, settings, session_id=sid, cut_status="READY", vlm_status="READY", vlm_error=None,
    )

    with TestClient(build_app()) as client:
        res = client.get(f"/api/v1/operator/sessions/{sid}/trace")
        assert res.status_code == 200
        body = res.json()
        assert body == {
            "session_id": sid,
            "has_trace_data": False,
            "total": 0,
            "spans": [],
            "has_more": False,
            "limit": 30,
            "offset": 0,
        }

        clip_only = client.get(f"/api/v1/operator/sessions/{sid}/trace?entity_type=clip").json()
        assert clip_only["has_trace_data"] is False
        assert clip_only["total"] == 0
        assert clip_only["spans"] == []
        assert clip_only["has_more"] is False

    # Read-only guarantee: 0 rows written to pipeline_trace_events
    with engine.connect() as conn:
        count = conn.execute(text("SELECT COUNT(*) FROM pipeline_trace_events")).scalar_one()
    assert count == 0


# ===========================================================================
# AC 11: GET /api/v1/operator/kafka
# ===========================================================================


def test_ac11_operator_kafka_returns_7_topics_spark_lag_and_never_500_when_unreachable(operator_stack):
    engine, _, _, build_app = operator_stack
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO system_settings (key, value_json, updated_at) "
                "VALUES ('operator.spark_checkpoint_lag', :val, :at)"
            ),
            {
                "val": json.dumps(
                    {
                        "source_topic": "livestream.frames.ready",
                        "latest_batch_id": 128,
                        "committed_offsets": {"0": 210, "1": 195},
                        "estimated_lag": 3,
                        "per_partition_lag": {"0": 1, "1": 2},
                        "last_batch_at": "2026-12-30T10:21:55+00:00",
                    }
                ),
                "at": datetime.now(UTC).isoformat(),
            },
        )

    with TestClient(build_app()) as client:
        ok = client.get("/api/v1/operator/kafka")
        assert ok.status_code == 200
        body = ok.json()
        assert body["probe_status"] == "ok"
        assert body["status_reason"] != "N/A"
        assert {t["topic"] for t in body["topics"]} == set(ALL_7_TOPICS)
        assert body["spark_checkpoint_lag"]["latest_batch_id"] == 128
        assert body["spark_checkpoint_lag"]["estimated_lag"] == 3
        assert body["dlq_count"] == 1
        assert len(body["dlq_preview"]) == 1
        assert body["generated_at"]

    def _failing_probe(_settings):
        raise KafkaException("broker unreachable")

    with TestClient(build_app(operator_kafka_probe=_failing_probe)) as client:
        fallback = client.get("/api/v1/operator/kafka")
        assert fallback.status_code == 200
        fb = fallback.json()
        assert fb["probe_status"] == "unavailable"
        assert fb["status_reason"] and fb["status_reason"] != "N/A"
        assert {t["topic"] for t in fb["topics"]} == set(ALL_7_TOPICS)


# ===========================================================================
# AC 12: GET /api/v1/operator/services & GET /api/v1/operator/logs
# ===========================================================================


def test_ac12_operator_services_and_logs_filter_and_redact_secrets(operator_stack):
    engine, settings, _, build_app = operator_stack
    sid = _insert_session(engine, status="FAILED", error_message="Session capture stopped")
    _insert_trace(
        engine, session_id=sid, entity_type="clip", entity_id="c-err",
        stage="vlm_enrich", service_name="vlm-worker", status="FAILED",
        error_message="429 rate limited", seconds_ago=2,
    )
    _insert_trace(
        engine, session_id=sid, entity_type="segment", entity_id="seg-0",
        stage="collect_segment", service_name="collector", status="SUCCEEDED",
        seconds_ago=10,
    )

    with TestClient(build_app()) as client:
        svc_res = client.get("/api/v1/operator/services")
        assert svc_res.status_code == 200
        svc_body = svc_res.json()
        services = {s["service_name"]: s for s in svc_body["services"]}
        assert set(services) == set(ALL_7_SERVICES)
        for svc in svc_body["services"]:
            assert svc["status"] in {"ok", "degraded", "error", "idle"}
            assert "latency_ms" in svc
            assert "deployment_mode" in svc
            assert "model_version" in svc
            assert "queue_depth" in svc
            assert "recent_error_count" in svc
            assert "last_error" in svc
            assert "last_activity_at" in svc
            assert "config_summary" in svc
        svc_text = svc_res.text
        assert "secret-vlm-key-value" not in svc_text
        assert "secret-stt-key-value" not in svc_text

        # Logs unfiltered (newest first)
        logs_res = client.get("/api/v1/operator/logs")
        assert logs_res.status_code == 200
        logs_body = logs_res.json()
        items = logs_body["items"]
        assert len(items) >= 2
        assert logs_body["has_more"] is False
        assert "secret-vlm-key-value" not in logs_res.text
        assert "Traceback" not in logs_res.text

        # Isolated log filters
        err_logs = client.get("/api/v1/operator/logs?level=error").json()["items"]
        assert err_logs and all(item["level"] == "error" for item in err_logs)

        svc_logs = client.get("/api/v1/operator/logs?service=collector").json()["items"]
        assert svc_logs and all(item["service"] == "collector" for item in svc_logs)

        sess_logs = client.get(f"/api/v1/operator/logs?session_id={sid}").json()["items"]
        assert sess_logs and all(item["session_id"] == sid for item in sess_logs)

        q_logs = client.get("/api/v1/operator/logs?q=rate%20limited").json()["items"]
        assert q_logs and any("rate limited" in item["message"] for item in q_logs)

        limited_body = client.get("/api/v1/operator/logs?limit=1").json()
        assert len(limited_body["items"]) == 1
        assert limited_body["total"] >= 2
        assert limited_body["has_more"] is True

        _assert_problem(client.get("/api/v1/operator/logs?limit=0"), 422, "VALIDATION_ERROR")
        _assert_problem(client.get("/api/v1/operator/logs?limit=501"), 422, "VALIDATION_ERROR")


# ===========================================================================
# AC 13: POST /api/v1/operator/retry
# ===========================================================================


def test_ac13_operator_retry_clip_vlm_clip_cut_segment_stage_dlq_and_failures(operator_stack):
    engine, settings, _, build_app = operator_stack
    sid = _insert_session(engine, status="READY")
    seg_id, _seed_id, hid, ready_cid = _seed_segment_highlight_clip(
        engine, settings, session_id=sid, cut_status="READY", vlm_status="FAILED",
    )

    sid_bad_cut = _insert_session(engine, status="PARTIAL")
    _seg2, _seed2, hid_no_seg, failed_cut_cid = _seed_segment_highlight_clip(
        engine, settings, session_id=sid_bad_cut, cut_status="FAILED", include_segment=False,
    )

    sid_unrec_seg = _insert_session(engine, status="FAILED")
    unrec_seg_id, _s3, _h3, _c3 = _seed_segment_highlight_clip(
        engine, settings, session_id=sid_unrec_seg, video_ts_uri="",
    )

    # DLQ trace entry pointing to ready_cid (recoverable) and an unknown target (unrecoverable)
    dlq_ok_trace_id = _insert_trace(
        engine, session_id=sid, entity_type="clip", entity_id=ready_cid,
        stage="vlm_enrich", service_name="vlm-worker", status="FAILED", error_message="DLQ clip",
    )
    dlq_bad_trace_id = _insert_trace(
        engine, session_id=sid, entity_type="session", entity_id=sid,
        stage="unknown_stage", service_name="spark", status="FAILED", error_message="Unrecoverable",
    )

    producer = _StubProducer()
    with TestClient(build_app(kafka_producer=producer)) as client:
        # 1. clip_vlm -> 202 + resets vlm_status + republishes clips.cut + writes RETRYING trace
        r_vlm = client.post(
            "/api/v1/operator/retry",
            json={"target_type": "clip_vlm", "target_id": ready_cid, "session_id": sid},
        )
        assert r_vlm.status_code == 202
        body_vlm = r_vlm.json()
        assert body_vlm["accepted"] is True
        assert body_vlm["target_type"] == "clip_vlm"
        assert body_vlm["target_id"] == ready_cid
        assert body_vlm["retry_queued_at"]

        assert producer.messages[-1][0] == settings.kafka_topic_clips_cut
        assert producer.messages[-1][1] == clip_cut_key(ready_cid).encode()
        ClipCutEvent.model_validate_json(producer.messages[-1][2])

        with engine.connect() as conn:
            vstatus, verr = conn.execute(
                text("SELECT vlm_status, vlm_error FROM clips WHERE id = :cid"),
                {"cid": ready_cid},
            ).one()
            assert (vstatus, verr) == ("PENDING", None)

        _assert_problem(
            client.post("/api/v1/operator/retry", json={"target_type": "clip_vlm", "target_id": str(uuid4())}),
            404,
            "CLIP_NOT_FOUND",
        )
        _assert_problem(
            client.post("/api/v1/operator/retry", json={"target_type": "clip_vlm", "target_id": failed_cut_cid}),
            409,
            "RETRY_NOT_ALLOWED",
        )

        # 2. clip_cut -> 202 + republishes highlights.ready
        r_cut = client.post(
            "/api/v1/operator/retry",
            json={"target_type": "clip_cut", "target_id": hid, "session_id": sid},
        )
        assert r_cut.status_code == 202
        assert producer.messages[-1][0] == settings.kafka_topic_highlights_ready
        assert producer.messages[-1][1] == highlights_ready_key(sid).encode()
        HighlightsReadyEvent.model_validate_json(producer.messages[-1][2])

        _assert_problem(
            client.post("/api/v1/operator/retry", json={"target_type": "clip_cut", "target_id": str(uuid4())}),
            404,
        )
        _assert_problem(
            client.post("/api/v1/operator/retry", json={"target_type": "clip_cut", "target_id": hid_no_seg}),
            409,
            "RETRY_NOT_ALLOWED",
        )

        # 3. segment_stage -> 202 + republishes media.segments
        r_seg = client.post(
            "/api/v1/operator/retry",
            json={"target_type": "segment_stage", "target_id": seg_id, "session_id": sid},
        )
        assert r_seg.status_code == 202
        assert producer.messages[-1][0] == settings.kafka_topic_media_segments
        assert producer.messages[-1][1] == media_segment_key(sid, 0, settings.kafka_segment_partitions).encode()
        MediaSegmentEvent.model_validate_json(producer.messages[-1][2])

        _assert_problem(
            client.post(
                "/api/v1/operator/retry",
                json={"target_type": "segment_stage", "target_id": unrec_seg_id, "session_id": sid_unrec_seg},
            ),
            409,
            "RETRY_NOT_ALLOWED",
        )

        # 4. dlq_item -> 202 when recoverable, 409 RETRY_NOT_ALLOWED when unrecoverable
        r_dlq_ok = client.post(
            "/api/v1/operator/retry",
            json={"target_type": "dlq_item", "target_id": str(dlq_ok_trace_id), "session_id": sid},
        )
        assert r_dlq_ok.status_code == 202

        _assert_problem(
            client.post(
                "/api/v1/operator/retry",
                json={"target_type": "dlq_item", "target_id": str(dlq_bad_trace_id), "session_id": sid},
            ),
            409,
            "RETRY_NOT_ALLOWED",
        )

        with engine.connect() as conn:
            retrying_count = conn.execute(
                text("SELECT COUNT(*) FROM pipeline_trace_events WHERE session_id = :sid AND status = 'RETRYING'"),
                {"sid": sid},
            ).scalar_one()
        assert retrying_count >= 4

    # 5. Unavailable Kafka producer returns 503 KAFKA_UNAVAILABLE and rolls back DB changes
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE clips SET vlm_status = 'FAILED', vlm_error = 'Before rollback' WHERE id = :cid"),
            {"cid": ready_cid},
        )
    with TestClient(build_app(kafka_producer=_StubProducer(fail=True))) as client:
        _assert_problem(
            client.post("/api/v1/operator/retry", json={"target_type": "clip_vlm", "target_id": ready_cid}),
            503,
            "KAFKA_UNAVAILABLE",
        )
    with engine.connect() as conn:
        vstatus, verr = conn.execute(
            text("SELECT vlm_status, vlm_error FROM clips WHERE id = :cid"),
            {"cid": ready_cid},
        ).one()
        assert (vstatus, verr) == ("FAILED", "Before rollback")


# ===========================================================================
# AC 14: GET /api/v1/operator/stream (Operator SSE)
# ===========================================================================


def _parse_sse_frame(raw: str) -> tuple[str | None, str, dict]:
    event_id = None
    event_name = "message"
    data_str = "{}"
    for line in raw.removesuffix("\n\n").split("\n"):
        if line.startswith("id: "):
            event_id = line.removeprefix("id: ")
        elif line.startswith("event: "):
            event_name = line.removeprefix("event: ")
        elif line.startswith("data: "):
            data_str = line.removeprefix("data: ")
    return event_id, event_name, json.loads(data_str)


@asynccontextmanager
async def _open_operator_sse(app, *, headers=None):
    incoming, outgoing = asyncio.Queue(), asyncio.Queue()
    await incoming.put({"type": "http.request", "body": b"", "more_body": False})
    raw_headers = [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()]
    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "method": "GET",
        "path": "/api/v1/operator/stream",
        "headers": raw_headers,
        "query_string": b"",
        "scheme": "http",
        "http_version": "1.1",
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 1234),
    }

    async def next_frame():
        while True:
            msg = await asyncio.wait_for(outgoing.get(), timeout=3)
            body = msg["body"].decode()
            if body.startswith(":"):
                continue
            assert body.endswith("\n\n") and msg["more_body"]
            return _parse_sse_frame(body)

    async with app.router.lifespan_context(app):
        task = asyncio.create_task(app(scope, incoming.get, outgoing.put))
        try:
            response = await asyncio.wait_for(outgoing.get(), timeout=3)
            assert response["status"] == 200
            resp_headers = dict(response["headers"])
            assert resp_headers[b"content-type"].startswith(b"text/event-stream")
            first_msg = await asyncio.wait_for(outgoing.get(), timeout=3)
            assert first_msg["body"] == b": connected\n\n"
            yield next_frame
        finally:
            await incoming.put({"type": "http.disconnect"})
            await asyncio.wait_for(task, timeout=3)


def test_ac14_operator_sse_streams_trace_alert_snapshots_and_resync_on_reconnect(operator_stack):
    engine, _, _, build_app = operator_stack
    sid = _insert_session(engine)

    async def run():
        # 1. Reconnect with Last-Event-ID triggers operator.resync
        async with _open_operator_sse(build_app(), headers={"Last-Event-ID": "99"}) as next_frame:
            ev_id, ev_name, payload = await next_frame()
            assert ev_id is not None
            assert ev_name == "operator.resync"
            assert payload

        # 2. Live trace.event, alert.raised, dataflow.snapshot, and kafka.lag frames
        async with _open_operator_sse(build_app()) as next_frame:
            _insert_trace(
                engine, session_id=sid, entity_type="clip", entity_id="clip-sse",
                stage="vlm_enrich", service_name="vlm-worker", status="FAILED",
                error_message="SSE failure alert", seconds_ago=0,
            )
            seen_events: set[str] = set()
            expected = {"trace.event", "alert.raised", "dataflow.snapshot", "kafka.lag"}
            for _ in range(30):
                ev_id, ev_name, payload = await next_frame()
                assert ev_id is not None
                seen_events.add(ev_name)
                if ev_name == "trace.event":
                    assert payload["entity_id"] == "clip-sse"
                elif ev_name == "alert.raised":
                    assert payload["stage"] == "vlm_enrich"
                if expected.issubset(seen_events):
                    break
            assert expected.issubset(seen_events), f"Missing SSE events: {expected - seen_events}"

    asyncio.run(run())


# ===========================================================================
# AC 15: Enriched GET /api/v1/telemetry/summary
# ===========================================================================


def test_ac15_telemetry_summary_preserves_existing_fields_and_adds_descriptive_metadata(operator_stack):
    engine, _, _, build_app = operator_stack
    cid = _insert_channel(engine, "live_telemetry", live_status="LIVE")
    sid = _insert_session(engine, channel_id=cid, status="STREAMING", processed_minutes=3.0)

    now_iso = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO pipeline_metrics "
                "(session_id, stage, deployment_mode, duration_ms, kafka_lag, recorded_at) "
                "VALUES (:sid, 'stt_api', 'served_ai', 120, NULL, :at), "
                "(:sid, 'end_to_end_cut', 'served_ai', 4500, NULL, :at)"
            ),
            {"sid": sid, "at": now_iso},
        )
        conn.execute(
            text(
                "INSERT INTO system_settings (key, value_json, updated_at) "
                "VALUES ('operator.spark_checkpoint_lag', :val, :at)"
            ),
            {
                "val": json.dumps(
                    {
                        "source_topic": "livestream.frames.ready",
                        "latest_batch_id": 15,
                        "committed_offsets": {"0": 100},
                        "estimated_lag": 6,
                        "last_batch_at": now_iso,
                    }
                ),
                "at": now_iso,
            },
        )

    def _offline_lag(_settings):
        raise KafkaException("broker offline")

    with TestClient(build_app(kafka_lag_provider=_offline_lag)) as client:
        res = client.get("/api/v1/telemetry/summary?window_minutes=60")
        assert res.status_code == 200
        body = res.json()

        # Backward-compatible fields intact
        assert body["window_minutes"] == 60
        assert body["active_sessions"] == 1
        assert body["watched_channels"] == 1
        assert body["live_channels"] == 1
        assert set(body["stage_latency_ms"]) == set(PIPELINE_METRIC_STAGES)
        assert body["kafka_consumer_lag"] == 6
        assert body["kafka_lag_source"] == "metrics_fallback"

        # New descriptive fields
        assert body["kafka_lag_reason"] and body["kafka_lag_reason"] != "N/A"
        tscope = body["throughput_scope"]
        assert tscope["window_minutes"] == 60
        assert tscope["active_sessions"] == 1
        assert tscope["completed_sessions"] == 0
        assert tscope["live_minutes_processed"] >= 0.0
        assert tscope["unit"] == "live_min_per_wall_min"
        assert tscope["explanation"]

        groups = body["stage_latency_groups"]
        assert set(groups["end_to_end_ms"]) == {"end_to_end_cut", "end_to_end_vlm"}
        assert set(groups["per_stage_ms"]) == set(PIPELINE_METRIC_STAGES) - {"end_to_end_cut", "end_to_end_vlm"}


def test_operator_kafka_computes_live_lag_against_broker_high_offsets(operator_stack):
    """When broker high_offset advances past stale Spark committed offsets, report the real lag."""
    engine, _, _, build_app = operator_stack
    stale_at = (datetime.now(UTC) - timedelta(minutes=10)).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO system_settings (key, value_json, updated_at) "
                "VALUES ('operator.spark_checkpoint_lag', :val, :at)"
            ),
            {
                "val": json.dumps(
                    {
                        "source_topic": "livestream.frames.ready",
                        "latest_batch_id": 1050,
                        "committed_offsets": {"0": 10, "1": 20},
                        "estimated_lag": 0,
                        "per_partition_lag": {"0": 0, "1": 0},
                        "last_batch_at": stale_at,
                    }
                ),
                "at": stale_at,
            },
        )

    def _advancing_probe(_settings):
        topo = _sample_topology_ok()
        for t in topo["topics"]:
            if t["topic"] == "livestream.frames.ready":
                t["partitions"] = [
                    {"partition": 0, "low_offset": 0, "high_offset": 15, "message_count": 15},
                    {"partition": 1, "low_offset": 0, "high_offset": 27, "message_count": 27},
                ]
                t["total_messages"] = 42
        return topo

    with TestClient(build_app(operator_kafka_probe=_advancing_probe)) as client:
        res = client.get("/api/v1/operator/kafka")
        assert res.status_code == 200
        spark_lag = res.json()["spark_checkpoint_lag"]
        assert spark_lag["per_partition_lag"] == {"0": 5, "1": 7}
        assert spark_lag["estimated_lag"] == 12


def test_operator_services_reports_stale_spark_with_pending_segments_as_error(operator_stack):
    """Stale Spark heartbeat (>60s) with FEATURES_READY segments must report status=error and queue_depth."""
    engine, settings, _, build_app = operator_stack
    sid = _insert_session(engine, status="STREAMING")
    now_iso = datetime.now(UTC).isoformat()
    stale_at = (datetime.now(UTC) - timedelta(seconds=120)).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO media_segments "
                "(id, session_id, segment_index, actual_start_sec, actual_end_sec, audio_overlap_sec, "
                "is_final_segment, video_ts_uri, audio_flac_uri, frames_tar_uri, events_jsonl_uri, "
                "status, created_at, updated_at) "
                "VALUES (:id, :sid, 0, 0.0, 10.0, 2.0, FALSE, 's3://b/v.ts', 's3://b/a.flac', "
                "'s3://b/f.tar', 's3://b/e.jsonl', 'FEATURES_READY', :at, :at)"
            ),
            {"id": str(uuid4()), "sid": sid, "at": now_iso},
        )
        conn.execute(
            text(
                "INSERT INTO system_settings (key, value_json, updated_at) "
                "VALUES ('operator.spark_checkpoint_lag', :val, :at)"
            ),
            {
                "val": json.dumps(
                    {
                        "source_topic": "livestream.frames.ready",
                        "latest_batch_id": 1050,
                        "committed_offsets": {"0": 10},
                        "estimated_lag": 0,
                        "per_partition_lag": {"0": 0},
                        "last_batch_at": stale_at,
                    }
                ),
                "at": stale_at,
            },
        )

    with TestClient(build_app()) as client:
        res = client.get("/api/v1/operator/services")
        assert res.status_code == 200
        services = {svc["service_name"]: svc for svc in res.json()["services"]}
        spark_svc = services["spark"]
        assert spark_svc["status"] == "error"
        assert spark_svc["queue_depth"] == 1
        assert spark_svc["config_summary"]["pending_segments"] == 1
        assert spark_svc["config_summary"]["last_batch_at"]
        assert "stale" in (spark_svc["last_error"] or "").lower()
