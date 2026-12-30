"""Phase 2 independent verification regression tests for Phase 4 observability."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, event, text
from sqlalchemy.dialects import postgresql

from serving.api.main import create_app
from serving.common import kafka_lag_probe, tracing
from serving.common.config import Settings
from serving.common.db import (
    PIPELINE_METRIC_STAGES,
    read_system_setting,
    sqlite_compat_schema_statements,
    upsert_system_setting,
)
from serving.common.events import make_highlight_id, make_seed_id
from serving.spark.streaming_job import compute_spark_batch_lag, persist_spark_checkpoint_lag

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
    def __init__(self) -> None:
        self.messages: list[tuple[str, bytes | None, bytes | None]] = []

    def produce(self, topic: str, *, key=None, value=None, on_delivery=None, **_kwargs) -> None:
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
                "status_reason": "ok",
                "partitions": [{"partition": 0, "low_offset": 0, "high_offset": 4, "message_count": 4}],
                "total_messages": 4,
                "consumer_groups": [],
            }
            for topic in ALL_7_TOPICS
        ],
        "dlq_count": 0,
        "dlq_preview": [],
    }


@pytest.fixture
def phase4_env(tmp_path: Path) -> Iterator[tuple[Engine, Settings, object]]:
    engine = create_engine(f"sqlite:///{tmp_path / 'phase4_verify.sqlite'}")

    @event.listens_for(engine, "connect")
    def _configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.create_function("NOW", 0, lambda: datetime.now(UTC).isoformat())
        connection.create_function("GREATEST", 2, max)

    with engine.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)

    secrets = {
        "postgres_password": "pg-super-secret-password-99",
        "minio_root_password": "minio-super-secret-password-88",
        "sign_api_key": "sign-api-secret-key-77",
        "tiktok_sessionid": "tiktok-session-secret-66",
        "deepgram_api_key": "dg-secret-api-key-55",
        "google_application_credentials": "/secrets/gcp-creds-secret-44.json",
        "azure_speech_key": "azure-speech-secret-33",
        "vlm_api_key": "sk-" + "vlm-gemini-secret-22" + "0" * 10,
    }
    settings = Settings(_env_file=None, **secrets)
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


def test_empty_database_operator_endpoints_and_telemetry_handle_zero_rows(phase4_env):
    _engine, _settings, build_app = phase4_env
    with TestClient(build_app(kafka_lag_provider=lambda _s: None)) as client:
        df_res = client.get("/api/v1/operator/dataflow")
        assert df_res.status_code == 200
        df = df_res.json()
        assert {n["node_id"] for n in df["nodes"]} == set(ALL_7_NODES)
        assert {e["topic"] for e in df["edges"]} >= set(ALL_7_TOPICS)
        for node in df["nodes"]:
            assert node["in_count"] == 0
            assert node["out_count"] == 0
            assert node["error_count"] == 0
            assert node["p50_ms"] == 0.0
            assert node["p95_ms"] == 0.0

        svc_res = client.get("/api/v1/operator/services")
        assert svc_res.status_code == 200
        assert {s["service_name"] for s in svc_res.json()["services"]} == set(ALL_7_SERVICES)

        logs_res = client.get("/api/v1/operator/logs")
        assert logs_res.status_code == 200
        assert logs_res.json() == {"items": [], "total": 0}

        kafka_res = client.get("/api/v1/operator/kafka")
        assert kafka_res.status_code == 200
        kafka_body = kafka_res.json()
        assert kafka_body["spark_checkpoint_lag"] is None
        assert {t["topic"] for t in kafka_body["topics"]} == set(ALL_7_TOPICS)

        tel_res = client.get("/api/v1/telemetry/summary")
        assert tel_res.status_code == 200
        tel = tel_res.json()
        assert tel["active_sessions"] == 0
        assert tel["completed_sessions"] == 0
        assert tel["kafka_lag_reason"] and tel["kafka_lag_reason"] != "N/A"
        assert set(tel["stage_latency_ms"]) == set(PIPELINE_METRIC_STAGES)
        assert tel["throughput_scope"]["live_minutes_processed"] == 0.0
        assert tel["stage_latency_groups"] is not None


def test_operator_endpoints_exclude_all_configured_secrets(phase4_env):
    engine, settings, build_app = phase4_env
    sid = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO sessions (id, source_mode, status, ws_status, started_at, updated_at) "
                "VALUES (:id, 'replay', 'FAILED', 'REPLAY', :at, :at)"
            ),
            {"id": sid, "at": now_iso},
        )
    tracing.record_trace_event(
        engine,
        session_id=sid,
        entity_type="clip",
        entity_id="clip-sec",
        stage="vlm_enrich",
        service_name="vlm-worker",
        status="FAILED",
        metadata_json={
            "api_key": settings.vlm_api_key,
            "token": settings.tiktok_sessionid,
            "password": settings.postgres_password,
            "provider": "gemini",
        },
        error_message=f"Auth failed with {settings.vlm_api_key}",
    )

    secret_values = (
        settings.postgres_password,
        settings.minio_root_password,
        settings.sign_api_key,
        settings.tiktok_sessionid,
        settings.deepgram_api_key,
        settings.google_application_credentials,
        settings.azure_speech_key,
        settings.vlm_api_key,
    )
    with TestClient(build_app()) as client:
        for path in (
            "/api/v1/operator/services",
            "/api/v1/operator/logs",
            "/api/v1/operator/dataflow",
            "/api/v1/operator/kafka",
            f"/api/v1/operator/sessions/{sid}/trace",
        ):
            res = client.get(path)
            assert res.status_code == 200
            for secret in secret_values:
                assert secret not in res.text, f"Secret leaked in {path}"


@pytest.mark.parametrize(
    "exc",
    [RuntimeError("boom"), TimeoutError("timed out"), OSError("socket closed")],
)
def test_operator_kafka_probe_exceptions_never_return_500(phase4_env, exc: Exception):
    _engine, _settings, build_app = phase4_env

    def _broken_probe(_settings):
        raise exc

    with TestClient(build_app(operator_kafka_probe=_broken_probe)) as client:
        res = client.get("/api/v1/operator/kafka")
        assert res.status_code == 200
        body = res.json()
        assert body["probe_status"] == "unavailable"
        assert body["status_reason"] and body["status_reason"] != "N/A"
        assert {t["topic"] for t in body["topics"]} == set(ALL_7_TOPICS)


def test_dlq_probe_handles_malformed_bytes_and_zero_sample_limit(monkeypatch):
    class _FakeMsg:
        def __init__(self, offset: int, value: bytes) -> None:
            self._offset = offset
            self._value = value

        def error(self):
            return None

        def topic(self) -> str:
            return "livestream.pipeline.dlq"

        def partition(self) -> int:
            return 0

        def offset(self) -> int:
            return self._offset

        def value(self) -> bytes:
            return self._value

        def timestamp(self) -> tuple[int, int]:
            return (1, 1767088915000)

    topic_partitions = {t: {0: (0, 2 if t == "livestream.pipeline.dlq" else 0)} for t in ALL_7_TOPICS}
    queue = [_FakeMsg(0, b"\xff\xfe-not-json"), _FakeMsg(1, b'{"stage": "clip_cut", "error_code": "ERR"}')]

    def list_offsets(parts_map, **_kw):
        results = {}
        for tp, spec in parts_map.items():
            low, high = topic_partitions[tp.topic][tp.partition]
            is_earliest = "earliest" in repr(spec).lower() or getattr(spec, "value", None) == -2
            off = low if is_earliest else high
            results[tp] = SimpleNamespace(result=lambda offset=off: SimpleNamespace(offset=offset))
        return results

    def admin_factory(_cfg):
        return SimpleNamespace(
            list_topics=lambda timeout=None: SimpleNamespace(
                topics={t: SimpleNamespace(partitions={0: None}, error=None) for t in topic_partitions}
            ),
            list_offsets=list_offsets,
        )

    def consumer_factory(_cfg):
        return SimpleNamespace(
            committed=lambda parts, timeout=None: [],
            get_watermark_offsets=lambda tp, timeout=None, cached=False: topic_partitions[tp.topic][tp.partition],
            assign=lambda _parts: None,
            poll=lambda timeout=0.1: queue.pop(0) if queue else None,
            close=lambda: None,
        )

    monkeypatch.setattr(kafka_lag_probe, "AdminClient", admin_factory)
    monkeypatch.setattr(kafka_lag_probe, "Consumer", consumer_factory)

    res = kafka_lag_probe.probe_broker_topology(
        "broker:9092",
        ALL_7_TOPICS,
        [],
        timeout_sec=1.0,
        dlq_topic="livestream.pipeline.dlq",
        dlq_sample_limit=5,
    )
    assert res["dlq_count"] == 2
    assert len(res["dlq_preview"]) == 2
    assert res["dlq_preview"][0]["topic"] == "livestream.pipeline.dlq"

    queue.extend([_FakeMsg(0, b'{"stage": "clip_cut"}'), _FakeMsg(1, b'{"stage": "clip_cut"}')])
    res_zero = kafka_lag_probe.probe_broker_topology(
        "broker:9092",
        ALL_7_TOPICS,
        [],
        timeout_sec=1.0,
        dlq_topic="livestream.pipeline.dlq",
        dlq_sample_limit=0,
    )
    assert res_zero["dlq_count"] == 2
    assert res_zero["dlq_preview"] == []


def test_trace_savepoint_isolation_on_check_constraint_and_nested_list_sanitization(phase4_env, caplog):
    engine, _settings, _build_app = phase4_env
    sid = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()

    with caplog.at_level(logging.WARNING):
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO sessions (id, source_mode, status, ws_status, started_at, updated_at) "
                    "VALUES (:id, 'replay', 'STREAMING', 'CONNECTED', :at, :at)"
                ),
                {"id": sid, "at": now_iso},
            )
            # Trigger CHECK constraint failure inside active transaction
            ok = tracing.record_trace_event(
                conn,
                session_id=sid,
                entity_type="invalid_type",
                entity_id="0",
                stage="collect_segment",
                service_name="collector",
                status="SUCCEEDED",
            )
            assert ok is False
            conn.execute(text("UPDATE sessions SET total_segments = 3 WHERE id = :id"), {"id": sid})

    with engine.connect() as conn:
        total = conn.execute(text("SELECT total_segments FROM sessions WHERE id = :id"), {"id": sid}).scalar_one()
    assert total == 3

    cleaned = tracing.sanitize_trace_metadata(
        {
            "items": [
                {"token": "abc", "frame_bytes": b"raw", "ok": "yes"},
                b"raw-bytes-in-list",
            ],
            "ok_count": 2,
        }
    )
    assert cleaned["ok_count"] == 2
    assert cleaned["items"] == [{"ok": "yes"}]


@pytest.mark.parametrize(
    "query",
    [
        "entity_type=bogus",
        "status=UNKNOWN",
        "limit=0",
        "limit=501",
        "offset=-1",
    ],
)
def test_session_trace_single_fault_validation_errors(phase4_env, query: str):
    engine, _settings, build_app = phase4_env
    sid = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO sessions (id, source_mode, status, ws_status, started_at, updated_at) "
                "VALUES (:id, 'replay', 'READY', 'REPLAY', :at, :at)"
            ),
            {"id": sid, "at": now_iso},
        )
    with TestClient(build_app()) as client:
        _assert_problem(client.get(f"/api/v1/operator/sessions/{sid}/trace?{query}"), 422, "VALIDATION_ERROR")


def test_historical_synthesized_trace_includes_failed_items_without_mutating_db(phase4_env):
    engine, settings, build_app = phase4_env
    sid = str(uuid4())
    seed_id = make_seed_id(sid, 1, 3)
    hid = make_highlight_id(sid, 0.0, 25.0)
    cid = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()

    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO sessions (id, source_mode, status, ws_status, error_message, started_at, updated_at) "
                "VALUES (:id, 'replay', 'PARTIAL', 'REPLAY', 'partial fail', :at, :at)"
            ),
            {"id": sid, "at": now_iso},
        )
        conn.execute(
            text(
                "INSERT INTO highlight_seeds "
                "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                "run_frame_count, confidence, model_version, status) "
                "VALUES (:id, :sid, 1, 3, 3, 15.0, 3, 0.9, 'm2', 'EXPANDED')"
            ),
            {"id": seed_id, "sid": sid},
        )
        conn.execute(
            text(
                "INSERT INTO highlights "
                "(id, session_id, batch_seq, source_seed_id, start_sec, end_sec, "
                "confidence, expansion_mode, head_version) "
                "VALUES (:id, :sid, 0, :seed_id, 0.0, 25.0, 0.9, 'learned', 'h1')"
            ),
            {"id": hid, "sid": sid, "seed_id": seed_id},
        )
        conn.execute(
            text(
                "INSERT INTO clips "
                "(id, session_id, highlight_id, cut_status, cut_error, vlm_status, vlm_error) "
                "VALUES (:cid, :sid, :hid, 'FAILED', 'cut err', 'FAILED', 'cut err')"
            ),
            {"cid": cid, "sid": sid, "hid": hid},
        )

    with TestClient(build_app()) as client:
        res = client.get(f"/api/v1/operator/sessions/{sid}/trace?only_slow_or_failed=true")
        assert res.status_code == 200
        body = res.json()
        assert body["total"] >= 1
        assert all(s["metadata_json"].get("synthesized") is True for s in body["spans"])
        assert any(s["status"] == "FAILED" for s in body["spans"])

    with engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM pipeline_trace_events")).scalar_one() == 0


def test_operator_retry_single_fault_validation_and_missing_targets(phase4_env):
    _engine, _settings, build_app = phase4_env
    with TestClient(build_app()) as client:
        _assert_problem(
            client.post("/api/v1/operator/retry", json={"target_type": "invalid", "target_id": "x"}),
            422,
            "VALIDATION_ERROR",
        )
        _assert_problem(
            client.post("/api/v1/operator/retry", json={"target_type": "clip_vlm", "target_id": ""}),
            422,
            "VALIDATION_ERROR",
        )
        _assert_problem(
            client.post(
                "/api/v1/operator/retry",
                json={"target_type": "clip_vlm", "target_id": "x", "session_id": "not-uuid"},
            ),
            422,
            "VALIDATION_ERROR",
        )
        _assert_problem(
            client.post(
                "/api/v1/operator/retry",
                json={"target_type": "segment_stage", "target_id": str(uuid4())},
            ),
            404,
        )
        _assert_problem(
            client.post(
                "/api/v1/operator/retry",
                json={"target_type": "dlq_item", "target_id": "999999"},
            ),
            409,
            "RETRY_NOT_ALLOWED",
        )


@asynccontextmanager
async def _open_sse(app):
    incoming, outgoing = asyncio.Queue(), asyncio.Queue()
    await incoming.put({"type": "http.request", "body": b"", "more_body": False})
    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "method": "GET",
        "path": "/api/v1/operator/stream",
        "headers": [],
        "query_string": b"",
        "scheme": "http",
        "http_version": "1.1",
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 1234),
    }

    async def next_raw():
        msg = await asyncio.wait_for(outgoing.get(), timeout=3)
        return msg["body"].decode()

    async with app.router.lifespan_context(app):
        task = asyncio.create_task(app(scope, incoming.get, outgoing.put))
        try:
            response = await asyncio.wait_for(outgoing.get(), timeout=3)
            assert response["status"] == 200
            first_msg = await asyncio.wait_for(outgoing.get(), timeout=3)
            assert first_msg["body"] == b": connected\n\n"
            yield next_raw
        finally:
            await incoming.put({"type": "http.disconnect"})
            await asyncio.wait_for(task, timeout=3)


def test_operator_sse_concurrent_subscribers_and_clean_disconnect(phase4_env):
    engine, _settings, build_app = phase4_env
    sid = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO sessions (id, source_mode, status, ws_status, started_at, updated_at) "
                "VALUES (:id, 'replay', 'STREAMING', 'REPLAY', :at, :at)"
            ),
            {"id": sid, "at": now_iso},
        )

    async def run():
        app1 = build_app()
        app2 = build_app()
        async with _open_sse(app1) as next1, _open_sse(app2) as next2:
            tracing.record_trace_event(
                engine,
                session_id=sid,
                entity_type="clip",
                entity_id="clip-concurrent",
                stage="vlm_enrich",
                service_name="vlm-worker",
                status="SUCCEEDED",
            )
            seen1, seen2 = False, False
            for _ in range(20):
                chunk1 = await next1()
                chunk2 = await next2()
                if "clip-concurrent" in chunk1:
                    seen1 = True
                if "clip-concurrent" in chunk2:
                    seen2 = True
                if seen1 and seen2:
                    break
            assert seen1 and seen2

    asyncio.run(run())


def test_postgresql_dialect_sql_bindings_and_spark_lag_multi_topic_offsets(phase4_env):
    _engine, _settings, _build_app = phase4_env
    pg_conn = Mock()
    pg_conn.dialect = postgresql.dialect()
    nested = MagicMock()
    pg_conn.in_transaction.return_value = True
    pg_conn.begin_nested.return_value.__enter__ = Mock(return_value=nested)
    pg_conn.begin_nested.return_value.__exit__ = Mock(return_value=False)

    upsert_system_setting(pg_conn, "operator.spark_checkpoint_lag", {"estimated_lag": 1})
    assert "ON CONFLICT" in str(pg_conn.execute.call_args.args[0]).upper()

    pg_conn.execute.return_value.scalar_one_or_none.return_value = {"estimated_lag": 1}
    assert read_system_setting(pg_conn, "operator.spark_checkpoint_lag") == {"estimated_lag": 1}

    pg_engine = MagicMock(spec=Engine)
    pg_engine.dialect = postgresql.dialect()
    pg_engine.begin.return_value.__enter__ = Mock(return_value=pg_conn)
    pg_engine.begin.return_value.__exit__ = Mock(return_value=False)
    res = persist_spark_checkpoint_lag(
        pg_engine,
        source_topic="livestream.frames.ready",
        latest_batch_id=10,
        committed_offsets={"0": 50},
        estimated_lag=2,
    )
    assert res["estimated_lag"] == 2

    # Missing committed partition defaults committed offset to 0 cleanly
    lag = compute_spark_batch_lag(
        {"livestream.frames.ready": {"0": 10, "1": 4}},
        {"livestream.frames.ready": {"0": 7}},
    )
    assert lag["per_partition_lag"] == {"0": 3, "1": 4}
    assert lag["total_lag"] == 7
