import asyncio
import json
import threading
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from queue import Empty, Queue
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import KafkaException
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text
from sqlalchemy.exc import OperationalError

from serving.api import sse
from serving.api.main import create_app
from serving.api.schemas import DependencyCheck
from serving.common.config import Settings
from serving.common.events import ClipsReadyEvent

VIDEO = b"0123456789"
DEPENDENCIES = ("postgres", "minio", "kafka", "model_service")


class StreamingBody(BytesIO):
    def read(self, size=-1):
        assert 0 < size <= 64 * 1024
        return super().read(size)


class ObjectStore:
    def __init__(self):
        self.objects = {}
        self.ranges = []
        self.bodies = []
        self.unavailable = False

    def head_object(self, *, Bucket, Key):
        if self.unavailable:
            raise OSError("private storage details")
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentLength": len(self.objects[Key])}

    def get_object(self, *, Bucket, Key, Range=None):
        self.ranges.append(Range)
        data = self.objects[Key]
        if Range:
            start, end = map(int, Range.removeprefix("bytes=").split("-"))
            data = data[start:end + 1]
        body = StreamingBody(data)
        self.bodies.append(body)
        return {"Body": body}

    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        return self

    def paginate(self, *, Bucket, Prefix):
        for key in list(self.objects):
            if key.startswith(Prefix):
                yield {"Contents": [{"Key": key}]}

    def delete_objects(self, *, Bucket, Delete):
        if self.unavailable:
            return {"Errors": [{"Code": "AccessDenied"}]}
        for item in Delete["Objects"]:
            del self.objects[item["Key"]]
        return {}


@pytest.fixture
def stack(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'api.sqlite'}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    schema = (Path(__file__).parents[1] / "serving/db/schema.sql").read_text()
    schema = (schema.replace('CREATE EXTENSION IF NOT EXISTS "pgcrypto";', "")
              .replace(" DEFAULT gen_random_uuid()", "").replace("DEFAULT NOW()", "DEFAULT CURRENT_TIMESTAMP")
              .replace("'{}'::jsonb", "'{}'").replace("BIGSERIAL PRIMARY KEY", "INTEGER PRIMARY KEY"))
    with engine.begin() as connection:
        for statement in schema.split(";"):
            if statement.strip():
                connection.execute(text(statement))
    settings = Settings(_env_file=None, cors_origins="https://workspace.example")
    store = ObjectStore()

    def app(**overrides):
        return create_app(settings, db_engine=engine, s3_client=store, public_s3_client=object(),
                          kafka_producer=object(), sse_poll_interval_sec=0.02, **overrides)

    yield engine, settings, store, app
    engine.dispose()


def insert_job(engine, status="STREAMING", days_ago=0):
    job_id = str(uuid4())
    timestamp = (datetime.now(UTC) - timedelta(days=days_ago, seconds=5)).isoformat()
    with engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO jobs (id, source_filename, video_minio_uri, duration_sec, file_size_bytes, status,
                              total_chunks, processed_chunks, created_at, updated_at, completed_at)
            VALUES (:id, 'livestream.mp4', 's3://bucket/video.mp4', 120, 500, :status, 4, 1, :at, :at, :completed)
        """), {"id": job_id, "status": status, "at": timestamp,
               "completed": timestamp if status in ("READY", "FAILED") else None})
    return job_id


def insert_highlight(engine, job_id, start, confidence, batch_seq=0):
    highlight_id = str(uuid4())
    with engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO highlights (id, job_id, batch_seq, start_sec, end_sec, confidence, model_version)
            VALUES (:id, :job, :batch_seq, :start, :end, :confidence, 'mock-v1')
        """), {"id": highlight_id, "job": job_id, "batch_seq": batch_seq,
               "start": start, "end": start + 5, "confidence": confidence})
    return highlight_id


def insert_clip(engine, settings, store, job_id, highlight_id):
    clip_id = str(uuid4())
    key = f"clips/{job_id}/{highlight_id}.mp4"
    with engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO clips (id, job_id, highlight_id, clip_minio_uri, cut_mode, actual_start_sec,
                               actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms)
            VALUES (:id, :job, :highlight, :uri, 'stream_copy', 12, 17, 5, 10, 20)
        """), {"id": clip_id, "job": job_id, "highlight": highlight_id,
               "uri": f"s3://{settings.minio_bucket}/{key}"})
    store.objects[key] = VIDEO
    return clip_id


def assert_problem(response, status, code):
    assert response.status_code == status
    assert response.headers["content-type"] == "application/problem+json"
    assert set(response.json()) == {"type", "title", "detail", "status", "error_code"}
    assert response.json()["status"] == status
    assert response.json()["error_code"] == code
    assert "private" not in response.text and "Traceback" not in response.text


def test_jobs_rank_transcripts_and_delete_cascade(stack):
    engine, settings, store, app = stack
    old = insert_job(engine, "READY", days_ago=1)
    job = insert_job(engine)
    failed = insert_job(engine, "FAILED", days_ago=2)
    low = insert_highlight(engine, job, 5, 0.6)
    late = insert_highlight(engine, job, 40, 0.9)
    early = insert_highlight(engine, job, 12, 0.9)
    clip = insert_clip(engine, settings, store, job, early)
    with engine.begin() as connection:
        for index, start in [(2, 13), (1, 2)]:
            connection.execute(text("""
                INSERT INTO transcript_segments (id, job_id, chunk_index, segment_index, start_sec, end_sec, text)
                VALUES (:id, :job, 0, :idx, :start, :end, 'Offer')
            """), {"id": str(uuid4()), "job": job, "idx": index, "start": start, "end": start + 1})
    for namespace in ("uploads", "chunks", "transcripts", "clips"):
        store.objects[f"{namespace}/{job}/extra"] = b"item"
    store.objects[f"uploads/{old}/video.mp4"] = b"untouched"
    store.objects[f"clips/{failed}/orphan.mp4"] = b"item"

    with TestClient(app()) as client:
        assert [item["job_id"] for item in client.get("/api/v1/jobs").json()] == [job, old, failed]
        filtered = client.get("/api/v1/jobs?status=READY&limit=1").json()
        assert [item["job_id"] for item in filtered] == [old]
        detail = client.get(f"/api/v1/jobs/{job}").json()
        assert detail["clip_count"] == 1
        assert [(item["rank"], item["highlight_id"]) for item in detail["highlights"]] == [
            (1, early), (2, late), (3, low),
        ]
        assert detail["highlights"][0]["clip"]["stream_url"] == f"/api/v1/clips/{clip}/stream"
        assert detail["highlights"][1]["clip"] is None
        assert [segment["segment_index"] for segment in detail["transcript_segments"]] == [1, 2]
        active_objects = dict(store.objects)
        assert_problem(client.delete(f"/api/v1/jobs/{job}"), 409, "JOB_ACTIVE_CONFLICT")
        assert client.get(f"/api/v1/jobs/{job}").status_code == 200
        assert store.objects == active_objects
        with engine.begin() as connection:
            connection.execute(text("""
                UPDATE jobs SET status = 'READY', updated_at = CURRENT_TIMESTAMP WHERE id = :id
            """), {"id": job})
        store.unavailable = True
        assert_problem(client.delete(f"/api/v1/jobs/{job}"), 503, "STORAGE_UNAVAILABLE")
        assert client.get(f"/api/v1/jobs/{job}").status_code == 200
        store.unavailable = False
        assert client.delete(f"/api/v1/jobs/{job}").json() == {"job_id": job, "deleted": True, "deleted_objects": 5}
        assert_problem(client.get(f"/api/v1/jobs/{job}"), 404, "JOB_NOT_FOUND")
        assert_problem(client.delete(f"/api/v1/jobs/{job}"), 404, "JOB_NOT_FOUND")
        assert_problem(client.get(f"/api/v1/clips/{clip}/stream"), 404, "CLIP_NOT_FOUND")
        assert client.delete(f"/api/v1/jobs/{failed}").json() == {
            "job_id": failed, "deleted": True, "deleted_objects": 1,
        }
        assert_problem(client.get(f"/api/v1/jobs/{failed}"), 404, "JOB_NOT_FOUND")
    assert list(store.objects) == [f"uploads/{old}/video.mp4"]
    with engine.connect() as connection:
        for table in ("highlights", "clips", "transcript_segments"):
            assert connection.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one() == 0


@pytest.mark.parametrize("status", ["UPLOADED", "CHUNKING", "STREAMING", "CUTTING"])
def test_delete_active_job_preserves_job_and_objects(stack, status):
    engine, _, store, app = stack
    job = insert_job(engine, status)
    objects = {f"{prefix}/{job}/media": b"item" for prefix in ("uploads", "chunks", "transcripts", "clips")}
    store.objects.update(objects)

    with TestClient(app()) as client:
        assert_problem(client.delete(f"/api/v1/jobs/{job}"), 409, "JOB_ACTIVE_CONFLICT")
        detail = client.get(f"/api/v1/jobs/{job}")
        assert detail.status_code == 200 and detail.json()["status"] == status
        assert store.objects == objects

def test_clip_stream_ranges_download_and_cors(stack):
    engine, settings, store, app = stack
    job = insert_job(engine)
    clip = insert_clip(engine, settings, store, job, insert_highlight(engine, job, 12, 0.9))
    path = f"/api/v1/clips/{clip}"
    origin = "http://localhost:5173"
    with TestClient(app()) as client:
        for header, expected, content_range, requested in [
            (None, VIDEO, None, None), ("bytes=2-4", b"234", "bytes 2-4/10", "bytes=2-4"),
            ("bytes=7-", b"789", "bytes 7-9/10", "bytes=7-9"),
            ("bytes=-2", b"89", "bytes 8-9/10", "bytes=8-9"),
            ("bytes=8-100", b"89", "bytes 8-9/10", "bytes=8-9"),
        ]:
            headers = {"Origin": origin, **({"Range": header} if header else {})}
            response = client.get(f"{path}/stream", headers=headers)
            assert response.status_code == (206 if header else 200)
            assert response.content == expected
            assert response.headers["content-type"] == "video/mp4"
            assert response.headers["content-length"] == str(len(expected))
            assert response.headers["accept-ranges"] == "bytes"
            assert response.headers.get("content-range") == content_range
            assert response.headers["access-control-allow-origin"] == origin
            assert store.ranges[-1] == requested and store.bodies[-1].closed
        for header in ("bytes=10-", "bytes=8-2", "bytes=-0", "bytes=-", "bytes=0-1,3-4", "items=0-1"):
            response = client.get(f"{path}/stream", headers={"Range": header})
            assert_problem(response, 416, "RANGE_NOT_SATISFIABLE")
            assert response.headers["content-range"] == "bytes */10"
        downloaded = client.get(f"{path}/download", headers={"Origin": origin})
        assert downloaded.status_code == 200 and downloaded.content == VIDEO
        assert downloaded.headers["content-disposition"] == f'attachment; filename="highlight-{clip}.mp4"'
        assert set(downloaded.headers["access-control-expose-headers"].lower().split(", ")) == {
            "accept-ranges", "content-range", "content-length", "content-disposition",
        }
        response = client.options(f"/api/v1/jobs/{job}", headers={
            "Origin": "https://workspace.example", "Access-Control-Request-Method": "DELETE",
            "Access-Control-Request-Headers": "Range, Last-Event-ID",
        })
        assert response.status_code == 200
        assert response.headers["access-control-allow-origin"] == "https://workspace.example"
        assert set(response.headers["access-control-allow-methods"].split(", ")) == {"GET", "POST", "DELETE", "OPTIONS"}
        store.unavailable = True
        assert_problem(client.get(f"{path}/stream"), 503, "STORAGE_UNAVAILABLE")
        store.unavailable = False
        store.objects.clear()
        assert_problem(client.get(f"{path}/stream"), 404, "CLIP_NOT_FOUND")

@pytest.mark.parametrize(("fault", "status", "code"), [
    ("missing_metadata", 404, "CLIP_NOT_FOUND"),
    ("missing_object", 404, "CLIP_NOT_FOUND"),
    ("storage_unavailable", 503, "STORAGE_UNAVAILABLE"),
])
def test_clip_download_reports_isolated_errors(stack, fault, status, code):
    engine, settings, store, app = stack
    job = insert_job(engine)
    clip = insert_clip(engine, settings, store, job, insert_highlight(engine, job, 12, 0.9))
    with TestClient(app()) as client:
        path = f"/api/v1/clips/{clip}/download"
        healthy = client.get(path)
        assert healthy.status_code == 200 and healthy.content == VIDEO
        if fault == "missing_metadata":
            with engine.begin() as connection:
                connection.execute(text("DELETE FROM clips WHERE id = :id"), {"id": clip})
        elif fault == "missing_object":
            store.objects.clear()
        else:
            store.unavailable = True
        assert_problem(client.get(path), status, code)


@pytest.mark.parametrize(("method", "path"), [
    ("GET", "jobs?limit=0"),
    ("GET", "jobs?status=unknown"),
    ("GET", "jobs/bad"),
    ("DELETE", "jobs/bad"),
    ("GET", "clips/bad/stream"),
    ("GET", "clips/bad/download"),
    ("GET", "telemetry/summary?window_minutes=0"),
    ("GET", "telemetry/summary?window_minutes=1441"),
])
def test_invalid_api_parameter(stack, method, path):
    *_, app = stack
    with TestClient(app()) as client:
        assert_problem(client.request(method, f"/api/v1/{path}"), 422, "VALIDATION_ERROR")


@pytest.mark.parametrize(("field", "value"), [
    ("source_filename", "livestream.webm"),
    ("content_type", "video/webm"),
    ("file_size_bytes", 0),
])
def test_upload_init_keeps_validation_error_contract(stack, field, value):
    *_, app = stack
    metadata = {"source_filename": "livestream.mp4", "content_type": "video/mp4", "file_size_bytes": 10}
    metadata[field] = value
    with TestClient(app()) as client:
        assert_problem(client.post("/api/v1/uploads/init", json=metadata), 400, "INVALID_VIDEO_FORMAT")


def test_upload_complete_keeps_validation_error_contract(stack):
    *_, app = stack
    with TestClient(app()) as client:
        response = client.post(f"/api/v1/uploads/{uuid4()}/complete", json={"source_filename": "livestream.webm"})
        assert_problem(response, 400, "INVALID_VIDEO_FORMAT")


def test_database_failure(stack):
    engine, _, _, app = stack
    with TestClient(app()) as client:
        @event.listens_for(engine, "before_cursor_execute")
        def fail(*_args):
            raise OperationalError("private statement", {}, RuntimeError("private traceback"))

        assert_problem(client.get("/api/v1/jobs"), 503, "DATABASE_UNAVAILABLE")


def test_telemetry_summary_and_lag_fallback(stack):
    engine, _, _, app = stack
    active = insert_job(engine)
    insert_job(engine, "READY")
    insert_job(engine, "FAILED")
    insert_job(engine, "READY", days_ago=1)
    with engine.begin() as connection:
        stamp = (datetime.now(UTC) - timedelta(seconds=5)).isoformat()
        for mode, duration, lag in [("served_ai", 10, None), ("served_ai", 20, None), ("embedded_ai", 30, 7)]:
            connection.execute(text("""
                INSERT INTO pipeline_metrics (job_id, stage, deployment_mode, duration_ms, kafka_lag, recorded_at)
                VALUES (:job, 'stt_api', :mode, :duration, :lag, :at)
            """), {"job": active, "mode": mode, "duration": duration, "lag": lag, "at": stamp})
        connection.execute(text("""
            INSERT INTO video_chunks (id, job_id, chunk_index, chunk_start_sec, chunk_end_sec, overlap_sec,
                                      audio_minio_uri, status, updated_at)
            VALUES (:first, :job, 0, 0, 35, 0, 's3://bucket/first.flac', 'CLASSIFIED', :at),
                   (:second, :job, 1, 30, 60, 5, 's3://bucket/second.flac', 'TRANSCRIBED', :at)
        """), {"first": str(uuid4()), "second": str(uuid4()), "job": active, "at": stamp})

    def offline(_settings):
        raise KafkaException("broker offline")

    for provider, lag, source in [
        (lambda _: 4, 4, "broker"),
        (None, 7, "metrics_fallback"),
        (offline, 7, "metrics_fallback"),
    ]:
        kwargs = {"kafka_lag_provider": provider} if provider is not None else {}
        with TestClient(app(**kwargs)) as client:
            response = client.get("/api/v1/telemetry/summary?window_minutes=1")
            assert response.status_code == 200
            summary = response.json()
            assert "edge_consumer_lag" not in summary
            assert [summary[key] for key in ("active_jobs", "completed_jobs", "failed_jobs")] == [1, 1, 1]
            assert summary["throughput_audio_min_per_wall_min"] == 1
            assert summary["stage_latency_ms"]["stt_api"] == pytest.approx({
                "p50": 20, "p95": 29, "avg": 20, "count": 3,
            })
            assert summary["deployment_mode_breakdown"]["served_ai"]["total_samples"] == 2
            assert summary["deployment_mode_breakdown"]["embedded_ai"]["stage_latency_ms"]["stt_api"]["p95"] == 30
            assert (summary["kafka_consumer_lag"], summary["kafka_lag_source"]) == (lag, source)
    with engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO pipeline_metrics (job_id, stage, deployment_mode, duration_ms, kafka_lag, recorded_at)
            VALUES (:job, 'spark_microbatch', 'served_ai', 50, 12, :at)
        """), {"job": active, "at": stamp})
    with TestClient(app()) as client:
        summary = client.get("/api/v1/telemetry/summary?window_minutes=1").json()
        assert (summary["kafka_consumer_lag"], summary["kafka_lag_source"]) == (12, "metrics_fallback")
    with engine.begin() as connection:
        connection.execute(text("UPDATE pipeline_metrics SET kafka_lag = NULL"))
    with TestClient(app()) as client:
        summary = client.get("/api/v1/telemetry/summary").json()
        assert (summary["kafka_consumer_lag"], summary["kafka_lag_source"]) == (None, "unavailable")


@pytest.mark.parametrize("degraded", [False, True])
def test_liveness_and_dependency_health(stack, degraded):
    _, _, _, app = stack
    probes = []

    def check(resources):
        probes.append(resources)
        return {name: DependencyCheck(status="error", detail="Unavailable") if degraded and name == "kafka"
                else DependencyCheck(status="ok", latency_ms=1) for name in DEPENDENCIES}

    with TestClient(app(health_checker=check)) as client:
        assert client.get("/health").json() == {"status": "ok"}
        assert not probes
        response = client.get("/api/v1/health")
        assert response.status_code == 200
        assert response.json()["status"] == ("degraded" if degraded else "ok")
        assert set(response.json()["dependencies"]) == set(DEPENDENCIES)
        assert response.json()["dependencies"]["kafka"]["status"] == ("error" if degraded else "ok")
        assert len(probes) == 1


class KafkaMessage:
    def __init__(self, event):
        self.event = event

    def value(self):
        return self.event.model_dump_json().encode()

    def error(self):
        return None


class KafkaConsumer:
    def __init__(self):
        self.messages = Queue()
        self.closed = False

    def poll(self, _timeout):
        try:
            return self.messages.get(timeout=0.02)
        except Empty:
            return None

    def close(self):
        self.closed = True


@asynccontextmanager
async def open_sse(app):
    incoming, outgoing = asyncio.Queue(), asyncio.Queue()
    await incoming.put({"type": "http.request", "body": b"", "more_body": False})
    scope = {
        "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"}, "method": "GET",
        "path": "/api/v1/jobs/stream", "headers": [], "query_string": b"", "scheme": "http",
        "http_version": "1.1", "server": ("testserver", 80), "client": ("127.0.0.1", 1234),
    }

    async def receive():
        return await asyncio.wait_for(outgoing.get(), timeout=3)

    async def frame(expected):
        message = await receive()
        body = message["body"].decode()
        assert body.endswith("\n\n") and message["more_body"]
        event_line, data_line = body.removesuffix("\n\n").split("\n")
        assert event_line == f"event: {expected}"
        assert data_line.startswith("data: ")
        return json.loads(data_line.removeprefix("data: "))

    async with app.router.lifespan_context(app):
        task = asyncio.create_task(app(scope, incoming.get, outgoing.put))
        try:
            response = await receive()
            assert response["status"] == 200
            headers = dict(response["headers"])
            assert headers[b"content-type"].startswith(b"text/event-stream")
            assert headers[b"cache-control"] == b"no-cache" and headers[b"x-accel-buffering"] == b"no"
            assert (await receive())["body"] == b": connected\n\n"
            yield frame
        finally:
            await incoming.put({"type": "http.disconnect"})
            await asyncio.wait_for(task, timeout=3)


def test_sse_relays_committed_kafka_batches(stack):
    engine, settings, _, app = stack
    job = insert_job(engine)
    clip = str(uuid4())
    consumer = KafkaConsumer()

    def factory(actual_settings, group_id, topics, **overrides):
        assert actual_settings is settings and group_id.startswith("api-sse-")
        assert topics == [settings.kafka_topic_clips_ready]
        assert overrides["isolation.level"] == "read_committed"
        return consumer

    async def run():
        async with open_sse(app(kafka_consumer_factory=factory)) as frame:
            consumer.messages.put(KafkaMessage(ClipsReadyEvent(
                job_id=job, batch_seq=3, is_final_batch=False, status="STREAMING", clip_count=1, new_clip_ids=[clip],
            )))
            assert await frame("job.clips_updated") == {
                "job_id": job, "status": "STREAMING", "batch_seq": 3, "clip_count": 1, "new_clip_ids": [clip],
            }
            consumer.messages.put(KafkaMessage(ClipsReadyEvent(
                job_id=job, batch_seq=4, is_final_batch=True, status="READY", clip_count=1, new_clip_ids=[],
            )))
            assert (await frame("job.completed"))["status"] == "READY"
        assert consumer.closed

    asyncio.run(run())

@pytest.mark.parametrize("visibility_exact", [True, False], ids=["commit-aware", "resync-fallback"])
@pytest.mark.parametrize("mutation", ["READY", "FAILED", "clip"])
@pytest.mark.parametrize("before_connect", [False, True], ids=["during-recovery", "pre-connect"])
def test_sse_recovery_preserves_old_timestamp_changes_without_historical_replay(
    stack, monkeypatch, visibility_exact, mutation, before_connect,
):
    engine, settings, store, app = stack
    insert_job(engine, "READY", days_ago=1)
    insert_job(engine, "FAILED", days_ago=1)
    target = insert_job(engine, days_ago=1)
    old_time = (datetime.now(UTC) - timedelta(seconds=60)).isoformat()
    old_clip = insert_clip(engine, settings, store, target, insert_highlight(engine, target, 5, 0.8, batch_seq=1))
    with engine.begin() as connection:
        connection.execute(text("UPDATE clips SET created_at = :at WHERE id = :id"), {"at": old_time, "id": old_clip})
    committed_jobs: set[str] = set()
    committed_clips: set[str] = set()

    def mutate():
        if mutation == "clip":
            clip_id = insert_clip(engine, settings, store, target,
                                  insert_highlight(engine, target, 20, 0.9, batch_seq=9))
            with engine.begin() as connection:
                connection.execute(text("UPDATE clips SET created_at = :at WHERE id = :id"),
                                   {"at": old_time, "id": clip_id})
            if not before_connect:
                committed_clips.add(clip_id)
            return clip_id
        with engine.begin() as connection:
            connection.execute(text("UPDATE jobs SET status = :status, updated_at = :at WHERE id = :id"),
                               {"status": mutation, "at": old_time, "id": target})
        if not before_connect:
            committed_jobs.add(target)
        return None

    async def run():
        async with sse_with_unavailable_connect_snapshot(
            app, monkeypatch, "none", visibility_exact=visibility_exact,
            committed_jobs=committed_jobs, committed_clips=committed_clips,
        ) as (stream, reconciled, available, failed_read):
            new_clip = mutate() if before_connect else None
            assert await anext(stream) == ": connected\n\n"
            pending = asyncio.create_task(anext(stream))
            try:
                assert await asyncio.to_thread(failed_read.wait, 3)
                if not before_connect:
                    new_clip = mutate()
                available.set()
                await asyncio.wait_for(reconciled.wait(), 3)
                if not visibility_exact:
                    assert await asyncio.wait_for(pending, 3) == sse._frame(
                        "job.resync", {"reason": "snapshot_unavailable"},
                    )
                    pending = asyncio.create_task(anext(stream))
                elif not before_connect:
                    raw = await asyncio.wait_for(pending, 3)
                    event_name = {"READY": "job.completed", "FAILED": "job.failed", "clip": "job.clips_updated"}
                    assert raw.startswith(f"event: {event_name[mutation]}\n")
                    payload = json.loads(raw.split("\ndata: ")[1])
                    assert payload["job_id"] == target
                    if mutation == "clip":
                        assert payload["status"] == "STREAMING"
                        assert payload["new_clip_ids"] == [new_clip]
                        assert payload["batch_seq"] == 9
                        assert payload["clip_count"] == 2
                    else:
                        assert payload["status"] == mutation
                        assert payload["clip_count"] == 1
                    pending = asyncio.create_task(anext(stream))
                done, _ = await asyncio.wait({pending}, timeout=0.15)
                assert not done, f"unexpected replay, resync, or duplicate: {pending.result()}"
            finally:
                pending.cancel()
                with suppress(asyncio.CancelledError):
                    await pending

    asyncio.run(run())


def test_sse_normal_sqlite_subscription_does_not_request_resync(stack, monkeypatch):
    engine, _, _, app = stack
    insert_job(engine, "READY", days_ago=1)
    insert_job(engine, "FAILED", days_ago=1)
    reconciled = threading.Event()
    real_reconcile = sse._reconcile_snapshot

    def track_poll(*args, **kwargs):
        frames = real_reconcile(*args, **kwargs)
        reconciled.set()
        return frames

    def offline(*_args, **_kwargs):
        raise KafkaException("broker offline")

    monkeypatch.setattr(sse, "_reconcile_snapshot", track_poll)

    async def run():
        fastapi_app = app(kafka_consumer_factory=offline)
        async with fastapi_app.router.lifespan_context(fastapi_app):
            stream = sse.stream_jobs(fastapi_app.state.resources, fastapi_app.state.kafka_relay)
            assert await anext(stream) == ": connected\n\n"
            pending = asyncio.create_task(anext(stream))
            try:
                assert await asyncio.to_thread(reconciled.wait, 3)
                done, _ = await asyncio.wait({pending}, timeout=0.1)
                assert not done, f"unexpected historical event or resync: {pending.result()}"
            finally:
                pending.cancel()
                with suppress(asyncio.CancelledError):
                    await pending
                await stream.aclose()

    asyncio.run(run())

def test_sse_reconciles_postgres_deltas_without_kafka(stack, monkeypatch):
    engine, settings, store, app = stack
    job = insert_job(engine)
    reconciled = threading.Event()
    real_reconcile = sse._reconcile_snapshot

    def track_baseline(*args, **kwargs):
        frames = real_reconcile(*args, **kwargs)
        reconciled.set()
        return frames

    monkeypatch.setattr(sse, "_reconcile_snapshot", track_baseline)

    def offline(*_args, **_kwargs):
        raise KafkaException("broker offline")

    async def run():
        async with open_sse(app(kafka_consumer_factory=offline)) as frame:
            assert await asyncio.to_thread(reconciled.wait, 3)
            with engine.begin() as connection:
                connection.execute(text("UPDATE jobs SET processed_chunks = 2 WHERE id = :id"), {"id": job})
            assert (await frame("job.progress"))["processed_chunks"] == 2
            insert_clip(engine, settings, store, job, insert_highlight(engine, job, 12, 0.9))
            assert (await frame("job.progress"))["clip_count"] == 1
            assert (await frame("job.clips_updated"))["clip_count"] == 1
            with engine.begin() as connection:
                connection.execute(text("UPDATE jobs SET status = 'READY' WHERE id = :id"), {"id": job})
            assert (await frame("job.completed"))["job_id"] == job
            failed = insert_job(engine, "FAILED")
            assert (await frame("job.failed"))["job_id"] == failed

    asyncio.run(run())


@pytest.mark.parametrize(("status", "event_name"), [("READY", "job.completed"), ("FAILED", "job.failed")])
def test_sse_replays_terminal_transition_after_delayed_snapshot(stack, status, event_name):
    engine, _, _, app = stack
    job = insert_job(engine)
    database_available = False
    failed_reads = 0

    @event.listens_for(engine, "before_cursor_execute")
    def delay_reads(_connection, _cursor, statement, parameters, _context, _executemany):
        nonlocal failed_reads
        if not database_available and statement.lstrip().upper().startswith("SELECT"):
            failed_reads += 1
            raise OperationalError(statement, parameters, RuntimeError("database is restarting"))

    def offline(*_args, **_kwargs):
        raise KafkaException("broker offline")

    async def run():
        nonlocal database_available
        async with open_sse(app(kafka_consumer_factory=offline)) as frame:
            for _ in range(50):
                if failed_reads > 0:
                    break
                await asyncio.sleep(0.01)
            assert failed_reads > 0
            with engine.begin() as connection:
                connection.execute(text("""
                    UPDATE jobs SET status = :status, completed_at = :at, updated_at = :at WHERE id = :id
                """), {"status": status, "at": datetime.now(UTC).isoformat(), "id": job})
            database_available = True
            payload = await frame(event_name)
            assert payload["job_id"] == job and payload["status"] == status

    asyncio.run(run())


def test_sse_emits_terminal_transitions_during_blocked_initial_snapshot(stack):
    engine, _, _, app = stack
    insert_job(engine)
    insert_job(engine, "READY")
    ready_job = insert_job(engine)
    failed_job = insert_job(engine)
    entered = threading.Event()
    release = threading.Event()

    @event.listens_for(engine, "before_cursor_execute")
    def block_first_read(_connection, _cursor, statement, _parameters, _context, _executemany):
        if statement.lstrip().upper().startswith("SELECT") and not entered.is_set():
            entered.set()
            assert release.wait(timeout=3)

    def offline(*_args, **_kwargs):
        raise KafkaException("broker offline")

    async def induce_transitions():
        assert await asyncio.to_thread(entered.wait, 3)
        now = datetime.now(UTC).isoformat()
        with engine.begin() as connection:
            connection.execute(text("""
                UPDATE jobs SET status = 'READY', completed_at = :at, updated_at = :at WHERE id = :id
            """), {"at": now, "id": ready_job})
            connection.execute(text("""
                UPDATE jobs SET status = 'FAILED', error_message = 'worker failed',
                                completed_at = :at, updated_at = :at WHERE id = :id
            """), {"at": now, "id": failed_job})
        release.set()

    async def run():
        updater = asyncio.create_task(induce_transitions())
        try:
            async with open_sse(app(kafka_consumer_factory=offline)) as frame:
                await updater
                completed = await frame("job.completed")
                failed = await frame("job.failed")
                assert completed["job_id"] == ready_job and completed["status"] == "READY"
                assert failed["job_id"] == failed_job and failed["status"] == "FAILED"
        finally:
            release.set()
            await updater

    asyncio.run(run())


def test_sse_connects_and_delivers_kafka_while_initial_snapshot_blocked(stack):
    engine, _, _, app = stack
    job = insert_job(engine)
    clip = str(uuid4())
    consumer = KafkaConsumer()
    entered = threading.Event()
    release = threading.Event()

    @event.listens_for(engine, "before_cursor_execute")
    def block_first_read(_connection, _cursor, statement, _parameters, _context, _executemany):
        if statement.lstrip().upper().startswith("SELECT") and not entered.is_set():
            entered.set()
            assert release.wait(timeout=3)

    async def run():
        async with open_sse(app(kafka_consumer_factory=lambda *_args, **_kwargs: consumer)) as frame:
            assert await asyncio.to_thread(entered.wait, 3)
            consumer.messages.put(KafkaMessage(ClipsReadyEvent(
                job_id=job, batch_seq=1, is_final_batch=False, status="STREAMING", clip_count=1, new_clip_ids=[clip],
            )))
            assert (await frame("job.clips_updated"))["new_clip_ids"] == [clip]
            with engine.begin() as connection:
                connection.execute(text("""
                    UPDATE jobs SET status = 'READY', updated_at = :at WHERE id = :id
                """), {"at": datetime.now(UTC).isoformat(), "id": job})
            release.set()
            assert (await frame("job.completed"))["job_id"] == job

    try:
        asyncio.run(run())
    finally:
        release.set()


@pytest.mark.parametrize(("status", "event_name"), [("READY", "job.completed"), ("FAILED", "job.failed")])
def test_sse_emits_old_timestamp_terminal_transition_and_mvcc_visibility(stack, monkeypatch, status, event_name):
    engine, _, _, app = stack
    job = insert_job(engine)
    pre_ready = insert_job(engine, "READY")
    committed_id = insert_job(engine, status)
    old_time = datetime.now(UTC) - timedelta(seconds=60)
    frames = sse._reconcile_snapshot(
        {
            pre_ready: sse._Snapshot(
                payload={"job_id": pre_ready, "status": "READY", "clip_count": 0},
                updated_at=old_time, committed_after_connect=False,
            ),
            committed_id: sse._Snapshot(
                payload={"job_id": committed_id, "status": status, "clip_count": 0},
                updated_at=old_time, committed_after_connect=True,
            ),
        },
        {}, {}, {},
        initialized=False, connected_at=datetime.now(UTC),
    )
    assert len(frames) == 1
    assert frames[0].startswith(f"event: {event_name}\n")
    assert committed_id in frames[0]
    assert "pg_visible_in_snapshot" in sse._PG_SNAPSHOT.text
    assert "clip_committed_after_connect" in sse._PG_SNAPSHOT.text
    assert "pg_current_snapshot" in sse._CONNECT_SNAPSHOT.text
    assert "pg_xact_commit_timestamp(jobs.xmin) >= :connected_at" in sse._PG_COMMIT_TS_SNAPSHOT.text
    assert "pg_xact_commit_timestamp(clips.xmin) >= :connected_at" in sse._PG_COMMIT_TS_SNAPSHOT.text
    assert "clip_committed_after_connect" in sse._PG_COMMIT_TS_SNAPSHOT.text
    assert "pg_xact_commit_timestamp(clips.xmin) >= :connected_at" in sse._PG_COMMIT_TS_CLIPS.text
    assert job != committed_id

    async def run():
        async with sse_with_unavailable_connect_snapshot(app, monkeypatch, "none", postgres=False) as (
            stream, reconciled, available, failed_read,
        ):
            assert await anext(stream) == ": connected\n\n"
            pending = asyncio.create_task(anext(stream))
            try:
                assert await asyncio.to_thread(failed_read.wait, 3)
                with engine.begin() as connection:
                    connection.execute(text("UPDATE jobs SET status = :status, updated_at = :at WHERE id = :id"),
                                       {"status": status, "at": old_time.isoformat(), "id": job})
                available.set()
                assert await asyncio.wait_for(pending, 3) == sse._frame(
                    "job.resync", {"reason": "snapshot_unavailable"},
                )
                pending = asyncio.create_task(anext(stream))
                done, _ = await asyncio.wait({pending}, timeout=0.1)
                assert not done, f"unexpected historical replay or duplicate: {pending.result()}"
            finally:
                pending.cancel()
                with suppress(asyncio.CancelledError):
                    await pending

    asyncio.run(run())


def test_sse_emits_non_final_clip_without_updating_job_row(stack):
    engine, settings, store, app = stack
    job = insert_job(engine)
    highlight = insert_highlight(engine, job, 12, 0.9)
    entered = threading.Event()
    release = threading.Event()

    @event.listens_for(engine, "before_cursor_execute")
    def block_first_read(_connection, _cursor, statement, _parameters, _context, _executemany):
        if statement.lstrip().upper().startswith("SELECT") and not entered.is_set():
            entered.set()
            assert release.wait(timeout=3)

    def offline(*_args, **_kwargs):
        raise KafkaException("broker offline")

    async def insert_clip_while_blocked():
        assert await asyncio.to_thread(entered.wait, 3)
        clip_id = insert_clip(engine, settings, store, job, highlight)
        release.set()
        return clip_id

    async def run():
        inserter = asyncio.create_task(insert_clip_while_blocked())
        try:
            async with open_sse(app(kafka_consumer_factory=offline)) as frame:
                clip_id = await inserter
                payload = await frame("job.clips_updated")
                assert payload["job_id"] == job
                assert payload["status"] == "STREAMING"
                assert payload["clip_count"] == 1
                assert (payload["batch_seq"], payload["new_clip_ids"]) == (0, [clip_id])
        finally:
            release.set()
            await inserter

    asyncio.run(run())

    old_time = datetime.now(UTC) - timedelta(seconds=60)
    frames = sse._reconcile_snapshot(
        {
            job: sse._Snapshot(
                payload={"job_id": job, "status": "STREAMING", "clip_count": 1},
                updated_at=old_time,
                committed_after_connect=False,
                clip_committed_after_connect=True,
                latest_clip_at=old_time,
            ),
        },
        {}, {}, {},
        initialized=False, connected_at=datetime.now(UTC),
    )
    assert len(frames) == 1
    assert frames[0].startswith("event: job.clips_updated\n")


def test_sse_fallback_populates_batch_seq_and_deduplicates_clip_ids(stack, monkeypatch):
    engine, settings, store, app = stack
    job = insert_job(engine)
    pre_hl = insert_highlight(engine, job, 2, 0.7)
    pre_clip = insert_clip(engine, settings, store, job, pre_hl)
    with engine.begin() as connection:
        connection.execute(text("""
            UPDATE clips SET created_at = :at WHERE id = :id
        """), {"at": (datetime.now(UTC) - timedelta(seconds=30)).isoformat(), "id": pre_clip})
    consumer = KafkaConsumer()
    reconciled = threading.Event()
    real_reconcile = sse._reconcile_snapshot

    def track_poll(*args, **kwargs):
        frames = real_reconcile(*args, **kwargs)
        reconciled.set()
        return frames

    monkeypatch.setattr(sse, "_reconcile_snapshot", track_poll)

    async def run():
        async with open_sse(app(kafka_consumer_factory=lambda *_args, **_kwargs: consumer)) as frame:
            assert await asyncio.to_thread(reconciled.wait, 3)
            with engine.begin() as connection:
                hl_id = str(uuid4())
                connection.execute(text("""
                    INSERT INTO highlights (id, job_id, batch_seq, start_sec, end_sec, confidence, model_version)
                    VALUES (:id, :job, 2, 20, 25, 0.9, 'mock-v1')
                """), {"id": hl_id, "job": job})
            db_clip = insert_clip(engine, settings, store, job, hl_id)
            assert (await frame("job.progress"))["clip_count"] == 2
            db_update = await frame("job.clips_updated")
            assert db_update["batch_seq"] == 2
            assert db_update["new_clip_ids"] == [db_clip]

            kafka_clip = str(uuid4())
            consumer.messages.put(KafkaMessage(ClipsReadyEvent(
                job_id=job, batch_seq=2, is_final_batch=False, status="STREAMING", clip_count=2, new_clip_ids=[db_clip],
            )))
            consumer.messages.put(KafkaMessage(ClipsReadyEvent(
                job_id=job, batch_seq=3, is_final_batch=False, status="STREAMING",
                clip_count=3, new_clip_ids=[db_clip, kafka_clip],
            )))
            kafka_update = await frame("job.clips_updated")
            assert kafka_update["batch_seq"] == 3
            assert kafka_update["new_clip_ids"] == [kafka_clip]

    asyncio.run(run())
    assert "pg_visible_in_snapshot" in sse._PG_CLIPS.text
    assert "highlights.batch_seq" in sse._PG_CLIPS.text


@pytest.mark.parametrize("second_batch", [7, 8], ids=["same-batch", "distinct-batches"])
def test_sse_fallback_keeps_clip_ids_in_their_own_batch(stack, second_batch):
    engine, settings, store, app = stack
    job = insert_job(engine)
    first_highlight = insert_highlight(engine, job, 12, 0.9, batch_seq=7)
    second_highlight = insert_highlight(engine, job, 22, 0.9, batch_seq=second_batch)
    entered = threading.Event()
    release = threading.Event()

    @event.listens_for(engine, "before_cursor_execute")
    def block_first_read(_connection, _cursor, statement, _parameters, _context, _executemany):
        if statement.lstrip().upper().startswith("SELECT") and not entered.is_set():
            entered.set()
            assert release.wait(timeout=3)

    def offline(*_args, **_kwargs):
        raise KafkaException("broker offline")

    async def run():
        async with open_sse(app(kafka_consumer_factory=offline)) as frame:
            try:
                assert await asyncio.to_thread(entered.wait, 3)
                first_clip = insert_clip(engine, settings, store, job, first_highlight)
                second_clip = insert_clip(engine, settings, store, job, second_highlight)
            finally:
                release.set()

            expected = {7: {first_clip}}
            expected.setdefault(second_batch, set()).add(second_clip)
            observed = {}
            for _batch in expected:
                payload = await frame("job.clips_updated")
                assert payload["job_id"] == job
                assert payload["status"] == "STREAMING"
                batch = payload["batch_seq"]
                clip_ids = payload["new_clip_ids"]
                assert batch in expected and batch not in observed, payload
                assert set(clip_ids) == expected[batch] and len(clip_ids) == len(expected[batch]), payload
                observed[batch] = set(clip_ids)
            assert observed == expected

    asyncio.run(run())


@asynccontextmanager
async def sse_with_unavailable_connect_snapshot(
    app, monkeypatch, prior_activity, *, postgres=True, visibility_exact=False,
    committed_jobs=(), committed_clips=(),
):
    def offline(*_args, **_kwargs):
        raise KafkaException("broker offline")

    fastapi_app = app(kafka_consumer_factory=offline)
    async with fastapi_app.router.lifespan_context(fastapi_app):
        resources = fastapi_app.state.resources
        relay = fastapi_app.state.kafka_relay
        reconciled = asyncio.Event()
        real_reconcile = sse._reconcile_snapshot

        def track_poll(*args, **kwargs):
            frames = real_reconcile(*args, **kwargs)
            reconciled.set()
            return frames

        monkeypatch.setattr(sse, "_reconcile_snapshot", track_poll)
        if prior_activity == "read":
            sse._snapshot(resources)
        elif prior_activity == "stream":
            previous_stream = sse.stream_jobs(resources, relay)
            assert await anext(previous_stream) == ": connected\n\n"
            previous_poll = asyncio.create_task(anext(previous_stream))
            try:
                await asyncio.wait_for(reconciled.wait(), timeout=3)
            finally:
                previous_poll.cancel()
                with suppress(asyncio.CancelledError):
                    await previous_poll
                await previous_stream.aclose()
        reconciled.clear()
        available = threading.Event()
        failed_read = threading.Event()

        def fake_timeout(_resources):
            raise TimeoutError("simulated pre-connect snapshot timeout")

        def sqlite_snapshot(res, _snap=None, _connected_at=None):
            if not available.is_set():
                failed_read.set()
                raise OperationalError("SELECT", {}, RuntimeError("database is recovering"))
            with res.db_engine.connect() as connection:
                snapshot = sse._rows_to_snapshot(
                    connection.execute(sse._SNAPSHOT).mappings(),
                    connection.execute(sse._CLIPS).mappings(),
                )
            if visibility_exact:
                snapshot = {
                    job_id: replace(
                        entry, committed_after_connect=job_id in committed_jobs,
                        clip_committed_after_connect=any(clip.clip_id in committed_clips for clip in entry.clips),
                        clips=tuple(replace(clip, committed_after_connect=clip.clip_id in committed_clips)
                                    for clip in entry.clips),
                    )
                    for job_id, entry in snapshot.items()
                }
            return snapshot, visibility_exact

        if postgres:
            monkeypatch.setattr(resources.db_engine.dialect, "name", "postgresql")
        monkeypatch.setattr(sse, "_capture_connect_snapshot", fake_timeout)
        monkeypatch.setattr(sse, "_poll_snapshot", sqlite_snapshot)
        stream = sse.stream_jobs(resources, relay)
        try:
            yield stream, reconciled, available, failed_read
        finally:
            await stream.aclose()

@pytest.mark.parametrize("prior_activity", ["none", "read", "stream"])
@pytest.mark.parametrize("old_timestamp", [True, False], ids=["old-timestamp", "recent-timestamp"])
def test_sse_does_not_replay_historical_rows_when_connect_snapshot_unavailable(
    stack, monkeypatch, prior_activity, old_timestamp,
):
    engine, settings, store, app = stack
    ready_job = insert_job(engine, "STREAMING", days_ago=1)
    failed_job = insert_job(engine, "STREAMING", days_ago=1)
    active_job = insert_job(engine, "STREAMING", days_ago=1)

    async def run():
        async with sse_with_unavailable_connect_snapshot(app, monkeypatch, prior_activity) as (
            stream, reconciled, available, failed_read,
        ):
            timestamp = (datetime.now(UTC) - timedelta(seconds=60 if old_timestamp else 0)).isoformat()
            with engine.begin() as connection:
                for job_id, status in ((ready_job, "READY"), (failed_job, "FAILED")):
                    connection.execute(text("""
                        UPDATE jobs SET status = :status, completed_at = :at, updated_at = :at WHERE id = :id
                    """), {"status": status, "at": timestamp, "id": job_id})
            highlight = insert_highlight(engine, active_job, 10, 0.9, batch_seq=1)
            clip_id = insert_clip(engine, settings, store, active_job, highlight)
            with engine.begin() as connection:
                connection.execute(text("UPDATE clips SET created_at = :at WHERE id = :id"),
                                   {"at": timestamp, "id": clip_id})
            assert await asyncio.wait_for(anext(stream), timeout=0.2) == ": connected\n\n"
            pending_frame = asyncio.create_task(anext(stream))
            try:
                assert await asyncio.to_thread(failed_read.wait, 3)
                available.set()
                await asyncio.wait_for(reconciled.wait(), timeout=3)
                assert await asyncio.wait_for(pending_frame, 3) == sse._frame(
                    "job.resync", {"reason": "snapshot_unavailable"},
                )
                pending_frame = asyncio.create_task(anext(stream))
                done, _ = await asyncio.wait({pending_frame}, timeout=0.1)
                assert not done, f"unexpected historical replay: {pending_frame.result()}"
            finally:
                pending_frame.cancel()
                with suppress(asyncio.CancelledError):
                    await pending_frame

    asyncio.run(run())

@pytest.mark.parametrize(("status", "event_name"), [("READY", "job.completed"), ("FAILED", "job.failed")])
@pytest.mark.parametrize(
    ("old_timestamp", "during_recovery"), [(True, False), (False, False), (False, True)],
    ids=["old-after-baseline", "current-after-baseline", "current-during-recovery"],
)
def test_sse_warmed_baseline_emits_new_terminal_and_new_clip_when_connect_snapshot_unavailable(
    stack, monkeypatch, status, event_name, old_timestamp, during_recovery,
):
    engine, settings, store, app = stack
    old_time = (datetime.now(UTC) - timedelta(seconds=60)).isoformat()
    historical_ready = insert_job(engine, "READY", days_ago=1)
    historical_failed = insert_job(engine, "FAILED", days_ago=1)
    target_job = insert_job(engine, "STREAMING", days_ago=1)
    active_job = insert_job(engine, "STREAMING", days_ago=1)
    old_hl = insert_highlight(engine, active_job, 5, 0.8, batch_seq=1)
    old_clip = insert_clip(engine, settings, store, active_job, old_hl)
    with engine.begin() as connection:
        connection.execute(text("UPDATE clips SET created_at = :at WHERE id = :id"), {"at": old_time, "id": old_clip})

    async def run():
        async with sse_with_unavailable_connect_snapshot(app, monkeypatch, "stream") as (
            stream, reconciled, available, failed_read,
        ):
            assert await asyncio.wait_for(anext(stream), timeout=0.2) == ": connected\n\n"
            pending_frame = asyncio.create_task(anext(stream))
            try:
                assert await asyncio.to_thread(failed_read.wait, 3)
                if not during_recovery:
                    available.set()
                    await asyncio.wait_for(reconciled.wait(), timeout=3)
                    assert await asyncio.wait_for(pending_frame, 3) == sse._frame(
                        "job.resync", {"reason": "snapshot_unavailable"},
                    )
                    pending_frame = asyncio.create_task(anext(stream))
                timestamp = old_time if old_timestamp else datetime.now(UTC).isoformat()
                with engine.begin() as connection:
                    connection.execute(text("""
                        UPDATE jobs SET status = :status, completed_at = :at, updated_at = :at WHERE id = :id
                    """), {"status": status, "at": timestamp, "id": target_job})
                new_hl = insert_highlight(engine, active_job, 20, 0.9, batch_seq=2)
                new_clip = insert_clip(engine, settings, store, active_job, new_hl)
                with engine.begin() as connection:
                    connection.execute(text("UPDATE clips SET created_at = :at WHERE id = :id"),
                                       {"at": timestamp, "id": new_clip})
                available.set()
                frames = {}
                for frame_index in range(3):
                    raw = await asyncio.wait_for(pending_frame if frame_index == 0 else anext(stream), timeout=3)
                    event_line, data_line = raw.removesuffix("\n\n").split("\n")
                    frames.setdefault(event_line.removeprefix("event: "), []).append(
                        json.loads(data_line.removeprefix("data: ")),
                    )
                assert [item["job_id"] for item in frames[event_name]] == [target_job]
                assert frames[event_name][0]["status"] == status
                assert [item["job_id"] for item in frames["job.clips_updated"]] == [active_job]
                assert frames["job.clips_updated"][0]["batch_seq"] == 2
                assert frames["job.clips_updated"][0]["new_clip_ids"] == [new_clip]
                assert frames["job.clips_updated"][0]["clip_count"] == 2
                assert old_clip not in frames["job.clips_updated"][0]["new_clip_ids"]
                if during_recovery:
                    assert frames.pop("job.resync") == [{"reason": "snapshot_unavailable"}]
                assert all(item["job_id"] not in {historical_ready, historical_failed}
                           for group in frames.values() for item in group)
                pending_frame = asyncio.create_task(anext(stream))
                done, _ = await asyncio.wait({pending_frame}, timeout=0.1)
                assert not done, f"unexpected duplicate: {pending_frame.result()}"
            finally:
                pending_frame.cancel()
                with suppress(asyncio.CancelledError):
                    await pending_frame

    asyncio.run(run())
