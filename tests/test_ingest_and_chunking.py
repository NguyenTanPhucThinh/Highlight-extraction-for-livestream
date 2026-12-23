"""Exercise the upload control plane and ingest pipeline without external services."""

import asyncio
import json
import os
import shutil
import subprocess
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from threading import Event
from time import monotonic
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaError, Message, TopicPartition
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, event, text

from serving.api.main import MAX_METADATA_BODY_BYTES, create_app
from serving.common.config import Settings
from serving.common.events import AudioChunkEvent, PipelineDlqEvent, VideoUploadedEvent
from serving.common.storage import build_s3_uri, create_s3_client, upload_video_key
from serving.ingest.chunk_planner import plan_audio_chunks
from serving.ingest.splitter import MediaError, MediaSubprocessPolicy, extract_audio_chunk, probe_media
from serving.ingest.worker import IngestWorker

_SCHEMA = """
CREATE TABLE jobs (
    id TEXT PRIMARY KEY, source_filename TEXT NOT NULL, video_minio_uri TEXT NOT NULL,
    file_size_bytes INTEGER NOT NULL, status TEXT NOT NULL, duration_sec REAL, total_chunks INTEGER DEFAULT 0,
    processed_chunks INTEGER DEFAULT 0, highlights_finalized BOOLEAN DEFAULT FALSE, error_message TEXT,
    created_at TEXT DEFAULT '2026-12-06T12:00:00Z', updated_at TEXT DEFAULT '2026-12-06T12:00:00Z', completed_at TEXT
);
CREATE TABLE clips (job_id TEXT NOT NULL REFERENCES jobs(id));
CREATE TABLE video_chunks (
    job_id TEXT NOT NULL REFERENCES jobs(id), chunk_index INTEGER NOT NULL, chunk_start_sec REAL, chunk_end_sec REAL,
    overlap_sec REAL, audio_minio_uri TEXT, status TEXT, stt_latency_ms INTEGER, error_message TEXT, updated_at TEXT,
    PRIMARY KEY (job_id, chunk_index)
);
CREATE TABLE pipeline_metrics (
    job_id TEXT NOT NULL REFERENCES jobs(id), stage TEXT, deployment_mode TEXT, duration_ms INTEGER, kafka_lag INTEGER,
    items_processed INTEGER
);
"""


@dataclass
class LocalStore:
    objects: dict[str, bytes] = field(default_factory=dict)
    tags: dict[str, dict[str, str]] = field(default_factory=dict)
    scratch_files: list[Path] = field(default_factory=list)
    deny_confirmation: bool = False
    before_audio_upload: Callable[[], None] | None = None

    def put(self, key: str, headers: dict[str, str], body: bytes) -> None:
        assert headers["If-None-Match"] == "*" and key not in self.objects
        assert headers["Content-Type"] == "video/mp4"
        self.objects[key] = body
        self.tags[key] = {tag: values[0] for tag, values in parse_qs(headers["x-amz-tagging"]).items()}

    def head_object(self, *, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentLength": len(self.objects[Key])}

    def get_object_tagging(self, *, Bucket, Key):
        return {"TagSet": [{"Key": tag, "Value": value} for tag, value in self.tags[Key].items()]}

    def put_object_tagging(self, *, Bucket, Key, Tagging):
        self.tags[Key] = {tag["Key"]: tag["Value"] for tag in Tagging["TagSet"]}

    def delete_object_tagging(self, *, Bucket, Key):
        if self.deny_confirmation:
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "private info"}}, "DeleteObjectTagging")
        self.tags[Key].clear()

    def download_file(self, bucket, key, filename):
        path = Path(filename)
        self.scratch_files.append(path)
        path.write_bytes(self.objects[key])

    def upload_file(self, filename, bucket, key, *, ExtraArgs):
        if self.before_audio_upload is not None:
            self.before_audio_upload()
        path = Path(filename)
        self.scratch_files.append(path)
        assert ExtraArgs == {"ContentType": "audio/flac"}
        self.objects[key] = path.read_bytes()


@dataclass
class RecordingProducer:
    messages: list[tuple[str, bytes, bytes]] = field(default_factory=list)
    unavailable: bool = False

    def produce(self, topic, *, key, value, on_delivery):
        if self.unavailable:
            raise BufferError("private broker info")
        self.messages.append((topic, key, value))
        on_delivery(None, None)

    def flush(self, timeout):
        return 0


@pytest.fixture
def engine(tmp_path: Path) -> Iterator[Engine]:
    database = create_engine(f"sqlite:///{tmp_path / 'test.db'}")

    @event.listens_for(database, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.create_function("NOW", 0, lambda: "2026-12-06T12:00:00Z")

    with database.begin() as connection:
        for statement in _SCHEMA.split(";"):
            if statement.strip():
                connection.execute(text(statement))
    yield database
    database.dispose()


@pytest.fixture
def settings() -> Settings:
    return Settings(_env_file=None, chunk_duration_sec=2, chunk_overlap_sec=1, upload_max_size_bytes=1_000_000,
                    upload_presigned_expiry_sec=42)


@pytest.fixture
def upload_stack(engine, settings):
    store = LocalStore()
    producer = RecordingProducer()
    with closing(create_s3_client(settings, public=True)) as signer:
        app = create_app(settings, db_engine=engine, s3_client=store, public_s3_client=signer, kafka_producer=producer)
        with TestClient(app) as client:
            yield client, store, producer


def init_upload(client, **overrides):
    return client.post("/api/v1/uploads/init", json={
        "source_filename": "recording.mp4", "content_type": "video/mp4", "file_size_bytes": 6, **overrides,
    })


def complete_upload(client, job_id, filename="recording.mp4"):
    return client.post(f"/api/v1/uploads/{job_id}/complete", json={"source_filename": filename})


def assert_problem(response, expected_status, code):
    assert response.status_code == expected_status
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json()["status"] == expected_status
    assert response.json()["error_code"] == code
    assert {"type", "title", "detail"} <= response.json().keys()


@pytest.mark.parametrize(
    ("duration", "overlap", "bounds"),
    [
        (68.0, 5.0, [(0, 30), (25, 55), (50, 68)]),
        (12.5, 5.0, [(0, 12.5)]),
        (30.0, 5.0, [(0, 30)]),
        (55.4, 5.0, [(0, 30), (25, 55.4)]),
        (60.4, 0.0, [(0, 30), (30, 60.4)]),
        (60.0, 0.0, [(0, 30), (30, 60)]),
        (55.0, 5.0, [(0, 30), (25, 55)]),
        (56.0, 5.0, [(0, 30), (25, 55), (50, 56)]),
    ],
)
def test_chunk_planning(duration, overlap, bounds):
    chunks = plan_audio_chunks(duration, overlap_sec=overlap)
    assert [(chunk.chunk_start_sec, chunk.chunk_end_sec) for chunk in chunks] == bounds
    assert [chunk.chunk_index for chunk in chunks] == list(range(len(bounds)))
    assert [chunk.total_chunks for chunk in chunks] == [len(bounds)] * len(bounds)
    assert [chunk.is_last_chunk for chunk in chunks] == [False] * (len(bounds) - 1) + [True]
    assert [chunk.overlap_sec for chunk in chunks] == [0.0] + [overlap] * (len(bounds) - 1)


@pytest.mark.parametrize("args", [
    (0,), (-1,), (float("nan"),), (1, 0, 0), (1, float("inf"), 0), (1, 3, -1), (1, 3, 3),
    (1, 3, float("nan")), (1, 3, 0, -1), (1, 3, 0, float("nan")),
])
def test_chunk_planning_rejects_invalid_numbers(args):
    with pytest.raises(ValueError):
        plan_audio_chunks(*args)


@pytest.mark.parametrize(("overrides", "status", "code"), [
    ({"source_filename": ""}, 400, "INVALID_VIDEO_FORMAT"),
    ({"source_filename": "private..recording.mp4"}, 400, "INVALID_VIDEO_FORMAT"),
    ({"source_filename": "nested/recording.mp4"}, 400, "INVALID_VIDEO_FORMAT"),
    ({"source_filename": "nested\\recording.mp4"}, 400, "INVALID_VIDEO_FORMAT"),
    ({"source_filename": "recording.mov"}, 400, "INVALID_VIDEO_FORMAT"),
    ({"content_type": "application/octet-stream"}, 400, "INVALID_VIDEO_FORMAT"),
    ({"file_size_bytes": 0}, 400, "INVALID_VIDEO_FORMAT"),
    ({"file_size_bytes": -1}, 400, "INVALID_VIDEO_FORMAT"),
    ({"file_size_bytes": 1_000_001}, 413, "UPLOAD_TOO_LARGE"),
])
def test_init_rejects_invalid_metadata(upload_stack, overrides, status, code):
    client, _, producer = upload_stack
    assert_problem(init_upload(client, **overrides), status, code)
    assert client.get("/api/v1/jobs").json() == []
    assert producer.messages == []


def test_liveness_returns_ok_json(upload_stack):
    client, _, _ = upload_stack
    response = client.get("/health")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {"status": "ok"}


@pytest.mark.parametrize("size_bound", ["minimum", "maximum"])
def test_init_accepts_inclusive_size_bounds(upload_stack, settings, size_bound):
    client, _, producer = upload_stack
    size = 1 if size_bound == "minimum" else settings.upload_max_size_bytes
    assert init_upload(client, file_size_bytes=size).status_code == 200
    assert client.get("/api/v1/jobs").json() == []
    assert producer.messages == []


def test_presigns_direct_upload_and_lists_job_after_idempotent_completion(upload_stack, engine, settings):
    client, store, producer = upload_stack
    response = init_upload(client)
    assert response.status_code == 200
    upload = response.json()
    job_id, key, headers = upload["job_id"], upload["object_key"], upload["required_headers"]
    assert UUID(job_id).version == 4 and str(UUID(job_id)) == job_id
    assert key == f"uploads/{job_id}/video.mp4"
    assert upload["method"] == "PUT"
    assert upload["expires_in_sec"] == settings.upload_presigned_expiry_sec
    host = urlsplit(upload["upload_url"])
    assert host.netloc == urlsplit(settings.minio_public_endpoint).netloc
    assert host.path == f"/{settings.minio_bucket}/{key}"
    assert set(parse_qs(host.query)["X-Amz-SignedHeaders"][0].split(";")) == {
        "content-type", "host", "if-none-match", "x-amz-tagging",
    }
    assert headers["x-amz-tagging"] == "upload_state=unconfirmed"
    assert client.get("/api/v1/jobs").json() == []
    store.put(key, headers, b"more than six")
    store.tags[key]["retained"] = "yes"
    completed = complete_upload(client, job_id)
    assert completed.status_code == 202
    row = completed.json()
    assert row["file_size_bytes"] == len(store.objects[key]) and row["status"] == "UPLOADED"
    repeated = complete_upload(client, job_id, "different.mp4")
    assert repeated.status_code == 202
    assert repeated.json() == row
    assert store.tags[key] == {"retained": "yes"}
    [(topic, message_key, value)] = producer.messages
    event = VideoUploadedEvent.model_validate_json(value)
    assert (topic, message_key) == (settings.kafka_topic_video_uploaded, job_id.encode())
    assert event.video_minio_uri == f"s3://{settings.minio_bucket}/{key}"
    assert event.file_size_bytes == row["file_size_bytes"]

    upload_new = init_upload(client).json()
    store.put(upload_new["object_key"], upload_new["required_headers"], b"new")
    assert complete_upload(client, upload_new["job_id"]).status_code == 202
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO clips (job_id) VALUES (:job_id), (:job_id)"), {"job_id": job_id})
        connection.execute(text("UPDATE jobs SET created_at = '2026-12-07T12:00:00Z' WHERE id = :job_id"),
                           {"job_id": upload_new["job_id"]})
    jobs = client.get("/api/v1/jobs").json()
    assert [(job["job_id"], job["clip_count"]) for job in jobs] == [(upload_new["job_id"], 0), (job_id, 2)]
    assert jobs[1] == row | {"duration_sec": None, "total_chunks": 0, "processed_chunks": 0, "clip_count": 2,
                             "highlights_finalized": False, "error_message": None, "updated_at": row["created_at"],
                             "completed_at": None}


@pytest.mark.parametrize(("object_state", "status", "code"), [
    ("missing", 404, "UPLOAD_OBJECT_NOT_FOUND"),
    ("empty", 400, "EMPTY_UPLOAD"),
    ("oversized", 413, "UPLOAD_TOO_LARGE"),
    ("confirmation_denied", 503, "UPLOAD_STORAGE_UNAVAILABLE"),
])
def test_completion_rejects_unconfirmable_object(upload_stack, settings, object_state, status, code):
    client, store, producer = upload_stack
    upload = init_upload(client).json()
    job_id, key = upload["job_id"], upload["object_key"]
    if object_state != "missing":
        payloads = {
            "empty": b"",
            "oversized": bytes(settings.upload_max_size_bytes + 1),
            "confirmation_denied": b"non-empty",
        }
        store.put(key, upload["required_headers"], payloads[object_state])
    store.deny_confirmation = object_state == "confirmation_denied"
    response = complete_upload(client, job_id)
    assert_problem(response, status, code)
    assert "private" not in response.text
    assert client.get("/api/v1/jobs").json() == []
    assert producer.messages == []
    if object_state != "missing":
        assert store.tags[key] == {"upload_state": "unconfirmed"}


@pytest.mark.parametrize(("job_id_override", "filename", "code"), [
    ("bad-id", "recording.mp4", "INVALID_JOB_ID"),
    (None, "", "INVALID_VIDEO_FORMAT"),
    (None, "private..recording.mp4", "INVALID_VIDEO_FORMAT"),
    (None, "nested/recording.mp4", "INVALID_VIDEO_FORMAT"),
    (None, "nested\\recording.mp4", "INVALID_VIDEO_FORMAT"),
    (None, "recording.mov", "INVALID_VIDEO_FORMAT"),
])
def test_completion_rejects_invalid_request_with_existing_object(upload_stack, job_id_override, filename, code):
    client, store, producer = upload_stack
    upload = init_upload(client).json()
    job_id = job_id_override or upload["job_id"]
    key = f"uploads/{job_id}/video.mp4"
    store.put(key, upload["required_headers"], b"non-empty")
    assert_problem(complete_upload(client, job_id, filename), 400, code)
    assert client.get("/api/v1/jobs").json() == []
    assert producer.messages == []
    assert store.tags[key] == {"upload_state": "unconfirmed"}


def test_completion_queue_full_keeps_dispatch_intent(upload_stack):
    client, store, producer = upload_stack
    upload = init_upload(client).json()
    job_id, key = upload["job_id"], upload["object_key"]
    store.put(key, upload["required_headers"], b"non-empty")
    producer.unavailable = True
    response = complete_upload(client, job_id)
    assert_problem(response, 503, "UPLOAD_PUBLISH_FAILED")
    assert "private" not in response.text
    [job] = client.get("/api/v1/jobs").json()
    assert (job["job_id"], job["status"]) == (job_id, "UPLOADED")
    assert not producer.messages
    assert store.tags[key] == {}
    producer.unavailable = False
    assert complete_upload(client, job_id).status_code == 202
    assert producer.messages == []


def test_parallel_completion_publishes_once(upload_stack):
    client, store, producer = upload_stack
    upload = init_upload(client).json()
    key, job_id = upload["object_key"], upload["job_id"]
    store.put(key, upload["required_headers"], b"upload")
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(complete_upload, client, job_id, "first.mp4")
        second = pool.submit(complete_upload, client, job_id, "second.mp4")
        responses = (first.result(timeout=10), second.result(timeout=10))
    assert all(response.status_code == 202 for response in responses)
    assert responses[0].json() == responses[1].json()
    assert len(producer.messages) == 1


def make_video(path: Path, *, audio: bool) -> None:
    inputs = ["-f", "lavfi", "-i", "color=c=black:s=64x64:r=10"]
    audio_input = ["-f", "lavfi", "-i", "sine=frequency=400:sample_rate=44100", "-c:a", "aac", "-ac", "2"]
    subprocess.run(["ffmpeg", "-nostdin", "-v", "error", *inputs, *(audio_input if audio else []),
                    "-c:v", "mpeg4", "-t", "4.6", str(path)], check=True, capture_output=True, timeout=15)


def test_worker_emits_real_flac_and_cleans_scratch(upload_stack, engine, settings, tmp_path):
    client, store, producer = upload_stack
    video = tmp_path / "with-audio.mp4"
    make_video(video, audio=True)
    upload = init_upload(client, file_size_bytes=video.stat().st_size).json()
    job_id = upload["job_id"]
    store.put(upload["object_key"], upload["required_headers"], video.read_bytes())
    assert complete_upload(client, job_id).status_code == 202
    def assert_chunking_status():
        response = client.get("/api/v1/jobs")
        assert response.status_code == 200
        [job] = response.json()
        assert (job["job_id"], job["status"]) == (job_id, "CHUNKING")

    store.before_audio_upload = assert_chunking_status
    raw_upload = producer.messages[0][2]
    worker_settings = settings.model_copy(update={"kafka_chunk_partitions": 2})
    worker = IngestWorker(worker_settings, db_engine=engine, s3_client=store, producer=producer, max_workers=1)
    assert worker.process_message(raw_upload)
    assert not worker.process_message(raw_upload)
    assert len(producer.messages) == 4
    jobs = client.get("/api/v1/jobs").json()
    assert (jobs[0]["status"], jobs[0]["total_chunks"]) == ("STREAMING", 3)
    assert jobs[0]["duration_sec"] == pytest.approx(4.6)
    for index, (topic, key, value) in enumerate(producer.messages[1:]):
        payload = AudioChunkEvent.model_validate_json(value)
        assert topic == settings.kafka_topic_audio_chunks and key == f"{job_id}:{index % 2}".encode()
        object_key = f"chunks/{job_id}/chunk_{index:05d}.flac"
        assert payload.audio_minio_uri == f"s3://{settings.minio_bucket}/{object_key}"
        assert payload.total_chunks == 3 and payload.chunk_index == index and payload.is_last_chunk == (index == 2)
        assert payload.chunk_start_sec == index and payload.overlap_sec == (0 if index == 0 else 1)
        assert set(payload.model_dump()) == {
            "schema_version", "event_id", "job_id", "emitted_at", "chunk_index", "total_chunks", "is_last_chunk",
            "chunk_start_sec", "chunk_end_sec", "overlap_sec", "sample_rate_hz", "audio_minio_uri",
        }
        local = tmp_path / Path(object_key).name
        local.write_bytes(store.objects[object_key])
        audio = probe_media(local)
        assert (audio.audio_codec, audio.sample_rate_hz, audio.channels) == ("flac", 16000, 1)
        assert audio.duration_sec == pytest.approx(payload.chunk_end_sec - payload.chunk_start_sec, abs=0.02)
    with engine.connect() as connection:
        assert connection.execute(text("SELECT status FROM video_chunks")).scalars().all() == ["PENDING"] * 3
        metrics = connection.execute(text("SELECT stage, duration_ms FROM pipeline_metrics")).all()
        assert len(metrics) == 3 and all(stage == "ingest_chunk" and latency >= 0 for stage, latency in metrics)
    assert len(store.scratch_files) == 4 and all(not path.parent.exists() for path in store.scratch_files)


def test_worker_rejects_malformed_message_without_side_effects(upload_stack, engine, settings):
    client, store, producer = upload_stack
    upload = init_upload(client).json()
    store.put(upload["object_key"], upload["required_headers"], b"non-empty")
    assert complete_upload(client, upload["job_id"]).status_code == 202
    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer)
    raw_upload = producer.messages[0][2]
    assert not worker.process_message(raw_upload[:-1])
    assert client.get("/api/v1/jobs").json()[0]["status"] == "UPLOADED"
    assert len(producer.messages) == 1
    assert store.scratch_files == []


@pytest.mark.parametrize("corrupt", [False, True])
def test_worker_dead_letters_unreadable_or_audio_less_media(upload_stack, engine, settings, tmp_path, corrupt):
    client, store, producer = upload_stack
    video_content = b"corrupt input"
    if not corrupt:
        video = tmp_path / "no-audio.mp4"
        make_video(video, audio=False)
        video_content = video.read_bytes()
    upload = init_upload(client, file_size_bytes=len(video_content)).json()
    store.put(upload["object_key"], upload["required_headers"], video_content)
    assert complete_upload(client, upload["job_id"]).status_code == 202
    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer)
    raw_upload = producer.messages[0][2]
    assert not worker.process_message(raw_upload)
    assert not worker.process_message(raw_upload)
    assert len(producer.messages) == 2
    job = client.get("/api/v1/jobs").json()[0]
    assert job["status"] == "FAILED" and job["completed_at"] is not None
    assert ("ffprobe" if corrupt else "no audio stream") in job["error_message"]
    topic, key, value = producer.messages[1]
    failure = PipelineDlqEvent.model_validate_json(value)
    assert (topic, key) == (settings.kafka_topic_dlq, upload["job_id"].encode())
    assert failure.stage == "ingest_chunk" and failure.error_message == job["error_message"]
    assert failure.original_payload == {"video_minio_uri": f"s3://{settings.minio_bucket}/{upload['object_key']}"}
    assert store.scratch_files and all(not path.parent.exists() for path in store.scratch_files)


@pytest.mark.parametrize("retriable_error", [False, True])
def test_consumer_commits_only_when_processing_finishes(upload_stack, engine, settings, tmp_path, retriable_error):
    client, store, producer = upload_stack
    video = tmp_path / "with-audio.mp4"
    make_video(video, audio=True)
    upload = init_upload(client, file_size_bytes=video.stat().st_size).json()
    store.put(upload["object_key"], upload["required_headers"], video.read_bytes())
    assert complete_upload(client, upload["job_id"]).status_code == 202
    producer.unavailable = retriable_error
    consumer = Mock(spec=Consumer)
    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer, consumer=consumer)
    topic = settings.kafka_topic_video_uploaded
    partition = TopicPartition(topic, 0)
    consumer.assignment.return_value = [partition]
    message = Mock(spec=Message)
    message.error.return_value = None
    message.topic.return_value = topic
    message.partition.return_value = partition.partition
    message.value.return_value = producer.messages[0][2]
    received = Event()
    deadline = monotonic() + 5.0

    def commit(**_kwargs):
        output_events = [AudioChunkEvent.model_validate_json(value) for _, _, value in producer.messages[1:]]
        assert [item.chunk_index for item in output_events] == [0, 1, 2]
        assert output_events[-1].is_last_chunk
        assert client.get("/api/v1/jobs").json()[0]["status"] == "STREAMING"
        worker.stop()
        return [partition]

    def poll(timeout):
        assert monotonic() < deadline, "consumer did not finish processing the message"
        if received.is_set():
            Event().wait(min(timeout, 0.01))
            return None
        received.set()
        return message

    consumer.commit.side_effect = commit
    consumer.poll.side_effect = poll
    if retriable_error:
        with pytest.raises(BufferError, match="private broker info"):
            worker.run_forever()
        consumer.commit.assert_not_called()
    else:
        worker.run_forever()
        consumer.commit.assert_called_once_with(message=message, asynchronous=False)
    assert consumer.subscribe.call_args.args == ([topic],)
    consumer.pause.assert_any_call([partition])
    consumer.close.assert_called_once_with()


def test_worker_retries_claim_when_upload_commits_between_update_and_select(settings):
    job_id = "9f11a4f4-31be-450b-8c7e-1234567890ab"
    event = VideoUploadedEvent(job_id=job_id, source_filename="recording.mp4", file_size_bytes=1,
                               video_minio_uri=build_s3_uri(settings.minio_bucket, upload_video_key(job_id)))
    connection = Mock()
    connection.execute.side_effect = [
        Mock(**{"scalar_one_or_none.return_value": result}) for result in (None, "UPLOADED", job_id)
    ]
    store = Mock()
    store.download_file.side_effect = TimeoutError("storage unavailable")
    engine = Mock(**{"begin.side_effect": lambda: nullcontext(connection)})
    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=RecordingProducer())
    with pytest.raises(TimeoutError, match="storage unavailable"):
        worker.process_video_uploaded(event)
    assert connection.execute.call_count == 3
    _, _, scratch_video = store.download_file.call_args.args
    assert not Path(scratch_video).parent.exists()


def test_sql_commit_failure_prevents_kafka_delivery(upload_stack, engine):
    client, store, producer = upload_stack
    upload = init_upload(client).json()
    store.put(upload["object_key"], upload["required_headers"], b"recording")
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE commit_check (job_id TEXT REFERENCES jobs(id) DEFERRABLE INITIALLY DEFERRED)
        """))
        connection.execute(text("""
            CREATE TRIGGER fail_job_commit AFTER INSERT ON jobs BEGIN
                INSERT INTO commit_check (job_id) VALUES ('missing-id');
            END
        """))
    assert_problem(complete_upload(client, upload["job_id"]), 503, "DATABASE_UNAVAILABLE")
    assert producer.messages == []
    assert client.get("/api/v1/jobs").json() == []


def stage_recording(client, store, tmp_path):
    video = tmp_path / "recovery.mp4"
    make_video(video, audio=True)
    upload = init_upload(client, file_size_bytes=video.stat().st_size).json()
    store.put(upload["object_key"], upload["required_headers"], video.read_bytes())
    return upload["job_id"]


def age_dispatch_intent(engine, job_id):
    with engine.begin() as connection:
        connection.execute(text("UPDATE jobs SET updated_at = '2000-01-01 00:00:00' WHERE id = :job_id"),
                           {"job_id": job_id})


def assert_ingested_once(client, engine, producer, settings, worker, job_id):
    [(topic, key, payload)] = producer.messages
    assert (topic, key) == (settings.kafka_topic_video_uploaded, job_id.encode())
    assert VideoUploadedEvent.model_validate_json(payload).job_id == job_id
    assert worker.process_message(payload)
    [job] = client.get("/api/v1/jobs").json()
    assert (job["job_id"], job["status"], job["total_chunks"]) == (job_id, "STREAMING", 3)
    with engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM video_chunks")).scalar_one() == 3
        assert connection.execute(text("SELECT COUNT(*) FROM pipeline_metrics")).scalar_one() == 3
    assert [topic for topic, _, _ in producer.messages[1:]] == [settings.kafka_topic_audio_chunks] * 3
    return payload


def test_committed_upload_is_recovered_after_api_stops_before_publish(engine, settings, tmp_path, monkeypatch):
    store = LocalStore()
    initial_producer = RecordingProducer()

    def stop_before_publish(*_args, **_kwargs):
        with engine.connect() as connection:
            assert connection.execute(text("SELECT status FROM jobs")).scalar_one() == "UPLOADED"
        raise RuntimeError("API stopped before publishing")

    with closing(create_s3_client(settings, public=True)) as signer:
        initial_app = create_app(settings, db_engine=engine, s3_client=store, public_s3_client=signer,
                                 kafka_producer=initial_producer)
        with TestClient(initial_app) as client, monkeypatch.context() as patched:
            job_id = stage_recording(client, store, tmp_path)
            patched.setattr(initial_producer, "produce", stop_before_publish)
            with pytest.raises(RuntimeError, match="API stopped before publishing"):
                complete_upload(client, job_id)
        assert initial_producer.messages == []

        producer = RecordingProducer()
        restarted_app = create_app(settings, db_engine=engine, s3_client=store, public_s3_client=signer,
                                   kafka_producer=producer)
        with TestClient(restarted_app) as client:
            retried = complete_upload(client, job_id)
            assert retried.status_code == 202 and retried.json()["status"] == "UPLOADED"
            assert producer.messages == []
            age_dispatch_intent(engine, job_id)
            worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer)
            assert worker.recover_stale_uploads()
            assert not worker.recover_stale_uploads()
            assert_ingested_once(client, engine, producer, settings, worker, job_id)


def test_recovery_claims_one_stale_job_per_tick_and_ignores_fresh_jobs(upload_stack, engine, settings, tmp_path):
    client, store, producer = upload_stack
    job_ids = [stage_recording(client, store, tmp_path) for _ in range(3)]
    producer.unavailable = True
    for job_id in job_ids:
        assert_problem(complete_upload(client, job_id), 503, "UPLOAD_PUBLISH_FAILED")
    producer.unavailable = False
    stale_ids = set(job_ids[:2])
    with engine.begin() as connection:
        connection.execute(text("UPDATE jobs SET updated_at = CURRENT_TIMESTAMP"))
    for job_id in stale_ids:
        age_dispatch_intent(engine, job_id)

    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer,
                          upload_recovery_grace_sec=60)
    for expected_count in (1, 2):
        assert worker.recover_stale_uploads()
        assert len(producer.messages) == expected_count
    assert not worker.recover_stale_uploads()
    assert len(producer.messages) == 2
    assert {key for _, key, _ in producer.messages} == {job_id.encode() for job_id in stale_ids}
    assert {topic for topic, _, _ in producer.messages} == {settings.kafka_topic_video_uploaded}

def test_rejected_oldest_dispatch_backs_off_without_blocking_newer_intent(upload_stack, engine, settings, tmp_path,
                                                                        monkeypatch):
    client, store, producer = upload_stack
    oldest_job, newer_job = [stage_recording(client, store, tmp_path) for _ in range(2)]
    producer.unavailable = True
    for job_id in (oldest_job, newer_job):
        assert_problem(complete_upload(client, job_id), 503, "UPLOAD_PUBLISH_FAILED")
    producer.unavailable = False
    age_dispatch_intent(engine, oldest_job)
    with engine.begin() as connection:
        connection.execute(text("UPDATE jobs SET updated_at = '2001-01-01 00:00:00' WHERE id = :job_id"),
                           {"job_id": newer_job})

    attempted_jobs = []
    reject_oldest = True
    original_produce = producer.produce

    def selectively_reject(topic, *, key, value, on_delivery):
        job_id = key.decode()
        with engine.connect() as connection:
            updated_at = connection.execute(text("SELECT updated_at FROM jobs WHERE id = :job_id"),
                                            {"job_id": job_id}).scalar_one()
            assert updated_at not in {"2000-01-01 00:00:00", "2001-01-01 00:00:00"}
        attempted_jobs.append(job_id)
        if job_id == oldest_job and reject_oldest:
            on_delivery(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE), None)
        else:
            original_produce(topic, key=key, value=value, on_delivery=on_delivery)

    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer,
                          upload_recovery_grace_sec=60)
    with monkeypatch.context() as patched:
        patched.setattr(producer, "produce", selectively_reject)
        assert not worker.recover_stale_uploads()
        assert attempted_jobs == [oldest_job] and producer.messages == []
        assert worker.recover_stale_uploads()
        assert attempted_jobs == [oldest_job, newer_job]
        assert not worker.recover_stale_uploads()
        assert attempted_jobs == [oldest_job, newer_job]
        assert {job["status"] for job in client.get("/api/v1/jobs").json()} == {"UPLOADED"}

        reject_oldest = False
        age_dispatch_intent(engine, oldest_job)
        assert worker.recover_stale_uploads()
        assert attempted_jobs == [oldest_job, newer_job, oldest_job]

    assert [key.decode() for _, key, _ in producer.messages] == [newer_job, oldest_job]
    for _, _, payload in list(producer.messages):
        assert worker.process_message(payload)
    assert {job["status"] for job in client.get("/api/v1/jobs").json()} == {"STREAMING"}

def test_concurrent_completion_keeps_job_after_definitive_failure(upload_stack, engine, settings, tmp_path,
                                                                  monkeypatch):
    client, store, producer = upload_stack
    job_id = stage_recording(client, store, tmp_path)
    publishing = Event()
    release = Event()

    def reject_delivery(_topic, *, key, value, on_delivery):
        with engine.connect() as connection:
            assert connection.execute(text("SELECT status FROM jobs")).scalar_one() == "UPLOADED"
        publishing.set()
        assert release.wait(10), "concurrent completion did not finish while publish was pending"
        on_delivery(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE), None)

    with monkeypatch.context() as patched, ThreadPoolExecutor(max_workers=2) as pool:
        patched.setattr(producer, "produce", reject_delivery)
        first = pool.submit(complete_upload, client, job_id)
        try:
            assert publishing.wait(5)
            concurrent = pool.submit(complete_upload, client, job_id).result(timeout=5)
            assert concurrent.status_code == 202
        finally:
            release.set()
        assert_problem(first.result(timeout=5), 503, "UPLOAD_PUBLISH_FAILED")

    assert [job["job_id"] for job in client.get("/api/v1/jobs").json()] == [job_id]
    assert producer.messages == []
    age_dispatch_intent(engine, job_id)
    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer)
    assert worker.recover_stale_uploads()
    assert_ingested_once(client, engine, producer, settings, worker, job_id)


def test_duplicate_upload_after_recovery_does_not_repeat_ingest(upload_stack, engine, settings, tmp_path):
    client, store, producer = upload_stack
    job_id = stage_recording(client, store, tmp_path)
    producer.unavailable = True
    assert_problem(complete_upload(client, job_id), 503, "UPLOAD_PUBLISH_FAILED")
    producer.unavailable = False
    age_dispatch_intent(engine, job_id)
    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer, consumer=Mock(spec=Consumer))
    assert worker.recover_stale_uploads()
    payload = assert_ingested_once(client, engine, producer, settings, worker, job_id)
    duplicate = VideoUploadedEvent.model_validate_json(payload).model_copy(update={"event_id": str(UUID(int=1))})
    run_to_consumer_commit(worker, duplicate)

    assert len(producer.messages) == 4
    with engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM video_chunks")).scalar_one() == 3
        assert connection.execute(text("SELECT COUNT(*) FROM pipeline_metrics")).scalar_one() == 3
    age_dispatch_intent(engine, job_id)
    assert not worker.recover_stale_uploads()


def test_consumer_ticks_retry_recovery_after_transient_kafka_failure(upload_stack, engine, settings, caplog):
    client, store, producer = upload_stack
    upload = init_upload(client).json()
    job_id = upload["job_id"]
    store.put(upload["object_key"], upload["required_headers"], b"recording")
    producer.unavailable = True
    assert_problem(complete_upload(client, job_id), 503, "UPLOAD_PUBLISH_FAILED")
    age_dispatch_intent(engine, job_id)
    consumer = Mock(spec=Consumer)
    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer, consumer=consumer,
                          upload_recovery_interval_sec=0.02, upload_recovery_grace_sec=10)
    deadline = monotonic() + 2

    def poll(_timeout):
        assert monotonic() < deadline, "stale job was not recovered by the consumer's periodic sweep"
        if producer.messages:
            worker.stop()
        elif producer.unavailable and "Upload recovery sweep failed" in caplog.text:
            with engine.connect() as connection:
                assert connection.execute(text("SELECT updated_at FROM jobs")).scalar_one() != "2000-01-01 00:00:00"
            producer.unavailable = False
            age_dispatch_intent(engine, job_id)
        else:
            Event().wait(0.005)
        return None

    consumer.poll.side_effect = poll
    worker.run_forever()
    [(topic, key, _)] = producer.messages
    assert (topic, key) == (settings.kafka_topic_video_uploaded, job_id.encode())
    with engine.connect() as connection:
        assert connection.execute(text("SELECT updated_at FROM jobs")).scalar_one() != "2000-01-01 00:00:00"
    assert not worker.recover_stale_uploads()
    consumer.close.assert_called_once_with()


def test_delayed_delivery_after_timeout_keeps_job_without_republishing(upload_stack, engine, settings, tmp_path,
                                                                    monkeypatch):
    client, store, producer = upload_stack
    video = tmp_path / "with-audio.mp4"
    make_video(video, audio=True)
    upload = init_upload(client, file_size_bytes=video.stat().st_size).json()
    job_id = upload["job_id"]
    store.put(upload["object_key"], upload["required_headers"], video.read_bytes())
    pending = []
    deliver = producer.produce

    def defer_delivery(topic, *, key, value, on_delivery):
        pending.append((topic, key, value, on_delivery))

    with monkeypatch.context() as patched:
        patched.setattr(producer, "produce", defer_delivery)
        patched.setattr(producer, "flush", lambda _timeout: len(pending))
        assert_problem(complete_upload(client, job_id), 503, "UPLOAD_PUBLISH_TIMEOUT")
        assert client.get("/api/v1/jobs").json()[0]["status"] == "UPLOADED"
        assert complete_upload(client, job_id).status_code == 202
        assert producer.messages == []
        [(topic, key, value, callback)] = pending
    deliver(topic, key=key, value=value, on_delivery=callback)
    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer)
    assert worker.process_message(value)
    assert complete_upload(client, job_id).status_code == 202
    assert client.get("/api/v1/jobs").json()[0]["status"] == "STREAMING"
    assert [key for topic, key, _ in producer.messages if topic == settings.kafka_topic_video_uploaded] == [
        job_id.encode(),
    ]


@pytest.fixture(params=["init", "complete"])
def valid_upload_metadata(upload_stack, request):
    client, store, _ = upload_stack
    if request.param == "init":
        return "/api/v1/uploads/init", {
            "source_filename": "recording.mp4", "content_type": "video/mp4", "file_size_bytes": 6,
        }, 200
    response = init_upload(client)
    assert response.status_code == 200
    upload = response.json()
    store.put(upload["object_key"], upload["required_headers"], b"sample")
    return f'/api/v1/uploads/{upload["job_id"]}/complete', {"source_filename": "recording.mp4"}, 202


@pytest.mark.parametrize(("content_type", "declared", "frames_read", "status", "code"), [
    (b"video/mp4", None, 0, 415, "UNSUPPORTED_MEDIA_TYPE"),
    (None, None, 0, 415, "UNSUPPORTED_MEDIA_TYPE"),
    (b"application/json", b"16385", 0, 413, "REQUEST_BODY_TOO_LARGE"),
    (b"application/json", None, 2, 413, "REQUEST_BODY_TOO_LARGE"),
    (b"application/json", b"16000", 2, 413, "REQUEST_BODY_TOO_LARGE"),
])
def test_upload_metadata_guard_in_real_asgi_app(
    upload_stack, valid_upload_metadata, content_type, declared, frames_read, status, code,
):
    client, _, producer = upload_stack
    path, payload, _ = valid_upload_metadata
    headers = [(b"origin", b"http://localhost:5173")]
    if content_type is not None:
        headers.append((b"content-type", content_type))
    if declared is not None:
        headers.append((b"content-length", declared))
    scope = {
        "type": "http", "method": "POST", "path": path, "headers": headers, "scheme": "http", "query_string": b"",
    }
    body = json.dumps(payload).encode()
    if status == 413:
        body = body.ljust(MAX_METADATA_BODY_BYTES + 1)
    body_parts = iter((body[:MAX_METADATA_BODY_BYTES], body[MAX_METADATA_BODY_BYTES:]))
    sent = []
    reads = 0

    async def receive():
        nonlocal reads
        reads += 1
        return {"type": "http.request", "body": next(body_parts), "more_body": reads == 1 and status == 413}

    async def send(message):
        sent.append(message)

    asyncio.run(client.app(scope, receive, send))
    assert reads == frames_read
    response_head, response_body = sent
    assert response_head["status"] == status
    response_headers = dict(response_head["headers"])
    assert response_headers[b"content-type"] == b"application/problem+json"
    assert response_headers[b"access-control-allow-origin"] == b"http://localhost:5173"
    assert json.loads(response_body["body"])["error_code"] == code
    assert producer.messages == []
    assert client.get("/api/v1/jobs").json() == []


def test_upload_metadata_guard_accepts_exact_limit_with_json_parameters(upload_stack, valid_upload_metadata):
    client, _, _ = upload_stack
    path, payload, expected_status = valid_upload_metadata
    data = json.dumps(payload).encode().ljust(MAX_METADATA_BODY_BYTES)
    response = client.post(path, content=data,
                           headers={"Content-Type": "application/json; charset=UTF-8"})
    assert response.status_code == expected_status
    result = response.json()
    if expected_status == 202:
        assert result["job_id"] == path.split("/")[-2]
        assert result["status"] == "UPLOADED"
    else:
        assert result["object_key"] == f'uploads/{result["job_id"]}/video.mp4'


def run_to_consumer_commit(worker, event, *, timeout_sec=5.0):
    consumer = worker.consumer
    partition = TopicPartition(worker.settings.kafka_topic_video_uploaded, 0)
    consumer.assignment.return_value = [partition]
    message = Mock(spec=Message)
    message.error.return_value = None
    message.topic.return_value = partition.topic
    message.partition.return_value = partition.partition
    message.value.return_value = event.model_dump_json().encode()
    pending = [message]
    deadline = monotonic() + timeout_sec

    def poll(timeout):
        assert monotonic() < deadline, "consumer did not finish processing the message"
        if pending:
            return pending.pop()
        Event().wait(min(timeout, 0.01))
        return None

    def commit(**_kwargs):
        worker.stop()
        return [partition]

    consumer.poll.side_effect = poll
    consumer.commit.side_effect = commit
    worker.run_forever()
    consumer.commit.assert_called_once_with(message=message, asynchronous=False)
    consumer.close.assert_called_once_with()


def test_orphan_event_is_dead_lettered_and_committed_without_touching_storage(engine, settings):
    job_id = "9f11a4f4-31be-450b-8c7e-1234567890ab"
    event = VideoUploadedEvent(job_id=job_id, source_filename="orphan.mp4", file_size_bytes=1,
                               video_minio_uri=build_s3_uri(settings.minio_bucket, upload_video_key(job_id)))
    store = Mock(spec=LocalStore)
    producer = RecordingProducer()
    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer,
                          consumer=Mock(spec=Consumer), job_lookup_timeout_sec=0.02)
    run_to_consumer_commit(worker, event)
    store.download_file.assert_not_called()
    [(topic, key, payload)] = producer.messages
    failure = PipelineDlqEvent.model_validate_json(payload)
    assert (topic, key) == (settings.kafka_topic_dlq, job_id.encode())
    assert (failure.stage, failure.error_code, failure.chunk_index) == ("ingest_chunk", "JOB_NOT_FOUND", None)
    assert failure.original_payload == {"video_minio_uri": event.video_minio_uri}


def test_worker_pads_partial_and_wholly_missing_audio_with_timed_silence(upload_stack, engine, settings, tmp_path):
    client, store, producer = upload_stack
    video = tmp_path / "short-audio-span.mp4"
    subprocess.run([
        "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "color=s=64x64:r=10:d=4.6",
        "-itsoffset", "0.5", "-f", "lavfi", "-i", "sine=frequency=400:sample_rate=44100:duration=1",
        "-c:v", "mpeg4", "-c:a", "aac", str(video),
    ], capture_output=True, check=True, timeout=15)
    upload = init_upload(client, file_size_bytes=video.stat().st_size).json()
    store.put(upload["object_key"], upload["required_headers"], video.read_bytes())
    assert complete_upload(client, upload["job_id"]).status_code == 202
    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer)
    assert worker.process_message(producer.messages[0][2])
    assert client.get("/api/v1/jobs").json()[0]["status"] == "STREAMING"
    samples_per_second = 16000
    for index, (topic, _, value) in enumerate(producer.messages[1:]):
        assert topic == settings.kafka_topic_audio_chunks
        event = AudioChunkEvent.model_validate_json(value)
        target = tmp_path / f"chunk-{index}.flac"
        target.write_bytes(store.objects[event.audio_minio_uri.removeprefix(f"s3://{settings.minio_bucket}/")])
        probe = probe_media(target)
        assert (probe.audio_codec, probe.sample_rate_hz, probe.channels) == ("flac", samples_per_second, 1)
        pcm = subprocess.run(["ffmpeg", "-v", "error", "-i", str(target), "-f", "s16le", "-"],
                             capture_output=True, check=True, timeout=15).stdout
        planned_samples = round((event.chunk_end_sec - event.chunk_start_sec) * samples_per_second)
        assert len(pcm) == 2 * planned_samples
        if index == 0:
            assert not any(pcm[:8000]) and any(pcm[18000:30000]) and not any(pcm[56000:])
        elif index == 1:
            assert any(pcm[:12000]) and not any(pcm[25000:])
        else:
            assert event.is_last_chunk and not any(pcm)
    assert len(producer.messages) == 4


@pytest.mark.parametrize(("field", "bad_value"), [
    ("nb_read_frames", "0"), ("duration", "0.5"), ("codec_name", "aac"), ("sample_rate", "8000"), ("channels", 2),
])
def test_splitter_rejects_invalid_probe_result(tmp_path, monkeypatch, field, bad_value):
    make_video(tmp_path / "video.mp4", audio=True)
    ffprobe = shutil.which("ffprobe")
    assert ffprobe is not None
    install_media_shim(tmp_path, monkeypatch, "ffprobe", f"""\
import json
import subprocess
import sys

result = subprocess.run([{ffprobe!r}, *sys.argv[1:]], check=True, capture_output=True)
if "-count_frames" not in sys.argv:
    sys.stdout.buffer.write(result.stdout)
else:
    metadata = json.loads(result.stdout)
    record = metadata["format"] if {field!r} == "duration" else metadata["streams"][0]
    record[{field!r}] = {bad_value!r}
    print(json.dumps(metadata))
""")
    with pytest.raises(MediaError, match="non-empty mono FLAC"):
        extract_audio_chunk(tmp_path / "video.mp4", tmp_path / "chunk.flac", 0, 1)


def install_media_shim(tmp_path, monkeypatch, executable, code):
    shim = tmp_path / executable
    shim.write_text(f"#!/usr/bin/env python3\n{code}", encoding="utf-8")
    if os.name == "nt":
        # CreateProcess does not resolve extensionless shebang scripts on PATH.
        # Launch the same shim as a real child so timeout/cleanup tests still apply.
        import sys

        original_popen = subprocess.Popen

        def launch(args, *positional, **kwargs):
            if isinstance(args, (list, tuple)) and args[0] == executable:
                args = [sys.executable, str(shim), *args[1:]]
            return original_popen(args, *positional, **kwargs)

        monkeypatch.setattr(subprocess, "Popen", launch)
        return
    shim.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")


@pytest.mark.parametrize(("phase", "expected_chunk"), [("probe", None), ("extract", 0), ("validation", 0)])
def test_media_subprocess_deadlines_fail_job_and_commit_offset(upload_stack, engine, settings, tmp_path, monkeypatch,
                                                              phase, expected_chunk):
    client, store, producer = upload_stack
    video = tmp_path / "with-audio.mp4"
    make_video(video, audio=True)
    upload = init_upload(client, file_size_bytes=video.stat().st_size).json()
    store.put(upload["object_key"], upload["required_headers"], video.read_bytes())
    assert complete_upload(client, upload["job_id"]).status_code == 202
    event = VideoUploadedEvent.model_validate_json(producer.messages[0][2])
    attempts_log = tmp_path / "attempts.log"
    policy = MediaSubprocessPolicy(probe_timeout_sec=1.5, extract_timeout_sec=2.5, timeout_retries=1)
    executable = "ffmpeg" if phase == "extract" else "ffprobe"
    real_executable = shutil.which(executable)
    assert real_executable is not None
    install_media_shim(tmp_path, monkeypatch, executable, f"""\
import os
import sys
from pathlib import Path
from time import sleep

validation = "-count_frames" in sys.argv
if {phase!r} != "extract" and validation != ({phase!r} == "validation"):
    os.execv({real_executable!r}, [{real_executable!r}, *sys.argv[1:]])
path = Path(sys.argv[-1])
if {phase!r} == "extract":
    path.write_bytes(b"partial extraction")
with Path({str(attempts_log)!r}).open("a", encoding="utf-8") as log:
    print(path, file=log)
sleep(30)
""")
    worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer,
                          consumer=Mock(spec=Consumer), media_policy=policy)
    run_to_consumer_commit(worker, event, timeout_sec=12.0)
    attempts = [Path(line) for line in attempts_log.read_text(encoding="utf-8").splitlines()]
    assert len(attempts) == 2
    assert all(not path.parent.exists() for path in attempts)
    assert store.scratch_files and all(not path.parent.exists() for path in store.scratch_files)
    assert list(store.objects) == [upload["object_key"]]
    job = client.get("/api/v1/jobs").json()[0]
    assert job["status"] == "FAILED" and job["completed_at"] is not None
    assert "timed out after 2" in job["error_message"]
    [(topic, key, payload)] = producer.messages[1:]
    failure = PipelineDlqEvent.model_validate_json(payload)
    assert (topic, key) == (settings.kafka_topic_dlq, event.job_id.encode())
    assert (failure.stage, failure.error_code, failure.chunk_index) == ("ingest_chunk", "MEDIA_TIMEOUT", expected_chunk)
    assert failure.original_payload == {"video_minio_uri": event.video_minio_uri}
