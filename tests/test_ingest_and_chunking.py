"""Exercise the upload control plane and ingest pipeline without external services."""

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
from confluent_kafka import Consumer, Message, TopicPartition
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, event, text

from serving.api.main import create_app
from serving.common.config import Settings
from serving.common.events import AudioChunkEvent, PipelineDlqEvent, VideoUploadedEvent
from serving.common.storage import build_s3_uri, create_s3_client, upload_video_key
from serving.ingest.chunk_planner import plan_audio_chunks
from serving.ingest.splitter import probe_media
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
    ({"source_filename": "../private.mp4"}, 400, "INVALID_VIDEO_FORMAT"),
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


@pytest.mark.parametrize("path", ["/health", "/api/v1/health"])
def test_health_routes_return_ok_json(upload_stack, path):
    client, _, _ = upload_stack
    response = client.get(path)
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


@pytest.mark.parametrize(("invalid_field", "code"), [
    ("job_id", "INVALID_JOB_ID"),
    ("source_filename", "INVALID_VIDEO_FORMAT"),
])
def test_completion_rejects_invalid_request_with_existing_object(upload_stack, invalid_field, code):
    client, store, producer = upload_stack
    upload = init_upload(client).json()
    job_id = "bad-id" if invalid_field == "job_id" else upload["job_id"]
    key = f"uploads/{job_id}/video.mp4"
    store.put(key, upload["required_headers"], b"non-empty")
    filename = "../private.mp4" if invalid_field == "source_filename" else "recording.mp4"
    assert_problem(complete_upload(client, job_id, filename), 400, code)
    assert client.get("/api/v1/jobs").json() == []
    assert producer.messages == []
    assert store.tags[key] == {"upload_state": "unconfirmed"}


def test_completion_kafka_failure_rolls_back_and_can_retry(upload_stack):
    client, store, producer = upload_stack
    upload = init_upload(client).json()
    job_id, key = upload["job_id"], upload["object_key"]
    store.put(key, upload["required_headers"], b"non-empty")
    producer.unavailable = True
    response = complete_upload(client, job_id)
    assert_problem(response, 503, "UPLOAD_PUBLISH_FAILED")
    assert "private" not in response.text
    assert client.get("/api/v1/jobs").json() == []
    assert not producer.messages
    assert store.tags[key] == {}
    producer.unavailable = False
    assert complete_upload(client, job_id).status_code == 202
    assert len(producer.messages) == 1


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
