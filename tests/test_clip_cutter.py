"""Verify zero-edit clipping and the cutter's storage and delivery boundaries."""

import json
import os
import re
import subprocess
import tempfile
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
from time import monotonic, sleep
from unittest.mock import Mock
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import KafkaError, KafkaException, TopicPartition
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.exc import OperationalError

from serving.common.config import Settings
from serving.common.events import (
    ClipsReadyEvent,
    HighlightItem,
    HighlightsReadyEvent,
    PipelineDlqEvent,
    make_highlight_id,
)
from serving.common.storage import build_s3_uri, clip_object_key, upload_video_key
from serving.cutter import (
    CutSubprocessPolicy,
    CutTimeoutError,
    MediaProbeError,
    VideoInputCache,
    build_accurate_reencode_command,
    build_stream_copy_command,
    clamp_interval,
    cut_clip,
    probe_clip,
    sweep_stale_caches,
)
from serving.cutter.worker import CutterWorker

_SCHEMA = """
CREATE TABLE jobs (
    id TEXT PRIMARY KEY, status TEXT NOT NULL, duration_sec REAL, highlights_finalized BOOLEAN DEFAULT FALSE,
    video_minio_uri TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT '2026-01-01T12:00:00Z',
    updated_at TEXT, completed_at TEXT
);
CREATE TABLE highlights (id TEXT PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id));
CREATE TABLE clips (
    id TEXT PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id),
    highlight_id TEXT NOT NULL UNIQUE REFERENCES highlights(id), clip_minio_uri TEXT NOT NULL,
    cut_mode TEXT NOT NULL, actual_start_sec REAL NOT NULL, actual_end_sec REAL NOT NULL,
    duration_sec REAL NOT NULL, file_size_bytes INTEGER NOT NULL, cut_latency_ms INTEGER NOT NULL
);
CREATE TABLE pipeline_metrics (
    job_id TEXT NOT NULL REFERENCES jobs(id), stage TEXT, deployment_mode TEXT, duration_ms INTEGER,
    kafka_lag INTEGER, items_processed INTEGER
);
"""


@pytest.fixture(scope="module")
def source_video(tmp_path_factory: pytest.TempPathFactory) -> Path:
    source = tmp_path_factory.mktemp("source") / "video.mp4"
    subprocess.run([
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=128x96:rate=15",
        "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=16000", "-t", "10",
        "-c:v", "libx264", "-g", "150", "-c:a", "aac", "-movflags", "+faststart", str(source),
    ], check=True, timeout=15)
    return source


@dataclass
class LocalStore:
    source: bytes
    url: str = "http://127.0.0.1:0/video.mp4"
    download_error: ClientError | None = None
    presign_calls: list[tuple[str, dict[str, str], int]] = field(default_factory=list)
    download_paths: list[Path] = field(default_factory=list)
    upload_paths: list[Path] = field(default_factory=list)
    clips: dict[str, bytes] = field(default_factory=dict)
    range_gate: tuple[Event, Event] | None = None

    def generate_presigned_url(self, operation: str, *, Params: dict[str, str], ExpiresIn: int) -> str:
        self.presign_calls.append((operation, Params, ExpiresIn))
        return self.url

    def download_file(self, bucket: str, key: str, filename: str) -> None:
        path = Path(filename)
        self.download_paths.append(path)
        path.write_bytes(self.source)
        if self.download_error is not None:
            raise self.download_error

    def upload_file(self, filename: str, bucket: str, key: str, *, ExtraArgs: dict[str, str]) -> None:
        path = Path(filename)
        assert ExtraArgs == {"ContentType": "video/mp4"}
        self.upload_paths.append(path)
        self.clips[build_s3_uri(bucket, key)] = path.read_bytes()


@pytest.fixture
def range_store(source_video: Path) -> Iterator[tuple[LocalStore, list[str | None]]]:
    body = source_video.read_bytes()
    ranges: list[str | None] = []
    store = LocalStore(body)

    class RangeHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            header = self.headers.get("Range")
            ranges.append(header)
            match = re.fullmatch(r"bytes=(\d+)-(\d*)", header or "")
            if match is None or self.path != "/video.mp4?signature=local-fixture":
                self.send_error(403)
                return
            start = int(match[1])
            end = min(int(match[2]), len(body) - 1) if match[2] else len(body) - 1
            if start > end:
                self.send_error(416)
                return
            if store.range_gate is not None:
                requested, release = store.range_gate
                requested.set()
                if not release.wait(timeout=15):
                    self.send_error(504)
                    return
            self.send_response(206)
            self.send_header("Content-Length", str(end - start + 1))
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(body)}")
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()
            try:
                self.wfile.write(body[start:end + 1])
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, *_args: str) -> None:
            return

    with ThreadingHTTPServer(("127.0.0.1", 0), RangeHandler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        store.url = f"http://127.0.0.1:{server.server_port}/video.mp4?signature=local-fixture"
        try:
            yield store, ranges
        finally:
            server.shutdown()
            thread.join()


@dataclass
class RecordingProducer:
    timeline: list[str] = field(default_factory=list)
    events: list[tuple[str, bytes, bytes]] = field(default_factory=list)
    fail_flush: bool = False

    def produce(self, topic: str, *, key: bytes, value: bytes, on_delivery) -> None:
        self.timeline.append("produce")
        self.events.append((topic, key, value))
        on_delivery(None, None)

    def flush(self, timeout: float) -> int:
        self.timeline.append("flush")
        return int(self.fail_flush)


@dataclass
class TransactionLog:
    owners: dict[str, object] = field(default_factory=dict)
    events: list[tuple[str, bytes, bytes]] = field(default_factory=list)
    offsets: list[tuple[bytes, list[TopicPartition]]] = field(default_factory=list)


class RecordingTransaction:
    def __init__(self, transaction_id: str, broker: TransactionLog) -> None:
        self.transaction_id = transaction_id
        self.broker = broker
        self.timeline: list[str] = []
        self.pending: list[tuple[str, bytes, bytes]] = []
        self.offsets: tuple[bytes, list[TopicPartition]] | None = None
        self.before_commit: Callable[[], None] = lambda: None
        self.after_commit: Callable[[], None] = lambda: None
        self.fail_commit = False

    def init_transactions(self, _timeout):
        self.broker.owners[self.transaction_id] = self
        self.timeline.append("init")

    def _check_epoch(self):
        if self.broker.owners[self.transaction_id] is not self:
            raise KafkaException(KafkaError(KafkaError.PRODUCER_FENCED))

    def begin_transaction(self):
        self._check_epoch()
        self.timeline.append("begin")

    def produce(self, topic, *, key, value):
        self._check_epoch()
        self.pending.append((topic, key, value))
        self.timeline.append("produce")

    def poll(self, _timeout):
        pass

    def send_offsets_to_transaction(self, offsets, metadata, _timeout):
        self._check_epoch()
        self.offsets = metadata, offsets
        self.timeline.append("stage offset")

    def commit_transaction(self, _timeout):
        self.before_commit()
        self._check_epoch()
        if self.fail_commit:
            raise TimeoutError("transaction timed out")
        assert self.offsets is not None
        self.broker.offsets.append(self.offsets)
        self.broker.events.extend(self.pending)
        self.pending.clear()
        self.timeline.append("commit")
        self.after_commit()

    def abort_transaction(self, _timeout):
        self.pending.clear()
        self.timeline.append("abort")


def _message(worker: CutterWorker, event: HighlightsReadyEvent, offset: int = 0, payload: bytes | None = None):
    message = Mock()
    message.error.return_value = None
    message.topic.return_value = worker.settings.kafka_topic_highlights_ready
    message.partition.return_value = 0
    message.offset.return_value = offset
    message.value.return_value = event.model_dump_json().encode() if payload is None else payload
    message.key.return_value = event.job_id.encode()
    return message


def _assign_for_test(consumer: Mock) -> None:
    def subscribe(topics, *, on_assign, **_callbacks):
        on_assign(consumer, [TopicPartition(topics[0], 0)])

    consumer.subscribe.side_effect = subscribe



@pytest.fixture
def engine(tmp_path: Path) -> Iterator[Engine]:
    engine = create_engine(f"sqlite:///{tmp_path / 'cutter.db'}")
    with engine.begin() as connection:
        for statement in _SCHEMA.strip().split(";")[:-1]:
            connection.exec_driver_sql(statement)
    yield engine
    engine.dispose()


def _make_worker(engine: Engine, store: LocalStore, tmp_path: Path, **kwargs) -> CutterWorker:
    return CutterWorker(
        Settings(), db_engine=engine, s3_client=store, producer=RecordingProducer(),
        cache=VideoInputCache(tmp_path / "cache"), presigned_expiry_sec=300, **kwargs,
    )


def _seed_job(engine: Engine, *, status: str = "STREAMING", finalized: bool = False) -> str:
    job_id = str(uuid4())
    uri = build_s3_uri(Settings().minio_bucket, upload_video_key(job_id))
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO jobs (id, status, duration_sec, highlights_finalized, video_minio_uri) "
                                "VALUES (:id, :status, 10.0, :finalized, :uri)"),
                           {"id": job_id, "status": status, "finalized": finalized, "uri": uri})
    return job_id


def _batch(
    worker: CutterWorker, job_id: str, *intervals: tuple[float, float],
    sequence: int = 0, total: int | None = None, final: bool = False,
) -> HighlightsReadyEvent:
    highlights = [
        HighlightItem(highlight_id=make_highlight_id(job_id, start, end), start_sec=start, end_sec=end, confidence=0.9)
        for start, end in intervals
    ]
    with worker.db_engine.begin() as connection:
        for highlight in highlights:
            connection.execute(text("INSERT INTO highlights VALUES (:id, :job) ON CONFLICT DO NOTHING"),
                               {"id": highlight.highlight_id, "job": job_id})
    return HighlightsReadyEvent(
        job_id=job_id, batch_seq=sequence, is_final_batch=final, finalized_until_sec=10.0,
        total_highlights_emitted=len(highlights) if total is None else total, highlights=highlights,
        model_version="fixture", video_minio_uri=build_s3_uri(worker.settings.minio_bucket, upload_video_key(job_id)),
    )


def _assert_dlq(worker: CutterWorker, job_id: str, video_uri: str | None, code: str | None = None) -> None:
    topic, key, value = worker.producer.events[-1]
    assert topic == worker.settings.kafka_topic_dlq and key == job_id.encode()
    dead_letter = PipelineDlqEvent.model_validate_json(value)
    assert dead_letter.stage == "clip_cut"
    if code is not None:
        assert dead_letter.error_code == code
    assert dead_letter.original_payload == ({"video_minio_uri": video_uri} if video_uri is not None else {})
    assert worker.producer.timeline[-2:] == ["produce", "flush"]


def test_zero_edit_command_builders(tmp_path: Path) -> None:
    output = tmp_path / "clip.mp4"
    copy = build_stream_copy_command("video.mp4", output, 0.5, 3.0)
    reencode = build_accurate_reencode_command("video.mp4", output, 0.5, 3.0)
    for command in (copy, reencode):
        assert command[command.index("-ss"):command.index("-i") + 2] == [
            "-ss", "0.500000", "-to", "3.000000", "-i", "video.mp4",
        ]
        assert command[-3:] == ["-movflags", "+faststart", str(output)]
        assert not {"-vf", "-af", "-filter_complex", "drawtext", "crop", "subtitles", "scale", "overlay"} & set(command)
    assert copy[copy.index("-c"):-3] == ["-c", "copy", "-avoid_negative_ts", "make_zero"]
    assert reencode[reencode.index("-c:v"):-3] == [
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "20", "-c:a", "aac",
    ]


@pytest.mark.parametrize(("start", "end", "duration", "expected"), [
    (-2.0, 1.0, 3.0, (0.0, 1.0)), (2.0, 5.0, 3.0, (2.0, 3.0)), (2.5, 4.0, 3.0, (2.5, 3.0)),
    (2.51, 3.0, 3.0, None), (2.0, 1.0, None, None), (float("nan"), 2.0, None, None),
])
def test_interval_clamping(start, end, duration, expected) -> None:
    assert clamp_interval(start, end, duration) == expected


def test_real_stream_copy_and_accurate_fallback(source_video: Path, tmp_path: Path) -> None:
    output = tmp_path / "clip.mp4"
    copied = cut_clip(str(source_video), output, 0, 2)
    assert copied.cut_mode == "stream_copy"
    assert copied.duration_sec == pytest.approx(2, abs=0.25)
    assert copied.actual_start_sec == 0 and copied.file_size_bytes == output.stat().st_size
    probe = probe_clip(output)
    assert probe.has_video and probe.has_audio

    with pytest.raises(MediaProbeError, match="stream-copy clip bounds"):
        cut_clip(str(source_video), output, 5, 7, allow_fallback=False)
    fallback = cut_clip(str(source_video), output, 5, 7)
    assert fallback.cut_mode == "accurate_reencode" and fallback.keyframe_drift_sec > 2
    assert fallback.actual_start_sec == 5 and fallback.actual_end_sec == pytest.approx(7, abs=0.25)
    explicit = cut_clip(str(source_video), output, 5, 7, mode="accurate_reencode")
    assert explicit.cut_mode == "accurate_reencode" and explicit.duration_sec == pytest.approx(2, abs=0.25)


def test_probe_rejects_corrupt_media(tmp_path: Path) -> None:
    path = tmp_path / "corrupt.mp4"
    path.write_bytes(b"not media")
    with pytest.raises(MediaProbeError):
        probe_clip(path)

def test_cut_retries_real_http_timeout(tmp_path: Path) -> None:
    release = Event()
    requests: list[str] = []

    class StallHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            requests.append(self.path)
            release.wait(timeout=5)

    with ThreadingHTTPServer(("127.0.0.1", 0), StallHandler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        path = "/video.mp4?signature=private"
        output = tmp_path / "clip.mp4"
        policy = CutSubprocessPolicy(cut_timeout_sec=1, timeout_retries=1)
        try:
            with pytest.raises(CutTimeoutError, match="timed out after 2 attempt") as error:
                cut_clip(f"http://127.0.0.1:{server.server_port}{path}", output, 0, 2, policy=policy)
            assert "private" not in str(error.value)
            assert requests == [path, path]
            assert not output.exists()
        finally:
            release.set()
            server.shutdown()
            thread.join()


def test_range_cut_persistence_and_retry(engine: Engine, range_store, tmp_path: Path) -> None:
    store, ranges = range_store
    worker = _make_worker(engine, store, tmp_path)
    job_id = _seed_job(engine)
    first = _batch(worker, job_id, (0.0, 1.8), (2.0, 3.9))
    result = worker.process_message(first.model_dump_json().encode())
    assert result and result.status == "STREAMING" and not result.is_final_batch
    assert len(result.new_clip_ids) == result.clip_count == 2
    assert ranges and all(value.startswith("bytes=") for value in ranges)
    assert not store.download_paths
    assert store.presign_calls == [("get_object", {"Bucket": worker.settings.minio_bucket,
                                                  "Key": upload_video_key(job_id)}, 300)]
    topic, key, value = worker.producer.events[-1]
    assert topic == worker.settings.kafka_topic_clips_ready and key == job_id.encode()
    assert ClipsReadyEvent.model_validate_json(value) == result
    assert not any(path.parent.exists() for path in store.upload_paths)

    for highlight in first.highlights:
        uri = build_s3_uri(worker.settings.minio_bucket, clip_object_key(job_id, highlight.highlight_id))
        output = tmp_path / f"{highlight.highlight_id}.mp4"
        output.write_bytes(store.clips[uri])
        assert probe_clip(output).has_video

    retry = worker.process_highlights_ready(first)
    assert retry and retry.new_clip_ids == result.new_clip_ids
    with engine.connect() as connection:
        assert connection.execute(text("SELECT status, completed_at FROM jobs")).one() == ("STREAMING", None)
        assert connection.execute(text("SELECT COUNT(*) FROM clips")).scalar_one() == 2
        assert connection.execute(text("SELECT stage FROM pipeline_metrics")).scalars().all() == ["clip_cut"] * 2


def test_range_failure_downloads_once_then_finalizes(engine: Engine, range_store, tmp_path: Path) -> None:
    store, ranges = range_store
    store.url = store.url.replace("signature=local-fixture", "signature=not-accepted")
    worker = _make_worker(engine, store, tmp_path, deployment_mode="embedded_ai")
    job_id = _seed_job(engine)
    initial = _batch(worker, job_id, (0.0, 1.8))
    assert worker.process_highlights_ready(initial)
    assert ranges and len(store.download_paths) == 1
    assert not store.download_paths[0].exists()
    assert worker.cache.job_video_path(job_id).read_bytes() == store.source
    with engine.begin() as connection:
        connection.execute(text("UPDATE jobs SET status = 'CUTTING', highlights_finalized = TRUE"))
    final = _batch(worker, job_id, (5.0, 7.0), sequence=1, total=2, final=True)
    result = worker.process_highlights_ready(final)
    assert result and result.is_final_batch and result.status == "READY" and result.clip_count == 2
    assert not worker.cache.job_video_path(job_id).parent.exists()
    assert len(store.presign_calls) == len(store.download_paths) == 1
    with engine.connect() as connection:
        status, completed_at = connection.execute(text("SELECT status, completed_at FROM jobs")).one()
        assert status == "READY" and completed_at
        metrics = connection.execute(text("SELECT stage, deployment_mode, items_processed FROM pipeline_metrics")).all()
        assert metrics == [("clip_cut", "embedded_ai", 1)] * 2 + [("end_to_end", "embedded_ai", 2)]
        cut_modes = connection.execute(text("SELECT cut_mode FROM clips")).scalars().all()
        assert set(cut_modes) == {"stream_copy", "accurate_reencode"}


def test_empty_final_and_degenerate_interval_skip_video_access(engine: Engine, tmp_path: Path) -> None:
    store = LocalStore(b"")
    worker = _make_worker(engine, store, tmp_path)
    job_id = _seed_job(engine)
    short = _batch(worker, job_id, (9.6, 12.0))
    result = worker.process_highlights_ready(short)
    assert result and result.clip_count == 0
    with engine.begin() as connection:
        connection.execute(text("UPDATE jobs SET status = 'CUTTING', highlights_finalized = TRUE"))
    final = _batch(worker, job_id, sequence=1, final=True)
    for _attempt in range(2):
        result = worker.process_highlights_ready(final)
        assert result and result.status == "READY" and result.clip_count == 0 and not result.new_clip_ids
    assert not (store.presign_calls or store.download_paths or store.upload_paths)
    with engine.connect() as connection:
        metrics = connection.execute(text("SELECT stage, items_processed FROM pipeline_metrics")).all()
        assert metrics == [("end_to_end", 0)]


def test_ready_replay_after_failed_publish_does_not_duplicate_completion(engine: Engine, tmp_path: Path) -> None:
    worker = _make_worker(engine, LocalStore(b""), tmp_path)
    job_id = _seed_job(engine, status="CUTTING", finalized=True)
    event = _batch(worker, job_id, final=True)
    worker.producer.fail_flush = True
    with pytest.raises(TimeoutError):
        worker.process_highlights_ready(event)
    with engine.connect() as connection:
        status, completed_at = connection.execute(text("SELECT status, completed_at FROM jobs")).one()
        assert status == "READY" and completed_at

    worker.producer.fail_flush = False
    result = worker.process_highlights_ready(event)
    assert result and result.status == "READY"
    with engine.connect() as connection:
        assert connection.execute(text("SELECT completed_at FROM jobs")).scalar_one() == completed_at
        assert connection.execute(text("SELECT stage FROM pipeline_metrics")).scalars().all() == ["end_to_end"]


@pytest.mark.parametrize(("status", "finalized", "total"), [
    ("STREAMING", False, 0), ("CUTTING", True, 1), ("FAILED", True, 0),
])
def test_unverified_final_batch_does_not_mark_ready(engine, tmp_path, status, finalized, total) -> None:
    worker = _make_worker(engine, LocalStore(b""), tmp_path)
    job_id = _seed_job(engine, status=status, finalized=finalized)
    target = worker.cache.job_video_path(job_id)
    target.parent.mkdir(parents=True)
    target.write_bytes(b"cached")
    event = _batch(worker, job_id, total=total, final=True)
    assert worker.process_highlights_ready(event) is None
    assert not target.parent.exists()
    _assert_dlq(worker, job_id, event.video_minio_uri, "CLIP_CUT_FAILED")
    with engine.connect() as connection:
        assert connection.execute(text("SELECT status, completed_at FROM jobs")).one() == (status, None)
        assert connection.execute(text("SELECT COUNT(*) FROM pipeline_metrics")).scalar_one() == 0


def test_cache_evicts_expired_and_lru_but_keeps_active(tmp_path: Path) -> None:
    cache = VideoInputCache(tmp_path, ttl_sec=20, max_bytes=8)
    expired, oldest, active, newest = (str(uuid4()) for _entry in range(4))
    for job_id, timestamp in ((expired, 60), (oldest, 85), (active, 65), (newest, 95)):
        target = cache.job_video_path(job_id)
        target.parent.mkdir()
        target.write_bytes(b"xxxx")
        os.utime(target.parent, (timestamp, timestamp))
    assert sweep_stale_caches(cache, active_job_ids={active}, now=100) == [expired, oldest]
    assert cache.has_cached_video(active) and cache.has_cached_video(newest)


@pytest.mark.parametrize(("s3_code", "expected_code"), [("NoSuchKey", "OBJECT_NOT_FOUND"), (None, "CLIP_CUT_FAILED")])
def test_permanent_media_errors_are_claim_checks(engine, source_video, tmp_path, s3_code, expected_code) -> None:
    store = LocalStore(b"invalid mp4" if s3_code is None else source_video.read_bytes())
    if s3_code is not None:
        store.download_error = ClientError({"Error": {"Code": s3_code}}, "GetObject")
    worker = _make_worker(engine, store, tmp_path)
    job_id = _seed_job(engine, status="CUTTING", finalized=True)
    event = _batch(worker, job_id, (0.0, 2.0), final=True)
    assert worker.process_highlights_ready(event) is None
    _assert_dlq(worker, job_id, event.video_minio_uri, expected_code)
    assert not worker.cache.job_video_path(job_id).parent.exists() and not store.clips


def _malformed_batch(event: HighlightsReadyEvent) -> bytes:
    return json.dumps({**event.model_dump(mode="json"), "batch_seq": -1}).encode()

def test_process_message_rejects_negative_batch_sequence(engine, tmp_path) -> None:
    worker = _make_worker(engine, LocalStore(b""), tmp_path)
    job_id = _seed_job(engine)
    event = _batch(worker, job_id)

    assert worker.process_message(_malformed_batch(event)) is None
    _assert_dlq(worker, job_id, None)
    with engine.connect() as connection:
        assert connection.execute(text("SELECT status, completed_at FROM jobs")).one() == ("STREAMING", None)

@pytest.mark.parametrize("failure", [None, "malformed", "delivery", "storage", "database"])
def test_kafka_offset_is_committed_only_after_successful_delivery(engine, source_video, tmp_path, failure) -> None:
    consumer = Mock()
    _assign_for_test(consumer)
    store = LocalStore(source_video.read_bytes())
    broker = TransactionLog()
    transaction = RecordingTransaction("test", broker)
    worker = _make_worker(
        engine, store, tmp_path, consumer=consumer, transactional_producer_factory=lambda _: transaction,
    )
    transaction.after_commit = worker.stop
    job_id = _seed_job(engine)
    intervals = [(0.0, 2.0)] if failure == "storage" else []
    batch = _batch(worker, job_id, *intervals)
    payload = _malformed_batch(batch) if failure == "malformed" else batch.model_dump_json().encode()
    error_type = None
    if failure == "delivery":
        transaction.fail_commit = True
        error_type = TimeoutError
    elif failure == "storage":
        store.download_error = ClientError({"Error": {"Code": "503"}}, "GetObject")
        error_type = ClientError
    elif failure == "database":
        with engine.begin() as connection:
            connection.execute(text("DROP TABLE jobs"))
        error_type = OperationalError

    message = _message(worker, batch, offset=7, payload=payload)
    deadline = monotonic() + 5
    messages = iter([message])

    def poll(_timeout):
        assert monotonic() < deadline
        sleep(0.001)
        return next(messages, None)

    consumer.poll.side_effect = poll
    consumer.consumer_group_metadata.return_value = b"generation"
    if error_type is None:
        worker.run_forever()
        assert transaction.timeline == ["init", "begin", "produce", "stage offset", "commit"]
        assert broker.offsets == [(b"generation", [TopicPartition(message.topic(), 0, 8)])]
    else:
        with pytest.raises(error_type):
            worker.run_forever()
        assert not broker.offsets
    if failure == "malformed":
        topic, key, value = broker.events[-1]
        assert topic == worker.settings.kafka_topic_dlq and key == job_id.encode()
        assert PipelineDlqEvent.model_validate_json(value).original_payload == {}
    elif failure is None:
        topic, key, value = broker.events[-1]
        assert topic == worker.settings.kafka_topic_clips_ready and key == job_id.encode()
        event = ClipsReadyEvent.model_validate_json(value)
        assert (event.job_id, event.status, event.clip_count) == (job_id, "STREAMING", 0)
    else:
        assert not broker.events
    if failure == "delivery":
        assert transaction.timeline[-1] == "abort" and not transaction.pending
    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


def test_broker_poll_error_propagates_without_committing(engine: Engine, tmp_path: Path) -> None:
    consumer = Mock()
    consumer.poll.return_value.error.return_value = KafkaError(KafkaError._TRANSPORT)
    worker = _make_worker(engine, LocalStore(b""), tmp_path, consumer=consumer)
    with pytest.raises(KafkaException):
        worker.run_forever()
    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


def _first_frame_color(path: Path, at_sec: float = 0.0) -> bytes:
    output = subprocess.run([
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-ss", str(at_sec), "-i", str(path),
        "-frames:v", "1", "-pix_fmt", "rgb24", "-f", "rawvideo", "pipe:1",
    ], check=True, capture_output=True, timeout=10)
    return output.stdout[:3]


def test_source_time_verification_rejects_masked_drift_and_persists_real_bounds(engine, tmp_path) -> None:
    source = tmp_path / "different-track-lengths.mp4"
    subprocess.run([
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "color=red:size=128x96:rate=15:duration=3",
        "-f", "lavfi", "-i", "color=blue:size=128x96:rate=15:duration=2",
        "-f", "lavfi", "-i", "anullsrc=r=16000:cl=stereo:d=5", "-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono:d=8",
        "-filter_complex", "[0:v][1:v]concat=n=2:v=1:a=0[v]", "-map", "[v]", "-map", "2:a", "-map", "3:a",
        "-c:v", "libx264", "-g", "150", "-sc_threshold", "0", "-bf", "0", "-c:a", "aac", str(source),
    ], check=True, timeout=15)
    unchecked = tmp_path / "unchecked.mp4"
    subprocess.run(build_stream_copy_command(str(source), unchecked, 3, 8), check=True, timeout=10)
    assert probe_clip(unchecked).duration_sec == pytest.approx(5, abs=0.1)
    assert _first_frame_color(unchecked) == _first_frame_color(source)
    assert _first_frame_color(unchecked)[0] > 200 and _first_frame_color(source, 3)[2] > 200

    store = LocalStore(source.read_bytes(), url=str(source))
    worker = _make_worker(engine, store, tmp_path)
    job_id = _seed_job(engine)
    unverified = _batch(worker, job_id, (3.0, 8.0))
    assert worker.process_highlights_ready(unverified) is None
    _assert_dlq(worker, job_id, unverified.video_minio_uri, "INVALID_CLIP")
    assert not store.clips
    with engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM clips")).scalar_one() == 0

    recoverable = _batch(worker, job_id, (3.0, 5.0))
    assert worker.process_highlights_ready(recoverable)
    output = tmp_path / "verified.mp4"
    output.write_bytes(next(iter(store.clips.values())))
    assert _first_frame_color(output) == _first_frame_color(source, 3)
    with engine.connect() as connection:
        query = text("SELECT cut_mode, actual_start_sec, actual_end_sec FROM clips")
        mode, start, end = connection.execute(query).one()
    assert mode == "accurate_reencode"
    assert (start, end) == pytest.approx((3, 5), abs=0.07)


def test_mismatched_source_is_rejected_before_any_media_access(engine, source_video, tmp_path, monkeypatch) -> None:
    store = LocalStore(source_video.read_bytes(), url=str(source_video))
    worker = _make_worker(engine, store, tmp_path)
    job_id = _seed_job(engine, status="CUTTING", finalized=True)
    other_job_id = _seed_job(engine)
    uri = build_s3_uri(worker.settings.minio_bucket, upload_video_key(other_job_id))
    final = _batch(worker, job_id, (0.0, 2.0), final=True)
    mismatched = HighlightsReadyEvent.model_validate({**final.model_dump(), "video_minio_uri": uri})
    cached = worker.cache.job_video_path(job_id)
    cached.parent.mkdir(parents=True)
    cached.write_bytes(source_video.read_bytes())
    lookup = Mock(wraps=worker.cache.has_cached_video)
    sweep = Mock(wraps=worker.cache.sweep_stale)
    monkeypatch.setattr(worker.cache, "has_cached_video", lookup)
    monkeypatch.setattr(worker.cache, "sweep_stale", sweep)

    assert worker.process_highlights_ready(mismatched) is None
    _assert_dlq(worker, job_id, None, "SOURCE_URI_MISMATCH")
    lookup.assert_not_called()
    sweep.assert_not_called()
    assert cached.is_file()
    assert not (store.presign_calls or store.download_paths or store.upload_paths)
    with engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM clips")).scalar_one() == 0
        assert connection.execute(text("SELECT COUNT(*) FROM pipeline_metrics")).scalar_one() == 0
        job = connection.execute(text("SELECT status, completed_at FROM jobs WHERE id = :id"), {"id": job_id}).one()
        assert job == ("CUTTING", None)


@pytest.mark.parametrize("callback", ["on_revoke", "on_lost"])
def test_rebalance_fences_inflight_real_cut(engine, source_video, range_store, tmp_path, monkeypatch, callback) -> None:
    old_consumer = Mock()
    _assign_for_test(old_consumer)
    old_store, ranges = range_store
    replacement_store = LocalStore(source_video.read_bytes(), url=str(source_video))
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(scratch))
    broker = TransactionLog()
    old = _make_worker(
        engine, old_store, tmp_path / "old", consumer=old_consumer,
        transactional_producer_factory=lambda transaction_id: RecordingTransaction(transaction_id, broker),
    )
    replacement = _make_worker(engine, replacement_store, tmp_path / "replacement")
    job_id = _seed_job(engine)
    initial = _batch(old, job_id, (0.0, 2.0))
    cut_waiting, revoked, release = Event(), Event(), Event()
    old_store.range_gate = cut_waiting, release
    message = _message(old, initial)
    deliveries = iter([message])

    def poll(_timeout):
        pending = next(deliveries, None)
        if pending is not None:
            return pending
        if cut_waiting.wait(timeout=0.01) and not revoked.is_set():
            old_consumer.subscribe.call_args.kwargs[callback](old_consumer, [TopicPartition(message.topic(), 0)])
            revoked.set()
        else:
            sleep(0.001)
        return None

    old_consumer.poll.side_effect = poll
    with ThreadPoolExecutor(max_workers=1) as executor:
        old_run = executor.submit(old.run_forever)
        try:
            assert revoked.wait(timeout=5)
            original_scratch = list(scratch.iterdir())
            assert original_scratch and ranges == ["bytes=0-"]
            replay = replacement.process_highlights_ready(initial)
            assert replay and replay.status == "STREAMING"
            with engine.begin() as connection:
                connection.execute(text("UPDATE jobs SET status = 'CUTTING', highlights_finalized = TRUE"))
            final = replacement.process_highlights_ready(_batch(replacement, job_id, sequence=1, total=1, final=True))
            assert final and final.status == "READY"
            release.set()
            deadline = monotonic() + 5
            while any(path.exists() for path in original_scratch) and monotonic() < deadline:
                sleep(0.01)
            assert not any(path.exists() for path in original_scratch)
            assert not old_run.done()
            assert not old_store.upload_paths and not broker.events and not broker.offsets
            old_consumer.commit.assert_not_called()
        finally:
            release.set()
            old.stop()
        old_run.result(timeout=5)

    assert not old_store.upload_paths and not broker.events and not broker.offsets
    old_consumer.commit.assert_not_called()
    assert len(replacement_store.upload_paths) == 1
    with engine.connect() as connection:
        assert connection.execute(text("SELECT status FROM jobs")).scalar_one() == "READY"
        assert connection.execute(text("SELECT id FROM clips")).scalars().all() == replay.new_clip_ids


def test_queued_result_is_fenced_at_handoff(engine, tmp_path) -> None:
    broker = TransactionLog()
    old_consumer, replacement_consumer = Mock(), Mock()
    _assign_for_test(old_consumer)
    _assign_for_test(replacement_consumer)
    old_consumer.consumer_group_metadata.return_value = b"old"
    replacement_consumer.consumer_group_metadata.return_value = b"replacement"
    queued, revoked, release = Event(), Event(), Event()
    old_transactions: list[RecordingTransaction] = []

    def gate_commit() -> None:
        queued.set()
        assert release.wait(timeout=10)

    def create_old(transaction_id: str) -> RecordingTransaction:
        producer = RecordingTransaction(transaction_id, broker)
        producer.before_commit = gate_commit
        old_transactions.append(producer)
        return producer

    old = _make_worker(
        engine, LocalStore(b""), tmp_path / "old", consumer=old_consumer, transactional_producer_factory=create_old,
    )

    def create_replacement(transaction_id: str) -> RecordingTransaction:
        producer = RecordingTransaction(transaction_id, broker)

        def stop_after_final() -> None:
            if len(broker.offsets) == 2:
                replacement.stop()

        producer.after_commit = stop_after_final
        return producer

    replacement = _make_worker(
        engine, LocalStore(b""), tmp_path / "replacement", consumer=replacement_consumer,
        transactional_producer_factory=create_replacement,
    )
    job_id = _seed_job(engine, status="CUTTING", finalized=True)
    initial = _message(old, _batch(old, job_id), offset=7)
    final = _message(old, _batch(old, job_id, sequence=1, final=True), offset=8)
    partition = TopicPartition(initial.topic(), 0)

    def poll_old(_timeout):
        if not old_consumer.pause.called:
            return initial
        if queued.wait(timeout=0.01) and not revoked.is_set():
            old_consumer.subscribe.call_args.kwargs["on_lost"](old_consumer, [partition])
            revoked.set()
        return None

    def poll_replacement(_timeout):
        sleep(0.001)
        if not replacement_consumer.pause.called:
            assert broker.owners[old_transactions[0].transaction_id] is not old_transactions[0]
            return initial
        if replacement_consumer.resume.call_count == 1 and replacement_consumer.pause.call_count == 1:
            return final
        return None

    old_consumer.poll.side_effect = poll_old
    replacement_consumer.poll.side_effect = poll_replacement
    with ThreadPoolExecutor(max_workers=2) as executor:
        old_run = executor.submit(old.run_forever)
        try:
            assert revoked.wait(timeout=5)
            old_producer, = old_transactions
            assert old_producer.timeline == ["init", "begin", "produce", "stage offset"]
            assert len(old_producer.pending) == 1
            assert not broker.events and not broker.offsets
            executor.submit(replacement.run_forever).result(timeout=5)
            with engine.connect() as connection:
                assert connection.execute(text("SELECT status FROM jobs")).scalar_one() == "READY"
        finally:
            release.set()
            old.stop()
            replacement.stop()
        old_run.result(timeout=5)

    assert old_producer.timeline[-1] == "abort"
    assert not old_producer.pending
    assert [(metadata, offsets[0].offset) for metadata, offsets in broker.offsets] == [
        (b"replacement", 8), (b"replacement", 9),
    ]
    events = [ClipsReadyEvent.model_validate_json(value) for _, _, value in broker.events]
    assert [(event.batch_seq, event.status) for event in events] == [(0, "STREAMING"), (1, "READY")]
    old_consumer.commit.assert_not_called()
    replacement_consumer.commit.assert_not_called()
    assert not old.producer.timeline and not replacement.producer.timeline
