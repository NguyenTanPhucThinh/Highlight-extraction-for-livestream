"""Regression coverage for live and replay capture contracts."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Any
from uuid import uuid4

import pytest
from confluent_kafka import KafkaError
from sqlalchemy import create_engine, text
from sqlalchemy import event as sa_event
from sqlalchemy.engine import Engine
from test_collector_and_replay import FakeKafkaProducer, FakeS3Client, RecordingFakeEngine

from serving.collector import media_proxy, replay, tiktok, worker
from serving.collector.recorder import RollingSegmentRecorder, SegmentDeliveryError
from serving.collector.sync import EventSynchronizer
from serving.collector.tiktok import (
    AgeRestrictedStreamError,
    DeviceBlockedError,
    RateLimitBackoffError,
    StreamCandidate,
    extract_stream_candidates,
)
from serving.collector.watcher import ChannelWatcher, LeaseLost, SessionFence
from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements
from serving.common.events import MediaSegmentEvent

_STARTED_AT = datetime(2026, 12, 29, 12, tzinfo=UTC)


@pytest.fixture
def postgres() -> Iterator[Engine]:
    dsn = os.getenv("COLLECTOR_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("set COLLECTOR_TEST_POSTGRES_DSN to run the real PostgreSQL collector tests")
    schema = f"collector_test_{uuid4().hex}"
    admin = create_engine(dsn)
    with admin.begin() as connection:
        connection.exec_driver_sql(f"CREATE SCHEMA {schema}")
    engine = create_engine(dsn, connect_args={"options": f"-c search_path={schema},public"})
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(Path("serving/db/schema.sql").read_text())
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
        admin.dispose()


def _make_media(path: Path, keyframe: float, *, duration: int = 22) -> Path:
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        pytest.skip("FFmpeg and ffprobe are required")
    subprocess.run([
        "ffmpeg", "-v", "error", "-f", "lavfi", "-i", f"testsrc2=size=160x90:rate=25:duration={duration}",
        "-f", "lavfi", "-i", f"sine=frequency=440:sample_rate=48000:duration={duration}",
        "-c:v", "libx264", "-threads", "2", "-g", "600", "-sc_threshold", "0",
        "-force_key_frames", f"{keyframe},{keyframe + 10}", "-c:a", "aac", str(path),
    ], capture_output=True, check=True, timeout=30)
    return path


def _allow_early_cut(module, monkeypatch: pytest.MonkeyPatch, *, early: bool, live: bool = False) -> None:
    original = module.build_rolling_segment_cmd

    def command(source, pattern, **kwargs):
        output = kwargs.pop("output_args", ())
        if early:
            output += ("-segment_time_delta", "0.95")
        if live:
            kwargs["input_args"] += ("-analyzeduration", "500000", "-probesize", "32768")
        return original(source, pattern, output_args=output, **kwargs)

    monkeypatch.setattr(module, "build_rolling_segment_cmd", command)


def _events(start: datetime, *, early: bool) -> list[dict]:
    offset = 9.7 if early else 10.2
    timestamp = (start + timedelta(seconds=offset)).isoformat()
    comment = {"msg_id": "seam", "type": "comment", "timestamp_iso": timestamp, "data": {"text": "chốt đơn"}}
    return [
        comment,
        {**comment, "timestamp_iso": (start + timedelta(seconds=offset + 0.6)).isoformat()},
        {"msg_id": "missing", "type": "comment", "elapsed_sec": offset},
        {"msg_id": "pin", "type": "shopping", "timestamp_iso": (start - timedelta(seconds=1)).isoformat(),
         "data": {"product_id": "synthetic-product"}},
    ]


def _assert_seam(events, storage: FakeS3Client, *, early: bool) -> None:
    first, second = events[:2]
    assert (first.actual_end_sec < 9.7) if early else (first.actual_end_sec > 10.2)
    assert [frame.frame_index for event in events for frame in event.frames_5s] == list(range(4))
    counter_owner = first if early else second
    counters = {frame.frame_index: frame.comments_count for frame in counter_owner.frames_5s}
    assert counters[1 if early else 2] == 1
    assert sum(frame.comments_count for event in events for frame in event.frames_5s) == 1
    rows = []
    for event in events:
        bucket, key = event.events_jsonl_uri.removeprefix("s3://").split("/", 1)
        rows.append([json.loads(line) for line in storage.objects[bucket, key].splitlines()])
    assert [idx for idx, batch in enumerate(rows) for row in batch if row["msg_id"] == "seam"] == [int(early)]
    assert sum(row["synced_sec"] is None for batch in rows for row in batch if row["msg_id"] == "missing") == 1
    assert first.active_shopping_snapshot.product_id == "synthetic-product"
    assert [event.is_final_segment for event in events] == [False, False, True]


@pytest.mark.parametrize("early", [True, False])
def test_replay_routes_off_grid_counts_and_logs_with_real_ffmpeg(tmp_path, monkeypatch, early):
    path = _make_media(tmp_path / "capture.ts", 9.2 if early else 10.8)
    _allow_early_cut(replay, monkeypatch, early=early)
    events_file = tmp_path / "events.jsonl"
    events_file.write_text("\n".join(map(json.dumps, _events(_STARTED_AT, early=early))))
    (tmp_path / "session.json").write_text(json.dumps({"recording": {"started_at": _STARTED_AT.isoformat()}}))
    storage = FakeS3Client()
    runner = replay.LiveReplayRunner(settings=Settings(), s3_client=storage, kafka_producer=FakeKafkaProducer())
    result = runner.run(path, events_path=events_file)
    _assert_seam(result.events_emitted, storage, early=early)


def test_missing_timestamp_is_not_timed_and_recording_origin_is_required(tmp_path):
    sync = EventSynchronizer(_STARTED_AT)
    frames, _, rows = sync.build_segment_frames(
        0, 0, 10, [{"type": "comment", "elapsed_sec": 1}], ws_status="CONNECTED",
    )
    assert [frame.comments_count for frame in frames] == [0, 0]
    assert rows[0]["synced_sec"] is None
    video = tmp_path / "capture.mp4"
    video.touch()
    events = tmp_path / "events.jsonl"
    events.write_text('{"type":"comment","elapsed_sec":1}\n')
    runner = replay.LiveReplayRunner(settings=Settings(), s3_client=FakeS3Client(), kafka_producer=FakeKafkaProducer())
    with pytest.raises(ValueError, match=r"requires recording.started_at"):
        runner.run(video, events_path=events)


def test_replay_cursor_normalizes_long_input_once(monkeypatch):
    real_normalize = replay.normalize_event
    calls = 0

    def normalize(event, started_at):
        nonlocal calls
        calls += 1
        return real_normalize(event, started_at)

    monkeypatch.setattr(replay, "normalize_event", normalize)
    count = 36_000
    rows = [
        {"msg_id": index, "timestamp_iso": (_STARTED_AT + timedelta(seconds=index / 10)).isoformat()}
        for index in reversed(range(count))
    ]
    cursor = replay.ReplayEventCursor(rows, _STARTED_AT)
    ids = [row["msg_id"] for end in range(10, 3601, 10) for _, row in cursor.take_before(end)]
    assert calls == count
    assert ids == list(range(count))


class _RejectTerminal(FakeKafkaProducer):
    def produce(self, topic, *, key=None, value=None, on_delivery=None, **kwargs):
        payload = json.loads(value)
        if payload.get("is_final_segment"):
            assert on_delivery is not None
            on_delivery(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE), None)
        else:
            super().produce(topic, key=key, value=value, on_delivery=on_delivery, **kwargs)


def test_terminal_broker_rejection_never_marks_replay_segment_collected(tmp_path):
    path = _make_media(tmp_path / "capture.ts", 10.8)
    db = RecordingFakeEngine()
    producer = _RejectTerminal()
    runner = replay.LiveReplayRunner(
        settings=Settings(), s3_client=FakeS3Client(), kafka_producer=producer, db_engine=db,
    )
    with pytest.raises(SegmentDeliveryError, match="did not confirm"):
        runner.run(path)
    payloads = [json.loads(message["value"]) for message in producer.messages]
    assert [payload["segment_index"] for payload in payloads if "is_final_segment" in payload] == [0, 1]
    assert any(payload.get("error_code") == "DELIVERY_FAILED" for payload in payloads)
    persisted = [params for sql, params in db.executed if "INSERT INTO media_segments".upper() in sql.upper()]
    assert [params["segment_index"] for params in persisted] == [0, 1]
    assert any(params.get("failure") == "SegmentDeliveryError" for _, params in db.executed)


@pytest.mark.parametrize("url", [
    "file:///etc/hosts", "pipe:0", "concat:https://example.invalid", "rtmp://example.invalid",
    "http://127.0.0.1/", "http://127.1/", "http://2130706433/", "http://0x7f000001/",
    "http://10.1.2.3/", "http://100.100.100.200/", "http://169.254.169.254/", "http://metadata.google.internal/",
    "http://[::1]/", "http://[::ffff:127.0.0.1]/", "http://[fe80::1]/", "https://user@public.example/",
])
def test_unsafe_media_url_rejected_before_subprocess(monkeypatch, tmp_path, url):
    async def never_spawn(*args, **kwargs):
        pytest.fail("unsafe input reached FFmpeg")

    monkeypatch.setattr(worker.asyncio, "create_subprocess_exec", never_spawn)
    collector = worker.CollectorWorker(Settings(), None, FakeS3Client(), FakeKafkaProducer())
    assert not extract_stream_candidates({"stream_url": {"hls_pull_url": url}})
    with pytest.raises(ValueError):
        asyncio.run(collector._record_candidate(
            None, None, None, StreamCandidate(url, "hls", "test"), tmp_path, worker._CaptureControl(Event(), Event()),
        ))


def test_live_proxy_rejects_private_dns_for_get_and_connect(monkeypatch):
    async def probe():
        loop = asyncio.get_running_loop()

        async def answer(*args, **kwargs):
            return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("169.254.169.254", 80))]

        monkeypatch.setattr(loop, "getaddrinfo", answer)
        async with media_proxy.live_media_proxy() as proxy:
            port = int(proxy.rsplit(":", 1)[1])
            for line in (b"GET http://example.invalid/ HTTP/1.0", b"CONNECT example.invalid:443 HTTP/1.1"):
                reader, writer = await asyncio.open_connection("127.0.0.1", port)
                writer.write(line + b"\r\n\r\n")
                await writer.drain()
                assert (await asyncio.wait_for(reader.readline(), 3)).startswith(b"HTTP/1.0 502")
                writer.close()
                await writer.wait_closed()

    asyncio.run(probe())


@pytest.mark.parametrize(("response", "method", "failed"), [
    (b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata", "GET", False),
    (b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\ndata", "GET", True),
    (b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
     b"4;test=yes\r\ndata\r\n0\r\nX-End: yes\r\n\r\n", "GET", False),
    (b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\ndata\r\n", "GET", True),
    (b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\ndata", "GET", True),
    (b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\ndata", "GET", True),
    (b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-End: yes\r\n", "GET", True),
    (b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\ninvalid\r\n", "GET", True),
    (b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nContent-Length: 5\r\n\r\ndata", "GET", True),
    (b"HTTP/1.1 200 OK\r\nContent-Length: 4", "GET", True),
    (b"HTTP/1.0 200 OK\r\n\r\ndata", "GET", False),
    (b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n", "HEAD", False),
    (b"HTTP/1.1 204 No Content\r\n\r\n", "GET", False),
    (b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata", "GET", False),
])
def test_live_proxy_validates_response_completion(response, method, failed):
    async def probe():
        async def origin(reader, writer):
            await reader.readuntil(b"\r\n\r\n")
            writer.write(response)
            await writer.drain()
            writer.close()
            await writer.wait_closed()

        state = media_proxy.ProxyTransportState()
        async with await asyncio.start_server(origin, "127.0.0.1", 0) as server:
            upstream_port = server.sockets[0].getsockname()[1]
            async with media_proxy.live_media_proxy(allow_loopback=True, state=state) as proxy:
                reader, writer = await asyncio.open_connection("127.0.0.1", int(proxy.rsplit(":", 1)[1]))
                writer.write(f"{method} http://127.0.0.1:{upstream_port}/ HTTP/1.1\r\n\r\n".encode())
                await writer.drain()
                received = b""
                with suppress(ConnectionError):
                    received = await asyncio.wait_for(reader.read(), 3)
                writer.close()
                with suppress(ConnectionError):
                    await writer.wait_closed()
                assert (state.error is not None) == failed
                if not failed:
                    assert received == response

    asyncio.run(probe())


@contextmanager
def _serve_stream(
    path: Path,
    *,
    startup_delay: float = 0,
    stall: Event | None = None,
    fault: str | None = None,
    complete_after_stall: bool = False,
):
    data = path.read_bytes()
    first_write = Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            time.sleep(startup_delay)
            self.send_response(200)
            self.send_header("Content-Type", "video/mp2t")
            if fault == "chunked":
                self.send_header("Transfer-Encoding", "chunked")
            else:
                self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            try:
                split_idx = len(data) * 4 // 5
                payload = data if stall is None and fault is None else data[:split_idx]
                if fault == "empty":
                    payload = b""
                if fault == "chunked":
                    self.wfile.write(f"{len(payload):x}\r\n".encode() + payload + b"\r\n")
                else:
                    self.wfile.write(payload)
                    self.wfile.flush()
                first_write.set()
                if stall is not None:
                    stall.wait(30)
                    if complete_after_stall and fault is None:
                        self.wfile.write(data[split_idx:])
                        self.wfile.flush()
                if fault == "reset":
                    self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            except (BrokenPipeError, ConnectionResetError):
                pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.daemon_threads = True
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/video.ts", first_write
        finally:
            if stall is not None:
                stall.set()
            server.shutdown()
            thread.join(5)


def _capture_events(producer: FakeKafkaProducer) -> list[MediaSegmentEvent]:
    return [
        MediaSegmentEvent.model_validate_json(message["value"])
        for message in producer.messages if message["topic"] == Settings().kafka_topic_media_segments
    ]


def _await_value(function, *, timeout: float = 15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if value := function():
            return value
        time.sleep(0.05)
    pytest.fail("collector condition timed out")


def _add_channel(db: Engine) -> str:
    with db.begin() as connection:
        return str(connection.scalar(text("INSERT INTO channels(unique_id) VALUES ('synthetic') RETURNING id")))


def _session(db: Engine, session_id: str | None = None):
    with db.begin() as connection:
        return connection.execute(text(
            "SELECT id, started_at, ended_at, status, ws_status, total_segments, error_message FROM sessions "
            "WHERE id = COALESCE(:session_id, id) ORDER BY started_at DESC LIMIT 1",
        ), {"session_id": session_id}).mappings().first()


def _install_adapter(monkeypatch, url, listen):
    class Adapter:
        def __init__(self, *args, **kwargs):
            pass

        async def check_is_live(self):
            return True, "123", {"stream_url": {"flv_pull_url": url}}

        async def run_ws_listener(self, *, room_id, on_event):
            return await listen(on_event)

    monkeypatch.setattr(worker, "TikTokLiveAdapter", Adapter)


@contextmanager
def _running_collector(db, storage, producer):
    settings = Settings(collector_reload_interval_sec=1, collector_lease_ttl_sec=15)
    collector = worker.CollectorWorker(settings, db, storage, producer, allow_loopback_media=True)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(collector.run_forever)
        try:
            yield collector
        finally:
            collector.stop()
            future.result(timeout=20)


@pytest.mark.parametrize("early", [True, False])
def test_live_worker_routes_off_grid_counts_and_clocks_first_output(postgres, tmp_path, monkeypatch, early):
    path = _make_media(tmp_path / "capture.ts", 9.2 if early else 10.8)
    _allow_early_cut(worker, monkeypatch, early=early, live=True)
    _add_channel(postgres)
    storage, producer = FakeS3Client(), FakeKafkaProducer()
    observed: dict[str, datetime] = {}
    watch_progress = worker._watch_progress

    async def record_progress(reader, clock):
        def note_first(future):
            observed["first"] = future.result()

        clock.add_done_callback(note_first)
        await watch_progress(reader, clock)

    monkeypatch.setattr(worker, "_watch_progress", record_progress)
    with _serve_stream(path, startup_delay=1.1) as (url, _):
        async def listen(on_event):
            observed["listen"] = datetime.now(UTC)
            while "first" not in observed:
                await asyncio.sleep(0)
            for event in _events(observed["first"], early=early):
                on_event(event)
            await asyncio.Future()

        _install_adapter(monkeypatch, url, listen)
        with _running_collector(postgres, storage, producer):
            _await_value(lambda: (session := _session(postgres)) and session["ended_at"])
    _assert_seam(_capture_events(producer), storage, early=early)
    session = _session(postgres)
    assert session["started_at"] == observed["first"]
    assert (session["started_at"] - observed["listen"]).total_seconds() >= 1

def test_live_worker_preserves_media_when_websocket_degrades(postgres, tmp_path, monkeypatch):
    path = _make_media(tmp_path / "capture.ts", 10.8)
    _add_channel(postgres)
    storage, producer = FakeS3Client(), FakeKafkaProducer()

    async def listen(on_event):
        return "DEGRADED"

    with _serve_stream(path) as (url, _):
        _install_adapter(monkeypatch, url, listen)
        with _running_collector(postgres, storage, producer):
            _await_value(lambda: (session := _session(postgres)) and session["ended_at"])
    events = _capture_events(producer)
    assert len(events) == 3
    assert events[-1].is_final_segment
    assert all(event.ws_status == "DEGRADED" for event in events)
    assert all(not frame.has_chat for event in events for frame in event.frames_5s)
    assert len(storage.objects) == 12
    session = _session(postgres)
    assert session["ws_status"] == "DEGRADED"
    assert session["total_segments"] == 3

@pytest.mark.parametrize("fault", ["length", "chunked", "reset", "empty"])
def test_live_worker_persists_upstream_transport_failure(postgres, tmp_path, monkeypatch, fault):
    path = _make_media(tmp_path / "capture.ts", 10.8, duration=27)
    _add_channel(postgres)
    storage, producer = FakeS3Client(), FakeKafkaProducer()
    release = None if fault == "empty" else Event()

    async def listen(on_event):
        await asyncio.Future()

    monkeypatch.setattr(worker, "_CHAT_GRACE_SEC", -20)
    with _serve_stream(path, stall=release, fault=fault) as (url, _):
        _install_adapter(monkeypatch, url, listen)
        with _running_collector(postgres, storage, producer):
            if release is not None:
                first = _await_value(lambda: next(iter(_capture_events(producer)), None))
                assert not first.is_final_segment
                release.set()
            _await_value(lambda: (session := _session(postgres)) and session["ended_at"])

    session = _session(postgres)
    events = _capture_events(producer)
    assert session["status"] == ("PARTIAL" if events else "FAILED")
    assert session["error_message"]
    assert session["total_segments"] == len(events)
    assert not any(event.is_final_segment for event in events)
    dlq = [json.loads(message["value"]) for message in producer.messages
           if message["topic"] == Settings().kafka_topic_dlq]
    assert len(dlq) == 1
    assert dlq[0]["session_id"] == str(session["id"])
    assert dlq[0]["stage"] == "collect_segment"
    assert dlq[0]["error_code"] == "MEDIA_ERROR"


@pytest.mark.parametrize("termination", ["crash", "graceful", "lease_loss"])
def test_live_worker_handles_ffmpeg_termination_and_fences_takeover(postgres, tmp_path, monkeypatch, termination):
    path = _make_media(tmp_path / "capture.ts", 10.8, duration=27)
    _allow_early_cut(worker, monkeypatch, early=False, live=True)
    channel_id = _add_channel(postgres)
    storage, producer = FakeS3Client(), FakeKafkaProducer()
    subprocesses = []
    spawn = asyncio.create_subprocess_exec

    async def record_process(*args, **kwargs):
        assert args[args.index("-protocol_whitelist") + 1] == "http,https,tcp,tls,crypto,httpproxy"
        process = await spawn(*args, **kwargs)
        subprocesses.append(process)
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", record_process)
    with _serve_stream(path, stall=Event()) as (url, _):
        async def listen(on_event):
            await asyncio.Future()

        _install_adapter(monkeypatch, url, listen)
        monkeypatch.setattr(worker, "_CHAT_GRACE_SEC", -20)
        with _running_collector(postgres, storage, producer) as collector:
            renewal_lock = Lock()
            takeover = Event()
            renew_lease = collector._store.renew_lease

            def controlled_renewal(**kwargs):
                with renewal_lock:
                    return False if takeover.is_set() else renew_lease(**kwargs)

            monkeypatch.setattr(collector._store, "renew_lease", controlled_renewal)
            first = _await_value(lambda: next(iter(_capture_events(producer)), None))
            assert not first.is_final_segment
            if termination == "crash":
                os.kill(subprocesses[0].pid, signal.SIGKILL)
            elif termination == "graceful":
                collector.stop()
            else:
                competing = worker.CollectorWorker(Settings(), postgres, storage, producer)
                try:
                    with renewal_lock:
                        takeover.set()
                        with postgres.begin() as connection:
                            connection.execute(text(
                                "UPDATE channels SET lease_expires_at = NOW() - INTERVAL '1 second', "
                                "last_checked_at = NULL",
                            ))
                        lease = competing._store.claim_channels(
                            lease_owner=competing.watcher.lease_owner, limit=1, lease_ttl_sec=15,
                        )[0]
                        new_session = str(uuid4())
                        competing._store.bind_live_session(
                            lease=lease, lease_owner=competing.watcher.lease_owner, session_id=new_session,
                            room_id=None, room_title=None,
                        )
                    old_fence = SessionFence(
                        collector._store, channel_id, collector.watcher.lease_owner, first.session_id,
                    )
                    with pytest.raises(LeaseLost), old_fence.transaction():
                        pytest.fail("stale replica acquired its publication lock")
                    stale = ChannelWatcher(settings=Settings(), store=collector._store,
                                           lease_owner=collector.watcher.lease_owner, session_runner=lambda *_: None)
                    with pytest.raises(LeaseLost):
                        stale.start_channel_session(lease)
                    with postgres.begin() as connection:
                        active = connection.scalar(text("SELECT active_session_id FROM channels"))
                        assert str(active) == new_session
                        assert connection.scalar(text("SELECT COUNT(*) FROM sessions")) == 2
                finally:
                    competing._executor.shutdown()
            _await_value(lambda: (session := _session(postgres, first.session_id)) and session["ended_at"], timeout=20)

    events = _capture_events(producer)
    session = _session(postgres, first.session_id)
    assert session["total_segments"] == len(events)
    if termination == "graceful" and session["status"] == "STREAMING":
        assert events[-1].is_final_segment
    else:
        assert [event.segment_index for event in events] == [0]
        assert session["status"] == "PARTIAL"
    dlq = [
        json.loads(message["value"]) for message in producer.messages if message["topic"] == Settings().kafka_topic_dlq
    ]
    if termination == "crash" or (termination == "graceful" and session["status"] == "PARTIAL"):
        assert [event["error_code"] for event in dlq] == ["MEDIA_ERROR"]
    else:
        assert not dlq


def test_tiktok_adapter_resolves_room_id_before_fetch_room_info():
    from serving.collector.tiktok import TikTokLiveAdapter

    calls: list[tuple[str, dict[str, Any]]] = []

    class _FakeWeb:
        async def fetch_room_id_from_api(self, unique_id: str) -> str:
            calls.append(("fetch_room_id_from_api", {"unique_id": unique_id}))
            return "7725016284618361607"

        async def fetch_room_info(self, room_id: int | None = None, unique_id: str | None = None) -> dict[str, Any]:
            calls.append(("fetch_room_info", {"room_id": room_id, "unique_id": unique_id}))
            if unique_id is not None:
                raise RuntimeError("info_by_user returns false 4003182 age restriction")
            return {"id_str": str(room_id), "title": "Live Demo"}

        async def close(self) -> None:
            calls.append(("web.close", {}))

    class _FakeClient:
        room_id = None
        room_info = None

        def __init__(self) -> None:
            self.web = _FakeWeb()

        async def is_live(self) -> bool:
            return True

        async def disconnect(self, *, close_client: bool = True) -> None:
            calls.append(("disconnect", {"close_client": close_client}))

    adapter = TikTokLiveAdapter("@sample_creator", client_factory=lambda **_: _FakeClient())
    is_live, room_id, room_info = asyncio.run(adapter.check_is_live())

    assert is_live is True
    assert room_id == "7725016284618361607"
    assert room_info == {"id_str": "7725016284618361607", "title": "Live Demo"}
    assert ("fetch_room_id_from_api", {"unique_id": "sample_creator"}) in calls
    assert ("fetch_room_info", {"room_id": 7725016284618361607, "unique_id": None}) in calls


def test_is_device_blocked_classifies_webcast_blocked_error():
    from serving.collector.tiktok import is_device_blocked_error

    class WebcastBlockedError(RuntimeError):
        pass

    assert is_device_blocked_error(WebcastBlockedError("blocked")) is True


def test_run_ws_listener_skips_redundant_room_info_and_live_check_when_supported():
    from serving.collector.tiktok import TikTokLiveAdapter

    captured_kwargs: dict[str, Any] = {}

    class _FakeWeb:
        async def close(self) -> None:
            pass

    class _FakeClient:
        def __init__(self) -> None:
            self.web = _FakeWeb()

        def add_listener(self, event_cls: type[Any], handler: Any) -> None:
            pass

        async def start(
            self,
            *,
            room_id: int | None = None,
            fetch_room_info: bool = True,
            fetch_live_check: bool = True,
        ) -> None:
            captured_kwargs["room_id"] = room_id
            captured_kwargs["fetch_room_info"] = fetch_room_info
            captured_kwargs["fetch_live_check"] = fetch_live_check

        async def disconnect(self, *, close_client: bool = True) -> None:
            pass

    adapter = TikTokLiveAdapter("sample_creator", client_factory=lambda **_: _FakeClient(), event_classes={})
    status = asyncio.run(adapter.run_ws_listener(room_id="7725016284618361607", on_event=lambda ev: None))

    assert status == "DISCONNECTED"
    assert captured_kwargs == {
        "room_id": 7725016284618361607,
        "fetch_room_info": False,
        "fetch_live_check": False,
    }


def test_event_to_dict_survives_betterproto_to_dict_name_error():
    from serving.collector.tiktok import TikTokLiveAdapter

    class _BrokenCommon:
        msg_id = 987654321
        create_time = 1798630000

        def to_dict(self) -> dict[str, Any]:
            raise NameError("name 'typing' is not defined")

    class _BrokenCommentEvent:
        def __init__(self) -> None:
            self.common = _BrokenCommon()
            self.comment = "Giá bao nhiêu vậy shop?"

        def to_dict(self) -> dict[str, Any]:
            raise NameError("name 'typing' is not defined")

    class _BrokenLikeEvent:
        def __init__(self) -> None:
            self.common = _BrokenCommon()
            self.count = 15

        def to_dict(self) -> dict[str, Any]:
            raise NameError("name 'typing' is not defined")

    adapter = TikTokLiveAdapter("sample_creator")
    c_payload = adapter._event_to_dict(_BrokenCommentEvent(), default_kind="comment")
    l_payload = adapter._event_to_dict(_BrokenLikeEvent(), default_kind="like")

    assert c_payload["type"] == "comment"
    assert c_payload["comment"] == "Giá bao nhiêu vậy shop?"
    assert c_payload["msg_id"] == "987654321"
    assert c_payload["timestamp_iso"].endswith("Z")

    assert l_payload["type"] == "like"
    assert l_payload["count"] == 15
    assert l_payload["msg_id"] == "987654321"
    assert l_payload["timestamp_iso"].endswith("Z")


def test_connect_tunnel_survives_idle_client_write_direction(monkeypatch):
    from serving.collector import media_proxy

    monkeypatch.setattr(media_proxy, "_NETWORK_TIMEOUT", 0.15)

    async def _run() -> tuple[bytes, str | None]:
        chunks = [b"chunk-1|", b"chunk-2|", b"chunk-3|", b"chunk-4|"]

        async def _upstream_handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                for chunk in chunks:
                    await asyncio.sleep(0.1)
                    writer.write(chunk)
                    await writer.drain()
                writer.close()
                await writer.wait_closed()
            finally:
                _ = reader

        upstream_server = await asyncio.start_server(_upstream_handler, host="127.0.0.1", port=0)
        port = upstream_server.sockets[0].getsockname()[1]
        state = media_proxy.ProxyTransportState()
        try:
            async with media_proxy.live_media_proxy(allow_loopback=True, state=state) as proxy_url:
                proxy_port = int(proxy_url.rsplit(":", 1)[1])
                reader, writer = await asyncio.open_connection("127.0.0.1", proxy_port)
                try:
                    writer.write(f"CONNECT localhost:{port} HTTP/1.1\r\nHost: localhost:{port}\r\n\r\n".encode("ascii"))
                    await writer.drain()
                    header = await reader.readuntil(b"\r\n\r\n")
                    assert b"200 Connection Established" in header
                    received = await reader.read()
                finally:
                    writer.close()
                    await writer.wait_closed()
        finally:
            upstream_server.close()
            await upstream_server.wait_closed()
        return received, state.error

    received, error = asyncio.run(_run())
    assert received == b"chunk-1|chunk-2|chunk-3|chunk-4|"
    assert error is None


def test_disabling_active_channel_requests_graceful_stop_not_lease_lost(tmp_path):
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import create_engine, text

    from serving.collector.watcher import (
        SKIP_REASON_DISABLED,
        ChannelWatcher,
        PostgresChannelStore,
    )

    engine = create_engine(f"sqlite:///{tmp_path / 'channels.db'}")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE channels ("
            "id TEXT PRIMARY KEY, unique_id TEXT, display_name TEXT, priority TEXT, group_name TEXT, "
            "enabled INTEGER, poll_interval_sec INTEGER, live_status TEXT, skip_reason TEXT, last_error TEXT, "
            "lease_owner TEXT, lease_expires_at TEXT, active_session_id TEXT, last_checked_at TEXT, "
            "last_live_at TEXT, updated_at TEXT)"
        ))
        conn.execute(text(
            "CREATE TABLE sessions ("
            "id TEXT PRIMARY KEY, channel_id TEXT, source_mode TEXT, room_id TEXT, room_title TEXT, "
            "status TEXT, ws_status TEXT, total_segments INTEGER DEFAULT 0, error_message TEXT, "
            "ended_at TEXT, updated_at TEXT)"
        ))
        expires = (datetime.now(UTC) + timedelta(seconds=60)).isoformat()
        conn.execute(text(
            "INSERT INTO channels (id, unique_id, enabled, priority, poll_interval_sec, live_status, "
            "lease_owner, lease_expires_at, active_session_id) "
            "VALUES ('ch-1', 'demo', 1, 'normal', 30, 'RECORDING', 'owner-1', :exp, NULL)"
        ), {"exp": expires})

    store = PostgresChannelStore(engine)
    watcher = ChannelWatcher(
        settings=Settings(),
        store=store,
        lease_owner="owner-1",
        id_factory=lambda: "00000000-0000-4000-8000-000000000099",
        session_runner=lambda *_: None,
    )
    leases = store.claim_channels(lease_owner="owner-1", limit=1, lease_ttl_sec=60)
    assert len(leases) == 1
    sid = watcher.start_channel_session(leases[0])

    # Disable channel mid-recording
    with engine.begin() as conn:
        conn.execute(text("UPDATE channels SET enabled = 0 WHERE id = 'ch-1'"))

    # Active session fence still permits final segment publication while owner holds unexpired lease
    with store.lock_lease("ch-1", "owner-1", session_id=sid):
        pass

    lost_calls: list[str] = []
    disabled_calls: list[str] = []

    def on_disabled(cid: str) -> bool:
        disabled_calls.append(cid)
        return True

    lost = watcher.renew_active_leases(on_lost=lost_calls.append, on_disabled=on_disabled)
    assert lost == []
    assert lost_calls == []
    assert disabled_calls == ["ch-1"]

    # After graceful stop completes, release cleanly with SKIP_REASON_DISABLED and no error
    watcher.handle_channel_disconnect("ch-1", error=None, skip_reason=SKIP_REASON_DISABLED)
    with engine.connect() as conn:
        row = conn.execute(text(
            "SELECT live_status, last_error, skip_reason, active_session_id FROM channels WHERE id = 'ch-1'"
        )).mappings().one()
    assert dict(row) == {
        "live_status": "OFFLINE",
        "last_error": None,
        "skip_reason": SKIP_REASON_DISABLED,
        "active_session_id": None,
    }


def test_start_channel_session_exception_marks_zero_segment_session_failed(tmp_path):
    from sqlalchemy import create_engine, text

    from serving.collector.watcher import ChannelWatcher, PostgresChannelStore

    engine = create_engine(f"sqlite:///{tmp_path / 'channels_fail.db'}")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE channels ("
            "id TEXT PRIMARY KEY, unique_id TEXT, display_name TEXT, priority TEXT, group_name TEXT, "
            "enabled INTEGER, poll_interval_sec INTEGER, live_status TEXT, skip_reason TEXT, last_error TEXT, "
            "lease_owner TEXT, lease_expires_at TEXT, active_session_id TEXT, last_checked_at TEXT, "
            "last_live_at TEXT, updated_at TEXT)"
        ))
        conn.execute(text(
            "CREATE TABLE sessions ("
            "id TEXT PRIMARY KEY, channel_id TEXT, source_mode TEXT, room_id TEXT, room_title TEXT, "
            "status TEXT, ws_status TEXT, total_segments INTEGER DEFAULT 0, error_message TEXT, "
            "ended_at TEXT, updated_at TEXT)"
        ))
        conn.execute(text(
            "INSERT INTO channels (id, unique_id, enabled, priority, poll_interval_sec, live_status) "
            "VALUES ('ch-2', 'demo2', 1, 'normal', 30, 'OFFLINE')"
        ))

    def boom(_lease, _session_id):
        raise RuntimeError("spawn failed")

    store = PostgresChannelStore(engine)
    watcher = ChannelWatcher(
        settings=Settings(),
        store=store,
        lease_owner="owner-2",
        id_factory=lambda: "00000000-0000-4000-8000-000000000100",
        session_runner=boom,
    )
    leases = store.claim_channels(lease_owner="owner-2", limit=1, lease_ttl_sec=60)
    with pytest.raises(RuntimeError, match="spawn failed"):
        watcher.start_channel_session(leases[0])

    with engine.connect() as conn:
        row = conn.execute(text(
            "SELECT status, error_message, ended_at FROM sessions WHERE id = '00000000-0000-4000-8000-000000000100'"
        )).mappings().one()
    assert row["status"] == "FAILED"
    assert row["error_message"] == "RuntimeError"
    assert row["ended_at"] is not None


# ---------------------------------------------------------------------------
# Phase 1: Collector WS Reconnect & Live Capture Stability (No Postgres DSN)
# ---------------------------------------------------------------------------


@pytest.fixture
def sqlite_collector_db(tmp_path: Path) -> Iterator[Engine]:
    engine = create_engine(
        f"sqlite:///{tmp_path / 'collector_ws.sqlite'}",
        connect_args={"check_same_thread": False},
    )

    @sa_event.listens_for(engine, "connect")
    def configure(dbapi_conn: Any, _record: Any) -> None:
        dbapi_conn.execute("PRAGMA foreign_keys=ON")
        dbapi_conn.create_function("NOW", 0, lambda: datetime.now(UTC).isoformat())
        dbapi_conn.create_function("GREATEST", 2, max)

    with engine.begin() as connection:
        for statement in sqlite_compat_schema_statements():
            connection.execute(text(statement))
    try:
        yield engine
    finally:
        engine.dispose()


def _add_sqlite_channel(db: Engine, unique_id: str = "synthetic") -> str:
    cid = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()
    with db.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO channels(id, unique_id, enabled, priority, live_status, poll_interval_sec, "
                "created_at, updated_at) "
                "VALUES (:id, :uid, 1, 'normal', 'OFFLINE', 30, :now, :now)"
            ),
            {"id": cid, "uid": unique_id, "now": now_iso},
        )
    return cid


def _install_lifecycle_adapter(monkeypatch: pytest.MonkeyPatch, url: str, listen: Any, *, room_id: str = "123") -> None:
    class LifecycleAdapter:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def check_is_live(self) -> tuple[bool, str, dict[str, Any]]:
            return True, room_id, {"stream_url": {"flv_pull_url": url}}

        async def run_ws_listener(
            self,
            *,
            room_id: str | None = None,
            on_event: Any,
            on_device_blocked: Any = None,
            on_disconnect: Any = None,
            on_live_end: Any = None,
            on_connect: Any = None,
        ) -> str:
            return await listen(
                room_id=room_id,
                on_event=on_event,
                on_device_blocked=on_device_blocked,
                on_disconnect=on_disconnect,
                on_live_end=on_live_end,
                on_connect=on_connect,
            )

    monkeypatch.setattr(worker, "TikTokLiveAdapter", LifecycleAdapter)


def _spy_backoff(monkeypatch: pytest.MonkeyPatch, *, fake_delay: float = 0.005) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []
    real_compute = tiktok.compute_backoff_sec

    def wrapped(attempt: int, *, base_sec: float = 2.0, max_sec: float = 300.0) -> float:
        computed = real_compute(attempt, base_sec=base_sec, max_sec=max_sec)
        calls.append({"attempt": attempt, "base_sec": base_sec, "max_sec": max_sec, "computed": computed})
        return fake_delay

    monkeypatch.setattr(tiktok, "compute_backoff_sec", wrapped)
    if hasattr(worker, "compute_backoff_sec"):
        monkeypatch.setattr(worker, "compute_backoff_sec", wrapped)
    return calls


def _wrap_subprocesses(monkeypatch: pytest.MonkeyPatch) -> tuple[list[Any], list[str]]:
    subprocesses: list[Any] = []
    termination_calls: list[str] = []
    spawn = asyncio.create_subprocess_exec

    async def record_process(*args: Any, **kwargs: Any) -> Any:
        process = await spawn(*args, **kwargs)
        orig_terminate = process.terminate
        orig_kill = process.kill

        def spy_terminate() -> None:
            termination_calls.append("terminate")
            orig_terminate()

        def spy_kill() -> None:
            termination_calls.append("kill")
            orig_kill()

        process.terminate = spy_terminate  # type: ignore[method-assign]
        process.kill = spy_kill  # type: ignore[method-assign]
        subprocesses.append(process)
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", record_process)
    return subprocesses, termination_calls


def test_phase1_ac3_transient_ws_disconnect_keeps_ffmpeg_alive_and_retries_with_backoff(
    sqlite_collector_db: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _make_media(tmp_path / "capture.ts", 10.8, duration=27)
    _allow_early_cut(worker, monkeypatch, early=False, live=True)
    _add_sqlite_channel(sqlite_collector_db)
    storage, producer = FakeS3Client(), FakeKafkaProducer()
    backoff_calls = _spy_backoff(monkeypatch)
    subprocesses, termination_calls = _wrap_subprocesses(monkeypatch)
    stall = Event()
    ws_attempts: list[str | None] = []
    ws_settled = Event()

    async def listen(
        *,
        room_id: str | None,
        on_event: Any,
        on_device_blocked: Any,
        on_disconnect: Any,
        on_live_end: Any,
        on_connect: Any,
    ) -> str:
        ws_attempts.append(room_id)
        attempt = len(ws_attempts)
        if attempt <= 5:
            if attempt % 2 == 1:
                if on_disconnect is not None:
                    on_disconnect()
                return "DISCONNECTED"
            raise RuntimeError(f"transient ws drop {attempt}")
        if on_connect is not None:
            on_connect()
        ws_settled.set()
        await asyncio.Future()
        return "DISCONNECTED"

    with _serve_stream(path, stall=stall, complete_after_stall=True) as (url, _):
        _install_lifecycle_adapter(monkeypatch, url, listen, room_id="room-ac3")
        with _running_collector(sqlite_collector_db, storage, producer):
            try:
                _await_value(
                    lambda: (
                        bool(ws_settled.is_set() and _capture_events(producer))
                        or ((s := _session(sqlite_collector_db)) is not None and s["ended_at"] is not None)
                    ),
                    timeout=15,
                )
            finally:
                stall.set()
            _await_value(lambda: (session := _session(sqlite_collector_db)) and session["ended_at"], timeout=15)

    assert len(ws_attempts) >= 6
    assert all(rid == "room-ac3" for rid in ws_attempts)
    assert len(subprocesses) == 1
    assert termination_calls == []
    assert [c["computed"] for c in backoff_calls[:5]] == [2.0, 4.0, 8.0, 16.0, 30.0]
    assert all(c["base_sec"] == 2.0 and c["max_sec"] == 30.0 for c in backoff_calls[:5])

    events = _capture_events(producer)
    assert len({e.session_id for e in events}) == 1
    assert len(events) == 3
    assert events[-1].is_final_segment


def test_phase1_ac4_ws_recovers_connected_degraded_connected(
    sqlite_collector_db: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _make_media(tmp_path / "capture.ts", 10.8, duration=27)
    _allow_early_cut(worker, monkeypatch, early=False, live=True)
    _add_sqlite_channel(sqlite_collector_db)
    storage, producer = FakeS3Client(), FakeKafkaProducer()
    _spy_backoff(monkeypatch)
    stall = Event()
    attempt_num = 0
    seen_statuses: list[str] = []
    status_before_recovery: list[str | None] = []
    degraded_observed = Event()
    recovered_observed = Event()

    orig_degrade = RollingSegmentRecorder.mark_ws_degraded
    orig_connect = getattr(RollingSegmentRecorder, "mark_ws_connected", None)

    def spy_degrade(self: RollingSegmentRecorder, reason: str) -> None:
        orig_degrade(self, reason)
        seen_statuses.append(self.ws_status)
        degraded_observed.set()

    monkeypatch.setattr(RollingSegmentRecorder, "mark_ws_degraded", spy_degrade)
    if orig_connect is not None:

        def spy_connect(self: RollingSegmentRecorder) -> None:
            row = _session(sqlite_collector_db)
            status_before_recovery.append(row["ws_status"] if row else None)
            orig_connect(self)
            seen_statuses.append(self.ws_status)
            recovered_observed.set()

        monkeypatch.setattr(RollingSegmentRecorder, "mark_ws_connected", spy_connect)

    async def listen(
        *,
        room_id: str | None,
        on_event: Any,
        on_device_blocked: Any,
        on_disconnect: Any,
        on_live_end: Any,
        on_connect: Any,
    ) -> str:
        nonlocal attempt_num
        attempt_num += 1
        if attempt_num <= 2:
            if on_disconnect is not None:
                on_disconnect()
            return "DISCONNECTED"
        while not degraded_observed.is_set():
            await asyncio.sleep(0.01)
        if on_connect is not None:
            on_connect()
        on_event({"msg_id": "recover-msg", "type": "comment", "timestamp_iso": datetime.now(UTC).isoformat()})
        await asyncio.Future()
        return "DISCONNECTED"

    with _serve_stream(path, stall=stall, complete_after_stall=True) as (url, _):
        _install_lifecycle_adapter(monkeypatch, url, listen, room_id="room-ac4")
        with _running_collector(sqlite_collector_db, storage, producer):
            try:
                _await_value(
                    lambda: (
                        recovered_observed.is_set()
                        or ((s := _session(sqlite_collector_db)) is not None and s["ended_at"] is not None)
                    ),
                    timeout=10,
                )
            finally:
                stall.set()
            _await_value(lambda: (session := _session(sqlite_collector_db)) and session["ended_at"], timeout=10)

    assert status_before_recovery == ["DEGRADED"]
    assert seen_statuses == ["DEGRADED", "CONNECTED"]
    session = _session(sqlite_collector_db)
    assert session["ws_status"] == "CONNECTED"
    assert session["error_message"] is None
    events = _capture_events(producer)
    assert events[-1].is_final_segment
    assert events[-1].ws_status == "CONNECTED"
    assert all(f.has_chat is True for f in events[-1].frames_5s)


def test_phase1_ac5_rate_limit_backoff_degrades_uses_longer_delay_and_keeps_ffmpeg_alive(
    sqlite_collector_db: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _make_media(tmp_path / "capture.ts", 10.8, duration=27)
    _allow_early_cut(worker, monkeypatch, early=False, live=True)
    _add_sqlite_channel(sqlite_collector_db)
    storage, producer = FakeS3Client(), FakeKafkaProducer()
    backoff_calls = _spy_backoff(monkeypatch)
    subprocesses, termination_calls = _wrap_subprocesses(monkeypatch)
    stall = Event()
    attempt_num = 0
    recovered = Event()

    async def listen(
        *,
        room_id: str | None,
        on_event: Any,
        on_device_blocked: Any,
        on_disconnect: Any,
        on_live_end: Any,
        on_connect: Any,
    ) -> str:
        nonlocal attempt_num
        attempt_num += 1
        if attempt_num == 1:
            raise RateLimitBackoffError("429 SignatureRateLimitError")
        session_mid = _session(sqlite_collector_db)
        assert session_mid is not None and session_mid["ws_status"] == "DEGRADED"
        if on_connect is not None:
            on_connect()
        recovered.set()
        await asyncio.Future()
        return "DISCONNECTED"

    with _serve_stream(path, stall=stall, complete_after_stall=True) as (url, _):
        _install_lifecycle_adapter(monkeypatch, url, listen, room_id="room-ac5")
        with _running_collector(sqlite_collector_db, storage, producer):
            try:
                _await_value(
                    lambda: (
                        recovered.is_set()
                        or ((s := _session(sqlite_collector_db)) is not None and s["ended_at"] is not None)
                    ),
                    timeout=10,
                )
            finally:
                stall.set()
            _await_value(lambda: (session := _session(sqlite_collector_db)) and session["ended_at"], timeout=10)

    assert attempt_num >= 2
    assert len(subprocesses) == 1
    assert termination_calls == []
    assert any(c["base_sec"] == 15.0 and c["max_sec"] == 120.0 and c["computed"] == 15.0 for c in backoff_calls)
    session = _session(sqlite_collector_db)
    assert session["ws_status"] == "CONNECTED"
    events = _capture_events(producer)
    assert events[-1].is_final_segment


@pytest.mark.parametrize("mode", ["DEGRADED_RETURN", "DEVICE_BLOCKED_EXC", "AGE_RESTRICTED_EXC"])
def test_phase1_ac6_terminal_ws_degradation_stops_retry_and_keeps_ffmpeg_alive(
    sqlite_collector_db: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    path = _make_media(tmp_path / "capture.ts", 10.8, duration=27)
    _allow_early_cut(worker, monkeypatch, early=False, live=True)
    _add_sqlite_channel(sqlite_collector_db)
    storage, producer = FakeS3Client(), FakeKafkaProducer()
    subprocesses, termination_calls = _wrap_subprocesses(monkeypatch)
    stall = Event()
    ws_calls = 0

    async def listen(
        *,
        room_id: str | None,
        on_event: Any,
        on_device_blocked: Any,
        on_disconnect: Any,
        on_live_end: Any,
        on_connect: Any,
    ) -> str:
        nonlocal ws_calls
        ws_calls += 1
        if mode == "DEGRADED_RETURN":
            return "DEGRADED"
        if mode == "DEVICE_BLOCKED_EXC":
            raise DeviceBlockedError("DEVICE_BLOCKED")
        raise AgeRestrictedStreamError("18+ age restricted")

    with _serve_stream(path, stall=stall, complete_after_stall=True) as (url, _):
        _install_lifecycle_adapter(monkeypatch, url, listen, room_id="room-ac6")
        with _running_collector(sqlite_collector_db, storage, producer):
            try:
                _await_value(
                    lambda: (
                        (
                            bool(_capture_events(producer))
                            and (s := _session(sqlite_collector_db)) is not None
                            and s["ws_status"] == "DEGRADED"
                        )
                        or ((s := _session(sqlite_collector_db)) is not None and s["ended_at"] is not None)
                    ),
                    timeout=10,
                )
            finally:
                stall.set()
            _await_value(lambda: (session := _session(sqlite_collector_db)) and session["ended_at"], timeout=10)

    assert ws_calls == 1
    assert len(subprocesses) == 1
    assert termination_calls == []
    events = _capture_events(producer)
    assert len(events) == 3
    assert events[-1].is_final_segment
    assert all(e.ws_status == "DEGRADED" for e in events)
    assert all(not f.has_chat for e in events for f in e.frames_5s)


def test_phase1_ac7_live_ended_stops_ws_retry_without_degrading_or_killing_ffmpeg(
    sqlite_collector_db: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _make_media(tmp_path / "capture.ts", 10.8, duration=27)
    _allow_early_cut(worker, monkeypatch, early=False, live=True)
    _add_sqlite_channel(sqlite_collector_db)
    storage, producer = FakeS3Client(), FakeKafkaProducer()
    subprocesses, termination_calls = _wrap_subprocesses(monkeypatch)
    stall = Event()
    ws_calls = 0

    async def listen(
        *,
        room_id: str | None,
        on_event: Any,
        on_device_blocked: Any,
        on_disconnect: Any,
        on_live_end: Any,
        on_connect: Any,
    ) -> str:
        nonlocal ws_calls
        ws_calls += 1
        if on_live_end is not None:
            on_live_end()
        return "LIVE_ENDED"

    with _serve_stream(path, stall=stall, complete_after_stall=True) as (url, _):
        _install_lifecycle_adapter(monkeypatch, url, listen, room_id="room-ac7")
        with _running_collector(sqlite_collector_db, storage, producer):
            try:
                _await_value(
                    lambda: (
                        bool(_capture_events(producer))
                        or ((s := _session(sqlite_collector_db)) is not None and s["ended_at"] is not None)
                    ),
                    timeout=10,
                )
                time.sleep(0.1)
                session_mid = _session(sqlite_collector_db)
                assert session_mid is not None and session_mid["ended_at"] is None
                assert session_mid["ws_status"] == "CONNECTED"
            finally:
                stall.set()
            _await_value(lambda: (session := _session(sqlite_collector_db)) and session["ended_at"], timeout=10)

    assert ws_calls == 1
    assert len(subprocesses) == 1
    assert termination_calls == []
    session = _session(sqlite_collector_db)
    assert session["ws_status"] == "CONNECTED"
    events = _capture_events(producer)
    assert len(events) == 3
    assert events[-1].is_final_segment


def test_phase1_ac8_ws_supervisor_cancelled_and_awaited_on_ffmpeg_exit(
    sqlite_collector_db: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _make_media(tmp_path / "capture.ts", 10.8)
    _allow_early_cut(worker, monkeypatch, early=False, live=True)
    _add_sqlite_channel(sqlite_collector_db, unique_id="ch-ac8-cancel")
    storage, producer = FakeS3Client(), FakeKafkaProducer()
    ws_cancelled = Event()
    ws_cleaned_up = Event()
    drain_finished = Event()

    orig_drain = worker.CollectorWorker._drain_capture

    async def spy_drain(self: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            return await orig_drain(self, *args, **kwargs)
        finally:
            drain_finished.set()

    monkeypatch.setattr(worker.CollectorWorker, "_drain_capture", spy_drain)

    async def long_listen(**_kwargs: Any) -> str:
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            ws_cancelled.set()
            raise
        finally:
            ws_cleaned_up.set()

    with _serve_stream(path) as (url, _):
        _install_lifecycle_adapter(monkeypatch, url, long_listen, room_id="room-ac8-cancel")
        with _running_collector(sqlite_collector_db, storage, producer):
            _await_value(lambda: drain_finished.is_set(), timeout=10)
            _await_value(lambda: ws_cleaned_up.is_set(), timeout=10)

    assert ws_cancelled.is_set()
    assert ws_cleaned_up.is_set()


def test_phase1_ac8_lease_lost_propagates_from_ws_status_update(
    sqlite_collector_db: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _make_media(tmp_path / "capture.ts", 10.8, duration=27)
    _allow_early_cut(worker, monkeypatch, early=False, live=True)
    _spy_backoff(monkeypatch)
    _add_sqlite_channel(sqlite_collector_db, unique_id="ch-ac8-lease")
    storage, producer = FakeS3Client(), FakeKafkaProducer()
    stall = Event()
    drain_errors: list[BaseException] = []
    drain_done = Event()

    orig_drain = worker.CollectorWorker._drain_capture

    async def spy_drain_lease(self: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            return await orig_drain(self, *args, **kwargs)
        except BaseException as exc:
            drain_errors.append(exc)
            raise
        finally:
            drain_done.set()

    monkeypatch.setattr(worker.CollectorWorker, "_drain_capture", spy_drain_lease)
    monkeypatch.setattr(
        RollingSegmentRecorder,
        "mark_ws_degraded",
        lambda self, reason: (_ for _ in ()).throw(LeaseLost("lease lost on ws status update")),
    )

    async def disconnect_twice(**kwargs: Any) -> str:
        if kwargs.get("on_disconnect") is not None:
            kwargs["on_disconnect"]()
        return "DISCONNECTED"

    with _serve_stream(path, stall=stall) as (url, _):
        _install_lifecycle_adapter(monkeypatch, url, disconnect_twice, room_id="room-ac8-lease")
        with _running_collector(sqlite_collector_db, storage, producer):
            try:
                _await_value(lambda: drain_done.is_set(), timeout=10)
            finally:
                stall.set()

    assert any(isinstance(exc, LeaseLost) for exc in drain_errors)


def test_proxy_transport_state_suppress_errors_ignores_upstream_errors() -> None:
    from serving.collector import media_proxy

    state = media_proxy.ProxyTransportState()
    state.suppress_errors = True
    state.record_error(media_proxy.UpstreamTransportError("Upstream read failed (ConnectionResetError)."))
    assert state.error is None

    state.suppress_errors = False
    state.record_error(media_proxy.UpstreamTransportError("Upstream read failed (ConnectionResetError)."))
    assert state.error == "Upstream read failed (ConnectionResetError)."


def test_drain_capture_ignores_upstream_rst_on_intentional_stop(
    sqlite_collector_db: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import nullcontext

    from serving.collector import media_proxy

    failure_calls: list[dict[str, Any]] = []
    monkeypatch.setattr(worker, "record_collection_failure", lambda **kwargs: failure_calls.append(kwargs))

    class _FakeStdout:
        async def readline(self) -> bytes:
            await asyncio.sleep(0)
            return b""

    class _FakeProcess:
        def __init__(self) -> None:
            self.stdout = _FakeStdout()
            self.returncode: int | None = None

    class _FakeFence:
        session_id = "00000000-0000-4000-8000-000000000099"

        def transaction(self):
            return nullcontext()

    class _FakeAdapter:
        async def listen(self, **_kwargs: Any) -> str:
            await asyncio.Future()
            return "CLOSED"

    stop_event = Event()
    stop_event.set()
    control = worker._CaptureControl(stop=stop_event, lease_lost=Event())
    transport = media_proxy.ProxyTransportState()
    process = _FakeProcess()

    async def _fake_stop_capture(proc: Any) -> None:
        # Simulate TikTok CDN sending TCP RST when FFmpeg disconnects on graceful shutdown.
        assert transport.suppress_errors is True
        transport.error = "Upstream read failed (ConnectionResetError)."
        proc.returncode = -15

    monkeypatch.setattr(worker, "_stop_capture", _fake_stop_capture)

    collector = worker.CollectorWorker(
        Settings(seg_duration_sec=10),
        db_engine=sqlite_collector_db,
        s3_client=FakeS3Client(),
        kafka_producer=FakeKafkaProducer(),
    )

    result = asyncio.run(
        collector._drain_capture(
            process, _FakeFence(), _FakeAdapter(), "room-graceful-stop", tmp_path, control, transport,
        )
    )
    assert result == 0
    assert failure_calls == []
