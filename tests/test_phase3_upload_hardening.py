"""Hardening tests for bounded streaming upload parts and atomic upload state transitions."""

from __future__ import annotations

import asyncio
import hashlib
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from io import BytesIO
from uuid import UUID, uuid4

import httpx
import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text

from serving.api.errors import ApiError
from serving.api.main import create_app
from serving.api.upload_manager import UploadManager
from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements


class _BoundedStreamingBody(BytesIO):
    def read(self, size: int = -1) -> bytes:
        assert 0 < size <= 64 * 1024, f"Expected bounded chunk read <= 64 KiB, got {size}"
        return super().read(size)


class _ThreadSafeObjectStore:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.objects: dict[str, bytes] = {}
        self.on_get_object: threading.Event | None = None
        self.wait_in_get_object: threading.Event | None = None

    def head_bucket(self, *, Bucket: str) -> dict[str, str]:
        return {"Bucket": Bucket}

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, object]:
        with self._lock:
            if Key not in self.objects:
                raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
            data = self.objects[Key]
        return {"ContentLength": len(data), "ETag": f'"{hashlib.md5(data).hexdigest()}"'}

    def put_object(self, *, Bucket: str, Key: str, Body: object, **_kwargs: object) -> dict[str, str]:
        if isinstance(Body, str):
            raw = Body.encode("utf-8")
        elif isinstance(Body, (bytes, bytearray, memoryview)):
            raw = bytes(Body)
        elif hasattr(Body, "read"):
            raw = Body.read()
        else:
            raw = bytes(Body)
        with self._lock:
            self.objects[Key] = raw
        return {"ETag": f'"{hashlib.md5(raw).hexdigest()}"'}

    def get_object(self, *, Bucket: str, Key: str, Range: str | None = None) -> dict[str, object]:
        if self.on_get_object is not None:
            self.on_get_object.set()
        if self.wait_in_get_object is not None:
            self.wait_in_get_object.wait(timeout=5.0)
        with self._lock:
            if Key not in self.objects:
                raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
            data = self.objects[Key]
        if Range:
            start, end = map(int, Range.removeprefix("bytes=").split("-"))
            data = data[start : end + 1]
        return {"Body": _BoundedStreamingBody(data), "ContentLength": len(data)}

    def get_paginator(self, operation: str):
        assert operation == "list_objects_v2"
        return self

    def paginate(self, *, Bucket: str, Prefix: str):
        with self._lock:
            matching = [{"Key": key} for key in sorted(self.objects) if key.startswith(Prefix)]
        yield {"Contents": matching} if matching else {}

    def delete_objects(self, *, Bucket: str, Delete: dict[str, object]) -> dict[str, object]:
        with self._lock:
            for item in Delete["Objects"]:
                self.objects.pop(item["Key"], None)
        return {}


class _FakeReplayLauncher:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.started_minio: list[dict[str, object]] = []

    def start_replay(self, **_kwargs: object) -> None:
        pass

    def start_minio_replay(self, **kwargs: object) -> None:
        with self._lock:
            self.started_minio.append(kwargs)

    def stop_replay(self, _session_id: str) -> bool:
        return True

    def close(self) -> None:
        pass


@pytest.fixture
def hardening_stack(tmp_path):
    engine = create_engine(
        f"sqlite:///{tmp_path / 'phase3_hardening.sqlite'}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    with engine.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)

    replay_dir = tmp_path / "replay_data"
    replay_dir.mkdir()
    settings = Settings(
        _env_file=None,
        cors_origins="https://workspace.example",
        replay_data_dir=str(replay_dir),
        max_upload_bytes=128 * 1024,
        upload_chunk_size_bytes=64 * 1024,
        upload_retention_hours=72,
    )
    store = _ThreadSafeObjectStore()
    launcher = _FakeReplayLauncher()

    def build_app(**overrides):
        overrides.setdefault("replay_launcher", launcher)
        overrides.setdefault("kafka_producer", object())
        return create_app(
            settings,
            db_engine=engine,
            s3_client=store,
            public_s3_client=object(),
            sse_poll_interval_sec=0.02,
            **overrides,
        )

    yield engine, settings, store, launcher, build_app
    engine.dispose()


def _init_upload(client: TestClient, *, total_bytes: int, chunk_size_bytes: int) -> str:
    res = client.post(
        "/api/v1/uploads/init",
        json={
            "total_bytes": total_bytes,
            "chunk_size_bytes": chunk_size_bytes,
            "files": {"video_filename": "hardening.mp4"},
        },
    )
    assert res.status_code == 201
    return res.json()["upload_id"]


def test_streaming_upload_rejects_before_full_body_consumption(hardening_stack) -> None:
    engine, _, store, _, build_app = hardening_stack
    app = build_app()

    async def _run() -> None:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                init_res = await client.post(
                    "/api/v1/uploads/init",
                    json={
                        "total_bytes": 1024,
                        "chunk_size_bytes": 512,
                        "files": {"video_filename": "stream_reject.mp4"},
                    },
                )
                assert init_res.status_code == 201
                upload_id = init_res.json()["upload_id"]

                # 1. Unknown upload_id must reject BEFORE consuming any stream chunks
                unknown_reads = 0

                async def unknown_stream():
                    nonlocal unknown_reads
                    for _ in range(5):
                        unknown_reads += 1
                        yield b"X" * 256

                unknown_res = await client.put(
                    f"/api/v1/uploads/{uuid4()}/parts/1",
                    content=unknown_stream(),
                    headers={"Content-Type": "application/octet-stream"},
                )
                assert unknown_res.status_code == 404
                assert unknown_res.json()["error_code"] == "UPLOAD_NOT_FOUND"
                assert unknown_reads == 0

                # 2. Expired upload_id must reject BEFORE consuming any stream chunks
                expired_init = await client.post(
                    "/api/v1/uploads/init",
                    json={
                        "total_bytes": 512,
                        "chunk_size_bytes": 512,
                        "files": {"video_filename": "expired_stream.mp4"},
                    },
                )
                expired_id = expired_init.json()["upload_id"]
                past_iso = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
                with engine.begin() as conn:
                    conn.execute(
                        text("UPDATE upload_sessions SET expires_at = :exp WHERE id = :id"),
                        {"exp": past_iso, "id": expired_id},
                    )

                expired_reads = 0

                async def expired_stream():
                    nonlocal expired_reads
                    for _ in range(5):
                        expired_reads += 1
                        yield b"E" * 256

                expired_res = await client.put(
                    f"/api/v1/uploads/{expired_id}/parts/1",
                    content=expired_stream(),
                    headers={"Content-Type": "application/octet-stream"},
                )
                assert expired_res.status_code == 410
                assert expired_res.json()["error_code"] == "UPLOAD_EXPIRED"
                assert expired_reads == 0

                # 3. Oversized part via chunked stream (no Content-Length) aborts mid-stream
                oversized_reads = 0

                async def oversized_stream():
                    nonlocal oversized_reads
                    for _ in range(10):
                        oversized_reads += 1
                        yield b"O" * 256

                oversized_res = await client.put(
                    f"/api/v1/uploads/{upload_id}/parts/1",
                    content=oversized_stream(),
                    headers={"Content-Type": "application/octet-stream"},
                )
                assert oversized_res.status_code == 400
                assert oversized_res.json()["error_code"] == "INVALID_UPLOAD_PART"
                assert oversized_reads == 3
                assert f"uploads/{upload_id}/parts/video/00001" not in store.objects

    asyncio.run(_run())


def test_concurrent_complete_upload_race_creates_single_session(hardening_stack) -> None:
    engine, _, store, launcher, build_app = hardening_stack
    app = build_app()

    with TestClient(app) as client:
        upload_id = _init_upload(client, total_bytes=1024, chunk_size_bytes=512)
        assert client.put(f"/api/v1/uploads/{upload_id}/parts/1", content=b"A" * 512).status_code == 200
        assert client.put(f"/api/v1/uploads/{upload_id}/parts/2", content=b"B" * 512).status_code == 200

        entered_get = threading.Event()
        release_get = threading.Event()
        store.on_get_object = entered_get
        store.wait_in_get_object = release_get

        with ThreadPoolExecutor(max_workers=2) as pool:
            first_future = pool.submit(client.post, f"/api/v1/uploads/{upload_id}/complete")
            assert entered_get.wait(timeout=3.0)
            second_future = pool.submit(client.post, f"/api/v1/uploads/{upload_id}/complete")
            second_res = second_future.result(timeout=3.0)
            release_get.set()
            first_res = first_future.result(timeout=3.0)

        assert first_res.status_code == 202
        assert second_res.status_code == 409
        assert second_res.json()["error_code"] == "UPLOAD_CONFLICT"

        # Subsequent complete call after COMPLETED returns idempotently with same session_id
        idempotent_res = client.post(f"/api/v1/uploads/{upload_id}/complete")
        assert idempotent_res.status_code == 202
        assert idempotent_res.json()["session_id"] == first_res.json()["session_id"]

    assert store.objects[f"uploads/{upload_id}/video.mp4"] == (b"A" * 512) + (b"B" * 512)
    assert len(launcher.started_minio) == 1
    with engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM sessions")).scalar_one() == 1


def test_concurrent_complete_vs_abort_serialization(hardening_stack) -> None:
    engine, _, store, launcher, build_app = hardening_stack
    app = build_app()

    with TestClient(app) as client:
        # Case A: complete acquires VALIDATING first -> concurrent abort is rejected with 409 and video.mp4 survives
        u_complete_wins = _init_upload(client, total_bytes=512, chunk_size_bytes=512)
        assert client.put(f"/api/v1/uploads/{u_complete_wins}/parts/1", content=b"V" * 512).status_code == 200

        entered_get = threading.Event()
        release_get = threading.Event()
        store.on_get_object = entered_get
        store.wait_in_get_object = release_get

        with ThreadPoolExecutor(max_workers=2) as pool:
            complete_future = pool.submit(client.post, f"/api/v1/uploads/{u_complete_wins}/complete")
            assert entered_get.wait(timeout=3.0)
            abort_res = client.delete(f"/api/v1/uploads/{u_complete_wins}")
            release_get.set()
            complete_res = complete_future.result(timeout=3.0)

        store.on_get_object = None
        store.wait_in_get_object = None

        assert abort_res.status_code == 409
        assert abort_res.json()["error_code"] == "UPLOAD_CONFLICT"
        assert complete_res.status_code == 202
        assert store.objects[f"uploads/{u_complete_wins}/video.mp4"] == b"V" * 512
        assert len(launcher.started_minio) == 1

        # Case B: abort transitions to ABORTED first -> subsequent complete is rejected and creates no session
        u_abort_wins = _init_upload(client, total_bytes=512, chunk_size_bytes=512)
        assert client.put(f"/api/v1/uploads/{u_abort_wins}/parts/1", content=b"W" * 512).status_code == 200
        assert client.delete(f"/api/v1/uploads/{u_abort_wins}").status_code == 200
        late_complete = client.post(f"/api/v1/uploads/{u_abort_wins}/complete")
        assert late_complete.status_code == 409
        assert late_complete.json()["error_code"] == "UPLOAD_CONFLICT"
        assert not any(k.startswith(f"uploads/{u_abort_wins}/") for k in store.objects)

    with engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM sessions")).scalar_one() == 1


def test_cumulative_total_bytes_overflow_leaves_no_stray_minio_part(hardening_stack, tmp_path) -> None:
    engine, settings, store, _, build_app = hardening_stack
    app = build_app()

    with TestClient(app) as client:
        upload_id = _init_upload(client, total_bytes=500, chunk_size_bytes=400)
        assert client.put(f"/api/v1/uploads/{upload_id}/parts/1", content=b"A" * 400).status_code == 200

        # Part 2 is within chunk_size_bytes (400) but overflows declared total_bytes (400 + 200 > 500)
        overflow_res = client.put(f"/api/v1/uploads/{upload_id}/parts/2", content=b"B" * 200)
        assert overflow_res.status_code == 413
        assert overflow_res.json()["error_code"] == "UPLOAD_TOO_LARGE"
        assert f"uploads/{upload_id}/parts/video/00002" not in store.objects

        prog = client.get(f"/api/v1/uploads/{upload_id}").json()
        assert prog["bytes_received"] == 400
        assert prog["received_parts"] == [1]

    # Also verify post-upload commit rollback cleanup when a concurrent part shrinks remaining budget
    manager = UploadManager(settings=settings, db_engine=engine, s3_client=store)
    try:
        upload_uuid = UUID(upload_id)
        prepared_stale = manager.prepare_part_upload(upload_uuid, 2, "video")
        # Simulate another part update eating the budget before commit_staged_part_file executes
        with engine.begin() as conn:
            conn.execute(
                text("""
                    UPDATE upload_sessions
                    SET files_json = json_set(files_json, '$.parts.video."1"', 450),
                        bytes_received = 450
                    WHERE id = :id
                """),
                {"id": upload_id},
            )
        staged = tmp_path / "stale_part2.bin"
        staged.write_bytes(b"C" * 100)
        with pytest.raises(ApiError) as exc_info:
            manager.commit_staged_part_file(
                prepared_stale,
                staged,
                100,
                hashlib.md5(b"C" * 100).hexdigest(),
            )
        assert exc_info.value.problem.status == 413
        assert f"uploads/{upload_id}/parts/video/00002" not in store.objects
    finally:
        manager.close()
