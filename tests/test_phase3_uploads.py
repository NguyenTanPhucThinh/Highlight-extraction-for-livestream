"""Phase 3 blind TDD Red tests for Track A: chunked resumable uploads & MinIO replay."""

from __future__ import annotations

import hashlib
import json
import math
import threading
import time
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text

from serving.api.main import create_app
from serving.api.replay_manager import ReplayManager
from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements


class _BoundedStreamingBody(BytesIO):
    def read(self, size: int = -1) -> bytes:
        assert 0 < size <= 64 * 1024, f"Expected bounded chunk read <= 64 KiB, got {size}"
        return super().read(size)


class _ObjectStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.read_sizes: list[int] = []

    def head_bucket(self, *, Bucket: str) -> dict[str, str]:
        return {"Bucket": Bucket}

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, object]:
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        data = self.objects[Key]
        return {
            "ContentLength": len(data),
            "ETag": f'"{hashlib.md5(data).hexdigest()}"',
        }

    def put_object(self, *, Bucket: str, Key: str, Body: object, ContentType: str | None = None, **_kwargs: object):
        if isinstance(Body, str):
            raw = Body.encode("utf-8")
        elif isinstance(Body, (bytes, bytearray, memoryview)):
            raw = bytes(Body)
        elif hasattr(Body, "read"):
            raw = Body.read()
        else:
            raw = bytes(Body)
        self.objects[Key] = raw
        return {"ETag": f'"{hashlib.md5(raw).hexdigest()}"'}

    def get_object(self, *, Bucket: str, Key: str, Range: str | None = None) -> dict[str, object]:
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        data = self.objects[Key]
        if Range:
            start, end = map(int, Range.removeprefix("bytes=").split("-"))
            data = data[start : end + 1]
        body = _BoundedStreamingBody(data)
        return {"Body": body, "ContentLength": len(data)}

    def get_paginator(self, operation: str):
        assert operation == "list_objects_v2"
        return self

    def paginate(self, *, Bucket: str, Prefix: str):
        matching = [{"Key": key} for key in sorted(self.objects) if key.startswith(Prefix)]
        if matching:
            yield {"Contents": matching}
        else:
            yield {}

    def delete_objects(self, *, Bucket: str, Delete: dict[str, object]) -> dict[str, object]:
        for item in Delete["Objects"]:
            self.objects.pop(item["Key"], None)
        return {}


class _FakeReplayLauncher:
    def __init__(self) -> None:
        self.started_local: list[dict[str, object]] = []
        self.started_minio: list[dict[str, object]] = []
        self.stopped: list[str] = []
        self.closed = False

    def start_replay(self, **kwargs: object) -> None:
        self.started_local.append(kwargs)

    def start_minio_replay(self, **kwargs: object) -> None:
        self.started_minio.append(kwargs)

    def stop_replay(self, session_id: str) -> bool:
        self.stopped.append(session_id)
        return True

    def close(self) -> None:
        self.closed = True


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


@pytest.fixture
def upload_stack(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'phase3_uploads.sqlite'}")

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
        max_upload_bytes=1024 * 1024,
        upload_chunk_size_bytes=256 * 1024,
        upload_retention_hours=72,
    )
    store = _ObjectStore()
    launcher = _FakeReplayLauncher()

    def build_app(**overrides):
        overrides.setdefault("replay_launcher", launcher)
        overrides.setdefault("kafka_producer", _StubProducer())
        return create_app(
            settings,
            db_engine=engine,
            s3_client=store,
            public_s3_client=object(),
            sse_poll_interval_sec=0.02,
            **overrides,
        )

    yield engine, settings, store, launcher, replay_dir, build_app
    engine.dispose()


def _assert_problem(response, status: int, error_code: str) -> None:
    assert response.status_code == status
    assert response.headers["content-type"] == "application/problem+json"
    body = response.json()
    assert body["status"] == status
    assert body["error_code"] == error_code
    assert "Traceback" not in response.text


def _insert_channel(engine, unique_id: str = "upload_shop") -> str:
    cid = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO channels (id, unique_id, display_name, enabled, live_status, poll_interval_sec,
                                      created_at, updated_at)
                VALUES (:id, :uid, :name, 1, 'OFFLINE', 30, :at, :at)
            """),
            {"id": cid, "uid": unique_id, "name": f"Shop {unique_id}", "at": now_iso},
        )
    return cid


def _valid_init_payload(channel_id: str | None = None, **overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "channel_id": channel_id,
        "total_bytes": 1000,
        "chunk_size_bytes": 400,
        "files": {
            "video_filename": "live_recording.mp4",
            "events_filename": "events.jsonl",
            "transcript_filename": "transcript.json",
            "metadata_filename": "session.json",
        },
    }
    payload.update(overrides)
    return payload


# ===========================================================================
# AC 1: Upload Init - Happy Path
# ===========================================================================


def test_ac1_upload_init_creates_upload_session_and_returns_201(upload_stack) -> None:
    engine, settings, _, _, _, build_app = upload_stack
    channel_id = _insert_channel(engine)

    with TestClient(build_app()) as client:
        before = datetime.now(UTC)
        res = client.post("/api/v1/uploads/init", json=_valid_init_payload(channel_id=channel_id))
        after = datetime.now(UTC)

        assert res.status_code == 201
        body = res.json()
        upload_id = body["upload_id"]
        assert body["channel_id"] == channel_id
        assert body["status"] == "INITIATED"
        assert body["chunk_size_bytes"] == 400
        assert body["total_parts"] == math.ceil(1000 / 400)
        assert body["total_bytes"] == 1000
        assert body["bytes_received"] == 0
        assert body["minio_prefix"] == f"uploads/{upload_id}/"

        expires_at = datetime.fromisoformat(body["expires_at"].replace("Z", "+00:00"))
        expected_min = before + timedelta(hours=settings.upload_retention_hours) - timedelta(seconds=10)
        expected_max = after + timedelta(hours=settings.upload_retention_hours) + timedelta(seconds=10)
        assert expected_min <= expires_at <= expected_max

        with engine.connect() as conn:
            row = conn.execute(
                text("""
                    SELECT channel_id, status, bytes_received, total_bytes, minio_prefix, expires_at
                    FROM upload_sessions
                    WHERE id = :id
                """),
                {"id": upload_id},
            ).mappings().one()
            assert row["channel_id"] == channel_id
            assert row["status"] == "INITIATED"
            assert row["bytes_received"] == 0
            assert row["total_bytes"] == 1000
            assert row["minio_prefix"] == f"uploads/{upload_id}/"
            assert row["expires_at"] is not None

        # Also succeeds with null channel_id and .jsonl transcript filename
        no_chan_res = client.post(
            "/api/v1/uploads/init",
            json=_valid_init_payload(
                channel_id=None,
                total_bytes=800,
                chunk_size_bytes=400,
                files={
                    "video_filename": "exact_parts.mp4",
                    "events_filename": None,
                    "transcript_filename": "transcript.jsonl",
                    "metadata_filename": None,
                },
            ),
        )
        assert no_chan_res.status_code == 201
        assert no_chan_res.json()["channel_id"] is None
        assert no_chan_res.json()["total_parts"] == 2


# ===========================================================================
# AC 2: Upload Init - Isolated Rejections
# ===========================================================================


def test_ac2_upload_init_isolated_rejections(upload_stack) -> None:
    engine, settings, _, _, _, build_app = upload_stack
    channel_id = _insert_channel(engine)

    with TestClient(build_app()) as client:
        # 1. total_bytes > max_upload_bytes -> 413 UPLOAD_TOO_LARGE
        _assert_problem(
            client.post(
                "/api/v1/uploads/init",
                json=_valid_init_payload(channel_id=channel_id, total_bytes=settings.max_upload_bytes + 1),
            ),
            413,
            "UPLOAD_TOO_LARGE",
        )

        # 2. total_bytes <= 0 -> 422 VALIDATION_ERROR
        for bad_total in (0, -1):
            _assert_problem(
                client.post(
                    "/api/v1/uploads/init",
                    json=_valid_init_payload(channel_id=channel_id, total_bytes=bad_total),
                ),
                422,
                "VALIDATION_ERROR",
            )

        # 3. chunk_size_bytes > upload_chunk_size_bytes or <= 0 -> 422 VALIDATION_ERROR
        _assert_problem(
            client.post(
                "/api/v1/uploads/init",
                json=_valid_init_payload(
                    channel_id=channel_id,
                    chunk_size_bytes=settings.upload_chunk_size_bytes + 1,
                ),
            ),
            422,
            "VALIDATION_ERROR",
        )
        _assert_problem(
            client.post(
                "/api/v1/uploads/init",
                json=_valid_init_payload(channel_id=channel_id, chunk_size_bytes=0),
            ),
            422,
            "VALIDATION_ERROR",
        )

        # 4. Non-.mp4 video_filename -> 422 VALIDATION_ERROR
        for bad_video in ("recording.mov", "payload.exe", "no_extension"):
            _assert_problem(
                client.post(
                    "/api/v1/uploads/init",
                    json=_valid_init_payload(
                        channel_id=channel_id,
                        files={"video_filename": bad_video},
                    ),
                ),
                422,
                "VALIDATION_ERROR",
            )

        # 5. Invalid sidecar extensions (one invalid field per request) -> 422 VALIDATION_ERROR
        for field_name, bad_name in (
            ("events_filename", "events.txt"),
            ("transcript_filename", "transcript.txt"),
            ("metadata_filename", "session.yaml"),
        ):
            files = {"video_filename": "valid.mp4", field_name: bad_name}
            _assert_problem(
                client.post(
                    "/api/v1/uploads/init",
                    json=_valid_init_payload(channel_id=channel_id, files=files),
                ),
                422,
                "VALIDATION_ERROR",
            )

        # 6. Non-existent channel_id UUID -> 404 CHANNEL_NOT_FOUND
        _assert_problem(
            client.post(
                "/api/v1/uploads/init",
                json=_valid_init_payload(channel_id=str(uuid4())),
            ),
            404,
            "CHANNEL_NOT_FOUND",
        )

        with engine.connect() as conn:
            count = conn.execute(text("SELECT COUNT(*) FROM upload_sessions")).scalar_one()
            assert count == 0


# ===========================================================================
# AC 3 & AC 4: Chunk Upload, Idempotent Resume & Progress Inspection
# ===========================================================================


def test_ac3_ac4_chunk_upload_idempotent_resume_and_progress_inspection(upload_stack) -> None:
    engine, _, store, _, _, build_app = upload_stack
    channel_id = _insert_channel(engine)

    with TestClient(build_app()) as client:
        init_res = client.post(
            "/api/v1/uploads/init",
            json=_valid_init_payload(channel_id=channel_id, total_bytes=900, chunk_size_bytes=400),
        )
        assert init_res.status_code == 201
        upload_id = init_res.json()["upload_id"]

        part3_bytes = b"C" * 100
        part1_bytes = b"A" * 400
        events_bytes = b'{"type":"comment","ts":1}\n'

        # Upload part 3 first (out of order)
        res3 = client.put(
            f"/api/v1/uploads/{upload_id}/parts/3",
            content=part3_bytes,
            headers={"Content-Type": "application/octet-stream"},
        )
        assert res3.status_code == 200
        body3 = res3.json()
        assert body3["upload_id"] == upload_id
        assert body3["file_role"] == "video"
        assert body3["part_number"] == 3
        assert body3["part_bytes"] == 100
        assert body3["etag"] == hashlib.md5(part3_bytes).hexdigest()
        assert body3["bytes_received"] == 100
        assert body3["total_bytes"] == 900
        assert body3["status"] == "UPLOADING"
        assert store.objects[f"uploads/{upload_id}/parts/video/00003"] == part3_bytes

        # Upload part 1
        res1 = client.put(
            f"/api/v1/uploads/{upload_id}/parts/1?file_role=video",
            content=part1_bytes,
            headers={"Content-Type": "application/octet-stream"},
        )
        assert res1.status_code == 200
        assert res1.json()["bytes_received"] == 500
        assert store.objects[f"uploads/{upload_id}/parts/video/00001"] == part1_bytes

        # Idempotent re-upload of part 1 must not double-count bytes_received
        retry1 = client.put(
            f"/api/v1/uploads/{upload_id}/parts/1",
            content=part1_bytes,
            headers={"Content-Type": "application/octet-stream"},
        )
        assert retry1.status_code == 200
        assert retry1.json()["bytes_received"] == 500

        # Upload events sidecar
        ev_res = client.put(
            f"/api/v1/uploads/{upload_id}/parts/1?file_role=events",
            content=events_bytes,
            headers={"Content-Type": "application/octet-stream"},
        )
        assert ev_res.status_code == 200
        assert ev_res.json()["file_role"] == "events"
        assert ev_res.json()["part_bytes"] == len(events_bytes)
        assert store.objects[f"uploads/{upload_id}/parts/events/00001"] == events_bytes

        # AC 4: GET progress returns sorted received_parts and sidecars_received
        prog = client.get(f"/api/v1/uploads/{upload_id}")
        assert prog.status_code == 200
        prog_body = prog.json()
        assert prog_body["upload_id"] == upload_id
        assert prog_body["channel_id"] == channel_id
        assert prog_body["status"] == "UPLOADING"
        assert prog_body["received_parts"] == [1, 3]
        assert prog_body["sidecars_received"] == ["events"]
        assert prog_body["bytes_received"] == 500
        assert prog_body["total_bytes"] == 900
        assert prog_body["session_id"] is None
        assert prog_body["expires_at"] is not None

        # Isolated negative part checks
        _assert_problem(
            client.put(
                f"/api/v1/uploads/{upload_id}/parts/0",
                content=b"x",
                headers={"Content-Type": "application/octet-stream"},
            ),
            400,
            "INVALID_UPLOAD_PART",
        )
        _assert_problem(
            client.put(
                f"/api/v1/uploads/{upload_id}/parts/4",
                content=b"x",
                headers={"Content-Type": "application/octet-stream"},
            ),
            400,
            "INVALID_UPLOAD_PART",
        )
        _assert_problem(
            client.put(
                f"/api/v1/uploads/{upload_id}/parts/2?file_role=events",
                content=b"{}\n",
                headers={"Content-Type": "application/octet-stream"},
            ),
            400,
            "INVALID_UPLOAD_PART",
        )
        _assert_problem(
            client.put(
                f"/api/v1/uploads/{upload_id}/parts/2",
                content=b"",
                headers={"Content-Type": "application/octet-stream"},
            ),
            400,
            "INVALID_UPLOAD_PART",
        )
        oversized = client.put(
            f"/api/v1/uploads/{upload_id}/parts/2",
            content=b"B" * 401,
            headers={"Content-Type": "application/octet-stream"},
        )
        assert oversized.status_code in (400, 413)
        assert oversized.json()["error_code"] in ("INVALID_UPLOAD_PART", "UPLOAD_TOO_LARGE")

        _assert_problem(
            client.put(
                f"/api/v1/uploads/{upload_id}/parts/1?file_role=audio",
                content=b"x",
                headers={"Content-Type": "application/octet-stream"},
            ),
            422,
            "VALIDATION_ERROR",
        )
        _assert_problem(
            client.put(
                f"/api/v1/uploads/{uuid4()}/parts/1",
                content=b"x",
                headers={"Content-Type": "application/octet-stream"},
            ),
            404,
            "UPLOAD_NOT_FOUND",
        )
        _assert_problem(client.get(f"/api/v1/uploads/{uuid4()}"), 404, "UPLOAD_NOT_FOUND")


# ===========================================================================
# AC 5 & AC 6: Complete (Bounded Assembly, Incomplete 409, Expiry 410) & Abort
# ===========================================================================


def test_ac5_upload_complete_bounded_assembly_cleanup_and_replay_launch(upload_stack) -> None:
    engine, settings, store, launcher, _, build_app = upload_stack
    channel_id = _insert_channel(engine)
    # Use chunks > 64 KiB (80 KiB each, 160 KiB total) so StreamingBody enforces <= 64 KiB reads
    chunk1 = b"1" * (80 * 1024)
    chunk2 = b"2" * (80 * 1024)
    events_bytes = b'{"type":"comment","text":"99k"}\n'
    transcript_bytes = b'{"start_sec":0,"end_sec":5,"text":"chao shop"}\n'
    metadata_bytes = json.dumps({"room_id": "room_123"}).encode("utf-8")

    with TestClient(build_app()) as client:
        init_res = client.post(
            "/api/v1/uploads/init",
            json=_valid_init_payload(
                channel_id=channel_id,
                total_bytes=len(chunk1) + len(chunk2),
                chunk_size_bytes=80 * 1024,
                files={
                    "video_filename": "../dirty/Shop_Live_2026!.mp4",
                    "events_filename": "events.jsonl",
                    "transcript_filename": "transcript.jsonl",
                    "metadata_filename": "session.json",
                },
            ),
        )
        assert init_res.status_code == 201
        upload_id = init_res.json()["upload_id"]

        assert client.put(f"/api/v1/uploads/{upload_id}/parts/1", content=chunk1).status_code == 200
        # Missing part 2 -> 409 UPLOAD_INCOMPLETE and no session row created
        _assert_problem(client.post(f"/api/v1/uploads/{upload_id}/complete"), 409, "UPLOAD_INCOMPLETE")
        with engine.connect() as conn:
            assert conn.execute(text("SELECT COUNT(*) FROM sessions")).scalar_one() == 0

        # Upload remaining video part and sidecars
        assert client.put(f"/api/v1/uploads/{upload_id}/parts/2", content=chunk2).status_code == 200
        ev_put = client.put(f"/api/v1/uploads/{upload_id}/parts/1?file_role=events", content=events_bytes)
        assert ev_put.status_code == 200
        tr_put = client.put(f"/api/v1/uploads/{upload_id}/parts/1?file_role=transcript", content=transcript_bytes)
        assert tr_put.status_code == 200
        meta_put = client.put(f"/api/v1/uploads/{upload_id}/parts/1?file_role=metadata", content=metadata_bytes)
        assert meta_put.status_code == 200

        complete_res = client.post(f"/api/v1/uploads/{upload_id}/complete")
        assert complete_res.status_code == 202
        complete_body = complete_res.json()
        assert complete_body["upload_id"] == upload_id
        assert complete_body["status"] == "COMPLETED"
        session_id = complete_body["session_id"]
        assert session_id is not None

        # Assembled objects exist and staged parts were deleted
        assert store.objects[f"uploads/{upload_id}/video.mp4"] == chunk1 + chunk2
        assert store.objects[f"uploads/{upload_id}/events.jsonl"] == events_bytes
        assert store.objects[f"uploads/{upload_id}/transcript.jsonl"] == transcript_bytes
        assert store.objects[f"uploads/{upload_id}/session.json"] == metadata_bytes
        assert not any(k.startswith(f"uploads/{upload_id}/parts/") for k in store.objects)

        with engine.connect() as conn:
            sess = conn.execute(
                text("""
                    SELECT channel_id, source_mode, room_title, replay_source_ref
                    FROM sessions WHERE id = :sid
                """),
                {"sid": session_id},
            ).mappings().one()
            assert sess["channel_id"] == channel_id
            assert sess["source_mode"] == "replay"
            assert sess["replay_source_ref"] == f"s3://{settings.minio_bucket}/uploads/{upload_id}/"
            assert sess["room_title"]
            assert "/" not in sess["room_title"]
            assert ".." not in sess["room_title"]

            up_row = conn.execute(
                text("SELECT status, session_id FROM upload_sessions WHERE id = :uid"),
                {"uid": upload_id},
            ).mappings().one()
            assert up_row["status"] == "COMPLETED"
            assert up_row["session_id"] == session_id

        assert len(launcher.started_minio) == 1


def test_ac5_expired_upload_returns_410_and_marks_expired(upload_stack) -> None:
    engine, _, _, _, _, build_app = upload_stack

    with TestClient(build_app()) as client:
        r1 = client.post("/api/v1/uploads/init", json=_valid_init_payload(total_bytes=200, chunk_size_bytes=200))
        u1 = r1.json()["upload_id"]
        r2 = client.post("/api/v1/uploads/init", json=_valid_init_payload(total_bytes=200, chunk_size_bytes=200))
        u2 = r2.json()["upload_id"]

        past_iso = (datetime.now(UTC) - timedelta(minutes=10)).isoformat()
        with engine.begin() as conn:
            conn.execute(
                text("UPDATE upload_sessions SET expires_at = :exp WHERE id IN (:u1, :u2)"),
                {"exp": past_iso, "u1": u1, "u2": u2},
            )

        _assert_problem(client.put(f"/api/v1/uploads/{u1}/parts/1", content=b"x" * 200), 410, "UPLOAD_EXPIRED")
        _assert_problem(client.post(f"/api/v1/uploads/{u2}/complete"), 410, "UPLOAD_EXPIRED")

        with engine.connect() as conn:
            statuses = {
                row[0]: row[1]
                for row in conn.execute(
                    text("SELECT id, status FROM upload_sessions WHERE id IN (:u1, :u2)"),
                    {"u1": u1, "u2": u2},
                ).all()
            }
            assert statuses == {u1: "EXPIRED", u2: "EXPIRED"}


def test_ac6_upload_abort_deletes_staged_objects_and_rejects_completed(upload_stack) -> None:
    engine, _, store, _, _, build_app = upload_stack

    with TestClient(build_app()) as client:
        u_abort = client.post(
            "/api/v1/uploads/init",
            json=_valid_init_payload(total_bytes=400, chunk_size_bytes=200),
        ).json()["upload_id"]
        assert client.put(f"/api/v1/uploads/{u_abort}/parts/1", content=b"a" * 200).status_code == 200
        assert client.put(f"/api/v1/uploads/{u_abort}/parts/1?file_role=events", content=b"{}\n").status_code == 200

        aborted = client.delete(f"/api/v1/uploads/{u_abort}")
        assert aborted.status_code == 200
        assert aborted.json() == {"upload_id": u_abort, "status": "ABORTED", "deleted_objects": 2}
        assert not any(k.startswith(f"uploads/{u_abort}/") for k in store.objects)
        with engine.connect() as conn:
            assert (
                conn.execute(text("SELECT status FROM upload_sessions WHERE id = :id"), {"id": u_abort}).scalar_one()
                == "ABORTED"
            )

        # Completed upload cannot be aborted -> 409 and artifacts stay intact
        u_done = client.post(
            "/api/v1/uploads/init",
            json=_valid_init_payload(total_bytes=200, chunk_size_bytes=200),
        ).json()["upload_id"]
        assert client.put(f"/api/v1/uploads/{u_done}/parts/1", content=b"z" * 200).status_code == 200
        assert client.post(f"/api/v1/uploads/{u_done}/complete").status_code == 202

        conflict = client.delete(f"/api/v1/uploads/{u_done}")
        assert conflict.status_code == 409
        assert f"uploads/{u_done}/video.mp4" in store.objects

        _assert_problem(client.delete(f"/api/v1/uploads/{uuid4()}"), 404, "UPLOAD_NOT_FOUND")


# ===========================================================================
# AC 7: MinIO-Backed ReplayManager Worker, Temp Dir Cleanup & Legacy Parity
# ===========================================================================


def test_ac7_replay_manager_minio_success_failure_cleanup_and_legacy_replay(upload_stack, monkeypatch) -> None:
    engine, settings, store, _fake_launcher, replay_dir, build_app = upload_stack
    assert callable(getattr(ReplayManager, "start_minio_replay", None))

    observed_temp_dirs: list[Path] = []
    observed_videos: list[bytes] = []
    done_event = threading.Event()
    should_fail = {"value": False}

    class _StubRunner:
        def __init__(self, **_kwargs) -> None:
            pass

        def run(self, video_path: Path, *, events_path=None, session_json_path=None, **_kwargs) -> None:
            try:
                vpath = Path(video_path)
                observed_temp_dirs.append(vpath.parent)
                observed_videos.append(vpath.read_bytes())
                if events_path is not None:
                    assert Path(events_path).exists()
                if session_json_path is not None:
                    assert Path(session_json_path).exists()
                if should_fail["value"]:
                    raise RuntimeError("runner crashed in minio replay")
            finally:
                done_event.set()

    monkeypatch.setattr("serving.api.replay_manager.LiveReplayRunner", _StubRunner)

    real_manager = ReplayManager(
        settings=settings,
        db_engine=engine,
        s3_client=store,
        kafka_producer=_StubProducer(),
    )

    try:
        with TestClient(build_app(replay_launcher=real_manager)) as client:
            # 1. Success path
            u_ok = client.post(
                "/api/v1/uploads/init",
                json=_valid_init_payload(total_bytes=128, chunk_size_bytes=128),
            ).json()["upload_id"]
            assert client.put(f"/api/v1/uploads/{u_ok}/parts/1", content=b"M" * 128).status_code == 200
            assert (
                client.put(f"/api/v1/uploads/{u_ok}/parts/1?file_role=events", content=b'{"t":1}\n').status_code
                == 200
            )
            ok_complete = client.post(f"/api/v1/uploads/{u_ok}/complete")
            assert ok_complete.status_code == 202
            assert done_event.wait(timeout=3.0)
            # Wait briefly for finally temp-dir cleanup after runner exits
            deadline = time.monotonic() + 2.0
            while observed_temp_dirs[0].exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            assert not observed_temp_dirs[0].exists()
            assert observed_videos[0] == b"M" * 128

            # 2. Failure path marks session FAILED and still cleans up temp dir
            done_event.clear()
            should_fail["value"] = True
            u_fail = client.post(
                "/api/v1/uploads/init",
                json=_valid_init_payload(total_bytes=64, chunk_size_bytes=64),
            ).json()["upload_id"]
            assert client.put(f"/api/v1/uploads/{u_fail}/parts/1", content=b"F" * 64).status_code == 200
            fail_complete = client.post(f"/api/v1/uploads/{u_fail}/complete")
            assert fail_complete.status_code == 202
            fail_sid = fail_complete.json()["session_id"]
            assert done_event.wait(timeout=3.0)

            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                with engine.connect() as conn:
                    row = conn.execute(
                        text("SELECT status, error_message FROM sessions WHERE id = :sid"),
                        {"sid": fail_sid},
                    ).mappings().one()
                if row["status"] == "FAILED" and not observed_temp_dirs[1].exists():
                    break
                time.sleep(0.02)
            assert row["status"] == "FAILED"
            assert row["error_message"]
            assert not observed_temp_dirs[1].exists()
    finally:
        real_manager.close()

    # Legacy POST /api/v1/sessions/replay parity remains intact
    fixture_dir = replay_dir / "legacy_fixture"
    fixture_dir.mkdir()
    (fixture_dir / "video.mp4").write_bytes(b"legacy-mp4")
    with TestClient(build_app()) as client:
        legacy = client.post("/api/v1/sessions/replay", json={"source_path": "legacy_fixture", "speed": "2x"})
        assert legacy.status_code == 202
        assert legacy.json()["source_mode"] == "replay"
        assert legacy.json()["replay_source_ref"] == "legacy_fixture/video.mp4"


def test_upload_manager_cleanup_expired_uploads_removes_expired_objects(upload_stack) -> None:
    from serving.api.upload_manager import UploadManager

    engine, settings, store, _, _, _ = upload_stack
    manager = UploadManager(settings=settings, db_engine=engine, s3_client=store)
    try:
        upload_id = str(uuid4())
        past_iso = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
        with engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO upload_sessions (
                        id, status, files_json, bytes_received, total_bytes, minio_prefix, expires_at
                    ) VALUES (
                        :id, 'UPLOADING', '{}', 10, 100, :prefix, :exp
                    )
                """),
                {"id": upload_id, "prefix": f"uploads/{upload_id}/", "exp": past_iso},
            )
        store.objects[f"uploads/{upload_id}/parts/video/00001"] = b"0123456789"
        cleaned = manager.cleanup_expired_uploads()
        assert cleaned >= 1
        assert f"uploads/{upload_id}/parts/video/00001" not in store.objects
        with engine.connect() as conn:
            assert (
                conn.execute(text("SELECT status FROM upload_sessions WHERE id = :id"), {"id": upload_id}).scalar_one()
                == "EXPIRED"
            )
    finally:
        manager.close()
