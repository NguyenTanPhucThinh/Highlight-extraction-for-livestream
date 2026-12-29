"""Comprehensive v2 FastAPI endpoint, SSE relay, replay, clip, and telemetry tests."""

from __future__ import annotations

import asyncio
import json
import subprocess
import threading
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from queue import Empty, Queue
from uuid import uuid4

import httpx
import pytest
from botocore.exceptions import ClientError
from confluent_kafka import KafkaException
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text
from sqlalchemy.exc import OperationalError

from serving.api import sse
from serving.api.main import create_app
from serving.api.replay_manager import ReplayManager
from serving.common.config import Settings
from serving.common.db import PIPELINE_METRIC_STAGES
from serving.common.events import ClipCutEvent, ClipsReadyEvent, HighlightSeedEvent, make_highlight_id, make_seed_id

VIDEO = b"0123456789"
JPEG_BYTES = b"\xff\xd8\xff\xe0MOCKJPEG\xff\xd9"
DEPENDENCIES = ("postgres", "minio", "kafka", "model_service", "encoder", "model2", "expansion")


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

    def head_bucket(self, *, Bucket):
        if self.unavailable:
            raise OSError("bucket unavailable")
        return {"Bucket": Bucket}

    def head_object(self, *, Bucket, Key):
        if self.unavailable:
            raise OSError("private storage details")
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentLength": len(self.objects[Key])}

    def put_object(self, *, Bucket, Key, Body, ContentType=None, **_kwargs):
        self.objects[Key] = Body.encode("utf-8") if isinstance(Body, str) else bytes(Body)
        return {"ETag": '"mock"'}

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


class FakeReplayLauncher:
    def __init__(self):
        self.started = []
        self.stopped = []
        self.closed = False
        self.fail_start = False

    def start_replay(self, **kwargs):
        if self.fail_start:
            raise RuntimeError("private launcher failure")
        self.started.append(kwargs)

    def stop_replay(self, session_id):
        self.stopped.append(session_id)
        return True

    def close(self):
        self.closed = True


@pytest.fixture
def stack(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'api.sqlite'}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    schema = (Path(__file__).parents[1] / "serving/db/schema.sql").read_text(encoding="utf-8")
    schema = (
        schema.replace('CREATE EXTENSION IF NOT EXISTS "pgcrypto";', "")
        .replace(" DEFAULT gen_random_uuid()", "")
        .replace("DEFAULT NOW()", "DEFAULT CURRENT_TIMESTAMP")
        .replace("'{}'::jsonb", "'{}'")
        .replace("BIGSERIAL PRIMARY KEY", "INTEGER PRIMARY KEY")
    )
    with engine.begin() as connection:
        for statement in schema.split(";"):
            if statement.strip():
                connection.execute(text(statement))
    replay_dir = tmp_path / "replay_data"
    replay_dir.mkdir()
    settings = Settings(
        _env_file=None,
        cors_origins="https://workspace.example",
        replay_data_dir=str(replay_dir),
    )
    store = ObjectStore()
    launcher = FakeReplayLauncher()

    def app(**overrides):
        overrides.setdefault("replay_launcher", launcher)
        return create_app(
            settings,
            db_engine=engine,
            s3_client=store,
            public_s3_client=object(),
            kafka_producer=object(),
            sse_poll_interval_sec=0.02,
            **overrides,
        )

    yield engine, settings, store, launcher, replay_dir, app
    engine.dispose()


def insert_channel(engine, unique_id="shop_live", *, enabled=True, live_status="OFFLINE", days_ago=0):
    channel_id = str(uuid4())
    timestamp = (datetime.now(UTC) - timedelta(days=days_ago, seconds=5)).isoformat()
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO channels (id, unique_id, display_name, enabled, live_status, poll_interval_sec,
                                      created_at, updated_at)
                VALUES (:id, :unique_id, :display_name, :enabled, :live_status, 30, :at, :at)
            """),
            {
                "id": channel_id,
                "unique_id": unique_id,
                "display_name": f"Shop {unique_id}",
                "enabled": enabled,
                "live_status": live_status,
                "at": timestamp,
            },
        )
    return channel_id


def insert_session(engine, *, channel_id=None, source_mode="replay", status="STREAMING",
                   ws_status="REPLAY", days_ago=0, processed_minutes=1.5):
    session_id = str(uuid4())
    timestamp = (datetime.now(UTC) - timedelta(days=days_ago, seconds=5)).isoformat()
    completed = timestamp if status in ("READY", "PARTIAL", "FAILED") else None
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO sessions (id, channel_id, source_mode, replay_source_ref, replay_speed,
                                      status, ws_status, total_segments, processed_segments, processed_minutes,
                                      duration_sec, highlights_finalized, started_at, updated_at, completed_at)
                VALUES (:id, :channel_id, :source_mode, 'fixture/video.mp4', 4.0,
                        :status, :ws_status, 4, 2, :processed_minutes,
                        180.0, :finalized, :at, :at, :completed)
            """),
            {
                "id": session_id,
                "channel_id": channel_id,
                "source_mode": source_mode,
                "status": status,
                "ws_status": ws_status,
                "processed_minutes": processed_minutes,
                "finalized": status in ("FINALIZING", "READY", "PARTIAL"),
                "at": timestamp,
                "completed": completed,
            },
        )
    return session_id


def insert_frame_5s(engine, session_id, frame_index, *, score=0.4, is_positive=False):
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO timeline_frames_5s (
                    session_id, frame_index, segment_index, start_sec, end_sec,
                    frames_tar_uri, frame_entry, comments_count, sales_keywords_count,
                    likes_count, viewer_count, model2_score, is_positive
                )
                VALUES (
                    :session_id, :frame_index, :seg_idx, :start_sec, :end_sec,
                    :tar_uri, :frame_entry, 12, 3, 45, 320, :score, :is_positive
                )
            """),
            {
                "session_id": session_id,
                "frame_index": frame_index,
                "seg_idx": frame_index // 2,
                "start_sec": frame_index * 5.0,
                "end_sec": (frame_index + 1) * 5.0,
                "tar_uri": f"s3://highlight-lake/sessions/{session_id}/frames/seg_00000_frames.tar",
                "frame_entry": f"frame_{frame_index:06d}.jpg",
                "score": score,
                "is_positive": is_positive,
            },
        )


def insert_seed(engine, session_id, run_start_frame=10, seed_frame=14, status="EXPANDED"):
    seed_id = make_seed_id(session_id, run_start_frame, seed_frame)
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO highlight_seeds (
                    id, session_id, run_start_frame, run_end_frame, seed_frame,
                    seed_sec, run_frame_count, confidence, model_version, status
                )
                VALUES (
                    :id, :session_id, :run_start_frame, :seed_frame, :seed_frame,
                    :seed_sec, :run_frame_count, 0.88, 'model2-v1-mock', :status
                )
            """),
            {
                "id": seed_id,
                "session_id": session_id,
                "run_start_frame": run_start_frame,
                "seed_frame": seed_frame,
                "seed_sec": seed_frame * 5.0,
                "run_frame_count": seed_frame - run_start_frame + 1,
                "status": status,
            },
        )
    return seed_id


def insert_highlight(engine, session_id, start, end, confidence, *, seed_id=None, batch_seq=0, mode="learned"):
    highlight_id = make_highlight_id(session_id, start, end)
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO highlights (
                    id, session_id, batch_seq, source_seed_id, start_sec, end_sec,
                    confidence, expansion_mode, head_version
                )
                VALUES (
                    :id, :session_id, :batch_seq, :seed_id, :start, :end,
                    :confidence, :mode, 'head-v1'
                )
            """),
            {
                "id": highlight_id,
                "session_id": session_id,
                "batch_seq": batch_seq,
                "seed_id": seed_id,
                "start": start,
                "end": end,
                "confidence": confidence,
                "mode": mode,
            },
        )
    return highlight_id


def insert_clip(
    engine,
    settings,
    store,
    session_id,
    highlight_id,
    *,
    cut_status="READY",
    vlm_status="PENDING",
    product_name=None,
    price_text=None,
    promo_text=None,
    with_product_image=False,
):
    clip_id = str(uuid4())
    video_key = f"clips/{session_id}/{highlight_id}.mp4"
    img_key = f"clips/{session_id}/{highlight_id}_product.jpg"
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO clips (
                    id, session_id, highlight_id, cut_status, cut_error, clip_minio_uri,
                    cut_mode, actual_start_sec, actual_end_sec, duration_sec, file_size_bytes,
                    cut_latency_ms, vlm_status, product_name, price_text, promo_text,
                    product_confidence, product_image_uri, best_frame_index, vlm_model, vlm_latency_ms
                )
                VALUES (
                    :id, :session_id, :highlight_id, :cut_status, :cut_error, :video_uri,
                    :cut_mode, :actual_start, :actual_end, :duration, :size_bytes,
                    :cut_latency, :vlm_status, :product_name, :price_text, :promo_text,
                    :prod_conf, :img_uri, :best_frame, :vlm_model, :vlm_latency
                )
            """),
            {
                "id": clip_id,
                "session_id": session_id,
                "highlight_id": highlight_id,
                "cut_status": cut_status,
                "cut_error": "CutTimeoutError" if cut_status == "FAILED" else None,
                "video_uri": None if cut_status == "FAILED" else f"s3://{settings.minio_bucket}/{video_key}",
                "cut_mode": None if cut_status == "FAILED" else "stream_copy",
                "actual_start": None if cut_status == "FAILED" else 10.0,
                "actual_end": None if cut_status == "FAILED" else 40.0,
                "duration": None if cut_status == "FAILED" else 30.0,
                "size_bytes": None if cut_status == "FAILED" else len(VIDEO),
                "cut_latency": None if cut_status == "FAILED" else 42,
                "vlm_status": vlm_status,
                "product_name": product_name,
                "price_text": price_text,
                "promo_text": promo_text,
                "prod_conf": 0.94 if vlm_status == "READY" else None,
                "img_uri": f"s3://{settings.minio_bucket}/{img_key}" if with_product_image else None,
                "best_frame": 14 if vlm_status == "READY" else None,
                "vlm_model": "mock-vlm" if vlm_status == "READY" else None,
                "vlm_latency": 120 if vlm_status == "READY" else None,
            },
        )
    if cut_status == "READY":
        store.objects[video_key] = VIDEO
    if with_product_image:
        store.objects[img_key] = JPEG_BYTES
    return clip_id


def assert_problem(response, status, code):
    assert response.status_code == status
    assert response.headers["content-type"] == "application/problem+json"
    assert set(response.json()) == {"type", "title", "detail", "status", "error_code"}
    assert response.json()["status"] == status
    assert response.json()["error_code"] == code
    assert "private" not in response.text and "Traceback" not in response.text


def test_liveness_and_detailed_health_probes_model_subcomponents(stack, monkeypatch):
    _, settings, store, _, _, app = stack

    class _Admin:
        def __init__(self, _cfg):
            pass

        def list_topics(self, timeout=1):
            return {"timeout": timeout}

    monkeypatch.setattr("serving.api.routes.health.AdminClient", _Admin)

    model_payload = {
        "status": "ok",
        "models": {
            "encoder": {"status": "ok", "model_version": "siglip-v1", "mode": "mock"},
            "model2": {"status": "ok", "model_version": "model2-v1", "mode": "onnx"},
            "expansion": {"status": "ok", "model_version": "head-v1", "mode": "learned"},
        },
    }
    monkeypatch.setattr(
        "serving.api.routes.health.httpx.get",
        lambda url, timeout=1.0: httpx.Response(200, json=model_payload),
    )

    with TestClient(app(health_checker=None)) as client:
        assert client.get("/health").json() == {"status": "ok"}
        healthy = client.get("/api/v1/health")
        assert healthy.status_code == 200
        body = healthy.json()
        assert body["status"] == "ok"
        assert set(body["dependencies"]) == set(DEPENDENCIES)
        assert body["dependencies"]["model2"]["mode"] == "onnx"
        assert body["dependencies"]["model2"]["model_version"] == "model2-v1"
        assert body["dependencies"]["expansion"]["mode"] == "learned"

    # Single-fault degradation: expansion fails inside model_service while others remain ok
    degraded_payload = {
        "status": "error",
        "models": {
            "encoder": {"status": "ok", "model_version": "siglip-v1", "mode": "mock"},
            "model2": {"status": "ok", "model_version": "model2-v1", "mode": "onnx"},
            "expansion": {"status": "error", "model_version": "unavailable", "mode": "learned"},
        },
    }
    monkeypatch.setattr(
        "serving.api.routes.health.httpx.get",
        lambda url, timeout=1.0: httpx.Response(503, json=degraded_payload),
    )
    with TestClient(app(health_checker=None)) as client:
        degraded = client.get("/api/v1/health").json()
        assert degraded["status"] == "degraded"
        assert degraded["dependencies"]["model_service"]["status"] == "error"
        assert degraded["dependencies"]["encoder"]["status"] == "ok"
        assert degraded["dependencies"]["expansion"]["status"] == "error"

    # MinIO failure degrades overall status without touching model checks
    store.unavailable = True
    monkeypatch.setattr(
        "serving.api.routes.health.httpx.get",
        lambda url, timeout=1.0: httpx.Response(200, json=model_payload),
    )
    with TestClient(app(health_checker=None)) as client:
        minio_down = client.get("/api/v1/health").json()
        assert minio_down["status"] == "degraded"
        assert minio_down["dependencies"]["minio"]["status"] == "error"
        assert minio_down["dependencies"]["postgres"]["status"] == "ok"


def test_channels_crud_normalization_patch_and_cors(stack):
    _, _, _, _, _, app = stack
    with TestClient(app()) as client:
        # Create via @handle and URL
        created = client.post(
            "/api/v1/channels",
            json={"unique_id": "@Shop_Live", "display_name": "Main Shop", "poll_interval_sec": 15},
        )
        assert created.status_code == 201
        first = created.json()
        assert first["unique_id"] == "shop_live"
        assert first["display_name"] == "Main Shop"
        assert first["live_status"] == "OFFLINE"
        assert first["enabled"] is True

        second = client.post(
            "/api/v1/channels",
            json={"unique_id": "https://www.tiktok.com/@Flash_Sale/live"},
        )
        assert second.status_code == 201
        assert second.json()["unique_id"] == "flash_sale"

        # Ordered newest first
        listed = client.get("/api/v1/channels").json()
        assert [row["unique_id"] for row in listed] == ["flash_sale", "shop_live"]

        # Duplicate normalized handle -> 409
        dup = client.post("/api/v1/channels", json={"unique_id": "https://tiktok.com/@shop_live"})
        assert_problem(dup, 409, "CHANNEL_ALREADY_EXISTS")

        # Invalid handles -> 422
        for bad in ("bad handle!", "https://example.com/@shop_live", "../etc/passwd", ""):
            assert_problem(client.post("/api/v1/channels", json={"unique_id": bad}), 422, "VALIDATION_ERROR")

        # PATCH updates enabled, display_name, poll_interval_sec
        channel_id = first["channel_id"]
        patched = client.patch(
            f"/api/v1/channels/{channel_id}",
            json={"enabled": False, "display_name": "Paused Shop", "poll_interval_sec": 45},
        )
        assert patched.status_code == 200
        assert patched.json()["enabled"] is False
        assert patched.json()["display_name"] == "Paused Shop"
        assert patched.json()["poll_interval_sec"] == 45

        assert_problem(
            client.patch(f"/api/v1/channels/{channel_id}", json={"poll_interval_sec": 4}),
            422,
            "VALIDATION_ERROR",
        )
        assert_problem(client.patch(f"/api/v1/channels/{uuid4()}", json={"enabled": True}), 404, "CHANNEL_NOT_FOUND")

        # CORS allows PATCH
        preflight = client.options(
            f"/api/v1/channels/{channel_id}",
            headers={
                "Origin": "https://workspace.example",
                "Access-Control-Request-Method": "PATCH",
                "Access-Control-Request-Headers": "Content-Type",
            },
        )
        assert preflight.status_code == 200
        assert "PATCH" in preflight.headers["access-control-allow-methods"].split(", ")

        # DELETE
        deleted = client.delete(f"/api/v1/channels/{channel_id}")
        assert deleted.status_code == 200
        assert deleted.json() == {"channel_id": channel_id, "deleted": True}
        assert_problem(client.delete(f"/api/v1/channels/{channel_id}"), 404, "CHANNEL_NOT_FOUND")


def test_sessions_list_detail_two_phase_clips_failed_cut_and_delete(stack):
    engine, settings, store, _, _, app = stack
    channel_id = insert_channel(engine, "alpha_shop", live_status="RECORDING")
    old = insert_session(
        engine, channel_id=channel_id, source_mode="live", status="READY", ws_status="CONNECTED", days_ago=1
    )
    active = insert_session(engine, channel_id=channel_id, source_mode="replay", status="STREAMING", ws_status="REPLAY")
    failed = insert_session(engine, source_mode="replay", status="FAILED", ws_status="REPLAY", days_ago=2)

    insert_frame_5s(engine, active, 0, score=0.2, is_positive=False)
    insert_frame_5s(engine, active, 1, score=0.9, is_positive=True)
    seed_id = insert_seed(engine, active, run_start_frame=1, seed_frame=1)

    low_hl = insert_highlight(engine, active, 5.0, 30.0, 0.6, seed_id=seed_id, mode="fixed")
    late_hl = insert_highlight(engine, active, 80.0, 110.0, 0.9, seed_id=seed_id, mode="learned")
    early_hl = insert_highlight(engine, active, 10.0, 40.0, 0.9, seed_id=seed_id, mode="learned")

    ready_clip = insert_clip(
        engine, settings, store, active, early_hl,
        cut_status="READY", vlm_status="READY",
        product_name="Ao thun cotton", price_text="99.000d", promo_text="Freeship",
        with_product_image=True,
    )
    pending_clip = insert_clip(
        engine, settings, store, active, late_hl,
        cut_status="READY", vlm_status="PENDING",
    )
    failed_clip = insert_clip(
        engine, settings, store, active, low_hl,
        cut_status="FAILED", vlm_status="FAILED",
    )

    for ns in ("sessions", "features", "clips"):
        store.objects[f"{ns}/{active}/extra"] = b"item"
    store.objects[f"sessions/{old}/keep.ts"] = b"untouched"
    store.objects[f"clips/{failed}/orphan.mp4"] = b"item"

    with TestClient(app()) as client:
        listed = client.get("/api/v1/sessions").json()
        assert [row["session_id"] for row in listed] == [active, old, failed]
        assert listed[0]["unique_id"] == "alpha_shop"
        assert listed[0]["processed_minutes"] == 1.5
        assert listed[0]["seed_count"] == 1
        assert listed[0]["clip_count"] == 3

        assert [r["session_id"] for r in client.get("/api/v1/sessions?status=READY&limit=1").json()] == [old]

        detail = client.get(f"/api/v1/sessions/{active}").json()
        assert [f["frame_index"] for f in detail["frames_5s"]] == [0, 1]
        assert len(detail["seeds"]) == 1 and detail["seeds"][0]["seed_id"] == seed_id
        assert [(h["rank"], h["highlight_id"]) for h in detail["highlights"]] == [
            (1, early_hl), (2, late_hl), (3, low_hl),
        ]

        c1, c2, c3 = (h["clip"] for h in detail["highlights"])
        assert c1["clip_id"] == ready_clip
        assert c1["stream_url"] == f"/api/v1/clips/{ready_clip}/stream"
        assert c1["product"] == {
            "product_name": "Ao thun cotton",
            "price_text": "99.000d",
            "promo_text": "Freeship",
            "product_confidence": 0.94,
            "best_frame_index": 14,
            "image_url": f"/api/v1/clips/{ready_clip}/product-image",
        }
        assert c2["clip_id"] == pending_clip
        assert c2["vlm_status"] == "PENDING"
        assert c2["stream_url"] == f"/api/v1/clips/{pending_clip}/stream"
        assert c2["product"] is None

        assert c3["clip_id"] == failed_clip
        assert c3["cut_status"] == "FAILED"
        assert c3["stream_url"] is None
        assert c3["download_url"] is None
        assert c3["product"] is None

        # Active session cannot be deleted
        assert_problem(client.delete(f"/api/v1/sessions/{active}"), 409, "SESSION_ACTIVE_CONFLICT")

        # Mark PARTIAL -> delete succeeds and removes MinIO objects
        with engine.begin() as connection:
            connection.execute(text("UPDATE sessions SET status = 'PARTIAL' WHERE id = :id"), {"id": active})

        store.unavailable = True
        assert_problem(client.delete(f"/api/v1/sessions/{active}"), 503, "STORAGE_UNAVAILABLE")
        store.unavailable = False

        deleted = client.delete(f"/api/v1/sessions/{active}")
        assert deleted.status_code == 200
        assert deleted.json() == {"session_id": active, "deleted": True, "deleted_objects": 6}
        assert_problem(client.get(f"/api/v1/sessions/{active}"), 404, "SESSION_NOT_FOUND")
        assert list(store.objects) == [f"sessions/{old}/keep.ts", f"clips/{failed}/orphan.mp4"]


def test_replay_launch_path_confinement_and_stop(stack):
    engine, _, _, launcher, replay_dir, app = stack
    fixture_dir = replay_dir / "shop_fixture"
    fixture_dir.mkdir()
    video = fixture_dir / "video.mp4"
    events = fixture_dir / "events.jsonl"
    video.write_bytes(b"fake-mp4")
    events.write_text('{"type": "comment"}\n', encoding="utf-8")

    with TestClient(app()) as client:
        # Path traversal outside REPLAY_DATA_DIR -> 400 INVALID_REPLAY_PATH
        assert_problem(
            client.post("/api/v1/sessions/replay", json={"source_path": "../secret.mp4", "speed": "max"}),
            400,
            "INVALID_REPLAY_PATH",
        )
        assert_problem(
            client.post(
                "/api/v1/sessions/replay",
                json={"source_path": "shop_fixture/video.mp4", "events_path": "/etc/passwd"},
            ),
            400,
            "INVALID_REPLAY_PATH",
        )

        # Missing file inside REPLAY_DATA_DIR -> 404 REPLAY_SOURCE_NOT_FOUND
        assert_problem(
            client.post("/api/v1/sessions/replay", json={"source_path": "missing_dir/video.mp4"}),
            404,
            "REPLAY_SOURCE_NOT_FOUND",
        )

        # Fixture directory auto-discovers video.mp4 + events.jsonl -> 202
        launched = client.post(
            "/api/v1/sessions/replay",
            json={"source_path": "shop_fixture", "speed": "4x"},
        )
        assert launched.status_code == 202
        body = launched.json()
        session_id = body["session_id"]
        assert body["source_mode"] == "replay"
        assert body["replay_source_ref"] == "shop_fixture/video.mp4"
        assert body["replay_speed"] == 4.0
        assert body["status"] == "RECORDING"
        assert body["ws_status"] == "REPLAY"
        assert len(launcher.started) == 1
        assert launcher.started[0]["events_path"] == str(events.resolve())

        # Stop active session -> 200 FINALIZING and signals replay_launcher
        stopped = client.post(f"/api/v1/sessions/{session_id}/stop")
        assert stopped.status_code == 200
        assert stopped.json() == {"session_id": session_id, "status": "FINALIZING", "stopped": True}
        assert launcher.stopped == [session_id]

        # Stopping non-active session -> 409 SESSION_NOT_ACTIVE
        assert_problem(client.post(f"/api/v1/sessions/{session_id}/stop"), 409, "SESSION_NOT_ACTIVE")
        assert_problem(client.post(f"/api/v1/sessions/{uuid4()}/stop"), 404, "SESSION_NOT_FOUND")

        # Mark launcher failed -> 503 REPLAY_UNAVAILABLE and session marked FAILED
        launcher.fail_start = True
        failed_launch = client.post("/api/v1/sessions/replay", json={"source_path": "shop_fixture/video.mp4"})
        assert_problem(failed_launch, 503, "REPLAY_UNAVAILABLE")


def test_replay_manager_stop_event_stops_real_runner(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'rm.sqlite'}")
    schema = (Path(__file__).parents[1] / "serving/db/schema.sql").read_text(encoding="utf-8")
    schema = (
        schema.replace('CREATE EXTENSION IF NOT EXISTS "pgcrypto";', "")
        .replace(" DEFAULT gen_random_uuid()", "")
        .replace("DEFAULT NOW()", "DEFAULT CURRENT_TIMESTAMP")
        .replace("'{}'::jsonb", "'{}'")
        .replace("BIGSERIAL PRIMARY KEY", "INTEGER PRIMARY KEY")
    )
    with engine.begin() as connection:
        for statement in schema.split(";"):
            if statement.strip():
                connection.execute(text(statement))
    settings = Settings(_env_file=None, replay_data_dir=str(tmp_path))
    video = tmp_path / "demo.mp4"
    video.write_bytes(b"mp4")
    called = threading.Event()
    stopped_cleanly = threading.Event()

    class StubRunner:
        def __init__(self, **_kwargs):
            pass

        def run(self, _video_path, *, stop_event=None, **_kwargs):
            called.set()
            assert stop_event is not None
            assert stop_event.wait(timeout=3)
            stopped_cleanly.set()

    monkeypatch.setattr("serving.api.replay_manager.LiveReplayRunner", StubRunner)
    manager = ReplayManager(settings=settings, db_engine=engine, s3_client=ObjectStore(), kafka_producer=object())
    session_id = str(uuid4())
    try:
        manager.start_replay(
            session_id=session_id,
            source_path=str(video),
            events_path=None,
            session_json_path=None,
            speed="1x",
            channel_id=None,
        )
        assert called.wait(timeout=3)
        assert manager.stop_replay(session_id) is True
        assert stopped_cleanly.wait(timeout=3)
    finally:
        manager.close()
        engine.dispose()


def test_finalizing_session_preserves_status_and_records_segment_zero_telemetry(tmp_path):
    from serving.collector.recorder import RollingSegmentRecorder, finish_session

    engine = create_engine(f"sqlite:///{tmp_path / 'finalizing.sqlite'}")

    @event.listens_for(engine, "connect")
    def configure(dbapi_conn, _record):
        dbapi_conn.execute("PRAGMA foreign_keys=ON")
        dbapi_conn.create_function("NOW", 0, lambda: datetime.now(UTC).isoformat())
        dbapi_conn.create_function("GREATEST", 2, max)

    schema = (Path(__file__).parents[1] / "serving/db/schema.sql").read_text(encoding="utf-8")
    schema = (
        schema.replace('CREATE EXTENSION IF NOT EXISTS "pgcrypto";', "")
        .replace(" DEFAULT gen_random_uuid()", "")
        .replace("DEFAULT NOW()", "DEFAULT CURRENT_TIMESTAMP")
        .replace("'{}'::jsonb", "'{}'")
        .replace("BIGSERIAL PRIMARY KEY", "INTEGER PRIMARY KEY")
    )
    with engine.begin() as connection:
        for statement in schema.split(";"):
            if statement.strip():
                connection.execute(text(statement))

    ts_path = tmp_path / "seg_00000.ts"
    subprocess.run(
        [
            "ffmpeg", "-hide_banner", "-nostdin", "-v", "error", "-y",
            "-f", "lavfi", "-i", "testsrc2=size=64x64:rate=12",
            "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=16000",
            "-t", "2", "-c:v", "libx264", "-c:a", "aac", "-f", "mpegts", str(ts_path),
        ],
        check=True,
        timeout=30,
    )

    class StubProducer:
        def __init__(self):
            self.messages = []

        def produce(self, topic, *, key=None, value=None, on_delivery=None, **_kwargs):
            self.messages.append((topic, key, value))
            if on_delivery is not None:
                on_delivery(None, None)

        def poll(self, _timeout=0):
            return 0

        def flush(self, _timeout=15.0):
            return 0

    settings = Settings(_env_file=None, replay_data_dir=str(tmp_path))
    store = ObjectStore()
    launcher = FakeReplayLauncher()
    app = create_app(
        settings,
        db_engine=engine,
        s3_client=store,
        public_s3_client=object(),
        kafka_producer=object(),
        replay_launcher=launcher,
    )
    session_id = str(uuid4())
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO sessions (id, source_mode, replay_source_ref, replay_speed,
                                      status, ws_status, total_segments, duration_sec, started_at, updated_at)
                VALUES (:id, 'replay', 'fixture/video.mp4', 4.0,
                        'RECORDING', 'REPLAY', 0, NULL, :at, :at)
            """),
            {"id": session_id, "at": datetime.now(UTC).isoformat()},
        )
    try:
        with TestClient(app) as client:
            stopped = client.post(f"/api/v1/sessions/{session_id}/stop")
            assert stopped.status_code == 200
            assert stopped.json()["status"] == "FINALIZING"

            recorder = RollingSegmentRecorder(
                session_id=session_id,
                source_mode="replay",
                settings=settings,
                recording_started_at=datetime.now(UTC).isoformat(),
                s3_client=store,
                kafka_producer=StubProducer(),
                db_engine=engine,
                ws_status="REPLAY",
                has_chat_enabled=False,
                work_dir=tmp_path / "work",
            )
            artifact = recorder.process_closed_segment(0, ts_path, [], is_final_segment=True)
            finish_session(engine, session_id)

            with engine.connect() as connection:
                sess_row = connection.execute(
                    text("SELECT status, total_segments, duration_sec, ended_at FROM sessions WHERE id = :sid"),
                    {"sid": session_id},
                ).mappings().one()
                seg_row = connection.execute(
                    text("SELECT segment_index, is_final_segment, status FROM media_segments WHERE session_id = :sid"),
                    {"sid": session_id},
                ).mappings().one()

            assert sess_row["status"] == "FINALIZING"
            assert sess_row["total_segments"] == 1
            assert sess_row["duration_sec"] == pytest.approx(artifact.actual_end_sec, abs=1e-3)
            assert sess_row["ended_at"] is not None
            assert seg_row["segment_index"] == 0
            assert bool(seg_row["is_final_segment"]) is True
            assert seg_row["status"] == "COLLECTED"

            detail = client.get(f"/api/v1/sessions/{session_id}")
            assert detail.status_code == 200
            assert detail.json()["status"] == "FINALIZING"
            assert detail.json()["total_segments"] == 1
    finally:
        engine.dispose()


def test_clip_stream_range_download_failed_cut_and_product_image(stack):
    engine, settings, store, _, _, app = stack
    session_id = insert_session(engine)
    ready_hl = insert_highlight(engine, session_id, 10.0, 40.0, 0.9)
    pending_hl = insert_highlight(engine, session_id, 50.0, 80.0, 0.8)
    failed_hl = insert_highlight(engine, session_id, 90.0, 120.0, 0.7)

    ready_clip = insert_clip(
        engine, settings, store, session_id, ready_hl,
        cut_status="READY", vlm_status="READY",
        product_name="Serum", price_text="199.000d", with_product_image=True,
    )
    pending_clip = insert_clip(
        engine, settings, store, session_id, pending_hl,
        cut_status="READY", vlm_status="PENDING", with_product_image=False,
    )
    failed_clip = insert_clip(
        engine, settings, store, session_id, failed_hl,
        cut_status="FAILED", vlm_status="FAILED",
    )

    with TestClient(app()) as client:
        # Range streaming on READY clip
        partial = client.get(f"/api/v1/clips/{ready_clip}/stream", headers={"Range": "bytes=2-4"})
        assert partial.status_code == 206
        assert partial.content == b"234"
        assert partial.headers["content-range"] == "bytes 2-4/10"
        assert store.bodies[-1].closed

        assert_problem(
            client.get(f"/api/v1/clips/{ready_clip}/stream", headers={"Range": "bytes=10-"}),
            416,
            "RANGE_NOT_SATISFIABLE",
        )

        dl = client.get(f"/api/v1/clips/{ready_clip}/download")
        assert dl.status_code == 200
        assert dl.headers["content-disposition"] == f'attachment; filename="highlight-{ready_clip}.mp4"'

        # Failed cut -> 409 CLIP_CUT_FAILED on stream and download
        assert_problem(client.get(f"/api/v1/clips/{failed_clip}/stream"), 409, "CLIP_CUT_FAILED")
        assert_problem(client.get(f"/api/v1/clips/{failed_clip}/download"), 409, "CLIP_CUT_FAILED")

        # Product image proxy
        img = client.get(f"/api/v1/clips/{ready_clip}/product-image")
        assert img.status_code == 200
        assert img.headers["content-type"] == "image/jpeg"
        assert img.content == JPEG_BYTES

        assert_problem(client.get(f"/api/v1/clips/{pending_clip}/product-image"), 404, "PRODUCT_IMAGE_NOT_FOUND")
        assert_problem(client.get(f"/api/v1/clips/{uuid4()}/product-image"), 404, "PRODUCT_IMAGE_NOT_FOUND")


def test_telemetry_summary_all_10_stages_and_lag_fallback(stack):
    engine, _, _, _, _, app = stack
    c_live = insert_channel(engine, "live_one", enabled=True, live_status="LIVE")
    insert_channel(engine, "offline_one", enabled=True, live_status="OFFLINE")
    insert_channel(engine, "paused_one", enabled=False, live_status="LIVE")

    active = insert_session(engine, channel_id=c_live, status="STREAMING")
    insert_session(engine, status="READY")
    insert_session(engine, status="FAILED")
    insert_session(engine, status="READY", days_ago=1)

    stamp = (datetime.now(UTC) - timedelta(seconds=5)).isoformat()
    with engine.begin() as connection:
        for mode, duration, lag in [("served_ai", 10, None), ("served_ai", 20, None), ("embedded_ai", 30, 7)]:
            connection.execute(
                text("""
                    INSERT INTO pipeline_metrics (
                        session_id, stage, deployment_mode, duration_ms, kafka_lag, recorded_at
                    )
                    VALUES (:sid, 'stt_api', :mode, :duration, :lag, :at)
                """),
                {"sid": active, "mode": mode, "duration": duration, "lag": lag, "at": stamp},
            )
        connection.execute(
            text("""
                INSERT INTO media_segments (
                    id, session_id, segment_index, actual_start_sec, actual_end_sec,
                    video_ts_uri, audio_flac_uri, frames_tar_uri, events_jsonl_uri,
                    status, updated_at
                )
                VALUES (
                    :id1, :sid, 0, 0.0, 30.0,
                    's3://b/0.ts', 's3://b/0.flac', 's3://b/0.tar', 's3://b/0.jsonl',
                    'SCORED', :at
                ), (
                    :id2, :sid, 1, 30.0, 60.0,
                    's3://b/1.ts', 's3://b/1.flac', 's3://b/1.tar', 's3://b/1.jsonl',
                    'FEATURES_READY', :at
                )
            """),
            {"id1": str(uuid4()), "id2": str(uuid4()), "sid": active, "at": stamp},
        )

    def offline(_settings):
        raise KafkaException("broker offline")

    for provider, expected_lag, expected_source in [
        (lambda _s: 4, 4, "broker"),
        (offline, 7, "metrics_fallback"),
    ]:
        with TestClient(app(kafka_lag_provider=provider)) as client:
            response = client.get("/api/v1/telemetry/summary?window_minutes=1")
            assert response.status_code == 200
            summary = response.json()
            assert summary["active_sessions"] == 1
            assert summary["completed_sessions"] == 1
            assert summary["failed_sessions"] == 1
            assert summary["watched_channels"] == 2
            assert summary["live_channels"] == 1
            assert summary["throughput_live_min_per_wall_min"] == pytest.approx(1.0)
            assert set(summary["stage_latency_ms"]) == set(PIPELINE_METRIC_STAGES)
            assert summary["stage_latency_ms"]["stt_api"] == pytest.approx(
                {"p50": 20, "p95": 29, "avg": 20, "count": 3},
            )
            assert summary["stage_latency_ms"]["vlm_enrich"] == {"p50": 0.0, "p95": 0.0, "avg": 0.0, "count": 0}
            assert (summary["kafka_consumer_lag"], summary["kafka_lag_source"]) == (expected_lag, expected_source)


def test_obsolete_v1_routes_return_404_problem_details_and_db_error(stack):
    engine, _, _, _, _, app = stack
    with TestClient(app()) as client:
        for method, path in [
            ("POST", "/api/v1/uploads/init"),
            ("GET", "/api/v1/jobs"),
            ("GET", f"/api/v1/jobs/{uuid4()}"),
        ]:
            assert_problem(client.request(method, path), 404, "NOT_FOUND")
        assert_problem(client.get("/api/v1/sessions/bad"), 422, "VALIDATION_ERROR")
        assert_problem(client.get("/api/v1/sessions?limit=0"), 422, "VALIDATION_ERROR")

        @event.listens_for(engine, "before_cursor_execute")
        def fail(*_args):
            raise OperationalError("private statement", {}, RuntimeError("private traceback"))

        assert_problem(client.get("/api/v1/sessions"), 503, "DATABASE_UNAVAILABLE")


class KafkaMessage:
    def __init__(self, event_obj, topic_name=None):
        self.event = event_obj
        self._topic_name = topic_name

    def topic(self):
        return self._topic_name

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


def _parse_raw_sse(raw: str) -> tuple[str, dict]:
    event_name = "message"
    data_str = "{}"
    for line in raw.removesuffix("\n\n").split("\n"):
        if line.startswith("event: "):
            event_name = line.removeprefix("event: ")
        elif line.startswith("data: "):
            data_str = line.removeprefix("data: ")
    return event_name, json.loads(data_str)


@asynccontextmanager
async def open_sse(app, *, headers=None):
    incoming, outgoing = asyncio.Queue(), asyncio.Queue()
    await incoming.put({"type": "http.request", "body": b"", "more_body": False})
    raw_headers = [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()]
    scope = {
        "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"}, "method": "GET",
        "path": "/api/v1/sessions/stream", "headers": raw_headers, "query_string": b"", "scheme": "http",
        "http_version": "1.1", "server": ("testserver", 80), "client": ("127.0.0.1", 1234),
    }

    async def receive():
        return await asyncio.wait_for(outgoing.get(), timeout=3)

    async def frame(expected):
        message = await receive()
        body = message["body"].decode()
        assert body.endswith("\n\n") and message["more_body"]
        event_name, payload = _parse_raw_sse(body)
        assert event_name == expected, f"Expected {expected}, got {event_name}: {payload}"
        return payload

    async with app.router.lifespan_context(app):
        task = asyncio.create_task(app(scope, incoming.get, outgoing.put))
        try:
            response = await receive()
            assert response["status"] == 200
            resp_headers = dict(response["headers"])
            assert resp_headers[b"content-type"].startswith(b"text/event-stream")
            assert (await receive())["body"] == b": connected\n\n"
            yield frame
        finally:
            await incoming.put({"type": "http.disconnect"})
            await asyncio.wait_for(task, timeout=3)


def test_sse_relays_seed_two_phase_clip_and_empty_sentinel(stack):
    engine, settings, _, _, _, app = stack
    session_id = insert_session(engine)
    seed_id = make_seed_id(session_id, 10, 14)
    hl_id = make_highlight_id(session_id, 40.0, 120.0)
    clip_id = str(uuid4())
    consumer = KafkaConsumer()

    def factory(actual_settings, group_id, topics, **overrides):
        assert actual_settings is settings and group_id.startswith("api-sse-")
        assert topics == [
            settings.kafka_topic_highlights_seeds,
            settings.kafka_topic_clips_cut,
            settings.kafka_topic_clips_ready,
        ]
        assert overrides["isolation.level"] == "read_committed"
        return consumer

    async def run():
        async with open_sse(app(kafka_consumer_factory=factory)) as frame:
            consumer.messages.put(KafkaMessage(
                HighlightSeedEvent(
                    session_id=session_id, model_version="model2-v1", seed_id=seed_id,
                    run_start_frame=10, run_end_frame=14, seed_frame=14, seed_sec=70.0,
                    run_frame_count=5, confidence=0.87,
                ),
                settings.kafka_topic_highlights_seeds,
            ))
            seed_payload = await frame("session.seed_detected")
            assert seed_payload["seed_id"] == seed_id

            consumer.messages.put(KafkaMessage(
                ClipCutEvent(
                    session_id=session_id, clip_id=clip_id, highlight_id=hl_id,
                    batch_seq=0, is_final_batch=False, start_sec=40.0, end_sec=120.0, seed_sec=70.0,
                    clip_minio_uri=f"s3://{settings.minio_bucket}/clips/{session_id}/{hl_id}.mp4",
                    features_uri=f"s3://{settings.minio_bucket}/features/{session_id}/",
                ),
                settings.kafka_topic_clips_cut,
            ))
            cut_payload = await frame("session.clip_cut")
            assert cut_payload["clip_id"] == clip_id
            assert cut_payload["vlm_status"] == "PENDING"
            assert cut_payload["stream_url"] == f"/api/v1/clips/{clip_id}/stream"

            consumer.messages.put(KafkaMessage(
                ClipsReadyEvent(
                    session_id=session_id, clip_id=clip_id, highlight_id=hl_id,
                    batch_seq=0, is_final_batch=False, status="STREAMING", vlm_status="READY",
                    product_name="Serum C", price_text="199.000d", clip_count=1,
                ),
                settings.kafka_topic_clips_ready,
            ))
            enriched = await frame("session.clip_enriched")
            assert enriched["product_name"] == "Serum C"
            assert enriched["image_url"] == f"/api/v1/clips/{clip_id}/product-image"

            # Empty final sentinel -> session.completed
            consumer.messages.put(KafkaMessage(
                ClipsReadyEvent(
                    session_id=session_id, clip_id=None, highlight_id=None,
                    batch_seq=1, is_final_batch=True, status="READY", vlm_status=None, clip_count=0,
                ),
                settings.kafka_topic_clips_ready,
            ))
            completed = await frame("session.completed")
            assert completed == {"session_id": session_id, "status": "READY", "batch_seq": 1, "clip_count": 0}
        assert consumer.closed

    asyncio.run(run())


def test_sse_emits_resync_on_last_event_id_and_queue_overflow(stack):
    engine, settings, _, _, _, app = stack
    session_id = insert_session(engine)
    consumer = KafkaConsumer()

    async def run():
        # 1. Last-Event-ID triggers session.resync immediately on connect
        async with open_sse(
            app(kafka_consumer_factory=lambda *a, **k: consumer),
            headers={"Last-Event-ID": "42"},
        ) as frame:
            resync = await frame("session.resync")
            assert resync["reason"] == "last_event_id"

        # 2. Queue overflow triggers session.resync
        fastapi_app = app(kafka_consumer_factory=lambda *a, **k: consumer)
        async with fastapi_app.router.lifespan_context(fastapi_app):
            async with fastapi_app.state.kafka_relay.subscribe() as queue:
                for i in range(65):
                    seed_id = make_seed_id(session_id, i * 10, i * 10 + 3)
                    consumer.messages.put(KafkaMessage(
                        HighlightSeedEvent(
                            session_id=session_id, model_version="model2-v1", seed_id=seed_id,
                            run_start_frame=i * 10, run_end_frame=i * 10 + 3, seed_frame=i * 10 + 3,
                            seed_sec=float(i * 50 + 15), run_frame_count=4, confidence=0.8,
                        ),
                        settings.kafka_topic_highlights_seeds,
                    ))
                deadline = time.monotonic() + 3.0
                while not consumer.messages.empty() and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
                await asyncio.sleep(0.05)
                found_overflow = False
                while not queue.empty():
                    item = queue.get_nowait()
                    if item.resync_reason == "queue_overflow":
                        found_overflow = True
                assert found_overflow

    asyncio.run(run())


def test_sse_reconciles_postgres_channel_session_seed_and_two_phase_clip_deltas(stack, monkeypatch):
    engine, settings, store, _, _, app = stack
    channel_id = insert_channel(engine, "watch_one", live_status="OFFLINE")
    session_id = insert_session(engine, channel_id=channel_id, status="STREAMING")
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
                connection.execute(
                    text("UPDATE channels SET live_status = 'RECORDING', active_session_id = :sid WHERE id = :cid"),
                    {"sid": session_id, "cid": channel_id},
                )
            assert (await frame("channel.status"))["live_status"] == "RECORDING"

            with engine.begin() as connection:
                connection.execute(
                    text("UPDATE sessions SET processed_minutes = 4.5 WHERE id = :sid"),
                    {"sid": session_id},
                )
            assert (await frame("session.progress"))["processed_minutes"] == 4.5

            seed_id = insert_seed(engine, session_id, 6, 9)
            assert (await frame("session.seed_detected"))["seed_id"] == seed_id

            hl_id = insert_highlight(engine, session_id, 20.0, 50.0, 0.9, seed_id=seed_id)
            clip_id = insert_clip(engine, settings, store, session_id, hl_id, cut_status="READY", vlm_status="PENDING")
            cut_evt = await frame("session.clip_cut")
            assert cut_evt["clip_id"] == clip_id
            assert cut_evt["vlm_status"] == "PENDING"
            assert (await frame("session.progress"))["clip_count"] == 1

            with engine.begin() as connection:
                connection.execute(
                    text("""
                        UPDATE clips SET vlm_status = 'READY', product_name = 'Cream',
                                         price_text = '150.000d', product_image_uri = :uri
                        WHERE id = :cid
                    """),
                    {"cid": clip_id, "uri": f"s3://{settings.minio_bucket}/clips/{session_id}/{hl_id}_product.jpg"},
                )
            enriched_evt = await frame("session.clip_enriched")
            assert enriched_evt["product_name"] == "Cream"

            with engine.begin() as connection:
                connection.execute(text("UPDATE sessions SET status = 'READY' WHERE id = :sid"), {"sid": session_id})
            assert (await frame("session.completed"))["session_id"] == session_id

            failed_sid = insert_session(engine, status="FAILED")
            assert (await frame("session.failed"))["session_id"] == failed_sid

    asyncio.run(run())


def test_sse_mvcc_visibility_queries_and_snapshot_unavailable_resync(stack, monkeypatch):
    engine, _, _, _, _, app = stack
    insert_session(engine, status="READY", days_ago=1)
    assert "pg_visible_in_snapshot" in sse._PG_SESSIONS.text
    assert "pg_visible_in_snapshot" in sse._PG_CLIPS.text
    assert "pg_current_snapshot" in sse._CONNECT_SNAPSHOT.text
    assert "pg_xact_commit_timestamp(sessions.xmin) >= :connected_at" in sse._PG_COMMIT_TS_SESSIONS.text
    assert "pg_xact_commit_timestamp(clips.xmin) >= :connected_at" in sse._PG_COMMIT_TS_CLIPS.text

    def offline(*_args, **_kwargs):
        raise KafkaException("broker offline")

    fastapi_app = app(kafka_consumer_factory=offline)

    async def run():
        async with fastapi_app.router.lifespan_context(fastapi_app):
            resources = fastapi_app.state.resources
            monkeypatch.setattr(resources.db_engine.dialect, "name", "postgresql")
            monkeypatch.setattr(sse, "_capture_connect_snapshot", lambda _r: None)
            monkeypatch.setattr(
                sse,
                "_poll_snapshot",
                lambda _res, _snap=None, _at=None: (
                    sse._FullSnapshot(channels={}, sessions={}, seeds=(), clips=()),
                    False,
                ),
            )
            stream = sse.stream_sessions(resources, fastapi_app.state.kafka_relay)
            try:
                assert await anext(stream) == ": connected\n\n"
                first = await asyncio.wait_for(anext(stream), timeout=3)
                assert _parse_raw_sse(first) == ("session.resync", {"reason": "snapshot_unavailable"})
            finally:
                await stream.aclose()

    asyncio.run(run())


@pytest.mark.parametrize("failing", ["postgres", "kafka", "model_service", "encoder", "model2"])
def test_health_single_fault_degradation_across_remaining_dependencies(stack, monkeypatch, failing):
    engine, _, _, _, _, app = stack

    class _Admin:
        def __init__(self, _cfg):
            pass

        def list_topics(self, timeout=1):
            if failing == "kafka":
                raise KafkaException("private broker down")
            return {"timeout": timeout}

    monkeypatch.setattr("serving.api.routes.health.AdminClient", _Admin)

    if failing == "postgres":
        @event.listens_for(engine, "before_cursor_execute")
        def _fail_pg(*_args):
            raise OperationalError("private sql", {}, RuntimeError("private"))

    def fake_get(_url, timeout=1.0):
        if failing == "model_service":
            raise httpx.ConnectError("private model host down")
        models = {
            name: {
                "status": "error" if name == failing else "ok",
                "model_version": f"{name}-v1",
                "mode": "mock",
            }
            for name in ("encoder", "model2", "expansion")
        }
        return httpx.Response(503 if failing in ("encoder", "model2") else 200, json={"status": "ok", "models": models})

    monkeypatch.setattr("serving.api.routes.health.httpx.get", fake_get)

    with TestClient(app(health_checker=None)) as client:
        res = client.get("/api/v1/health")
        assert res.status_code == 200
        body = res.json()
        assert body["status"] == "degraded"
        assert "private" not in res.text
        assert body["dependencies"][failing]["status"] == "error"
        for dep in ("postgres", "minio", "kafka"):
            if dep != failing:
                assert body["dependencies"][dep]["status"] == "ok"
        if failing != "model_service":
            for comp in ("encoder", "model2", "expansion"):
                if comp != failing:
                    assert body["dependencies"][comp]["status"] == "ok"
        else:
            for comp in ("encoder", "model2", "expansion"):
                assert body["dependencies"][comp]["status"] == "error"


def test_channel_boundaries_session_vlm_failed_and_delete_variants(stack):
    engine, settings, store, _, _, app = stack
    with TestClient(app()) as client:
        # Single-fault boundary on POST: poll_interval_sec=4 -> 422, poll_interval_sec=5 -> 201
        assert_problem(
            client.post("/api/v1/channels", json={"unique_id": "@min_poll", "poll_interval_sec": 4}),
            422,
            "VALIDATION_ERROR",
        )
        created = client.post("/api/v1/channels", json={"unique_id": "@min_poll", "poll_interval_sec": 5})
        assert created.status_code == 201
        cid = created.json()["channel_id"]

        ready_sid = insert_session(engine, channel_id=cid, status="READY", ws_status="CONNECTED")
        failed_sid = insert_session(engine, status="FAILED", ws_status="REPLAY")
        hl_id = insert_highlight(engine, ready_sid, 10.0, 40.0, 0.9)
        vlm_failed_clip = insert_clip(
            engine, settings, store, ready_sid, hl_id,
            cut_status="READY", vlm_status="FAILED", with_product_image=False,
        )

        # Deleting watched channel preserves session with channel_id=None
        assert client.delete(f"/api/v1/channels/{cid}").status_code == 200
        detail = client.get(f"/api/v1/sessions/{ready_sid}")
        assert detail.status_code == 200
        assert detail.json()["channel_id"] is None
        clip = detail.json()["highlights"][0]["clip"]
        assert clip["cut_status"] == "READY"
        assert clip["vlm_status"] == "FAILED"
        assert clip["stream_url"] == f"/api/v1/clips/{vlm_failed_clip}/stream"
        assert clip["download_url"] == f"/api/v1/clips/{vlm_failed_clip}/download"
        assert clip["product"] is None

        # Clip endpoints on missing/invalid/VLM-failed clips
        assert_problem(client.get(f"/api/v1/clips/{vlm_failed_clip}/product-image"), 404, "PRODUCT_IMAGE_NOT_FOUND")
        assert_problem(client.get(f"/api/v1/clips/{uuid4()}/stream"), 404, "CLIP_NOT_FOUND")
        assert_problem(client.get(f"/api/v1/clips/{uuid4()}/download"), 404, "CLIP_NOT_FOUND")
        assert_problem(client.get("/api/v1/clips/not-a-uuid/stream"), 422, "VALIDATION_ERROR")

        # Terminal READY and FAILED sessions delete cleanly
        assert client.delete(f"/api/v1/sessions/{ready_sid}").status_code == 200
        assert client.delete(f"/api/v1/sessions/{failed_sid}").status_code == 200


def test_replay_symlink_escape_missing_events_and_runner_stop_event(stack, tmp_path):
    _, _, _, launcher, replay_dir, app = stack
    outside = tmp_path / "outside.mp4"
    outside.write_bytes(b"secret")
    escape_link = replay_dir / "escape.mp4"
    escape_link.symlink_to(outside)

    valid_dir = replay_dir / "valid_clip"
    valid_dir.mkdir()
    (valid_dir / "video.mp4").write_bytes(b"fake-mp4")

    with TestClient(app()) as client:
        assert_problem(
            client.post("/api/v1/sessions/replay", json={"source_path": "escape.mp4"}),
            400,
            "INVALID_REPLAY_PATH",
        )
        assert_problem(
            client.post(
                "/api/v1/sessions/replay",
                json={"source_path": "valid_clip/video.mp4", "events_path": "valid_clip/missing.jsonl"},
            ),
            404,
            "REPLAY_SOURCE_NOT_FOUND",
        )
        assert_problem(
            client.post("/api/v1/sessions/replay", json={"source_path": "valid_clip/video.mp4", "speed": "0x"}),
            422,
            "VALIDATION_ERROR",
        )
        # Newly launched RECORDING session can be stopped immediately
        launched = client.post("/api/v1/sessions/replay", json={"source_path": "valid_clip/video.mp4"})
        assert launched.status_code == 202
        sid = launched.json()["session_id"]
        stopped = client.post(f"/api/v1/sessions/{sid}/stop")
        assert stopped.status_code == 200
        assert stopped.json()["status"] == "FINALIZING"
        assert launcher.stopped == [sid]


def test_live_replay_runner_honors_stop_event_and_records_source_ref(tmp_path):
    import subprocess

    from test_collector_and_replay import FakeKafkaProducer, FakeS3Client

    from serving.collector.replay import LiveReplayRunner

    video = tmp_path / "clip_22s.mp4"
    proc = subprocess.run(
        [
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-f", "lavfi", "-i", "testsrc2=size=160x90:rate=25:duration=22",
            "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:duration=22",
            "-c:v", "libx264", "-preset", "ultrafast", "-g", "25", "-sc_threshold", "0",
            "-c:a", "aac", str(video),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr

    stop_event = threading.Event()
    s3 = FakeS3Client()
    producer = FakeKafkaProducer()

    def stop_after_first_sleep(_sec):
        stop_event.set()

    runner = LiveReplayRunner(
        settings=Settings(_env_file=None),
        s3_client=s3,
        kafka_producer=producer,
        sleep_fn=stop_after_first_sleep,
    )
    result = runner.run(
        video,
        speed="1x",
        stop_event=stop_event,
        replay_source_ref="custom/clip_22s.mp4",
        work_dir=tmp_path / "work",
    )
    assert result.total_segments == 2
    assert [e.is_final_segment for e in result.events_emitted] == [False, True]


def test_telemetry_unavailable_lag_and_sse_vlm_failed_partial_completion(stack):
    engine, settings, _, _, _, app = stack
    session_id = insert_session(engine)
    hl_id = make_highlight_id(session_id, 40.0, 120.0)
    clip_id = str(uuid4())
    consumer = KafkaConsumer()

    def offline(*_args, **_kwargs):
        raise KafkaException("broker offline")

    with TestClient(app(kafka_lag_provider=offline)) as client:
        summary = client.get("/api/v1/telemetry/summary?window_minutes=60").json()
        assert summary["kafka_consumer_lag"] is None
        assert summary["kafka_lag_source"] == "unavailable"

    async def run_kafka():
        async with open_sse(app(kafka_consumer_factory=lambda *a, **k: consumer)) as frame:
            consumer.messages.put(KafkaMessage(
                ClipsReadyEvent(
                    session_id=session_id, clip_id=clip_id, highlight_id=hl_id,
                    batch_seq=0, is_final_batch=False, status="STREAMING", vlm_status="FAILED",
                    clip_count=1,
                ),
                settings.kafka_topic_clips_ready,
            ))
            enriched = await frame("session.clip_enriched")
            assert enriched["clip_id"] == clip_id
            assert enriched["vlm_status"] == "FAILED"
            assert enriched["image_url"] is None

    async def run_pg_partial():
        async with open_sse(app(kafka_consumer_factory=offline)) as frame:
            with engine.begin() as connection:
                connection.execute(
                    text("UPDATE sessions SET status = 'PARTIAL' WHERE id = :sid"),
                    {"sid": session_id},
                )
            completed = await frame("session.completed")
            assert completed["session_id"] == session_id
            assert completed["status"] == "PARTIAL"

    asyncio.run(run_kafka())
    asyncio.run(run_pg_partial())
