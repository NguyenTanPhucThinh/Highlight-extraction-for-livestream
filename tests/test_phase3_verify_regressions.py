"""Phase 2 independent verification regression tests for Phase 3 APIs."""

from __future__ import annotations

import asyncio
import io
import json
import threading
import time
import zipfile
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from io import BytesIO
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import KafkaException
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text

from serving.api import sse
from serving.api.main import create_app
from serving.api.upload_manager import UploadManager
from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements
from serving.common.events import make_highlight_id, make_seed_id


class _BoundedStreamingBody(BytesIO):
    def read(self, size: int = -1) -> bytes:
        assert 0 < size <= 64 * 1024, f"Expected bounded chunk read <= 64 KiB, got {size}"
        return super().read(size)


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
        if isinstance(Body, str):
            raw = Body.encode("utf-8")
        elif isinstance(Body, (bytes, bytearray, memoryview)):
            raw = bytes(Body)
        elif hasattr(Body, "read"):
            raw = Body.read()
        else:
            raw = bytes(Body)
        self.objects[Key] = raw
        return {"ETag": '"mock"'}

    def get_object(self, *, Bucket: str, Key: str, Range: str | None = None):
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
        matching = [{"Key": key} for key in sorted(self.objects) if key.startswith(Prefix)]
        yield {"Contents": matching} if matching else {}

    def delete_objects(self, *, Bucket: str, Delete: dict[str, object]):
        for item in Delete["Objects"]:
            self.objects.pop(item["Key"], None)
        return {}


class _FakeReplayLauncher:
    def __init__(self) -> None:
        self.started_minio: list[dict[str, object]] = []

    def start_replay(self, **_kwargs: object) -> None:
        pass

    def start_minio_replay(self, **kwargs: object) -> None:
        self.started_minio.append(kwargs)

    def stop_replay(self, _session_id: str) -> bool:
        return True

    def close(self) -> None:
        pass


@pytest.fixture
def phase3_verify_stack(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'phase3_verify.sqlite'}")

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
        max_upload_bytes=512 * 1024,
        upload_chunk_size_bytes=128 * 1024,
        upload_retention_hours=72,
        export_zip_ttl_hours=24,
    )
    store = _ObjectStore()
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


def _assert_problem(response, status: int, error_code: str) -> None:
    assert response.status_code == status
    assert response.headers["content-type"] == "application/problem+json"
    body = response.json()
    assert body["status"] == status
    assert body["error_code"] == error_code
    assert "Traceback" not in response.text


def _insert_channel(engine, unique_id: str) -> str:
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


def _insert_session(
    engine,
    *,
    channel_id: str | None = None,
    status: str = "READY",
    started_at: str | None = None,
) -> str:
    sid = str(uuid4())
    ts = started_at or datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO sessions (
                    id, channel_id, source_mode, room_title, status, ws_status,
                    total_segments, processed_segments, processed_minutes, duration_sec,
                    highlights_finalized, started_at, updated_at
                ) VALUES (
                    :id, :cid, 'replay', 'Verify Live', :status, 'REPLAY',
                    2, 2, 1.0, 300.0, 1, :started, :started
                )
            """),
            {"id": sid, "cid": channel_id, "status": status, "started": ts},
        )
    return sid


def _insert_clip(
    engine,
    settings: Settings,
    store: _ObjectStore,
    session_id: str,
    *,
    start_sec: float,
    end_sec: float,
    confidence: float = 0.85,
    cut_status: str = "READY",
    vlm_status: str = "READY",
    review_status: str = "UNREVIEWED",
    product_name: str | None = "Sample Product",
    promo_text: str | None = "Freeship",
    with_thumbnail: bool = True,
) -> tuple[str, str]:
    now_iso = datetime.now(UTC).isoformat()
    seed_id = make_seed_id(session_id, int(start_sec // 5), int(start_sec // 5) + 1)
    hid = make_highlight_id(session_id, start_sec, end_sec)
    cid = str(uuid4())
    video_key = f"clips/{session_id}/{hid}.mp4"
    img_key = f"clips/{session_id}/{hid}_product.jpg"
    expl = (
        json.dumps(
            {
                "highlight_type": "flash_deal",
                "summary": f"{product_name or 'Item'} promo",
                "special_reason": "Deal spike",
                "call_to_action": "Order now",
                "evidence": [],
                "uncertainties": [],
                "confidence": 0.9,
            }
        )
        if vlm_status == "READY"
        else None
    )
    with engine.begin() as conn:
        if conn.execute(text("SELECT id FROM highlight_seeds WHERE id = :id"), {"id": seed_id}).first() is None:
            conn.execute(
                text("""
                    INSERT INTO highlight_seeds (
                        id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec,
                        run_frame_count, confidence, model_version, status
                    ) VALUES (:id, :sid, :rf, :re, :re, :ss, 2, :conf, 'model2-v1', 'EXPANDED')
                """),
                {
                    "id": seed_id,
                    "sid": session_id,
                    "rf": int(start_sec // 5),
                    "re": int(start_sec // 5) + 1,
                    "ss": start_sec + 5.0,
                    "conf": confidence,
                },
            )
        conn.execute(
            text("""
                INSERT INTO highlights (
                    id, session_id, batch_seq, source_seed_id, start_sec, end_sec,
                    confidence, expansion_mode, head_version, created_at
                ) VALUES (:id, :sid, 0, :seed_id, :s, :e, :conf, 'learned', 'head-v2', :at)
            """),
            {
                "id": hid,
                "sid": session_id,
                "seed_id": seed_id,
                "s": start_sec,
                "e": end_sec,
                "conf": confidence,
                "at": now_iso,
            },
        )
        conn.execute(
            text("""
                INSERT INTO clips (
                    id, session_id, highlight_id, cut_status, cut_error, clip_minio_uri, cut_mode,
                    actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms,
                    vlm_status, product_name, price_text, promo_text, product_confidence,
                    product_image_uri, best_frame_index, explanation_json, review_status, created_at, updated_at
                ) VALUES (
                    :id, :sid, :hid, :cut_status, :cut_err, :vuri, :cmode,
                    :as_sec, :ae_sec, :dur, :fsize, :clat,
                    :vlm_status, :pname, '99.000d', :promo, 0.9,
                    :iuri, :bframe, :expl, :rstatus, :at, :at
                )
            """),
            {
                "id": cid,
                "sid": session_id,
                "hid": hid,
                "cut_status": cut_status,
                "cut_err": "CutFailed" if cut_status == "FAILED" else None,
                "vuri": None if cut_status == "FAILED" else f"s3://{settings.minio_bucket}/{video_key}",
                "cmode": None if cut_status == "FAILED" else "stream_copy",
                "as_sec": None if cut_status == "FAILED" else start_sec,
                "ae_sec": None if cut_status == "FAILED" else end_sec,
                "dur": None if cut_status == "FAILED" else end_sec - start_sec,
                "fsize": None if cut_status == "FAILED" else 1024,
                "clat": None if cut_status == "FAILED" else 40,
                "vlm_status": vlm_status,
                "pname": product_name if vlm_status == "READY" else None,
                "promo": promo_text if vlm_status == "READY" else None,
                "iuri": (
                    f"s3://{settings.minio_bucket}/{img_key}" if (with_thumbnail and vlm_status == "READY") else None
                ),
                "bframe": int(start_sec // 5) if vlm_status == "READY" else None,
                "expl": expl,
                "rstatus": review_status,
                "at": now_iso,
            },
        )
    if cut_status == "READY":
        store.objects[video_key] = f"MP4-{cid}".encode()
    if with_thumbnail and vlm_status == "READY":
        store.objects[img_key] = f"JPG-{cid}".encode()
    return hid, cid


# ===========================================================================
# Track A Regression Edges: Exact Limits, Part Replacement, Sidecars, Cleanup
# ===========================================================================


def test_upload_exact_max_boundaries_part_resize_and_malformed_uuids(phase3_verify_stack) -> None:
    engine, settings, store, _, build_app = phase3_verify_stack
    channel_id = _insert_channel(engine, "boundary_shop")

    with TestClient(build_app()) as client:
        # Exact max_upload_bytes and upload_chunk_size_bytes must succeed
        res = client.post(
            "/api/v1/uploads/init",
            json={
                "channel_id": channel_id,
                "total_bytes": settings.max_upload_bytes,
                "chunk_size_bytes": settings.upload_chunk_size_bytes,
                "files": {
                    "video_filename": "EXACT_UPPER.MP4",
                    "events_filename": "events.jsonl",
                    "transcript_filename": "transcript.json",
                    "metadata_filename": "session.json",
                },
            },
        )
        assert res.status_code == 201
        assert res.json()["total_parts"] == 4

        # Smaller multi-part upload testing part resize on retry and all sidecars
        up = client.post(
            "/api/v1/uploads/init",
            json={
                "channel_id": channel_id,
                "total_bytes": 500,
                "chunk_size_bytes": 300,
                "files": {
                    "video_filename": "resize_test.mp4",
                    "transcript_filename": "transcript.json",
                    "metadata_filename": "session.json",
                },
            },
        ).json()["upload_id"]

        # Upload part 1 as 200 bytes, then replace with 300 bytes -> bytes_received updates accurately
        r_first = client.put(f"/api/v1/uploads/{up}/parts/1", content=b"A" * 200)
        assert r_first.status_code == 200
        assert r_first.json()["bytes_received"] == 200

        r_resize = client.put(f"/api/v1/uploads/{up}/parts/1", content=b"B" * 300)
        assert r_resize.status_code == 200
        assert r_resize.json()["bytes_received"] == 300

        assert client.put(f"/api/v1/uploads/{up}/parts/2", content=b"C" * 200).status_code == 200
        assert client.put(f"/api/v1/uploads/{up}/parts/1?file_role=transcript", content=b"{}").status_code == 200
        assert client.put(f"/api/v1/uploads/{up}/parts/1?file_role=metadata", content=b"{}").status_code == 200

        # Invalid part_number for transcript/metadata sidecar
        _assert_problem(
            client.put(f"/api/v1/uploads/{up}/parts/2?file_role=transcript", content=b"{}"),
            400,
            "INVALID_UPLOAD_PART",
        )
        _assert_problem(
            client.put(f"/api/v1/uploads/{up}/parts/2?file_role=metadata", content=b"{}"),
            400,
            "INVALID_UPLOAD_PART",
        )

        prog = client.get(f"/api/v1/uploads/{up}").json()
        assert prog["received_parts"] == [1, 2]
        assert set(prog["sidecars_received"]) == {"metadata", "transcript"}
        assert prog["bytes_received"] == 500

        comp = client.post(f"/api/v1/uploads/{up}/complete")
        assert comp.status_code == 202
        assert store.objects[f"uploads/{up}/video.mp4"] == (b"B" * 300) + (b"C" * 200)
        assert f"uploads/{up}/transcript.jsonl" in store.objects or f"uploads/{up}/transcript.json" in store.objects
        assert store.objects[f"uploads/{up}/session.json"] == b"{}"

        # Malformed UUID checks
        for method, path in (
            ("GET", "/api/v1/uploads/not-a-uuid"),
            ("PUT", "/api/v1/uploads/not-a-uuid/parts/1"),
            ("POST", "/api/v1/uploads/not-a-uuid/complete"),
            ("DELETE", "/api/v1/uploads/not-a-uuid"),
        ):
            _assert_problem(client.request(method, path, content=b"x"), 422, "VALIDATION_ERROR")


def test_upload_cleanup_expired_preserves_completed_sessions(phase3_verify_stack) -> None:
    engine, settings, store, _, _ = phase3_verify_stack
    manager = UploadManager(settings=settings, db_engine=engine, s3_client=store)
    try:
        completed_id = str(uuid4())
        expired_id = str(uuid4())
        past_iso = (datetime.now(UTC) - timedelta(hours=2)).isoformat()
        with engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO upload_sessions (
                        id, status, files_json, bytes_received, total_bytes, minio_prefix, expires_at
                    ) VALUES
                    (:cid, 'COMPLETED', '{}', 100, 100, :cprefix, :exp),
                    (:eid, 'INITIATED', '{}', 0, 100, :eprefix, :exp)
                """),
                {
                    "cid": completed_id,
                    "cprefix": f"uploads/{completed_id}/",
                    "eid": expired_id,
                    "eprefix": f"uploads/{expired_id}/",
                    "exp": past_iso,
                },
            )
        store.objects[f"uploads/{completed_id}/video.mp4"] = b"KEEP-ME"
        store.objects[f"uploads/{expired_id}/parts/video/00001"] = b"DELETE-ME"

        cleaned = manager.cleanup_expired_uploads()
        assert cleaned == 1
        assert store.objects[f"uploads/{completed_id}/video.mp4"] == b"KEEP-ME"
        assert f"uploads/{expired_id}/parts/video/00001" not in store.objects

        with engine.connect() as conn:
            rows = dict(
                conn.execute(
                    text("SELECT id, status FROM upload_sessions WHERE id IN (:c, :e)"),
                    {"c": completed_id, "e": expired_id},
                ).all()
            )
        assert rows == {completed_id: "COMPLETED", expired_id: "EXPIRED"}
    finally:
        manager.close()


# ===========================================================================
# Track B Regression Edges: Collision Avoidance, Unassigned Session, Rejected
# ===========================================================================


def test_export_collision_avoidance_unassigned_session_and_selected_rejected_only(phase3_verify_stack) -> None:
    engine, settings, store, _, build_app = phase3_verify_stack
    sid = _insert_session(engine, channel_id=None, started_at="2026-12-30T11:45:00+00:00")

    # Two clips whose start/end format to the exact same second-level filename (sub-second diff)
    _, c1 = _insert_clip(engine, settings, store, sid, start_sec=10.1, end_sec=40.1, with_thumbnail=True)
    _, c2 = _insert_clip(engine, settings, store, sid, start_sec=10.2, end_sec=40.2, with_thumbnail=True)
    _, c_rej = _insert_clip(
        engine,
        settings,
        store,
        sid,
        start_sec=60.0,
        end_sec=90.0,
        review_status="REJECTED",
        with_thumbnail=False,
    )

    with TestClient(build_app()) as client:
        # Selected only a REJECTED clip with default include_rejected=false -> 422 EXPORT_EMPTY_SELECTION
        _assert_problem(
            client.post("/api/v1/exports", json={"scope": "selected", "clip_ids": [c_rej]}),
            422,
            "EXPORT_EMPTY_SELECTION",
        )

        # Unassigned session export with colliding formatted clip names and thumbnails
        res = client.post(
            "/api/v1/exports",
            json={"scope": "session", "session_id": sid, "include_thumbnails": True},
        )
        assert res.status_code == 202
        job_id = res.json()["job_id"]
        assert res.json()["total_clips"] == 2

        deadline = time.monotonic() + 5.0
        poll = None
        while time.monotonic() < deadline:
            poll = client.get(f"/api/v1/exports/{job_id}").json()
            if poll["status"] in ("READY", "FAILED"):
                break
            time.sleep(0.02)
        assert poll is not None and poll["status"] == "READY"

        with zipfile.ZipFile(io.BytesIO(store.objects[f"exports/{job_id}.zip"])) as zf:
            names = zf.namelist()
            mp4s = [n for n in names if n.endswith(".mp4")]
            jpgs = [n for n in names if n.endswith("_product.jpg")]
            assert len(mp4s) == 2
            assert len(set(mp4s)) == 2
            assert len(jpgs) == 2
            assert len(set(jpgs)) == 2
            manifest = json.loads(zf.read("manifest.json"))
            assert {item["clip_id"] for item in manifest} == {c1, c2}
            assert {item["archive_path"] for item in manifest} == set(mp4s)

        # Malformed UUID checks on export endpoints
        for method, path in (
            ("GET", "/api/v1/exports/not-a-uuid"),
            ("GET", "/api/v1/exports/not-a-uuid/download"),
            ("DELETE", "/api/v1/exports/not-a-uuid"),
        ):
            _assert_problem(client.request(method, path), 422, "VALIDATION_ERROR")

        # Concurrent export submissions complete cleanly without contention
        concurrent_ids = [
            client.post("/api/v1/exports", json={"scope": "selected", "clip_ids": [c1]}).json()["job_id"],
            client.post("/api/v1/exports", json={"scope": "selected", "clip_ids": [c2]}).json()["job_id"],
            client.post("/api/v1/exports", json={"scope": "session", "session_id": sid}).json()["job_id"],
        ]
        for jid in concurrent_ids:
            done = None
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                done = client.get(f"/api/v1/exports/{jid}").json()
                if done["status"] in ("READY", "FAILED"):
                    break
                time.sleep(0.02)
            assert done is not None and done["status"] == "READY"
            assert f"exports/{jid}.zip" in store.objects

        # Explicit EXPIRED status row returns 410 EXPORT_EXPIRED even with null expires_at
        expired_id = str(uuid4())
        with engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO export_jobs (id, scope, filter_json, status, total_clips, processed_clips)
                    VALUES (:id, 'session', '{}', 'EXPIRED', 1, 1)
                """),
                {"id": expired_id},
            )
        _assert_problem(client.get(f"/api/v1/exports/{expired_id}/download"), 410, "EXPORT_EXPIRED")
        assert client.get(f"/api/v1/exports/{expired_id}").json()["download_url"] is None


# ===========================================================================
# Track C Regression Edges: Multi-Unassigned Aggregation, Failed Cut, SSE
# ===========================================================================


def test_library_unassigned_aggregation_empty_session_and_wildcard_search(phase3_verify_stack) -> None:
    engine, settings, store, _, build_app = phase3_verify_stack
    now = datetime.now(UTC)

    chan = _insert_channel(engine, "clean_shop")
    _insert_session(engine, channel_id=chan, started_at=(now - timedelta(minutes=2)).isoformat())

    s_u1 = _insert_session(engine, channel_id=None, started_at=(now - timedelta(minutes=20)).isoformat())
    s_u2 = _insert_session(engine, channel_id=None, started_at=(now - timedelta(minutes=5)).isoformat())

    _insert_clip(
        engine,
        settings,
        store,
        s_u1,
        start_sec=10.0,
        end_sec=40.0,
        review_status="APPROVED",
        product_name="100% Cotton Tee",
    )
    _insert_clip(
        engine,
        settings,
        store,
        s_u1,
        start_sec=100.0,
        end_sec=140.0,
        review_status="APPROVED",
        product_name="Silk Scarf",
    )
    _, pending_vlm_cid = _insert_clip(
        engine,
        settings,
        store,
        s_u2,
        start_sec=10.0,
        end_sec=40.0,
        cut_status="READY",
        vlm_status="PENDING",
        with_thumbnail=False,
    )
    _, failed_cut_cid = _insert_clip(
        engine,
        settings,
        store,
        s_u2,
        start_sec=50.0,
        end_sec=80.0,
        cut_status="FAILED",
        vlm_status="FAILED",
        with_thumbnail=False,
    )
    assert pending_vlm_cid is not None and failed_cut_cid is not None

    with TestClient(build_app()) as client:
        # Level 1 aggregates only unassigned sessions with >= 1 completed clip and hides empty channels
        channels = client.get("/api/v1/library/channels").json()
        assert all(row["channel_id"] != chan for row in channels)
        unassigned_rows = [row for row in channels if row["channel_id"] == "unassigned"]
        assert len(unassigned_rows) == 1
        assert unassigned_rows[0]["session_count"] == 1
        assert unassigned_rows[0]["clip_count"] == 2
        assert unassigned_rows[0]["approved_count"] == 2
        assert unassigned_rows[0]["latest_session_id"] == s_u1

        # Level 2 returns empty list for channel whose sessions have 0 completed clips
        sess_res = client.get(f"/api/v1/library/channels/{chan}/sessions")
        assert sess_res.status_code == 200
        assert sess_res.json() == []
        assert [row["session_id"] for row in client.get("/api/v1/library/channels/unassigned/sessions").json()] == [
            s_u1
        ]

        # Level 3 excludes incomplete clips (FAILED cut and PENDING vlm)
        clips_page = client.get(f"/api/v1/library/clips?session_id={s_u2}").json()
        assert clips_page["total"] == 0
        assert clips_page["items"] == []

        # Literal "%" search only matches items containing "%" rather than matching everything
        pct_items = client.get("/api/v1/library/clips", params={"q": "100%"}).json()["items"]
        assert len(pct_items) == 1
        assert pct_items[0]["product"]["product_name"] == "100% Cotton Tee"

        _assert_problem(client.get("/api/v1/library/clips?channel_id=not-a-uuid"), 422, "VALIDATION_ERROR")
        _assert_problem(client.get("/api/v1/library/clips?session_id=not-a-uuid"), 422, "VALIDATION_ERROR")
        _assert_problem(client.get("/api/v1/sessions/not-a-uuid/progress"), 422, "VALIDATION_ERROR")


def test_progress_terminal_partial_failed_and_sse_terminal_transitions(phase3_verify_stack, monkeypatch) -> None:
    engine, settings, store, _, build_app = phase3_verify_stack
    s_partial = _insert_session(engine, status="PARTIAL")
    s_failed = _insert_session(engine, status="FAILED")
    _, clip_id = _insert_clip(
        engine, settings, store, s_partial, start_sec=10.0, end_sec=40.0, review_status="APPROVED"
    )

    with TestClient(build_app()) as client:
        for sid in (s_partial, s_failed):
            res = client.get(f"/api/v1/sessions/{sid}/progress")
            assert res.status_code == 200
            body = res.json()
            assert body["live_edge_lag_sec"] is None
            assert body["eta_sec"] is None

    # Verify SSE emits terminal upload.progress (COMPLETED), export.ready (FAILED), and subsequent clip.reviewed
    upload_id = str(uuid4())
    export_id = str(uuid4())
    exp_iso = (datetime.now(UTC) + timedelta(hours=24)).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO upload_sessions (
                    id, status, files_json, bytes_received, total_bytes, minio_prefix, expires_at
                ) VALUES (:id, 'VALIDATING', '{}', 1000, 1000, :prefix, :exp)
            """),
            {"id": upload_id, "prefix": f"uploads/{upload_id}/", "exp": exp_iso},
        )
        conn.execute(
            text("""
                INSERT INTO export_jobs (
                    id, scope, filter_json, status, total_clips, processed_clips
                ) VALUES (:id, 'session', '{}', 'BUILDING', 1, 0)
            """),
            {"id": export_id},
        )

    reconciled = threading.Event()
    real_reconcile = sse._reconcile_snapshot

    def track_baseline(*args, **kwargs):
        frames = real_reconcile(*args, **kwargs)
        reconciled.set()
        return frames

    monkeypatch.setattr(sse, "_reconcile_snapshot", track_baseline)

    def offline(*_args, **_kwargs):
        raise KafkaException("broker offline")

    @asynccontextmanager
    async def open_sse(app):
        incoming, outgoing = asyncio.Queue(), asyncio.Queue()
        await incoming.put({"type": "http.request", "body": b"", "more_body": False})
        scope = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "method": "GET",
            "path": "/api/v1/sessions/stream",
            "headers": [],
            "query_string": b"",
            "scheme": "http",
            "http_version": "1.1",
            "server": ("testserver", 80),
            "client": ("127.0.0.1", 1234),
        }

        async def receive():
            return await asyncio.wait_for(outgoing.get(), timeout=3)

        async def frame(expected: str) -> dict:
            deadline = asyncio.get_running_loop().time() + 3.0
            seen: list[str] = []
            while True:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    raise AssertionError(f"Timed out waiting for SSE event {expected!r}; saw {seen}")
                message = await asyncio.wait_for(outgoing.get(), timeout=remaining)
                body = message["body"].decode()
                if body.startswith(":"):
                    continue
                event_name = "message"
                data_str = "{}"
                for line in body.removesuffix("\n\n").split("\n"):
                    if line.startswith("event: "):
                        event_name = line.removeprefix("event: ")
                    elif line.startswith("data: "):
                        data_str = line.removeprefix("data: ")
                if event_name == expected:
                    return json.loads(data_str)
                seen.append(event_name)

        async with app.router.lifespan_context(app):
            task = asyncio.create_task(app(scope, incoming.get, outgoing.put))
            try:
                response = await receive()
                assert response["status"] == 200
                assert (await receive())["body"] == b": connected\n\n"
                yield frame
            finally:
                await incoming.put({"type": "http.disconnect"})
                await asyncio.wait_for(task, timeout=3)

    async def run() -> None:
        async with open_sse(build_app(kafka_consumer_factory=offline)) as frame:
            assert await asyncio.to_thread(reconciled.wait, 3)

            with engine.begin() as conn:
                conn.execute(
                    text("UPDATE upload_sessions SET status = 'COMPLETED', session_id = :sid WHERE id = :id"),
                    {"id": upload_id, "sid": s_partial},
                )
            up_evt = await frame("upload.progress")
            assert up_evt["status"] == "COMPLETED"
            assert up_evt["session_id"] == s_partial

            with engine.begin() as conn:
                conn.execute(
                    text("UPDATE export_jobs SET status = 'FAILED', error_message = 'MinIO down' WHERE id = :id"),
                    {"id": export_id},
                )
            exp_evt = await frame("export.ready")
            assert exp_evt["job_id"] == export_id
            assert exp_evt["status"] == "FAILED"
            assert exp_evt["download_url"] is None

            with engine.begin() as conn:
                conn.execute(
                    text("UPDATE clips SET review_status = 'REJECTED', review_note = 'Duplicate' WHERE id = :cid"),
                    {"cid": clip_id},
                )
            rev_evt = await frame("clip.reviewed")
            assert rev_evt["clip_id"] == clip_id
            assert rev_evt["review_status"] == "REJECTED"

    asyncio.run(run())
