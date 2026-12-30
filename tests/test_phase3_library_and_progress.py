"""Phase 3 blind TDD Red tests for Track C: 3-level Shorts Library, Session Progress & SSE."""

from __future__ import annotations

import asyncio
import json
import threading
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
from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements
from serving.common.events import make_highlight_id, make_seed_id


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

    def get_object(self, *, Bucket: str, Key: str, Range: str | None = None):
        data = self.objects[Key]
        if Range:
            start, end = map(int, Range.removeprefix("bytes=").split("-"))
            data = data[start : end + 1]
        return {"Body": BytesIO(data), "ContentLength": len(data)}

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


@pytest.fixture
def library_stack(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'phase3_library.sqlite'}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    with engine.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)

    settings = Settings(
        _env_file=None,
        cors_origins="https://workspace.example",
    )
    store = _ObjectStore()

    def build_app(**overrides):
        overrides.setdefault("kafka_producer", object())
        return create_app(
            settings,
            db_engine=engine,
            s3_client=store,
            public_s3_client=object(),
            sse_poll_interval_sec=0.02,
            **overrides,
        )

    yield engine, settings, store, build_app
    engine.dispose()


def _assert_problem(response, status: int, error_code: str) -> None:
    assert response.status_code == status
    assert response.headers["content-type"] == "application/problem+json"
    body = response.json()
    assert body["status"] == status
    assert body["error_code"] == error_code
    assert "Traceback" not in response.text


def _insert_channel(
    engine,
    unique_id: str,
    *,
    display_name: str | None = None,
    priority: str = "normal",
    group_name: str | None = None,
    live_status: str = "OFFLINE",
) -> str:
    cid = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO channels (
                    id, unique_id, display_name, enabled, priority, group_name,
                    live_status, poll_interval_sec, created_at, updated_at
                ) VALUES (:id, :uid, :dname, 1, :pri, :grp, :live, 30, :at, :at)
            """),
            {
                "id": cid,
                "uid": unique_id,
                "dname": display_name or f"Shop {unique_id}",
                "pri": priority,
                "grp": group_name,
                "live": live_status,
                "at": now_iso,
            },
        )
    return cid


def _insert_session(
    engine,
    *,
    channel_id: str | None = None,
    source_mode: str = "replay",
    room_title: str | None = "Flash Sale Live",
    status: str = "READY",
    started_at: str | None = None,
    duration_sec: float | None = 600.0,
    total_segments: int = 4,
    processed_segments: int = 4,
    processed_minutes: float = 2.0,
    error_message: str | None = None,
) -> str:
    sid = str(uuid4())
    ts = started_at or datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO sessions (
                    id, channel_id, source_mode, room_title, status, ws_status,
                    total_segments, processed_segments, processed_minutes, duration_sec,
                    highlights_finalized, error_message, started_at, updated_at
                ) VALUES (
                    :id, :cid, :mode, :title, :status, 'REPLAY',
                    :total_seg, :proc_seg, :proc_min, :dur,
                    1, :err, :started, :started
                )
            """),
            {
                "id": sid,
                "cid": channel_id,
                "mode": source_mode,
                "title": room_title,
                "status": status,
                "total_seg": total_segments,
                "proc_seg": processed_segments,
                "proc_min": processed_minutes,
                "dur": duration_sec,
                "err": error_message,
                "started": ts,
            },
        )
    return sid


def _insert_clip(
    engine,
    settings: Settings,
    store: _ObjectStore,
    session_id: str,
    *,
    start_sec: float = 40.0,
    end_sec: float = 120.0,
    confidence: float = 0.85,
    cut_status: str = "READY",
    vlm_status: str = "READY",
    review_status: str = "UNREVIEWED",
    review_note: str | None = None,
    reviewed_at: str | None = None,
    product_name: str | None = "Serum C",
    price_text: str | None = "199.000d",
    promo_text: str | None = "Freeship",
    highlight_type: str = "flash_deal",
    summary: str = "Flash deal summary",
    special_reason: str = "Viewer spike",
    with_thumbnail: bool = True,
    created_at: str | None = None,
) -> str:
    now_iso = created_at or datetime.now(UTC).isoformat()
    seed_id = make_seed_id(session_id, int(start_sec // 5), int(start_sec // 5) + 1)
    hid = make_highlight_id(session_id, start_sec, end_sec)
    cid = str(uuid4())
    expl = json.dumps(
        {
            "highlight_type": highlight_type,
            "summary": summary,
            "special_reason": special_reason,
            "call_to_action": "Tap basket",
            "evidence": [],
            "uncertainties": [],
            "confidence": 0.9,
        }
    )
    video_key = f"clips/{session_id}/{hid}.mp4"
    img_key = f"clips/{session_id}/{hid}_product.jpg"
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
                    vlm_status, vlm_error, product_name, price_text, promo_text, product_confidence,
                    product_image_uri, best_frame_index, explanation_json, review_status, review_note,
                    reviewed_at, created_at, updated_at
                ) VALUES (
                    :id, :sid, :hid, :cut_status, :cut_err, :vuri, :cmode,
                    :as_sec, :ae_sec, :dur, :fsize, :clat,
                    :vlm_status, :verr, :pname, :ptext, :promo, :pconf,
                    :iuri, :bframe, :expl, :rstatus, :rnote, :rat, :at, :at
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
                "fsize": None if cut_status == "FAILED" else 4096,
                "clat": None if cut_status == "FAILED" else 50,
                "vlm_status": vlm_status,
                "verr": "VLM timeout" if vlm_status == "FAILED" else None,
                "pname": product_name if vlm_status == "READY" else None,
                "ptext": price_text if vlm_status == "READY" else None,
                "promo": promo_text if vlm_status == "READY" else None,
                "pconf": 0.94 if vlm_status == "READY" else None,
                "iuri": (
                    f"s3://{settings.minio_bucket}/{img_key}" if (with_thumbnail and vlm_status == "READY") else None
                ),
                "bframe": int(start_sec // 5) if vlm_status == "READY" else None,
                "expl": expl if vlm_status == "READY" else None,
                "rstatus": review_status,
                "rnote": review_note,
                "rat": reviewed_at,
                "at": now_iso,
            },
        )
    if cut_status == "READY":
        store.objects[video_key] = b"MP4"
    if with_thumbnail and vlm_status == "READY":
        store.objects[img_key] = b"JPG"
    return cid


# ===========================================================================
# AC 12: Level 1 Library Channels + Virtual Unassigned Bucket
# ===========================================================================


def test_ac12_library_channels_ordering_counts_and_virtual_unassigned_bucket(library_stack) -> None:
    engine, settings, store, build_app = library_stack
    now = datetime.now(UTC)

    c_older = _insert_channel(engine, "older_shop", priority="normal", group_name="fashion", live_status="OFFLINE")
    c_newer = _insert_channel(engine, "newer_shop", priority="high", group_name="beauty", live_status="LIVE")
    c_empty = _insert_channel(engine, "empty_shop", priority="low")
    c_incomplete_only = _insert_channel(engine, "pending_shop", priority="normal", live_status="RECORDING")

    s_old = _insert_session(engine, channel_id=c_older, started_at=(now - timedelta(hours=3)).isoformat())
    s_new = _insert_session(engine, channel_id=c_newer, started_at=(now - timedelta(minutes=10)).isoformat())
    s_new_incomplete = _insert_session(engine, channel_id=c_newer, started_at=(now - timedelta(minutes=5)).isoformat())
    s_new_empty = _insert_session(engine, channel_id=c_newer, started_at=(now - timedelta(minutes=3)).isoformat())
    s_incomplete_only = _insert_session(
        engine, channel_id=c_incomplete_only, started_at=(now - timedelta(minutes=2)).isoformat()
    )
    s_u_incomplete = _insert_session(engine, channel_id=None, started_at=(now - timedelta(minutes=4)).isoformat())

    _insert_clip(engine, settings, store, s_old, review_status="APPROVED")
    _insert_clip(engine, settings, store, s_new, start_sec=10.0, end_sec=40.0, review_status="APPROVED")
    _insert_clip(engine, settings, store, s_new, start_sec=50.0, end_sec=90.0, review_status="UNREVIEWED")
    # Incomplete clips in s_new_incomplete (including an APPROVED PENDING clip) must be excluded from all counts
    _insert_clip(
        engine,
        settings,
        store,
        s_new_incomplete,
        start_sec=10.0,
        end_sec=40.0,
        cut_status="READY",
        vlm_status="PENDING",
        review_status="APPROVED",
    )
    _insert_clip(
        engine,
        settings,
        store,
        s_new_incomplete,
        start_sec=50.0,
        end_sec=80.0,
        cut_status="FAILED",
        vlm_status="FAILED",
    )
    # Channel with only incomplete clips must not appear in Level 1
    _insert_clip(
        engine,
        settings,
        store,
        s_incomplete_only,
        start_sec=10.0,
        end_sec=40.0,
        cut_status="READY",
        vlm_status="PENDING",
        review_status="APPROVED",
    )
    _insert_clip(
        engine,
        settings,
        store,
        s_incomplete_only,
        start_sec=50.0,
        end_sec=80.0,
        cut_status="FAILED",
        vlm_status="PENDING",
    )
    # Unassigned session with only incomplete clip must not trigger unassigned bucket
    _insert_clip(
        engine,
        settings,
        store,
        s_u_incomplete,
        start_sec=10.0,
        end_sec=40.0,
        cut_status="READY",
        vlm_status="FAILED",
    )
    assert s_new_empty is not None and c_empty is not None

    with TestClient(build_app()) as client:
        # 1. Zero completed unassigned sessions -> no "unassigned" bucket, empty/incomplete channels hidden
        res_no_unassigned = client.get("/api/v1/library/channels")
        assert res_no_unassigned.status_code == 200
        items = res_no_unassigned.json()
        assert [row["channel_id"] for row in items] == [c_newer, c_older]
        assert all(row["channel_id"] != "unassigned" for row in items)

        first = items[0]
        assert first["unique_id"] == "newer_shop"
        assert first["priority"] == "high"
        assert first["group_name"] == "beauty"
        assert first["live_status"] == "LIVE"
        assert first["session_count"] == 1
        assert first["clip_count"] == 2
        assert first["approved_count"] == 1
        assert first["latest_session_id"] == s_new
        assert first["latest_session_at"] is not None

    # 2. Add unassigned session with completed clip -> virtual "unassigned" bucket appears
    s_unassigned = _insert_session(engine, channel_id=None, started_at=(now - timedelta(minutes=1)).isoformat())
    _insert_clip(engine, settings, store, s_unassigned, review_status="APPROVED")

    with TestClient(build_app()) as client:
        res_with_unassigned = client.get("/api/v1/library/channels")
        assert res_with_unassigned.status_code == 200
        rows = res_with_unassigned.json()
        assert rows[0]["channel_id"] == "unassigned"
        assert rows[0]["session_count"] == 1
        assert rows[0]["clip_count"] == 1
        assert rows[0]["approved_count"] == 1
        assert rows[0]["latest_session_id"] == s_unassigned


# ===========================================================================
# AC 13: Level 2 Library Channel Sessions
# ===========================================================================


def test_ac13_library_channel_sessions_pagination_thumbnails_and_errors(library_stack) -> None:
    engine, settings, store, build_app = library_stack
    now = datetime.now(UTC)

    chan_id = _insert_channel(engine, "alpha_shop")
    chan_incomplete_id = _insert_channel(engine, "incomplete_shop")
    s_old = _insert_session(
        engine,
        channel_id=chan_id,
        room_title="Morning Live",
        started_at=(now - timedelta(hours=2)).isoformat(),
        duration_sec=400.0,
    )
    s_new = _insert_session(
        engine,
        channel_id=chan_id,
        room_title="Evening Live",
        started_at=(now - timedelta(minutes=20)).isoformat(),
        duration_sec=900.0,
    )
    s_incomplete = _insert_session(
        engine,
        channel_id=chan_id,
        room_title="Pending Only Live",
        started_at=(now - timedelta(minutes=15)).isoformat(),
        duration_sec=300.0,
    )
    s_empty = _insert_session(
        engine,
        channel_id=chan_id,
        room_title="Empty Live",
        started_at=(now - timedelta(minutes=10)).isoformat(),
        duration_sec=200.0,
    )
    s_chan_incomplete = _insert_session(
        engine,
        channel_id=chan_incomplete_id,
        room_title="Incomplete Channel Live",
        started_at=(now - timedelta(minutes=12)).isoformat(),
    )
    s_unassigned = _insert_session(
        engine,
        channel_id=None,
        room_title="Uploaded Replay",
        started_at=(now - timedelta(minutes=5)).isoformat(),
    )
    s_unassigned_incomplete = _insert_session(
        engine,
        channel_id=None,
        room_title="Failed Upload Replay",
        started_at=(now - timedelta(minutes=3)).isoformat(),
    )

    _insert_clip(
        engine,
        settings,
        store,
        s_old,
        start_sec=10.0,
        end_sec=40.0,
        confidence=0.80,
        vlm_status="READY",
        review_status="UNREVIEWED",
        product_name="Old Product",
        with_thumbnail=True,
    )
    # Higher-ranked clip in s_new is VLM PENDING (and APPROVED), lower-ranked is READY -> only READY counts
    _insert_clip(
        engine,
        settings,
        store,
        s_new,
        start_sec=10.0,
        end_sec=40.0,
        confidence=0.95,
        vlm_status="PENDING",
        review_status="APPROVED",
        with_thumbnail=False,
    )
    cid_ready = _insert_clip(
        engine,
        settings,
        store,
        s_new,
        start_sec=60.0,
        end_sec=120.0,
        confidence=0.82,
        vlm_status="READY",
        review_status="APPROVED",
        product_name="Kem chong nang",
        with_thumbnail=True,
    )
    _insert_clip(
        engine,
        settings,
        store,
        s_incomplete,
        start_sec=10.0,
        end_sec=40.0,
        cut_status="READY",
        vlm_status="PENDING",
    )
    _insert_clip(
        engine,
        settings,
        store,
        s_chan_incomplete,
        start_sec=10.0,
        end_sec=40.0,
        cut_status="READY",
        vlm_status="FAILED",
    )
    _insert_clip(engine, settings, store, s_unassigned, product_name="Uploaded Product")
    _insert_clip(
        engine,
        settings,
        store,
        s_unassigned_incomplete,
        start_sec=10.0,
        end_sec=40.0,
        cut_status="FAILED",
        vlm_status="FAILED",
    )
    assert s_empty is not None

    with TestClient(build_app()) as client:
        res = client.get(f"/api/v1/library/channels/{chan_id}/sessions")
        assert res.status_code == 200
        rows = res.json()
        assert [row["session_id"] for row in rows] == [s_new, s_old]
        assert rows[0]["room_title"] == "Evening Live"
        assert rows[0]["clip_count"] == 1
        assert rows[0]["approved_count"] == 1
        assert rows[0]["cover_thumbnail_url"] == f"/api/v1/clips/{cid_ready}/product-image"
        assert rows[0]["top_product_name"] == "Kem chong nang"

        # limit & offset
        paged = client.get(f"/api/v1/library/channels/{chan_id}/sessions?limit=1&offset=1").json()
        assert [row["session_id"] for row in paged] == [s_old]

        # Valid channel with 0 completed clips returns 200 []
        empty_chan_rows = client.get(f"/api/v1/library/channels/{chan_incomplete_id}/sessions")
        assert empty_chan_rows.status_code == 200
        assert empty_chan_rows.json() == []

        # Literal "unassigned" excludes incomplete-only unassigned sessions
        unassigned_rows = client.get("/api/v1/library/channels/unassigned/sessions")
        assert unassigned_rows.status_code == 200
        assert [row["session_id"] for row in unassigned_rows.json()] == [s_unassigned]
        assert unassigned_rows.json()[0]["channel_id"] is None

        # Unknown UUID -> 404 CHANNEL_NOT_FOUND
        _assert_problem(client.get(f"/api/v1/library/channels/{uuid4()}/sessions"), 404, "CHANNEL_NOT_FOUND")
        # Malformed non-UUID -> 422 VALIDATION_ERROR
        _assert_problem(client.get("/api/v1/library/channels/not-a-uuid/sessions"), 422, "VALIDATION_ERROR")


# ===========================================================================
# AC 14: Level 3 Library Clips Search, Multi-Facet Filter, Sort & Pagination
# ===========================================================================


def test_ac14_library_clips_search_filters_sorting_and_pagination(library_stack) -> None:
    engine, settings, store, build_app = library_stack
    now = datetime.now(UTC)

    c_alpha = _insert_channel(engine, "alpha_beauty")
    c_beta = _insert_channel(engine, "beta_fashion")
    s_alpha = _insert_session(engine, channel_id=c_alpha, started_at=(now - timedelta(hours=1)).isoformat())
    s_beta = _insert_session(engine, channel_id=c_beta, started_at=(now - timedelta(hours=2)).isoformat())
    s_unassigned = _insert_session(engine, channel_id=None, started_at=(now - timedelta(minutes=30)).isoformat())

    clip_a1 = _insert_clip(
        engine,
        settings,
        store,
        s_alpha,
        start_sec=10.0,
        end_sec=40.0,
        confidence=0.93,
        review_status="APPROVED",
        review_note="Great hook",
        reviewed_at=now.isoformat(),
        vlm_status="READY",
        product_name="Serum Vitamin C",
        promo_text="Freeship Extra",
        highlight_type="flash_deal",
        summary="Deep hydration drop",
        special_reason="Unique keyword burst",
        created_at=(now - timedelta(minutes=10)).isoformat(),
    )
    clip_a2 = _insert_clip(
        engine,
        settings,
        store,
        s_alpha,
        start_sec=50.0,
        end_sec=150.0,
        confidence=0.72,
        review_status="UNREVIEWED",
        vlm_status="READY",
        product_name="Cotton Tee",
        promo_text="Buy 2 get 1",
        highlight_type="bundle_offer",
        summary="Combo demo",
        special_reason="Texture close up",
        created_at=(now - timedelta(days=3)).isoformat(),
    )
    clip_b1 = _insert_clip(
        engine,
        settings,
        store,
        s_beta,
        start_sec=20.0,
        end_sec=60.0,
        confidence=0.81,
        review_status="REJECTED",
        vlm_status="READY",
        product_name="Denim Jacket",
        promo_text="Flash voucher",
        highlight_type="demo_proof",
        summary="Fit showcase",
        special_reason="High retention",
        created_at=(now - timedelta(minutes=5)).isoformat(),
    )
    clip_u1 = _insert_clip(
        engine,
        settings,
        store,
        s_unassigned,
        start_sec=15.0,
        end_sec=55.0,
        confidence=0.65,
        review_status="UNREVIEWED",
        vlm_status="READY",
        product_name="Lip Tint",
        promo_text="Gift included",
        highlight_type="flash_deal",
        summary="Shade swatch",
        special_reason="Comment spike",
        created_at=(now - timedelta(minutes=2)).isoformat(),
    )
    # Incomplete clips across cut_status / vlm_status combinations must NEVER appear in /api/v1/library/clips
    _insert_clip(
        engine,
        settings,
        store,
        s_beta,
        start_sec=70.0,
        end_sec=100.0,
        confidence=0.99,
        cut_status="READY",
        vlm_status="FAILED",
        with_thumbnail=False,
        created_at=(now - timedelta(minutes=1)).isoformat(),
    )
    _insert_clip(
        engine,
        settings,
        store,
        s_unassigned,
        start_sec=70.0,
        end_sec=100.0,
        confidence=0.98,
        cut_status="READY",
        vlm_status="PENDING",
        with_thumbnail=False,
        created_at=(now - timedelta(minutes=1)).isoformat(),
    )
    _insert_clip(
        engine,
        settings,
        store,
        s_alpha,
        start_sec=160.0,
        end_sec=190.0,
        confidence=0.97,
        cut_status="FAILED",
        vlm_status="READY",
        product_name="Hidden Failed Cut",
        created_at=(now - timedelta(minutes=1)).isoformat(),
    )

    with TestClient(build_app()) as client:
        # 1. Full list sorted newest first + schema completeness (only READY/READY clips)
        all_res = client.get("/api/v1/library/clips?sort=newest&limit=50&offset=0")
        assert all_res.status_code == 200
        all_body = all_res.json()
        assert all_body["total"] == 4
        assert [i["clip_id"] for i in all_body["items"]] == [clip_u1, clip_b1, clip_a1, clip_a2]
        assert all(i["cut_status"] == "READY" and i["vlm_status"] == "READY" for i in all_body["items"])

        sample = next(i for i in all_body["items"] if i["clip_id"] == clip_a1)
        for required_key in (
            "clip_id",
            "highlight_id",
            "session_id",
            "channel_id",
            "unique_id",
            "rank",
            "start_sec",
            "end_sec",
            "duration_sec",
            "confidence",
            "expansion_mode",
            "cut_status",
            "vlm_status",
            "review_status",
            "review_note",
            "reviewed_at",
            "stream_url",
            "download_url",
            "product",
            "explanation",
            "created_at",
        ):
            assert required_key in sample
        assert sample["product"]["product_name"] == "Serum Vitamin C"
        assert sample["explanation"]["highlight_type"] == "flash_deal"

        # 2. q matches product_name, promo_text, summary, special_reason, unique_id (case-insensitive)
        for term, expected_ids in (
            ("vitamin c", [clip_a1]),
            ("freeship extra", [clip_a1]),
            ("hydration", [clip_a1]),
            ("texture close up", [clip_a2]),
            ("beta_fashion", [clip_b1]),
        ):
            q_items = client.get(f"/api/v1/library/clips?q={term}").json()["items"]
            assert [i["clip_id"] for i in q_items] == expected_ids
        assert client.get("/api/v1/library/clips?q=Hidden Failed Cut").json()["total"] == 0

        # 3. Faceted filters
        assert [i["clip_id"] for i in client.get(f"/api/v1/library/clips?channel_id={c_alpha}").json()["items"]] == [
            clip_a1,
            clip_a2,
        ]
        assert [i["clip_id"] for i in client.get("/api/v1/library/clips?channel_id=unassigned").json()["items"]] == [
            clip_u1
        ]
        assert [i["clip_id"] for i in client.get(f"/api/v1/library/clips?session_id={s_beta}").json()["items"]] == [
            clip_b1
        ]
        assert [i["clip_id"] for i in client.get("/api/v1/library/clips?review_status=APPROVED").json()["items"]] == [
            clip_a1
        ]
        # Explicit vlm_status=PENDING / FAILED conjuncts with vlm_status='READY' and returns empty page
        for non_ready in ("PENDING", "FAILED"):
            non_ready_page = client.get(f"/api/v1/library/clips?vlm_status={non_ready}").json()
            assert non_ready_page["total"] == 0
            assert non_ready_page["items"] == []
        assert client.get("/api/v1/library/clips?vlm_status=READY").json()["total"] == 4
        assert [
            i["clip_id"] for i in client.get("/api/v1/library/clips?highlight_type=bundle_offer").json()["items"]
        ] == [clip_a2]
        assert [i["clip_id"] for i in client.get("/api/v1/library/clips?min_confidence=0.9").json()["items"]] == [
            clip_a1
        ]

        date_filtered = client.get(
            "/api/v1/library/clips",
            params={
                "date_from": (now - timedelta(hours=1)).isoformat(),
                "date_to": (now + timedelta(minutes=1)).isoformat(),
            },
        ).json()["items"]
        assert {i["clip_id"] for i in date_filtered} == {clip_u1, clip_b1, clip_a1}

        # 4. Sorting (confidence, duration, rank) & pagination
        by_conf = client.get("/api/v1/library/clips?sort=confidence").json()["items"]
        assert [i["clip_id"] for i in by_conf] == [clip_a1, clip_b1, clip_a2, clip_u1]

        by_dur = client.get("/api/v1/library/clips?sort=duration").json()["items"]
        assert by_dur[0]["clip_id"] == clip_a2

        by_rank = client.get(f"/api/v1/library/clips?session_id={s_alpha}&sort=rank").json()["items"]
        assert [i["rank"] for i in by_rank] == [1, 2]

        paged = client.get("/api/v1/library/clips?sort=confidence&limit=2&offset=1").json()
        assert paged["total"] == 4
        assert paged["limit"] == 2
        assert paged["offset"] == 1
        assert [i["clip_id"] for i in paged["items"]] == [clip_b1, clip_a2]

        # 5. Isolated invalid query params -> 422 VALIDATION_ERROR
        for bad_query in (
            "/api/v1/library/clips?limit=0",
            "/api/v1/library/clips?limit=201",
            "/api/v1/library/clips?offset=-1",
            "/api/v1/library/clips?min_confidence=1.2",
            "/api/v1/library/clips?sort=bogus",
            "/api/v1/library/clips?review_status=MAYBE",
        ):
            _assert_problem(client.get(bad_query), 422, "VALIDATION_ERROR")


# ===========================================================================
# AC 15: Detailed Session Progress Endpoint
# ===========================================================================


def test_ac15_session_progress_stages_engagement_terminal_and_not_found(library_stack) -> None:
    engine, settings, store, build_app = library_stack
    now = datetime.now(UTC)

    # 1. Active session with segments, frames, seeds, highlights, clips, and failures
    active_sid = _insert_session(
        engine,
        status="STREAMING",
        started_at=(now - timedelta(minutes=2)).isoformat(),
        duration_sec=None,
        total_segments=4,
        processed_segments=3,
        processed_minutes=0.5,
    )
    with engine.begin() as conn:
        for idx, st, err in (
            (0, "SCORED", None),
            (1, "FEATURES_READY", None),
            (2, "COLLECTED", None),
            (3, "FAILED", "STT timeout"),
        ):
            conn.execute(
                text("""
                    INSERT INTO media_segments (
                        id, session_id, segment_index, actual_start_sec, actual_end_sec,
                        video_ts_uri, audio_flac_uri, frames_tar_uri, events_jsonl_uri,
                        status, error_message
                    ) VALUES (
                        :id, :sid, :idx, :s, :e,
                        's3://b/v.ts', 's3://b/a.flac', 's3://b/f.tar', 's3://b/e.jsonl',
                        :st, :err
                    )
                """),
                {
                    "id": str(uuid4()),
                    "sid": active_sid,
                    "idx": idx,
                    "s": idx * 10.0,
                    "e": (idx + 1) * 10.0,
                    "st": st,
                    "err": err,
                },
            )
        # Frames with engagement counts
        for fidx, viewers, likes, comments, gifts, shop in (
            (0, 120, 10, 4, 5, 1),
            (1, 350, 25, 12, 15, 2),
        ):
            conn.execute(
                text("""
                    INSERT INTO timeline_frames_5s (
                        session_id, frame_index, segment_index, start_sec, end_sec,
                        frames_tar_uri, frame_entry, comments_count, likes_count,
                        gift_diamonds, viewer_count, shopping_events_count, model2_score
                    ) VALUES (
                        :sid, :fidx, :seg, :s, :e,
                        's3://b/f.tar', 'f.jpg', :comm, :likes, :gifts, :viewers, :shop, :score
                    )
                """),
                {
                    "sid": active_sid,
                    "fidx": fidx,
                    "seg": fidx // 2,
                    "s": fidx * 5.0,
                    "e": (fidx + 1) * 5.0,
                    "comm": comments,
                    "likes": likes,
                    "gifts": gifts,
                    "viewers": viewers,
                    "shop": shop,
                    "score": 0.4 + 0.3 * fidx,
                },
            )
        # Pending seed + Expanded seed
        conn.execute(
            text("""
                INSERT INTO highlight_seeds (
                    id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec,
                    run_frame_count, confidence, model_version, status
                ) VALUES (:id, :sid, 0, 1, 1, 5.0, 2, 0.85, 'model2-v1', 'PENDING')
            """),
            {"id": make_seed_id(active_sid, 0, 1), "sid": active_sid},
        )

    vlm_failed_cid = _insert_clip(
        engine,
        settings,
        store,
        active_sid,
        start_sec=10.0,
        end_sec=40.0,
        cut_status="READY",
        vlm_status="FAILED",
    )
    cut_failed_cid = _insert_clip(
        engine,
        settings,
        store,
        active_sid,
        start_sec=50.0,
        end_sec=80.0,
        cut_status="FAILED",
        vlm_status="FAILED",
    )

    # 2. Terminal session with zero timeline_frames_5s rows -> null lag/eta and null engagement_summary
    terminal_sid = _insert_session(engine, status="READY", total_segments=2, processed_segments=2)

    with TestClient(build_app()) as client:
        active_res = client.get(f"/api/v1/sessions/{active_sid}/progress")
        assert active_res.status_code == 200
        body = active_res.json()
        assert body["session_id"] == active_sid
        assert body["status"] == "STREAMING"
        assert set(body["stages"]) == {"collect", "stt", "encode", "model2", "expand", "cut", "vlm"}
        for stage_name, counts in body["stages"].items():
            assert set(counts) == {"completed", "total", "failed"}, stage_name
        assert body["stages"]["collect"]["total"] == 4
        assert body["stages"]["cut"]["failed"] == 1
        assert body["stages"]["vlm"]["failed"] >= 1
        assert body["engagement_summary"] == {
            "viewer_peak": 350,
            "likes_total": 35,
            "comments_total": 16,
            "gifts_total": 20,
            "shopping_events_total": 3,
        }
        assert body["latest_error"]
        retry_map = {(item["target_type"], item["target_id"]) for item in body["retryable_items"]}
        assert ("clip_vlm", vlm_failed_cid) in retry_map
        assert ("clip_cut", cut_failed_cid) in retry_map

        term_res = client.get(f"/api/v1/sessions/{terminal_sid}/progress")
        assert term_res.status_code == 200
        term_body = term_res.json()
        assert term_body["live_edge_lag_sec"] is None
        assert term_body["eta_sec"] is None
        assert term_body["engagement_summary"] == {
            "viewer_peak": None,
            "likes_total": None,
            "comments_total": None,
            "gifts_total": None,
            "shopping_events_total": None,
        }

        _assert_problem(client.get(f"/api/v1/sessions/{uuid4()}/progress"), 404, "SESSION_NOT_FOUND")


# ===========================================================================
# AC 16: CORS PUT, Lifecycle Wiring & Workspace SSE Events
# ===========================================================================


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
async def _open_sse(app):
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
            try:
                message = await asyncio.wait_for(outgoing.get(), timeout=remaining)
            except TimeoutError as exc:
                raise AssertionError(f"Timed out waiting for SSE event {expected!r}; saw {seen}") from exc
            body = message["body"].decode()
            if body.startswith(":"):
                continue
            event_name, payload = _parse_raw_sse(body)
            if event_name == expected:
                return payload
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


def test_ac16_cors_put_and_lifespan_manager_wiring(library_stack) -> None:
    engine, settings, store, build_app = library_stack

    class _StubManager:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    up_mgr = _StubManager()
    exp_mgr = _StubManager()
    app = build_app(upload_manager=up_mgr, export_manager=exp_mgr)

    with TestClient(app) as client:
        preflight = client.options(
            f"/api/v1/uploads/{uuid4()}/parts/1",
            headers={
                "Origin": "https://workspace.example",
                "Access-Control-Request-Method": "PUT",
                "Access-Control-Request-Headers": "Content-Type",
            },
        )
        assert preflight.status_code == 200
        assert "PUT" in preflight.headers["access-control-allow-methods"].split(", ")
        assert app.state.resources.upload_manager is up_mgr
        assert app.state.resources.export_manager is exp_mgr

    assert exp_mgr.closed is True


def test_ac16_workspace_sse_emits_upload_export_and_clip_reviewed_events(library_stack, monkeypatch) -> None:
    engine, settings, store, build_app = library_stack
    sid = _insert_session(engine, status="READY")
    clip_id = _insert_clip(engine, settings, store, sid, review_status="UNREVIEWED")
    upload_id = str(uuid4())
    export_id = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()
    exp_iso = (datetime.now(UTC) + timedelta(hours=24)).isoformat()

    with engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO upload_sessions (
                    id, status, files_json, bytes_received, total_bytes, minio_prefix, expires_at
                ) VALUES (:id, 'INITIATED', '{}', 0, 1000, :prefix, :exp)
            """),
            {"id": upload_id, "prefix": f"uploads/{upload_id}/", "exp": exp_iso},
        )
        conn.execute(
            text("""
                INSERT INTO export_jobs (
                    id, scope, filter_json, status, total_clips, processed_clips
                ) VALUES (:id, 'session', '{}', 'PENDING', 2, 0)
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

    async def run() -> None:
        async with _open_sse(build_app(kafka_consumer_factory=offline)) as frame:
            assert await asyncio.to_thread(reconciled.wait, 3)

            with engine.begin() as conn:
                conn.execute(
                    text("UPDATE upload_sessions SET status = 'UPLOADING', bytes_received = 500 WHERE id = :id"),
                    {"id": upload_id},
                )
            up_evt = await frame("upload.progress")
            assert up_evt["upload_id"] == upload_id
            assert up_evt["status"] == "UPLOADING"
            assert up_evt["bytes_received"] == 500

            with engine.begin() as conn:
                conn.execute(
                    text("UPDATE export_jobs SET status = 'BUILDING', processed_clips = 1 WHERE id = :id"),
                    {"id": export_id},
                )
            exp_prog = await frame("export.progress")
            assert exp_prog["job_id"] == export_id
            assert exp_prog["processed_clips"] == 1

            with engine.begin() as conn:
                conn.execute(
                    text("""
                        UPDATE export_jobs
                        SET status = 'READY', processed_clips = 2, file_size_bytes = 2048,
                            zip_minio_uri = :uri, expires_at = :exp
                        WHERE id = :id
                    """),
                    {"id": export_id, "uri": f"s3://{settings.minio_bucket}/exports/{export_id}.zip", "exp": exp_iso},
                )
            exp_ready = await frame("export.ready")
            assert exp_ready["job_id"] == export_id
            assert exp_ready["status"] == "READY"
            assert exp_ready["download_url"] == f"/api/v1/exports/{export_id}/download"

            with engine.begin() as conn:
                conn.execute(
                    text("""
                        UPDATE clips
                        SET review_status = 'APPROVED', review_note = 'Sharp offer', reviewed_at = :rat
                        WHERE id = :cid
                    """),
                    {"cid": clip_id, "rat": now_iso},
                )
            rev_evt = await frame("clip.reviewed")
            assert rev_evt["clip_id"] == clip_id
            assert rev_evt["review_status"] == "APPROVED"
            assert rev_evt["review_note"] == "Sharp offer"

    asyncio.run(run())
