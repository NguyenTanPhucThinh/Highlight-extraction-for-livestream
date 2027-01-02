"""Phase 3 blind TDD Red tests for Track B: async multi-clip zip exports."""

from __future__ import annotations

import csv
import io
import json
import time
import zipfile
from datetime import UTC, datetime, timedelta
from io import BytesIO
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text

from serving.api.main import create_app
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
        return {"ETag": '"mock"'}

    def get_object(self, *, Bucket: str, Key: str, Range: str | None = None) -> dict[str, object]:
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
        if matching:
            yield {"Contents": matching}
        else:
            yield {}

    def delete_objects(self, *, Bucket: str, Delete: dict[str, object]) -> dict[str, object]:
        for item in Delete["Objects"]:
            self.objects.pop(item["Key"], None)
        return {}


@pytest.fixture
def export_stack(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'phase3_exports.sqlite'}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    with engine.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)

    settings = Settings(
        _env_file=None,
        cors_origins="https://workspace.example",
        export_zip_ttl_hours=24,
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


def _seed_export_clip(
    engine,
    settings: Settings,
    store: _ObjectStore,
    *,
    channel_id: str | None = None,
    unique_id: str = "shop_alpha",
    session_id: str | None = None,
    started_at: str | None = None,
    start_sec: float = 400.0,
    end_sec: float = 600.0,
    confidence: float = 0.87,
    cut_status: str = "READY",
    vlm_status: str = "READY",
    review_status: str = "UNREVIEWED",
    highlight_type: str = "flash_deal",
    product_name: str | None = "Ao thun cotton",
    price_text: str | None = "99.000d",
    promo_text: str | None = "Freeship",
    with_thumbnail: bool = True,
    mp4_bytes: bytes = b"FAKE-MP4-CLIP-BYTES",
    created_at: str | None = None,
):
    now_iso = created_at or datetime.now(UTC).isoformat()
    started_iso = started_at or "2026-12-30T09:30:00+00:00"
    with engine.begin() as conn:
        if channel_id is not None:
            existing_ch = conn.execute(text("SELECT id FROM channels WHERE id = :id"), {"id": channel_id}).first()
            if existing_ch is None:
                conn.execute(
                    text("""
                        INSERT INTO channels (id, unique_id, display_name, enabled, live_status, poll_interval_sec,
                                              created_at, updated_at)
                        VALUES (:id, :uid, :name, 1, 'OFFLINE', 30, :at, :at)
                    """),
                    {"id": channel_id, "uid": unique_id, "name": f"Shop {unique_id}", "at": now_iso},
                )

        sid = session_id or str(uuid4())
        existing_sess = conn.execute(text("SELECT id FROM sessions WHERE id = :id"), {"id": sid}).first()
        if existing_sess is None:
            conn.execute(
                text("""
                    INSERT INTO sessions (
                        id, channel_id, source_mode, status, ws_status, total_segments, processed_segments,
                        processed_minutes, duration_sec, highlights_finalized, started_at, updated_at
                    ) VALUES (:id, :cid, 'replay', 'READY', 'REPLAY', 4, 4, 2.0, 900.0, 1, :started, :at)
                """),
                {"id": sid, "cid": channel_id, "started": started_iso, "at": now_iso},
            )

        seed_id = make_seed_id(sid, int(start_sec // 5), int(start_sec // 5) + 1)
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
                    "sid": sid,
                    "rf": int(start_sec // 5),
                    "re": int(start_sec // 5) + 1,
                    "ss": start_sec + 5.0,
                    "conf": confidence,
                },
            )

        hid = make_highlight_id(sid, start_sec, end_sec)
        conn.execute(
            text("""
                INSERT INTO highlights (
                    id, session_id, batch_seq, source_seed_id, start_sec, end_sec,
                    confidence, expansion_mode, head_version, created_at
                ) VALUES (:id, :sid, 0, :seed_id, :s, :e, :conf, 'learned', 'head-v2', :at)
            """),
            {"id": hid, "sid": sid, "seed_id": seed_id, "s": start_sec, "e": end_sec, "conf": confidence, "at": now_iso}
        )

        cid = str(uuid4())
        expl = (
            json.dumps(
                {
                    "highlight_type": highlight_type,
                    "summary": f"{product_name or 'Clip'} highlight summary",
                    "special_reason": "Comment and keyword spike",
                    "call_to_action": "Order now",
                    "evidence": [
                        {"source_type": "transcript", "timestamp_sec": start_sec + 5.0, "quote": "99k freeship"}
                    ],
                    "boundary_reason_start": "Intro",
                    "boundary_reason_end": "Topic switch",
                    "uncertainties": [],
                    "confidence": 0.9,
                }
            )
            if vlm_status == "READY"
            else None
        )
        video_key = f"clips/{sid}/{hid}.mp4"
        img_key = f"clips/{sid}/{hid}_product.jpg"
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
                    :vlm_status, :pname, :ptext, :promo, :pconf,
                    :iuri, :bframe, :expl, :rstatus, :at, :at
                )
            """),
            {
                "id": cid,
                "sid": sid,
                "hid": hid,
                "cut_status": cut_status,
                "cut_err": "CutFailed" if cut_status == "FAILED" else None,
                "vuri": None if cut_status == "FAILED" else f"s3://{settings.minio_bucket}/{video_key}",
                "cmode": None if cut_status == "FAILED" else "stream_copy",
                "as_sec": None if cut_status == "FAILED" else start_sec,
                "ae_sec": None if cut_status == "FAILED" else end_sec,
                "dur": None if cut_status == "FAILED" else end_sec - start_sec,
                "fsize": None if cut_status == "FAILED" else len(mp4_bytes),
                "clat": None if cut_status == "FAILED" else 50,
                "vlm_status": vlm_status,
                "pname": product_name if vlm_status == "READY" else None,
                "ptext": price_text if vlm_status == "READY" else None,
                "promo": promo_text if vlm_status == "READY" else None,
                "pconf": 0.94 if vlm_status == "READY" else None,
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
        store.objects[video_key] = mp4_bytes
    if with_thumbnail and vlm_status == "READY":
        store.objects[img_key] = b"\xff\xd8\xff\xe0MOCKJPG\xff\xd9"
    return sid, hid, cid


def _wait_export_ready(client: TestClient, job_id: str, timeout: float = 5.0) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        res = client.get(f"/api/v1/exports/{job_id}")
        assert res.status_code == 200
        body = res.json()
        if body["status"] in ("READY", "FAILED"):
            return body
        time.sleep(0.02)
    raise AssertionError(f"Export job {job_id} did not finish within {timeout}s")


# ===========================================================================
# AC 8: Export Creation & Scope Validation
# ===========================================================================


def test_ac8_export_creation_all_scopes_and_isolated_rejections(export_stack) -> None:
    engine, settings, store, build_app = export_stack
    chan_id = str(uuid4())
    sid1 = str(uuid4())
    sid2 = str(uuid4())
    _, _, c1 = _seed_export_clip(
        engine, settings, store, channel_id=chan_id, session_id=sid1, start_sec=10.0, end_sec=40.0
    )
    _, _, c2 = _seed_export_clip(
        engine, settings, store, channel_id=chan_id, session_id=sid1, start_sec=50.0, end_sec=80.0
    )
    _, _, c3 = _seed_export_clip(
        engine, settings, store, channel_id=chan_id, session_id=sid2, start_sec=10.0, end_sec=45.0
    )

    empty_sid = str(uuid4())
    _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_id,
        session_id=empty_sid,
        cut_status="FAILED",
        vlm_status="FAILED",
        start_sec=15.0,
        end_sec=45.0,
    )

    with TestClient(build_app()) as client:
        # 1. scope=selected
        sel = client.post("/api/v1/exports", json={"scope": "selected", "clip_ids": [c1, c3]})
        assert sel.status_code == 202
        sel_body = sel.json()
        assert sel_body["scope"] == "selected"
        assert sel_body["total_clips"] == 2
        assert sel_body["include_thumbnails"] is False
        assert sel_body["include_rejected"] is False
        assert "download_url" in sel_body
        assert "expires_at" in sel_body
        assert "created_at" in sel_body

        # 2. scope=session
        sess = client.post("/api/v1/exports", json={"scope": "session", "session_id": sid1})
        assert sess.status_code == 202
        assert sess.json()["scope"] == "session"
        assert sess.json()["total_clips"] == 2

        # 3. scope=channel
        chan = client.post("/api/v1/exports", json={"scope": "channel", "channel_id": chan_id})
        assert chan.status_code == 202
        assert chan.json()["scope"] == "channel"
        assert chan.json()["total_clips"] == 3

        _wait_export_ready(client, sel_body["job_id"])
        _wait_export_ready(client, sess.json()["job_id"])
        _wait_export_ready(client, chan.json()["job_id"])

        # Isolated scope validation failures -> 422 VALIDATION_ERROR
        _assert_problem(
            client.post("/api/v1/exports", json={"scope": "selected", "clip_ids": []}),
            422,
            "VALIDATION_ERROR",
        )
        _assert_problem(
            client.post("/api/v1/exports", json={"scope": "session", "session_id": None}),
            422,
            "VALIDATION_ERROR",
        )
        _assert_problem(
            client.post("/api/v1/exports", json={"scope": "channel", "channel_id": None}),
            422,
            "VALIDATION_ERROR",
        )

        # Empty eligible selection -> 422 EXPORT_EMPTY_SELECTION and no job row created
        before_count = engine.connect().execute(text("SELECT COUNT(*) FROM export_jobs")).scalar_one()
        _assert_problem(
            client.post("/api/v1/exports", json={"scope": "session", "session_id": empty_sid}),
            422,
            "EXPORT_EMPTY_SELECTION",
        )
        after_count = engine.connect().execute(text("SELECT COUNT(*) FROM export_jobs")).scalar_one()
        assert after_count == before_count
        assert c2 is not None


# ===========================================================================
# AC 9: Default Exclusion of Rejected Clips & Filter Parity
# ===========================================================================


def test_ac9_export_excludes_rejected_by_default_and_honors_filters(export_stack) -> None:
    engine, settings, store, build_app = export_stack
    chan_id = str(uuid4())
    sid = str(uuid4())
    now = datetime.now(UTC)
    old_ts = (now - timedelta(days=5)).isoformat()
    recent_ts = now.isoformat()

    _, _, c_app = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_id,
        session_id=sid,
        start_sec=10.0,
        end_sec=40.0,
        confidence=0.91,
        review_status="APPROVED",
        vlm_status="READY",
        highlight_type="flash_deal",
        created_at=recent_ts,
    )
    _, _, c_unrev_ready = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_id,
        session_id=sid,
        start_sec=50.0,
        end_sec=90.0,
        confidence=0.62,
        review_status="UNREVIEWED",
        vlm_status="READY",
        highlight_type="demo_proof",
        created_at=old_ts,
    )
    _, _, c_unrev_pending = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_id,
        session_id=sid,
        start_sec=100.0,
        end_sec=130.0,
        confidence=0.88,
        review_status="UNREVIEWED",
        vlm_status="PENDING",
        highlight_type="flash_deal",
        created_at=recent_ts,
    )
    _, _, c_failed_vlm = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_id,
        session_id=sid,
        start_sec=140.0,
        end_sec=170.0,
        confidence=0.89,
        review_status="APPROVED",
        vlm_status="FAILED",
        highlight_type="flash_deal",
        created_at=recent_ts,
    )
    _, _, c_rej = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_id,
        session_id=sid,
        start_sec=180.0,
        end_sec=210.0,
        confidence=0.95,
        review_status="REJECTED",
        vlm_status="READY",
        highlight_type="flash_deal",
        created_at=recent_ts,
    )

    with TestClient(build_app()) as client:
        # Default include_rejected=false -> 2 completed clips (excludes PENDING, FAILED, and REJECTED)
        default_job = client.post("/api/v1/exports", json={"scope": "session", "session_id": sid}).json()
        assert default_job["total_clips"] == 2
        done_default = _wait_export_ready(client, default_job["job_id"])
        assert done_default["status"] == "READY"
        with zipfile.ZipFile(io.BytesIO(store.objects[f"exports/{default_job['job_id']}.zip"])) as zf:
            assert not any(n.endswith("_product.jpg") for n in zf.namelist())
            manifest = json.loads(zf.read("manifest.json"))
            assert {item["clip_id"] for item in manifest} == {c_app, c_unrev_ready}

        # include_rejected=true -> 3 completed clips (still excludes PENDING and FAILED VLM)
        all_job = client.post(
            "/api/v1/exports",
            json={"scope": "session", "session_id": sid, "include_rejected": True},
        ).json()
        assert all_job["total_clips"] == 3
        _wait_export_ready(client, all_job["job_id"])

        # Filtered by highlight_type + min_confidence + vlm_status + date_from -> only c_app
        filtered = client.post(
            "/api/v1/exports",
            json={
                "scope": "session",
                "session_id": sid,
                "include_rejected": False,
                "filter": {
                    "review_status": ["APPROVED"],
                    "vlm_status": ["READY"],
                    "highlight_type": "flash_deal",
                    "min_confidence": 0.8,
                    "date_from": (now - timedelta(days=1)).isoformat(),
                    "date_to": (now + timedelta(days=1)).isoformat(),
                },
            },
        )
        assert filtered.status_code == 202
        assert filtered.json()["total_clips"] == 1
        _wait_export_ready(client, filtered.json()["job_id"])

        # Explicit vlm_status=["PENDING"] filter conjuncts with vlm_status='READY' -> 422 EXPORT_EMPTY_SELECTION
        _assert_problem(
            client.post(
                "/api/v1/exports",
                json={
                    "scope": "session",
                    "session_id": sid,
                    "filter": {"vlm_status": ["PENDING"]},
                },
            ),
            422,
            "EXPORT_EMPTY_SELECTION",
        )
        assert c_unrev_pending is not None and c_failed_vlm is not None and c_rej is not None


# ===========================================================================
# AC 10: Zip Archive Structure, Compression, Thumbnails, Manifests & Temp Cleanup
# ===========================================================================


def test_ac10_export_archive_structure_compression_thumbnails_and_manifests(export_stack) -> None:
    engine, settings, store, build_app = export_stack
    chan_id = str(uuid4())
    sid = str(uuid4())
    started = "2026-12-30T09:30:00+00:00"
    c1_bytes = b"MP4-CLIP-1-" * 50
    c2_bytes = b"MP4-CLIP-2-" * 50

    _, hid1, cid1 = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_id,
        unique_id="shop_alpha",
        session_id=sid,
        started_at=started,
        start_sec=400.0,
        end_sec=600.0,
        confidence=0.92,
        product_name="Ao thun cotton",
        price_text="99.000d",
        promo_text="Freeship",
        with_thumbnail=True,
        mp4_bytes=c1_bytes,
    )
    _, hid2, cid2 = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_id,
        unique_id="shop_alpha",
        session_id=sid,
        started_at=started,
        start_sec=65.0,
        end_sec=125.0,
        confidence=0.81,
        product_name="Quan jean",
        price_text="199.000d",
        promo_text=None,
        with_thumbnail=False,
        mp4_bytes=c2_bytes,
    )

    with TestClient(build_app()) as client:
        created = client.post(
            "/api/v1/exports",
            json={"scope": "session", "session_id": sid, "include_thumbnails": True},
        )
        assert created.status_code == 202
        job_id = created.json()["job_id"]
        done = _wait_export_ready(client, job_id)
        assert done["status"] == "READY"
        assert done["processed_clips"] == 2
        assert done["total_clips"] == 2
        assert done["file_size_bytes"] > 0
        assert done["download_url"] == f"/api/v1/exports/{job_id}/download"
        assert done["expires_at"] is not None

        zip_key = f"exports/{job_id}.zip"
        assert zip_key in store.objects
        assert done["file_size_bytes"] == len(store.objects[zip_key])

        with engine.connect() as conn:
            row = conn.execute(
                text("SELECT zip_minio_uri, expires_at FROM export_jobs WHERE id = :id"),
                {"id": job_id},
            ).mappings().one()
            assert row["zip_minio_uri"] == f"s3://{settings.minio_bucket}/{zip_key}"
            assert row["expires_at"] is not None

        with zipfile.ZipFile(io.BytesIO(store.objects[zip_key])) as zf:
            names = zf.namelist()
            assert len(names) == len(set(names))
            assert "manifest.json" in names
            assert "manifest.csv" in names

            assert zf.getinfo("manifest.json").compress_type == zipfile.ZIP_DEFLATED
            assert zf.getinfo("manifest.csv").compress_type == zipfile.ZIP_DEFLATED

            mp4_entries = [n for n in names if n.endswith(".mp4")]
            jpg_entries = [n for n in names if n.endswith("_product.jpg")]
            assert len(mp4_entries) == 2
            assert len(jpg_entries) == 1
            for mp4_name in mp4_entries:
                assert zf.getinfo(mp4_name).compress_type == zipfile.ZIP_STORED
                assert mp4_name.startswith(f"shop_alpha/2026-12-30_0930_{sid[:8]}/highlight-")

            manifest_json = json.loads(zf.read("manifest.json"))
            assert len(manifest_json) == 2
            by_cid = {item["clip_id"]: item for item in manifest_json}
            for cid, hid, raw_bytes in ((cid1, hid1, c1_bytes), (cid2, hid2, c2_bytes)):
                entry = by_cid[cid]
                assert entry["highlight_id"] == hid
                assert entry["session_id"] == sid
                assert entry["channel"] == "shop_alpha"
                assert entry["rank"] in (1, 2)
                assert entry["archive_path"] in mp4_entries
                assert zf.read(entry["archive_path"]) == raw_bytes
                for key in (
                    "start_sec",
                    "end_sec",
                    "duration_sec",
                    "confidence",
                    "expansion_mode",
                    "review_status",
                    "product_name",
                    "price_text",
                    "promo_text",
                    "explanation",
                ):
                    assert key in entry
                assert isinstance(entry["explanation"], dict)

            csv_rows = list(csv.DictReader(io.StringIO(zf.read("manifest.csv").decode("utf-8"))))
            assert len(csv_rows) == 2
            assert {row["clip_id"] for row in csv_rows} == {cid1, cid2}


# ===========================================================================
# AC 11: Export List, Poll, Streaming Download, Expiry & Delete
# ===========================================================================


def test_ac11_export_list_streaming_download_expiry_and_delete(export_stack) -> None:
    engine, settings, store, build_app = export_stack
    chan_id = str(uuid4())
    sid = str(uuid4())
    # > 130 KiB payload ensures streaming download reads multiple <= 64 KiB chunks
    big_mp4 = b"V" * (140 * 1024)
    _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_id,
        session_id=sid,
        start_sec=10.0,
        end_sec=40.0,
        mp4_bytes=big_mp4,
    )

    with TestClient(build_app()) as client:
        j1 = client.post("/api/v1/exports", json={"scope": "session", "session_id": sid}).json()["job_id"]
        _wait_export_ready(client, j1)
        j2 = client.post("/api/v1/exports", json={"scope": "session", "session_id": sid}).json()["job_id"]
        _wait_export_ready(client, j2)

        # List newest first + status + limit filtering
        listed = client.get("/api/v1/exports?status=READY&limit=1")
        assert listed.status_code == 200
        assert len(listed.json()) == 1
        assert listed.json()[0]["job_id"] == j2

        all_listed = client.get("/api/v1/exports").json()
        assert [row["job_id"] for row in all_listed[:2]] == [j2, j1]

        # Streaming download
        dl = client.get(f"/api/v1/exports/{j1}/download")
        assert dl.status_code == 200
        assert dl.headers["content-type"] == "application/zip"
        assert dl.headers["content-disposition"] == f'attachment; filename="highlights-{j1}.zip"'
        with zipfile.ZipFile(io.BytesIO(dl.content)) as zf:
            assert "manifest.json" in zf.namelist()

        # Non-ready job -> 409 EXPORT_NOT_READY
        pending_id = str(uuid4())
        with engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO export_jobs (id, scope, filter_json, status, total_clips, processed_clips)
                    VALUES (:id, 'session', '{}', 'BUILDING', 1, 0)
                """),
                {"id": pending_id},
            )
        _assert_problem(client.get(f"/api/v1/exports/{pending_id}/download"), 409, "EXPORT_NOT_READY")
        assert client.get(f"/api/v1/exports/{pending_id}").json()["download_url"] is None

        # Expired job -> 410 EXPORT_EXPIRED and download_url=None on poll
        past_iso = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
        with engine.begin() as conn:
            conn.execute(
                text("UPDATE export_jobs SET expires_at = :exp WHERE id = :id"),
                {"exp": past_iso, "id": j1},
            )
        _assert_problem(client.get(f"/api/v1/exports/{j1}/download"), 410, "EXPORT_EXPIRED")
        assert client.get(f"/api/v1/exports/{j1}").json()["download_url"] is None

        # Unknown job -> 404 EXPORT_NOT_FOUND
        _assert_problem(client.get(f"/api/v1/exports/{uuid4()}"), 404, "EXPORT_NOT_FOUND")
        _assert_problem(client.get(f"/api/v1/exports/{uuid4()}/download"), 404, "EXPORT_NOT_FOUND")

        # DELETE removes DB row and MinIO object
        deleted = client.delete(f"/api/v1/exports/{j2}")
        assert deleted.status_code == 200
        assert f"exports/{j2}.zip" not in store.objects
        _assert_problem(client.get(f"/api/v1/exports/{j2}"), 404, "EXPORT_NOT_FOUND")
        _assert_problem(client.delete(f"/api/v1/exports/{uuid4()}"), 404, "EXPORT_NOT_FOUND")


# ===========================================================================
# Polish Phase 2: Unassigned Channel ZIP Export
# ===========================================================================


def test_unassigned_channel_zip_export_happy_and_negative_paths(export_stack) -> None:
    engine, settings, store, build_app = export_stack

    with TestClient(build_app()) as client:
        # Empty unassigned selection -> 422 EXPORT_EMPTY_SELECTION
        _assert_problem(
            client.post(
                "/api/v1/exports",
                json={"scope": "channel", "channel_id": "unassigned"},
            ),
            422,
            "EXPORT_EMPTY_SELECTION",
        )
        # Invalid channel_id string -> 422 VALIDATION_ERROR
        _assert_problem(
            client.post(
                "/api/v1/exports",
                json={"scope": "channel", "channel_id": "not-a-uuid"},
            ),
            422,
            "VALIDATION_ERROR",
        )

    # Seed unassigned ready clip, unassigned rejected clip, and assigned channel ready clip
    unassigned_sid = str(uuid4())
    _, _, unassigned_ready_cid = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=None,
        session_id=unassigned_sid,
        start_sec=10.0,
        end_sec=40.0,
        review_status="UNREVIEWED",
        product_name="Unassigned Product",
    )
    _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=None,
        session_id=unassigned_sid,
        start_sec=50.0,
        end_sec=80.0,
        review_status="REJECTED",
        product_name="Rejected Unassigned",
    )
    assigned_chan_id = str(uuid4())
    _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=assigned_chan_id,
        unique_id="shop_assigned",
        start_sec=15.0,
        end_sec=45.0,
        review_status="APPROVED",
        product_name="Assigned Channel Product",
    )

    with TestClient(build_app()) as client:
        res = client.post(
            "/api/v1/exports",
            json={
                "scope": "channel",
                "channel_id": "unassigned",
                "include_rejected": False,
                "include_thumbnails": False,
            },
        )
        assert res.status_code == 202
        created = res.json()
        assert created["scope"] == "channel"
        assert created["total_clips"] == 1

        ready = _wait_export_ready(client, created["job_id"])
        assert ready["status"] == "READY"

        with engine.connect() as conn:
            raw_filter = conn.execute(
                text("SELECT filter_json FROM export_jobs WHERE id = :id"),
                {"id": created["job_id"]},
            ).scalar_one()
        stored_filter = json.loads(raw_filter) if isinstance(raw_filter, str) else raw_filter
        assert stored_filter["channel_id"] == "unassigned"

        dl = client.get(f"/api/v1/exports/{created['job_id']}/download")
        assert dl.status_code == 200
        with zipfile.ZipFile(io.BytesIO(dl.content)) as zf:
            names = zf.namelist()
            mp4_names = [name for name in names if name.endswith(".mp4")]
            assert len(mp4_names) == 1
            assert mp4_names[0].startswith("unassigned/")
            manifest = json.loads(zf.read("manifest.json").decode("utf-8"))
            assert [entry["clip_id"] for entry in manifest] == [unassigned_ready_cid]
            assert manifest[0]["channel"] == "unassigned"


def test_phase4_export_requires_ready_cut_vlm_and_minio_uri_across_all_scopes(export_stack) -> None:
    engine, settings, store, build_app = export_stack
    chan_pending = str(uuid4())
    sid_pending = str(uuid4())
    _, _, cid_vlm_pending = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_pending,
        unique_id="shop_pending",
        session_id=sid_pending,
        start_sec=10.0,
        end_sec=40.0,
        cut_status="READY",
        vlm_status="PENDING",
    )
    _, _, cid_vlm_failed = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_pending,
        unique_id="shop_pending",
        session_id=sid_pending,
        start_sec=50.0,
        end_sec=80.0,
        cut_status="READY",
        vlm_status="FAILED",
    )
    _, _, cid_cut_failed = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_pending,
        unique_id="shop_pending",
        session_id=sid_pending,
        start_sec=90.0,
        end_sec=120.0,
        cut_status="FAILED",
        vlm_status="READY",
    )

    chan_mixed = str(uuid4())
    sid_mixed = str(uuid4())
    _, _, cid_ready = _seed_export_clip(
        engine,
        settings,
        store,
        channel_id=chan_mixed,
        unique_id="shop_mixed",
        session_id=sid_mixed,
        start_sec=10.0,
        end_sec=40.0,
        cut_status="READY",
        vlm_status="READY",
    )
    with TestClient(build_app()) as client:
        # Isolated single-fault exclusions -> 422 EXPORT_EMPTY_SELECTION
        for bad_payload in (
            {"scope": "selected", "clip_ids": [cid_vlm_pending]},
            {"scope": "selected", "clip_ids": [cid_vlm_failed]},
            {"scope": "selected", "clip_ids": [cid_cut_failed]},
            {"scope": "session", "session_id": sid_pending},
            {"scope": "channel", "channel_id": chan_pending},
            {"scope": "channel", "channel_id": "unassigned"},
        ):
            _assert_problem(client.post("/api/v1/exports", json=bad_payload), 422, "EXPORT_EMPTY_SELECTION")

        # Mixed selected -> packages only completed clip
        sel_res = client.post(
            "/api/v1/exports",
            json={"scope": "selected", "clip_ids": [cid_ready, cid_vlm_pending, cid_vlm_failed, cid_cut_failed]},
        )
        assert sel_res.status_code == 202
        assert sel_res.json()["total_clips"] == 1
        _wait_export_ready(client, sel_res.json()["job_id"])

        # Mixed channel -> packages only completed clip
        chan_res = client.post("/api/v1/exports", json={"scope": "channel", "channel_id": chan_mixed})
        assert chan_res.status_code == 202
        assert chan_res.json()["total_clips"] == 1
        _wait_export_ready(client, chan_res.json()["job_id"])
