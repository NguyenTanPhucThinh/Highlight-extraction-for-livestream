"""Phase 2 blind TDD Red tests for FastAPI channels priority/bulk, settings, review, and retry-vlm."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from io import BytesIO
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text

from serving.api.main import create_app
from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements
from serving.common.events import ClipCutEvent, clip_cut_key, make_highlight_id, make_seed_id


class _ObjectStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def head_bucket(self, *, Bucket):
        return {"Bucket": Bucket}

    def head_object(self, *, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentLength": len(self.objects[Key])}

    def get_object(self, *, Bucket, Key, Range=None):
        data = self.objects[Key]
        if Range:
            start, end = map(int, Range.removeprefix("bytes=").split("-"))
            data = data[start : end + 1]
        return {"Body": BytesIO(data)}


class _StubProducer:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.messages: list[tuple[str, bytes | None, bytes | None]] = []

    def produce(self, topic: str, *, key=None, value=None, on_delivery=None, **_kwargs) -> None:
        if self.fail:
            raise RuntimeError("Kafka broker unavailable")
        self.messages.append((topic, key, value))
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, _timeout: float = 0) -> int:
        return 0

    def flush(self, _timeout: float = 15.0) -> int:
        return 0


@pytest.fixture
def api_stack(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'phase2_api.sqlite'}")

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
        collector_max_concurrent_channels=2,
        highlight_seed_threshold=0.5,
    )
    store = _ObjectStore()

    def build_app(**overrides):
        overrides.setdefault("kafka_producer", _StubProducer())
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


def _seed_clip_bundle(
    engine,
    settings: Settings,
    *,
    cut_status: str = "READY",
    vlm_status: str = "READY",
    vlm_error: str | None = None,
    explanation_json: str | None = None,
    review_status: str = "UNREVIEWED",
    review_note: str | None = None,
    reviewed_at: str | None = None,
    confidence: float = 0.92,
    expansion_mode: str = "learned",
    start_sec: float = 100.0,
    end_sec: float = 220.0,
    seed_confidence: float = 0.88,
    session_id: str | None = None,
    seed_id: str | None = None,
):
    sid = session_id or str(uuid4())
    now_iso = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        existing_sess = conn.execute(text("SELECT id FROM sessions WHERE id = :id"), {"id": sid}).first()
        if existing_sess is None:
            conn.execute(
                text("""
                    INSERT INTO sessions (
                        id, source_mode, status, ws_status, total_segments, processed_segments,
                        processed_minutes, duration_sec, highlights_finalized, started_at, updated_at
                    ) VALUES (:id, 'replay', 'READY', 'REPLAY', 4, 4, 2.0, 240.0, 1, :at, :at)
                """),
                {"id": sid, "at": now_iso},
            )
            seg_uri_tar = f"s3://{settings.minio_bucket}/sessions/{sid}/frames/seg_00000_frames.tar"
            seg_uri_ev = f"s3://{settings.minio_bucket}/sessions/{sid}/events/seg_00000.jsonl"
            conn.execute(
                text("""
                    INSERT INTO media_segments (
                        id, session_id, segment_index, actual_start_sec, actual_end_sec,
                        video_ts_uri, audio_flac_uri, frames_tar_uri, events_jsonl_uri, status
                    ) VALUES (
                        :id, :sid, 0, 0.0, 10.0,
                        :ts_uri, :flac_uri, :tar_uri, :ev_uri, 'SCORED'
                    )
                """),
                {
                    "id": str(uuid4()),
                    "sid": sid,
                    "ts_uri": f"s3://{settings.minio_bucket}/sessions/{sid}/segments/seg_00000.ts",
                    "flac_uri": f"s3://{settings.minio_bucket}/sessions/{sid}/audio/seg_00000.flac",
                    "tar_uri": seg_uri_tar,
                    "ev_uri": seg_uri_ev,
                },
            )

        actual_seed_id = seed_id or make_seed_id(sid, 20, 24)
        existing_seed = conn.execute(
            text("SELECT id FROM highlight_seeds WHERE id = :id"),
            {"id": actual_seed_id},
        ).first()
        if existing_seed is None:
            conn.execute(
                text("""
                    INSERT INTO highlight_seeds (
                        id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec,
                        run_frame_count, confidence, model_version, status
                    ) VALUES (:id, :sid, 20, 24, 24, 120.0, 5, :conf, 'model2-v1', 'EXPANDED')
                """),
                {"id": actual_seed_id, "sid": sid, "conf": seed_confidence},
            )

        hid = make_highlight_id(sid, start_sec, end_sec)
        conn.execute(
            text("""
                INSERT INTO highlights (
                    id, session_id, batch_seq, source_seed_id, start_sec, end_sec,
                    confidence, expansion_mode, head_version
                ) VALUES (:id, :sid, 0, :seed_id, :s, :e, :conf, :mode, 'head-v2')
            """),
            {
                "id": hid,
                "sid": sid,
                "seed_id": actual_seed_id,
                "s": start_sec,
                "e": end_sec,
                "conf": confidence,
                "mode": expansion_mode,
            },
        )
        cid = str(uuid4())
        conn.execute(
            text("""
                INSERT INTO clips (
                    id, session_id, highlight_id, cut_status, cut_error, clip_minio_uri, cut_mode,
                    actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms,
                    vlm_status, product_name, price_text, promo_text, product_confidence,
                    vlm_error, explanation_json, review_status, review_note, reviewed_at
                ) VALUES (
                    :id, :sid, :hid, :cut_status, :cut_error, :uri, :cut_mode,
                    :as_sec, :ae_sec, :dur, :bytes, :clat,
                    :vlm_status, :pname, :ptext, :promo, :pconf,
                    :verr, :expl, :rstatus, :rnote, :rat
                )
            """),
            {
                "id": cid,
                "sid": sid,
                "hid": hid,
                "cut_status": cut_status,
                "cut_error": "CutFailed" if cut_status == "FAILED" else None,
                "uri": None if cut_status == "FAILED" else f"s3://{settings.minio_bucket}/clips/{sid}/{hid}.mp4",
                "cut_mode": None if cut_status == "FAILED" else "stream_copy",
                "as_sec": None if cut_status == "FAILED" else start_sec,
                "ae_sec": None if cut_status == "FAILED" else end_sec,
                "dur": None if cut_status == "FAILED" else end_sec - start_sec,
                "bytes": None if cut_status == "FAILED" else 4096,
                "clat": None if cut_status == "FAILED" else 85,
                "vlm_status": vlm_status,
                "pname": "Ao thun cotton" if vlm_status == "READY" else None,
                "ptext": "99.000d" if vlm_status == "READY" else None,
                "promo": "Freeship" if vlm_status == "READY" else None,
                "pconf": 0.94 if vlm_status == "READY" else None,
                "verr": vlm_error,
                "expl": explanation_json,
                "rstatus": review_status,
                "rnote": review_note,
                "rat": reviewed_at,
            },
        )
    return sid, actual_seed_id, hid, cid


# ===========================================================================
# AC 9: Channels Priority, Group, Skip Reason & Bulk Endpoint
# ===========================================================================


def test_ac9_channels_crud_persists_priority_group_name_and_read_only_skip_reason(api_stack) -> None:
    engine, _, _, build_app = api_stack
    with TestClient(build_app()) as client:
        default_res = client.post("/api/v1/channels", json={"unique_id": "@default_shop"})
        assert default_res.status_code == 201
        default_body = default_res.json()
        assert default_body["priority"] == "normal"
        assert default_body["group_name"] is None
        assert default_body["skip_reason"] is None

        high_res = client.post(
            "/api/v1/channels",
            json={"unique_id": "@vip_shop", "priority": "high", "group_name": "  beauty  "},
        )
        assert high_res.status_code == 201
        high_body = high_res.json()
        assert high_body["priority"] == "high"
        assert high_body["group_name"] == "beauty"
        assert high_body["skip_reason"] is None

        # Simulate collector writing skip_reason in DB -> surfaced via GET
        with engine.begin() as conn:
            conn.execute(
                text("UPDATE channels SET skip_reason = 'CONCURRENCY_LIMIT_REACHED' WHERE id = :id"),
                {"id": default_body["channel_id"]},
            )

        listed = client.get("/api/v1/channels").json()
        by_uid = {row["unique_id"]: row for row in listed}
        assert by_uid["default_shop"]["skip_reason"] == "CONCURRENCY_LIMIT_REACHED"
        assert by_uid["vip_shop"]["priority"] == "high"
        assert by_uid["vip_shop"]["group_name"] == "beauty"

        patched = client.patch(
            f"/api/v1/channels/{high_body['channel_id']}",
            json={"priority": "low", "group_name": "fashion"},
        )
        assert patched.status_code == 200
        assert patched.json()["priority"] == "low"
        assert patched.json()["group_name"] == "fashion"

        # Single-fault validation checks
        _assert_problem(
            client.post("/api/v1/channels", json={"unique_id": "@bad_pri", "priority": "urgent"}),
            422,
            "VALIDATION_ERROR",
        )
        _assert_problem(
            client.post("/api/v1/channels", json={"unique_id": "@long_grp", "group_name": "g" * 81}),
            422,
            "VALIDATION_ERROR",
        )


def test_ac9_bulk_channels_handles_defaults_conflicts_and_per_item_validation(api_stack) -> None:
    _, _, _, build_app = api_stack
    with TestClient(build_app()) as client:
        seed_res = client.post(
            "/api/v1/channels",
            json={"unique_id": "@existing_shop", "priority": "low", "group_name": "old_grp"},
        )
        assert seed_res.status_code == 201

        # on_conflict='skip' with shared defaults, invalid item, and intra-batch duplicate
        skip_resp = client.post(
            "/api/v1/channels/bulk",
            json={
                "items": [
                    {"unique_id": "@new_one", "display_name": "New One"},
                    {"unique_id": "https://www.tiktok.com/@existing_shop/live", "priority": "high"},
                    {"unique_id": "invalid handle!"},
                    {"unique_id": "@new_one"},
                ],
                "priority": "high",
                "group_name": "flash_team",
                "poll_interval_sec": 45,
                "enabled": True,
                "on_conflict": "skip",
            },
        )
        assert skip_resp.status_code == 200
        body = skip_resp.json()
        assert body["created_count"] == 1
        assert body["updated_count"] == 0
        assert body["skipped_count"] == 2
        assert body["invalid_count"] == 1
        assert [r["status"] for r in body["results"]] == ["created", "skipped", "invalid", "skipped"]
        assert body["results"][0]["channel"]["priority"] == "high"
        assert body["results"][0]["channel"]["group_name"] == "flash_team"
        assert body["results"][2]["error"]

        # on_conflict='update' updates existing channel
        upd_resp = client.post(
            "/api/v1/channels/bulk",
            json={
                "items": [
                    {
                        "unique_id": "@existing_shop",
                        "display_name": "Updated Shop",
                        "priority": "high",
                        "group_name": "vip",
                    },
                ],
                "on_conflict": "update",
            },
        )
        assert upd_resp.status_code == 200
        upd_body = upd_resp.json()
        assert upd_body["updated_count"] == 1
        assert upd_body["results"][0]["status"] == "updated"
        assert upd_body["results"][0]["channel"]["priority"] == "high"
        assert upd_body["results"][0]["channel"]["group_name"] == "vip"

        # Single-fault request bounds
        _assert_problem(client.post("/api/v1/channels/bulk", json={"items": []}), 422, "VALIDATION_ERROR")
        _assert_problem(
            client.post("/api/v1/channels/bulk", json={"items": [{"unique_id": f"@s{i}"} for i in range(101)]}),
            422,
            "VALIDATION_ERROR",
        )
        _assert_problem(
            client.post(
                "/api/v1/channels/bulk",
                json={"items": [{"unique_id": "@valid_one"}], "on_conflict": "overwrite"},
            ),
            422,
            "VALIDATION_ERROR",
        )


# ===========================================================================
# AC 10: Collector Settings API
# ===========================================================================


def test_ac10_collector_settings_get_patch_and_invalid_bounds(api_stack) -> None:
    _, settings, _, build_app = api_stack
    with TestClient(build_app()) as client:
        initial = client.get("/api/v1/settings/collector")
        assert initial.status_code == 200
        assert initial.json() == {
            "max_concurrent_recordings": settings.collector_max_concurrent_channels,
            "source": "env_default",
            "updated_at": None,
        }

        updated = client.patch("/api/v1/settings/collector", json={"max_concurrent_recordings": 5})
        assert updated.status_code == 200
        upd_body = updated.json()
        assert upd_body["max_concurrent_recordings"] == 5
        assert upd_body["source"] == "database"
        assert upd_body["updated_at"] is not None

        fetched = client.get("/api/v1/settings/collector")
        assert fetched.status_code == 200
        assert fetched.json()["max_concurrent_recordings"] == 5
        assert fetched.json()["source"] == "database"

        assert client.patch("/api/v1/settings/collector", json={"max_concurrent_recordings": 1}).status_code == 200
        assert client.patch("/api/v1/settings/collector", json={"max_concurrent_recordings": 64}).status_code == 200

        for bad_value in (0, -2, 65, True):
            res = client.patch("/api/v1/settings/collector", json={"max_concurrent_recordings": bad_value})
            _assert_problem(res, 422, "INVALID_SETTING_VALUE")

        # Rejected requests must not overwrite last valid DB value (64)
        assert client.get("/api/v1/settings/collector").json()["max_concurrent_recordings"] == 64


# ===========================================================================
# AC 11: Session Detail Hydration (Explanation, Review & Confidence Breakdown)
# ===========================================================================


def test_ac11_session_detail_hydrates_explanation_review_and_confidence_breakdown(api_stack) -> None:
    engine, settings, _, build_app = api_stack
    valid_expl = json.dumps(
        {
            "highlight_type": "flash_deal",
            "summary": "Cotton tee flash deal at 99k.",
            "special_reason": "Comment and keyword surge during pinned deal.",
            "call_to_action": "Tap basket #1",
            "evidence": [
                {"source_type": "transcript", "timestamp_sec": 120.0, "quote": "99k freeship"},
            ],
            "boundary_reason_start": "Deal intro begins",
            "boundary_reason_end": "Topic changes",
            "uncertainties": [],
            "confidence": 0.91,
        }
    )
    reviewed_ts = "2026-12-30T01:15:00+00:00"
    sid, seed_id, _h1, _c1 = _seed_clip_bundle(
        engine,
        settings,
        vlm_status="READY",
        explanation_json=valid_expl,
        review_status="APPROVED",
        review_note="Strong flash deal hook",
        reviewed_at=reviewed_ts,
        confidence=0.92,
        expansion_mode="learned",
        start_sec=100.0,
        end_sec=220.0,
        seed_confidence=0.88,
    )
    _seed_clip_bundle(
        engine,
        settings,
        session_id=sid,
        seed_id=seed_id,
        vlm_status="READY",
        explanation_json="{corrupt-json",
        review_status="UNREVIEWED",
        confidence=0.75,
        expansion_mode="fixed",
        start_sec=230.0,
        end_sec=320.0,
        seed_confidence=0.88,
    )

    with TestClient(build_app()) as client:
        detail = client.get(f"/api/v1/sessions/{sid}")
        assert detail.status_code == 200
        highlights = detail.json()["highlights"]
        assert len(highlights) == 2

        clip1 = highlights[0]["clip"]
        assert clip1["review_status"] == "APPROVED"
        assert clip1["review_note"] == "Strong flash deal hook"
        assert clip1["reviewed_at"] is not None
        assert clip1["explanation"]["highlight_type"] == "flash_deal"
        assert clip1["explanation"]["summary"] == "Cotton tee flash deal at 99k."
        assert clip1["confidence_breakdown"] is not None
        assert clip1["confidence_breakdown"]["seed_peak_score"] == pytest.approx(0.88)
        assert clip1["confidence_breakdown"]["seed_threshold"] == pytest.approx(0.5)
        assert clip1["confidence_breakdown"]["expansion_mode"] == "learned"
        assert clip1["confidence_breakdown"]["product_confidence"] == pytest.approx(0.94)
        assert clip1["confidence_breakdown"]["rank"] == 1
        assert clip1["confidence_breakdown"]["rank_reason"].strip()

        clip2 = highlights[1]["clip"]
        assert clip2["explanation"] is None
        assert clip2["review_status"] == "UNREVIEWED"
        assert clip2["review_note"] is None
        assert clip2["reviewed_at"] is None
        assert clip2["confidence_breakdown"]["rank"] == 2
        assert clip2["confidence_breakdown"]["expansion_mode"] == "fixed"


# ===========================================================================
# AC 12: Clip Review API
# ===========================================================================


def test_ac12_clip_review_updates_db_and_validates_errors(api_stack) -> None:
    engine, settings, _, build_app = api_stack
    _sid, _seed_id, _hid, cid = _seed_clip_bundle(engine, settings)

    with TestClient(build_app()) as client:
        approved = client.patch(
            f"/api/v1/clips/{cid}/review",
            json={"review_status": "APPROVED", "review_note": "Clear price callout"},
        )
        assert approved.status_code == 200
        body = approved.json()
        assert body["clip_id"] == cid
        assert body["review_status"] == "APPROVED"
        assert body["review_note"] == "Clear price callout"
        assert body["reviewed_at"] is not None

        with engine.connect() as conn:
            row = conn.execute(
                text("SELECT review_status, review_note, reviewed_at FROM clips WHERE id = :cid"),
                {"cid": cid},
            ).one()
            assert row[0] == "APPROVED"
            assert row[1] == "Clear price callout"
            assert row[2] is not None

        rejected = client.patch(
            f"/api/v1/clips/{cid}/review",
            json={"review_status": "REJECTED", "review_note": None},
        )
        assert rejected.status_code == 200
        assert rejected.json()["review_status"] == "REJECTED"
        assert rejected.json()["review_note"] is None

        _assert_problem(
            client.patch(f"/api/v1/clips/{uuid4()}/review", json={"review_status": "APPROVED"}),
            404,
            "CLIP_NOT_FOUND",
        )
        _assert_problem(
            client.patch(f"/api/v1/clips/{cid}/review", json={"review_status": "MAYBE"}),
            422,
            "INVALID_REVIEW_STATUS",
        )


# ===========================================================================
# AC 13: Clip Retry VLM API
# ===========================================================================


def test_ac13_clip_retry_vlm_resets_status_publishes_claim_check_and_handles_failures(api_stack) -> None:
    engine, settings, _, build_app = api_stack
    sid, _seed_id, hid, ready_cid = _seed_clip_bundle(
        engine,
        settings,
        cut_status="READY",
        vlm_status="FAILED",
        vlm_error="429 Too Many Requests",
    )
    _sid2, _seed2, _hid2, failed_cut_cid = _seed_clip_bundle(
        engine,
        settings,
        cut_status="FAILED",
        vlm_status="FAILED",
        vlm_error="CutFailed",
    )

    producer = _StubProducer()
    with TestClient(build_app(kafka_producer=producer)) as client:
        ok = client.post(f"/api/v1/clips/{ready_cid}/retry-vlm")
        assert ok.status_code == 202
        assert ok.json() == {"clip_id": ready_cid, "vlm_status": "PENDING", "queued": True}

        with engine.connect() as conn:
            vlm_status, vlm_error = conn.execute(
                text("SELECT vlm_status, vlm_error FROM clips WHERE id = :cid"),
                {"cid": ready_cid},
            ).one()
            assert vlm_status == "PENDING"
            assert vlm_error is None

        assert len(producer.messages) == 1
        topic, key, payload = producer.messages[0]
        assert topic == settings.kafka_topic_clips_cut
        assert key == clip_cut_key(ready_cid).encode()
        parsed_event = ClipCutEvent.model_validate_json(payload)
        assert parsed_event.clip_id == ready_cid
        assert parsed_event.highlight_id == hid
        assert parsed_event.session_id == sid

        _assert_problem(client.post(f"/api/v1/clips/{uuid4()}/retry-vlm"), 404, "CLIP_NOT_FOUND")
        _assert_problem(client.post(f"/api/v1/clips/{failed_cut_cid}/retry-vlm"), 409, "CLIP_CUT_FAILED")

    # Reset ready_cid back to FAILED, then verify absent or failing Kafka producer rolls back DB and returns 503
    for bad_producer in (object(), _StubProducer(fail=True)):
        with engine.begin() as conn:
            conn.execute(
                text("UPDATE clips SET vlm_status = 'FAILED', vlm_error = 'Upstream timeout' WHERE id = :cid"),
                {"cid": ready_cid},
            )
        with TestClient(build_app(kafka_producer=bad_producer)) as client:
            res = client.post(f"/api/v1/clips/{ready_cid}/retry-vlm")
            _assert_problem(res, 503, "KAFKA_UNAVAILABLE")
        with engine.connect() as conn:
            vlm_status, vlm_error = conn.execute(
                text("SELECT vlm_status, vlm_error FROM clips WHERE id = :cid"),
                {"cid": ready_cid},
            ).one()
            assert vlm_status == "FAILED"
            assert vlm_error == "Upstream timeout"
