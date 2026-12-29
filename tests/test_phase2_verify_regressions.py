"""Phase 2 independent verification regression tests for edge cases and boundary conditions."""

from __future__ import annotations

import json
import tarfile
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, event, text

from serving.api.main import create_app
from serving.collector.watcher import ChannelWatcher, PostgresChannelStore
from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements
from serving.common.events import ClipCutEvent, clip_cut_key, make_highlight_id
from serving.common.storage import (
    build_s3_uri,
    clip_video_key,
    features_frames_parquet_key,
    features_prefix,
    features_segments_jsonl_key,
    frame_entry_name,
    parse_s3_uri,
    session_events_jsonl_key,
    session_frames_tar_key,
)
from serving.common.stt import VLMExtractRequest, VLMKeyframeInput
from serving.vlm_worker.context import (
    load_clip_boundary_context,
    load_clip_interaction_stats,
    load_clip_transcript_segments,
)
from serving.vlm_worker.contracts import VLMError, structured_response
from serving.vlm_worker.worker import VLMWorker

BUCKET = "highlight-lake"
JPEG_BYTES = b"\xff\xd8\xff\xe0MOCKJPEG\xff\xd9"


class _MemoryS3:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_bytes(self, uri: str, payload: bytes) -> None:
        bucket, key = parse_s3_uri(uri)
        self.objects[(bucket, key)] = payload

    def head_bucket(self, *, Bucket):
        return {"Bucket": Bucket}

    def get_object(self, *, Bucket: str, Key: str, **_kwargs):
        if (Bucket, Key) not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                "GetObject",
            )
        return {"Body": BytesIO(self.objects[(Bucket, Key)])}

    def put_object(self, *, Bucket: str, Key: str, Body, **_kwargs):
        payload = Body.read() if hasattr(Body, "read") else Body
        data = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        self.objects[(Bucket, Key)] = data
        return {"ETag": '"synthetic-etag"'}

    def list_objects_v2(self, *, Bucket: str, Prefix: str = "", **_kwargs):
        contents = [
            {"Key": key, "Size": len(payload)}
            for (bucket, key), payload in sorted(self.objects.items())
            if bucket == Bucket and key.startswith(Prefix)
        ]
        return {"Contents": contents, "IsTruncated": False}


class _RecordingProducer:
    def __init__(self) -> None:
        self.events: list[tuple[str, bytes | None, bytes | None]] = []

    def produce(self, topic: str, *, key=None, value=None, on_delivery=None, **_kwargs) -> None:
        self.events.append((topic, key, value))
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, _timeout: float = 0) -> int:
        return 0

    def flush(self, _timeout: float = 15.0) -> int:
        return 0


def _parquet_bytes(rows: list[tuple[int, bool, np.ndarray]]) -> bytes:
    table = pa.table(
        {
            "frame_index": pa.array([r[0] for r in rows], type=pa.int64()),
            "has_image": pa.array([r[1] for r in rows], type=pa.bool_()),
            "image_vector": pa.array(
                [r[2].astype(np.float16).tolist() for r in rows],
                type=pa.list_(pa.float16(), 768),
            ),
        }
    )
    buf = BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _tar_bytes(entries: dict[str, bytes]) -> bytes:
    buf = BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for name, data in entries.items():
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            tf.addfile(info, BytesIO(data))
    return buf.getvalue()


@pytest.fixture
def db_engine(tmp_path: Path) -> Iterator[Engine]:
    engine = create_engine(f"sqlite:///{tmp_path / 'phase2_verify.sqlite'}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    with engine.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)
    yield engine
    engine.dispose()


def test_ac1_context_helpers_edge_cases(db_engine: Engine) -> None:
    sid = str(uuid4())
    store = _MemoryS3()
    bad_jsonl = "\n".join(
        [
            "{invalid-json",
            json.dumps({"start_sec": "NaN", "end_sec": 12.0, "text": "bad"}),
            json.dumps({"start_sec": 10.0, "end_sec": 15.0, "text": "   "}),
            json.dumps({"start_sec": 10.0, "end_sec": 15.0, "text": "Valid line"}),
        ]
    )
    store.put_bytes(build_s3_uri(BUCKET, features_segments_jsonl_key(sid, 0)), bad_jsonl.encode("utf-8"))
    uri = build_s3_uri(BUCKET, features_prefix(sid))

    assert load_clip_transcript_segments(store, uri, 20.0, 10.0) == []
    assert load_clip_transcript_segments(store, uri, 10.0, 20.0) == [
        {"start_sec": 10.0, "end_sec": 15.0, "text": "Valid line"}
    ]

    hid = make_highlight_id(sid, 10.0, 50.0)
    with db_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO sessions (id, source_mode, status) VALUES (:id, 'replay', 'READY')"),
            {"id": sid},
        )
        conn.execute(
            text("""
                INSERT INTO highlights (
                    id, session_id, batch_seq, source_seed_id, start_sec, end_sec,
                    confidence, expansion_mode, head_version
                ) VALUES (:id, :sid, 0, NULL, 10.0, 50.0, 0.77, 'fixed', 'head-v1')
            """),
            {"id": hid, "sid": sid},
        )
        conn.execute(
            text("""
                INSERT INTO timeline_frames_5s (
                    session_id, frame_index, segment_index, start_sec, end_sec,
                    frames_tar_uri, frame_entry, comments_count, viewer_count, model2_score
                ) VALUES (:sid, 4, 2, 20.0, 25.0, 's3://b/t.tar', 'f4.jpg', 9, 120, NULL)
            """),
            {"sid": sid},
        )

    assert load_clip_interaction_stats(db_engine, session_id=sid, start_sec=25.0, end_sec=20.0) is None
    stats = load_clip_interaction_stats(db_engine, session_id=sid, start_sec=10.0, end_sec=30.0)
    assert stats is not None
    assert stats["peak_model2_score"] is None
    assert stats["peak_frame_index"] == 4
    assert stats["comments_count"] == 9

    boundary = load_clip_boundary_context(db_engine, highlight_id=hid)
    assert boundary is not None
    assert boundary["seed_frame"] is None
    assert boundary["seed_sec"] is None
    assert boundary["expansion_mode"] == "fixed"


def test_ac3_structured_response_fenced_json_and_explanation_confidence_clamping() -> None:
    req = VLMExtractRequest(
        session_id=str(uuid4()),
        clip_id=str(uuid4()),
        highlight_id=str(uuid4()),
        start_sec=10.0,
        end_sec=40.0,
        clip_start_sec=10.0,
        clip_end_sec=40.0,
        transcript="Ao cotton 99k",
        keyframes=[VLMKeyframeInput(frame_index=4, image_bytes=JPEG_BYTES)],
    )
    fenced_payload = (
        "```json\n"
        + json.dumps(
            {
                "product_name": "Ao cotton",
                "price_text": "99k",
                "promo_text": None,
                "product_confidence": 1.4,
                "best_frame_index": 999,
                "explanation": {
                    "highlight_type": "price_drop",
                    "summary": "Discounted cotton tee.",
                    "special_reason": "Clear price drop announced.",
                    "evidence": [],
                    "uncertainties": [],
                    "confidence": 1.8,
                },
            }
        )
        + "\n```"
    )
    resp = structured_response(fenced_payload, req, provider="gemini", model="g-test", started=time.monotonic())
    assert resp.best_frame_index == 4
    assert resp.product_confidence == pytest.approx(1.0)
    assert resp.explanation is not None
    assert resp.explanation.confidence == pytest.approx(1.0)


def test_ac5_vlm_worker_failure_clears_explanation_json_and_emits_claim_check_dlq(db_engine: Engine) -> None:
    sid = str(uuid4())
    hid = make_highlight_id(sid, 10.0, 30.0)
    cid = str(uuid4())
    clip_uri = build_s3_uri(BUCKET, clip_video_key(sid, hid))
    with db_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO sessions (id, source_mode, status) VALUES (:id, 'replay', 'READY')"),
            {"id": sid},
        )
        conn.execute(
            text("""
                INSERT INTO highlights (
                    id, session_id, batch_seq, source_seed_id, start_sec, end_sec,
                    confidence, expansion_mode, head_version
                ) VALUES (:id, :sid, 0, NULL, 10.0, 30.0, 0.8, 'fixed', 'head-v1')
            """),
            {"id": hid, "sid": sid},
        )
        conn.execute(
            text("""
                INSERT INTO clips (
                    id, session_id, highlight_id, cut_status, clip_minio_uri, cut_mode,
                    actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms,
                    vlm_status, explanation_json
                ) VALUES (:id, :sid, :hid, 'READY', :uri, 'stream_copy', 10.0, 30.0, 20.0, 1024, 50,
                    'PENDING', '{"summary":"stale"}')
            """),
            {"id": cid, "sid": sid, "hid": hid, "uri": clip_uri},
        )

    store = _MemoryS3()
    rng = np.random.default_rng(3)
    rows = [(idx, True, rng.normal(size=768).astype(np.float32)) for idx in range(2, 6)]
    store.put_bytes(build_s3_uri(BUCKET, features_frames_parquet_key(sid, 2, 5)), _parquet_bytes(rows))
    tar_uri = build_s3_uri(BUCKET, session_frames_tar_key(sid, 1))
    ev_uri = build_s3_uri(BUCKET, session_events_jsonl_key(sid, 1))
    store.put_bytes(tar_uri, _tar_bytes({frame_entry_name(f): JPEG_BYTES for f in (2, 3, 4, 5)}))
    store.put_bytes(ev_uri, b"")

    class _FailingProvider:
        name = "failing"

        def extract_product(self, _request: VLMExtractRequest):
            raise VLMError("Malformed provider JSON")

    producer = _RecordingProducer()
    worker = VLMWorker(
        Settings(_env_file=None, vlm_provider="mock"),
        db_engine,
        store,
        provider=_FailingProvider(),
        producer=producer,
    )
    event_in = ClipCutEvent(
        session_id=sid,
        clip_id=cid,
        highlight_id=hid,
        batch_seq=0,
        is_final_batch=True,
        start_sec=10.0,
        end_sec=30.0,
        seed_sec=20.0,
        clip_minio_uri=clip_uri,
        features_uri=build_s3_uri(BUCKET, features_prefix(sid)),
        frames_tar_uris=[tar_uri],
        events_jsonl_uris=[ev_uri],
    )
    out = worker.handle_event(event_in)
    assert out.vlm_status == "FAILED"
    with db_engine.connect() as conn:
        status, expl = conn.execute(
            text("SELECT vlm_status, explanation_json FROM clips WHERE id = :cid"),
            {"cid": cid},
        ).one()
    assert status == "FAILED"
    assert expl is None
    assert any(topic == Settings(_env_file=None).kafka_topic_dlq for topic, _, _ in producer.events)


def test_ac6_ac8_claim_channels_respects_other_owner_lease_and_poll_interval(db_engine: Engine) -> None:
    now = datetime.now(UTC)
    with db_engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO channels (
                    id, unique_id, enabled, priority, live_status, poll_interval_sec,
                    lease_owner, lease_expires_at, last_checked_at, created_at, updated_at
                ) VALUES
                    (:c1, 'leased_other', 1, 'high', 'RECORDING', 30, 'other-worker', :exp, :old, :now, :now),
                    (:c2, 'recently_checked', 1, 'high', 'OFFLINE', 60, NULL, NULL, :recent, :now, :now),
                    (:c3, 'ready_normal', 1, 'normal', 'OFFLINE', 30, NULL, NULL, :old, :now, :now)
            """),
            {
                "c1": str(uuid4()),
                "c2": str(uuid4()),
                "c3": str(uuid4()),
                "exp": (now + timedelta(minutes=5)).isoformat(),
                "old": (now - timedelta(minutes=5)).isoformat(),
                "recent": (now - timedelta(seconds=10)).isoformat(),
                "now": now.isoformat(),
            },
        )
    store = PostgresChannelStore(db_engine)
    assert store.claim_channels(lease_owner="collector-a", limit=0, lease_ttl_sec=60) == []
    leases = store.claim_channels(lease_owner="collector-a", limit=5, lease_ttl_sec=60)
    assert [lease.unique_id for lease in leases] == ["ready_normal"]

    watcher = ChannelWatcher(
        settings=Settings(_env_file=None, collector_max_concurrent_channels=2),
        store=store,
        session_runner=lambda _lease, _sid: None,
        lease_owner="collector-a",
    )
    watcher.handle_channel_disconnect(leases[0].channel_id, error=RuntimeError("network timeout"))
    with db_engine.connect() as conn:
        skip_reason = conn.execute(
            text("SELECT skip_reason FROM channels WHERE id = :id"),
            {"id": leases[0].channel_id},
        ).scalar_one()
    assert skip_reason == "POLL_ERROR"


def test_ac9_to_ac13_api_edge_cases_and_null_seed_fallback(db_engine: Engine, tmp_path: Path) -> None:
    replay_dir = tmp_path / "replay"
    replay_dir.mkdir()
    settings = Settings(
        _env_file=None,
        cors_origins="https://workspace.example",
        replay_data_dir=str(replay_dir),
        collector_max_concurrent_channels=3,
        highlight_seed_threshold=0.55,
    )
    producer = _RecordingProducer()
    app = create_app(
        settings,
        db_engine=db_engine,
        s3_client=_MemoryS3(),
        public_s3_client=object(),
        kafka_producer=producer,
        sse_poll_interval_sec=0.02,
    )

    with TestClient(app) as client:
        # AC 9: PATCH clears group_name with blank string
        created = client.post("/api/v1/channels", json={"unique_id": "@edge_shop", "group_name": "vip"}).json()
        patched = client.patch(
            f"/api/v1/channels/{created['channel_id']}",
            json={"group_name": "   ", "skip_reason": "SPOOFED"},
        )
        assert patched.status_code == 200
        assert patched.json()["group_name"] is None
        assert patched.json()["skip_reason"] is None

        # AC 10: corrupt DB setting falls back to env_default; non-int PATCH returns 422
        with db_engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO system_settings (key, value_json, updated_at)
                    VALUES ('collector.max_concurrent_recordings', '"corrupt"', CURRENT_TIMESTAMP)
                """)
            )
        fallback = client.get("/api/v1/settings/collector")
        assert fallback.status_code == 200
        assert fallback.json() == {"max_concurrent_recordings": 3, "source": "env_default", "updated_at": None}
        for bad_val in ("5", 5.5):
            bad_res = client.patch("/api/v1/settings/collector", json={"max_concurrent_recordings": bad_val})
            assert bad_res.status_code == 422
            assert bad_res.json()["error_code"] == "INVALID_SETTING_VALUE"

        # AC 11, AC 12, AC 13: highlight with source_seed_id IS NULL
        sid = str(uuid4())
        hid = make_highlight_id(sid, 100.0, 180.0)
        cid = str(uuid4())
        now_iso = datetime.now(UTC).isoformat()
        with db_engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO sessions (id, source_mode, status, ws_status, started_at, updated_at)
                    VALUES (:id, 'replay', 'READY', 'REPLAY', :at, :at)
                """),
                {"id": sid, "at": now_iso},
            )
            conn.execute(
                text("""
                    INSERT INTO highlights (
                        id, session_id, batch_seq, source_seed_id, start_sec, end_sec,
                        confidence, expansion_mode, head_version
                    ) VALUES (:id, :sid, 0, NULL, 100.0, 180.0, 0.85, 'fixed', 'head-v1')
                """),
                {"id": hid, "sid": sid},
            )
            conn.execute(
                text("""
                    INSERT INTO clips (
                        id, session_id, highlight_id, cut_status, clip_minio_uri, cut_mode,
                        actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms,
                        vlm_status, vlm_error
                    ) VALUES (:id, :sid, :hid, 'READY', :uri, 'stream_copy',
                        100.0, 180.0, 80.0, 2048, 40, 'FAILED', 'Timeout')
                """),
                {"id": cid, "sid": sid, "hid": hid, "uri": f"s3://{settings.minio_bucket}/clips/{sid}/{hid}.mp4"},
            )

        detail = client.get(f"/api/v1/sessions/{sid}").json()
        clip = detail["highlights"][0]["clip"]
        assert clip["confidence_breakdown"]["seed_peak_score"] is None
        assert clip["confidence_breakdown"]["seed_threshold"] == pytest.approx(0.55)

        unreview = client.patch(
            f"/api/v1/clips/{cid}/review",
            json={"review_status": "UNREVIEWED", "review_note": "  recheck  "},
        )
        assert unreview.status_code == 200
        assert unreview.json()["review_note"] == "recheck"

        retry = client.post(f"/api/v1/clips/{cid}/retry-vlm")
        assert retry.status_code == 202
        topic, key, raw_ev = producer.events[-1]
        assert topic == settings.kafka_topic_clips_cut
        assert key == clip_cut_key(cid).encode()
        parsed = ClipCutEvent.model_validate_json(raw_ev)
        assert parsed.seed_sec == pytest.approx(140.0)
