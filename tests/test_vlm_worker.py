"""Phase 5 blind TDD contract tests for Pipeline 3 async VLM enrichment worker."""

from __future__ import annotations

import json
import subprocess
import tarfile
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from importlib import import_module
from importlib.util import find_spec
from io import BytesIO
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError
from confluent_kafka import TopicPartition
from sqlalchemy import Engine, create_engine, event, text

from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements
from serving.common.events import (
    ActiveShoppingSnapshot,
    ClipCutEvent,
    ClipsReadyEvent,
    PipelineDlqEvent,
    clips_ready_key,
    dlq_key,
    make_highlight_id,
    make_seed_id,
)
from serving.common.storage import (
    build_s3_uri,
    clip_product_image_key,
    clip_video_key,
    features_frames_parquet_key,
    features_prefix,
    features_segments_jsonl_key,
    frame_entry_name,
    parse_s3_uri,
    session_events_jsonl_key,
    session_frames_tar_key,
)
from serving.vlm_worker import VLMConfigurationError, VLMError, VLMExtractResponse, VLMRetryableError

BUCKET = "highlight-lake"
ROOT = Path(__file__).resolve().parents[1]

_SQLITE_SCHEMA = """
CREATE TABLE sessions (
    id TEXT PRIMARY KEY,
    source_mode TEXT NOT NULL DEFAULT 'replay',
    status TEXT NOT NULL,
    ws_status TEXT NOT NULL DEFAULT 'CONNECTED',
    started_at TEXT NOT NULL DEFAULT '2026-12-29T10:00:00+00:00',
    completed_at TEXT
);
CREATE TABLE highlight_seeds (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    run_start_frame INTEGER NOT NULL,
    run_end_frame INTEGER NOT NULL,
    seed_frame INTEGER NOT NULL,
    seed_sec REAL NOT NULL,
    run_frame_count INTEGER NOT NULL,
    confidence REAL NOT NULL,
    model_version TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'EXPANDED',
    created_at TEXT NOT NULL DEFAULT '2026-12-29T10:00:00+00:00'
);
CREATE TABLE highlights (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    batch_seq INTEGER NOT NULL DEFAULT 0,
    source_seed_id TEXT REFERENCES highlight_seeds(id) ON DELETE SET NULL,
    start_sec REAL NOT NULL,
    end_sec REAL NOT NULL,
    confidence REAL NOT NULL,
    expansion_mode TEXT NOT NULL,
    head_version TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT '2026-12-29T10:00:00+00:00'
);
CREATE TABLE clips (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    highlight_id TEXT NOT NULL UNIQUE REFERENCES highlights(id) ON DELETE CASCADE,
    cut_status TEXT NOT NULL DEFAULT 'READY',
    cut_error TEXT,
    clip_minio_uri TEXT,
    cut_mode TEXT,
    actual_start_sec REAL,
    actual_end_sec REAL,
    duration_sec REAL,
    file_size_bytes INTEGER,
    cut_latency_ms INTEGER,
    vlm_status TEXT NOT NULL DEFAULT 'PENDING',
    product_name TEXT,
    price_text TEXT,
    promo_text TEXT,
    product_confidence REAL,
    product_image_uri TEXT,
    best_frame_index INTEGER,
    vlm_model TEXT,
    vlm_latency_ms INTEGER,
    vlm_error TEXT,
    explanation_json TEXT,
    created_at TEXT NOT NULL DEFAULT '2026-12-29T10:00:00+00:00',
    updated_at TEXT NOT NULL DEFAULT '2026-12-29T10:00:00+00:00'
);
CREATE TABLE pipeline_metrics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT REFERENCES sessions(id) ON DELETE CASCADE,
    stage TEXT NOT NULL,
    deployment_mode TEXT NOT NULL DEFAULT 'served_ai',
    duration_ms INTEGER NOT NULL,
    kafka_lag INTEGER,
    items_processed INTEGER NOT NULL DEFAULT 1,
    recorded_at TEXT NOT NULL DEFAULT '2026-12-29T10:00:00+00:00'
);
"""


def _api(module: str, symbol: str):
    """Resolve a Phase 5 VLM public contract lazily so missing targets fail cleanly."""
    path = f"serving.vlm_worker.{module}" if module else "serving.vlm_worker"
    if find_spec(path) is None:
        pytest.fail(f"Phase 5 public contract not implemented: {path}.{symbol}", pytrace=False)
    try:
        loaded = import_module(path)
    except ImportError as exc:
        pytest.fail(f"Phase 5 entrypoint import failed for {path}.{symbol}: {exc}", pytrace=False)
    if not hasattr(loaded, symbol):
        pytest.fail(f"Phase 5 public contract not implemented: {path}.{symbol}", pytrace=False)
    return getattr(loaded, symbol)


def _settings(**overrides) -> Settings:
    return Settings(_env_file=None, **overrides)


class MemoryS3:
    """In-memory S3 port double supporting listing, reading, and writing objects."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.uploads: list[tuple[str, str, bytes]] = []

    def put_bytes(self, uri: str, payload: bytes) -> None:
        bucket, key = parse_s3_uri(uri)
        self.objects[(bucket, key)] = payload

    def get_object(self, *, Bucket: str, Key: str, **_kwargs):
        if (Bucket, Key) not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                "GetObject",
            )
        return {"Body": BytesIO(self.objects[(Bucket, Key)])}

    def put_object(self, *, Bucket: str, Key: str, Body, **_kwargs):
        payload = Body.read() if hasattr(Body, "read") else Body
        data = payload.encode() if isinstance(payload, str) else bytes(payload)
        self.objects[(Bucket, Key)] = data
        self.uploads.append((Bucket, Key, data))
        return {"ETag": '"synthetic-etag"'}

    def upload_file(self, filename: str, bucket: str, key: str, **_kwargs) -> None:
        data = Path(filename).read_bytes()
        self.objects[(bucket, key)] = data
        self.uploads.append((bucket, key, data))

    def list_objects_v2(self, *, Bucket: str, Prefix: str = "", **_kwargs):
        contents = [
            {"Key": key, "Size": len(payload)}
            for (bucket, key), payload in sorted(self.objects.items())
            if bucket == Bucket and key.startswith(Prefix)
        ]
        return {"Contents": contents, "IsTruncated": False}


class RecordingProducer:
    """In-memory Kafka producer double recording published events."""

    def __init__(self) -> None:
        self.events: list[tuple[str, bytes, bytes]] = []

    def produce(self, topic: str, *, key: bytes, value: bytes, on_delivery=None) -> None:
        self.events.append((topic, key, value))
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, _timeout: float) -> int:
        return 0

    def flush(self, _timeout: float) -> int:
        return 0


def _parquet_bytes(rows: list[tuple[int, bool, np.ndarray]]) -> bytes:
    table = pa.table(
        {
            "frame_index": pa.array([r[0] for r in rows], type=pa.int64()),
            "has_image": pa.array([r[1] for r in rows], type=pa.bool_()),
            "image_vector": pa.array(
                [r[2].astype(np.float16).tolist() for r in rows], type=pa.list_(pa.float16(), 768),
            ),
        }
    )
    buf = BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _tar_bytes(entries: dict[str, bytes], *, symlinks: dict[str, str] | None = None) -> bytes:
    buf = BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for name, data in entries.items():
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            tf.addfile(info, BytesIO(data))
        for link_name, target in (symlinks or {}).items():
            info = tarfile.TarInfo(name=link_name)
            info.type = tarfile.SYMTYPE
            info.linkname = target
            tf.addfile(info)
    return buf.getvalue()


@pytest.fixture
def engine(tmp_path: Path) -> Iterator[Engine]:
    db = create_engine(f"sqlite:///{tmp_path / 'vlm_worker.db'}")
    with db.begin() as conn:
        for stmt in _SQLITE_SCHEMA.strip().split(";"):
            cleaned = stmt.strip()
            if cleaned:
                conn.exec_driver_sql(cleaned)
    yield db
    db.dispose()


def _seed_cut_clip(
    engine: Engine,
    *,
    session_id: str | None = None,
    start_sec: float = 10.0,
    end_sec: float = 50.0,
    seed_created_at: datetime | None = None,
) -> tuple[str, str, str, str]:
    sid = session_id or str(uuid4())
    seed_id = make_seed_id(sid, 4, 6)
    hid = make_highlight_id(sid, start_sec, end_sec)
    cid = str(uuid4())
    seed_ts = (seed_created_at or datetime(2026, 12, 29, 10, 0, 0, tzinfo=UTC)).isoformat()
    clip_uri = build_s3_uri(BUCKET, clip_video_key(sid, hid))
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO sessions (id, status) VALUES (:id, 'READY')"), {"id": sid})
        conn.execute(
            text(
                "INSERT INTO highlight_seeds "
                "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                "run_frame_count, confidence, model_version, status, created_at) "
                "VALUES (:id, :sid, 4, 6, 6, 30.0, 3, 0.9, 'model2-v1-mock', 'EXPANDED', :ts)"
            ),
            {"id": seed_id, "sid": sid, "ts": seed_ts},
        )
        conn.execute(
            text(
                "INSERT INTO highlights "
                "(id, session_id, batch_seq, source_seed_id, start_sec, end_sec, "
                "confidence, expansion_mode, head_version) "
                "VALUES (:id, :sid, 0, :seed_id, :start, :end, 0.9, 'learned', 'head-v1')"
            ),
            {"id": hid, "sid": sid, "seed_id": seed_id, "start": start_sec, "end": end_sec},
        )
        conn.execute(
            text(
                "INSERT INTO clips "
                "(id, session_id, highlight_id, cut_status, clip_minio_uri, cut_mode, "
                "actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms, vlm_status) "
                "VALUES (:id, :sid, :hid, 'READY', :uri, 'stream_copy', :start, :end, :dur, 4096, 120, 'PENDING')"
            ),
            {"id": cid, "sid": sid, "hid": hid, "uri": clip_uri, "start": start_sec, "end": end_sec,
             "dur": end_sec - start_sec},
        )
    return sid, seed_id, hid, cid


def _populate_clip_artifacts(
    store: MemoryS3,
    sid: str,
    *,
    start_frame: int = 2,
    end_frame: int = 9,
) -> tuple[list[str], list[str], dict[int, bytes]]:
    rng = np.random.default_rng(42)
    rows = []
    tar_uris: list[str] = []
    events_uris: list[str] = []
    jpeg_by_frame: dict[int, bytes] = {}
    for idx in range(start_frame, end_frame + 1):
        vec = rng.normal(size=768).astype(np.float32)
        vec = vec / np.linalg.norm(vec)
        rows.append((idx, True, vec))
        jpeg_by_frame[idx] = f"JPEG-FRAME-{idx}".encode()

    store.put_bytes(
        build_s3_uri(BUCKET, features_frames_parquet_key(sid, start_frame, end_frame)),
        _parquet_bytes(rows),
    )

    seg_start = start_frame // 2
    seg_end = end_frame // 2
    for seg_idx in range(seg_start, seg_end + 1):
        f0, f1 = seg_idx * 2, seg_idx * 2 + 1
        entries = {frame_entry_name(f): jpeg_by_frame[f] for f in (f0, f1) if f in jpeg_by_frame}
        tar_uri = build_s3_uri(BUCKET, session_frames_tar_key(sid, seg_idx))
        store.put_bytes(tar_uri, _tar_bytes(entries))
        tar_uris.append(tar_uri)

        ev_uri = build_s3_uri(BUCKET, session_events_jsonl_key(sid, seg_idx))
        store.put_bytes(ev_uri, b"")
        events_uris.append(ev_uri)

        stt_uri = build_s3_uri(BUCKET, features_segments_jsonl_key(sid, seg_idx))
        stt_line = json.dumps({"start_sec": seg_idx * 10.0 + 1.0, "end_sec": seg_idx * 10.0 + 8.0,
                               "text": "Ao thun cotton 99k"})
        store.put_bytes(stt_uri, (stt_line + "\n").encode())

    return tar_uris, events_uris, jpeg_by_frame


def test_ac6_load_clip_siglip_vectors_reads_overlapping_parquet_frames() -> None:
    load_clip_siglip_vectors = _api("keyframes", "load_clip_siglip_vectors")
    sid = str(uuid4())
    store = MemoryS3()
    v_ok = np.ones(768, dtype=np.float32)
    store.put_bytes(
        build_s3_uri(BUCKET, features_frames_parquet_key(sid, 0, 3)),
        _parquet_bytes([(0, True, v_ok), (1, True, v_ok), (2, True, v_ok), (3, False, np.zeros(768))]),
    )
    store.put_bytes(
        build_s3_uri(BUCKET, features_frames_parquet_key(sid, 4, 7)),
        _parquet_bytes([(4, True, v_ok * 2), (5, True, v_ok * 3), (6, True, v_ok * 4), (7, True, v_ok * 5)]),
    )
    vectors = load_clip_siglip_vectors(store, build_s3_uri(BUCKET, features_prefix(sid)), 10.0, 35.0, frame_sec=5)
    # [10, 35) overlaps frames 2..6; frame 3 has has_image=False so excluded
    assert set(vectors) == {2, 4, 5, 6}
    assert vectors[2].shape == (768,)


def test_ac6_select_keyframe_indices_4_to_6_diverse_and_seed_first() -> None:
    select_keyframe_indices = _api("keyframes", "select_keyframe_indices")
    available = list(range(0, 12))
    # Build 3 orthogonal directions and assign duplicates vs unique directions
    e0 = np.zeros(768, dtype=np.float32)
    e0[0] = 1.0
    e1 = np.zeros(768, dtype=np.float32)
    e1[1] = 1.0
    e2 = np.zeros(768, dtype=np.float32)
    e2[2] = 1.0
    vectors = {idx: e0.copy() for idx in available}
    vectors[4] = e1
    vectors[9] = e2

    selected = select_keyframe_indices(
        available, vectors, seed_sec=31.0, frame_sec=5, min_keyframes=4, max_keyframes=6,
    )
    assert 4 <= len(selected) <= 6
    assert len(set(selected)) == len(selected)
    assert selected[0] == 6  # seed_frame closest to 31.0s placed first for MockVLMProvider
    assert 4 in selected and 9 in selected  # diverse orthogonal vectors selected


def test_ac6_select_keyframe_indices_clamps_under_4_and_handles_missing_vectors() -> None:
    select_keyframe_indices = _api("keyframes", "select_keyframe_indices")
    clamped = select_keyframe_indices([10, 11], {}, seed_sec=56.0, frame_sec=5, min_keyframes=4, max_keyframes=6)
    assert clamped == [11, 10]

    fallback = select_keyframe_indices(
        [0, 1, 2, 3, 4, 5, 6, 7], {}, seed_sec=17.0, frame_sec=5, min_keyframes=4, max_keyframes=6,
    )
    assert 4 <= len(fallback) <= 6
    assert fallback[0] == 3
    assert len(set(fallback)) == len(fallback)


def test_ac6_extract_keyframes_from_tars_via_tarfile_and_rejects_traversal(monkeypatch) -> None:
    extract_keyframes_from_tars = _api("keyframes", "extract_keyframes_from_tars")

    def forbid_ffmpeg(*_args, **_kwargs):
        raise AssertionError("FFmpeg must never be invoked by serving/vlm_worker/")

    monkeypatch.setattr(subprocess, "run", forbid_ffmpeg)
    monkeypatch.setattr(subprocess, "Popen", forbid_ffmpeg)

    sid = str(uuid4())
    tar_uri = build_s3_uri(BUCKET, session_frames_tar_key(sid, 0))
    store = MemoryS3()
    store.put_bytes(
        tar_uri,
        _tar_bytes(
            {
                frame_entry_name(0): b"jpg-0",
                frame_entry_name(1): b"jpg-1",
                "../escape.jpg": b"evil",
                "/etc/passwd": b"evil-abs",
            },
            symlinks={frame_entry_name(2): "/etc/passwd"},
        ),
    )
    extracted = extract_keyframes_from_tars(store, [tar_uri], target_frame_indices=[1, 2])
    assert extracted == {1: b"jpg-1"}


def test_ac6_select_keyframes_end_to_end_places_seed_frame_first_for_mock_vlm() -> None:
    select_keyframes = _api("keyframes", "select_keyframes")
    create_vlm_provider = _api("", "create_vlm_provider")
    VLMExtractRequest = _api("", "VLMExtractRequest")

    sid = str(uuid4())
    store = MemoryS3()
    tar_uris, _ev_uris, jpeg_by_frame = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=11)
    keyframes = select_keyframes(
        store,
        features_uri=build_s3_uri(BUCKET, features_prefix(sid)),
        frames_tar_uris=tar_uris,
        start_sec=10.0,
        end_sec=60.0,
        seed_sec=36.0,  # frame 7
    )
    assert 4 <= len(keyframes) <= 6
    assert keyframes[0].frame_index == 7
    assert all(kf.image_bytes == jpeg_by_frame[kf.frame_index] for kf in keyframes)

    provider = create_vlm_provider(_settings(vlm_provider="mock"))
    req = VLMExtractRequest(
        session_id=sid, clip_id=str(uuid4()), highlight_id=make_highlight_id(sid, 10.0, 60.0),
        start_sec=10.0, end_sec=60.0, transcript="Ao thun cotton gia 99k", keyframes=keyframes,
    )
    resp = provider.extract_product(req)
    assert resp.best_frame_index == 7


def test_ac7_load_clip_transcript_filters_overlap_and_deduplicates() -> None:
    load_clip_transcript = _api("context", "load_clip_transcript")
    sid = str(uuid4())
    store = MemoryS3()
    seg0 = "\n".join([
        json.dumps({"start_sec": 0.0, "end_sec": 5.0, "text": "Truoc clip"}),
        json.dumps({"start_sec": 8.0, "end_sec": 12.0, "text": "Mo dau san pham"}),
    ]) + "\n"
    seg1 = "\n".join([
        json.dumps({"start_sec": 8.0, "end_sec": 12.0, "text": "Mo dau san pham"}),
        json.dumps({"start_sec": 14.0, "end_sec": 19.0, "text": "Ao thun cotton 99k"}),
        json.dumps({"start_sec": 25.0, "end_sec": 30.0, "text": "Sau clip"}),
    ]) + "\n"
    store.put_bytes(build_s3_uri(BUCKET, features_segments_jsonl_key(sid, 0)), seg0.encode())
    store.put_bytes(build_s3_uri(BUCKET, features_segments_jsonl_key(sid, 1)), seg1.encode())

    transcript = load_clip_transcript(store, build_s3_uri(BUCKET, features_prefix(sid)), 10.0, 22.0)
    assert transcript.count("Mo dau san pham") == 1
    assert "Ao thun cotton 99k" in transcript
    assert "Truoc clip" not in transcript and "Sau clip" not in transcript


def test_ac7_load_clip_shopping_snapshots_merges_and_dedups_all_shapes() -> None:
    load_clip_shopping_snapshots = _api("context", "load_clip_shopping_snapshots")
    sid = str(uuid4())
    store = MemoryS3()
    start_snap = ActiveShoppingSnapshot(product_id="p0", title="Ao thun", price_text="99k", pinned_at_sec=5.0)
    ev0_uri = build_s3_uri(BUCKET, session_events_jsonl_key(sid, 1))
    ev1_uri = build_s3_uri(BUCKET, session_events_jsonl_key(sid, 2))

    lines_1 = [
        json.dumps({"type": "chat", "synced_sec": 12.0, "text": "hello"}),
        # Duplicate of active_shopping_snapshot_at_start
        json.dumps({"event_type": "OecLiveShoppingEvent", "elapsed_sec": 11.0,
                    "data": {"product_id": "p0", "title": "Ao thun", "price_text": "99k"}}),
        # Snake-case in-clip shopping event
        json.dumps({"type": "shopping", "synced_sec": 15.0,
                    "data": {"product_id": "p1", "title": "Quan jean", "price_text": "199k"}}),
        # Out-of-window shopping event (before start_sec=10)
        json.dumps({"type": "shopping", "synced_sec": 8.0,
                    "data": {"product_id": "p_old", "title": "Old", "price_text": "10k"}}),
    ]
    lines_2 = [
        # CamelCase v1
        json.dumps({"type": "shopping", "synced_sec": 22.0,
                    "raw": {"productSnapShot": {"productId": "p2", "title": "Vay hoa",
                                                "priceInfo": {"priceText": "249k"}}}}),
        # CamelCase v2
        json.dumps({"type": "shopping", "synced_sec": 28.0,
                    "raw": {"oecLiveShoppingMessageV2": {"commerceInfo": {"popCardInfo": {
                        "popProductId": "p3", "title": "Giay sneaker", "priceText": "399k",
                    }}}}}),
        # Out-of-window (>= end_sec=30)
        json.dumps({"type": "shopping", "synced_sec": 30.0,
                    "data": {"product_id": "p_late", "title": "Late", "price_text": "50k"}}),
    ]
    store.put_bytes(ev0_uri, ("\n".join(lines_1) + "\n").encode())
    store.put_bytes(ev1_uri, ("\n".join(lines_2) + "\n").encode())

    merged = load_clip_shopping_snapshots(
        store,
        active_shopping_snapshot_at_start=start_snap,
        events_jsonl_uris=[ev0_uri, ev1_uri],
        start_sec=10.0,
        end_sec=30.0,
    )
    pids = [item["product_id"] for item in merged]
    assert pids == ["p0", "p1", "p2", "p3"]


def test_ac8_token_bucket_and_backoff_with_jitter() -> None:
    TokenBucket = _api("throttling", "TokenBucket")
    is_rate_limit_error = _api("throttling", "is_rate_limit_error")
    compute_backoff_sec = _api("throttling", "compute_backoff_sec")

    now = [100.0]
    bucket = TokenBucket(rpm=30, capacity=1.0, clock=lambda: now[0])
    assert bucket.acquire_wait_sec() == 0.0
    wait = bucket.acquire_wait_sec()
    assert wait == pytest.approx(2.0, abs=0.05)
    now[0] += 2.0
    assert bucket.acquire_wait_sec() == 0.0

    assert is_rate_limit_error(VLMRetryableError("HTTP 429 rate limited", retry_after_sec=3.0)) is True
    assert is_rate_limit_error(VLMRetryableError("503 upstream error")) is False

    delay = compute_backoff_sec(1, retry_after_sec=5.0, base_delay_sec=1.0, max_delay_sec=60.0,
                                jitter_ratio=0.25, rng=lambda: 0.5)
    assert delay >= 5.0 and delay <= 5.0 * 1.25


def test_ac8_vlm_worker_429_pauses_resumes_and_does_not_burn_max_retries(engine: Engine) -> None:
    VLMWorker = _api("worker", "VLMWorker")
    TokenBucket = _api("throttling", "TokenBucket")

    sid, _seed_id, hid, cid = _seed_cut_clip(engine)
    store = MemoryS3()
    tar_uris, ev_uris, _jpegs = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    attempts = {"count": 0}

    class ThrottledProvider:
        name = "mock-throttled"

        def extract_product(self, request):
            attempts["count"] += 1
            if attempts["count"] <= 4:  # Exceeds vlm_max_retries=2!
                raise VLMRetryableError("429 Too Many Requests", retry_after_sec=1.5)
            return VLMExtractResponse(
                provider="mock-throttled", model="m1", latency_ms=15,
                product_name="Ao thun", price_text="99k", promo_text="Freeship",
                product_confidence=0.95, best_frame_index=request.keyframes[0].frame_index,
            )

    sleeps: list[float] = []
    calls: list[str] = []
    worker = VLMWorker(
        _settings(vlm_max_retries=2, vlm_rate_limit_rpm=60),
        engine,
        store,
        provider=ThrottledProvider(),
        producer=RecordingProducer(),
        token_bucket=TokenBucket(rpm=60, capacity=1.0),
        sleep_fn=sleeps.append,
        rng=lambda: 0.0,
    )
    event = ClipCutEvent(
        session_id=sid, clip_id=cid, highlight_id=hid, batch_seq=0, is_final_batch=False,
        start_sec=10.0, end_sec=50.0, seed_sec=30.0,
        clip_minio_uri=build_s3_uri(BUCKET, clip_video_key(sid, hid)),
        features_uri=build_s3_uri(BUCKET, features_prefix(sid)),
        frames_tar_uris=tar_uris, events_jsonl_uris=ev_uris,
    )
    result = worker.handle_event(
        event,
        pause_cb=lambda: calls.append("pause"),
        resume_cb=lambda: calls.append("resume"),
        heartbeat_cb=lambda: calls.append("heartbeat"),
    )
    assert attempts["count"] == 5
    assert result.vlm_status == "READY"
    assert len(sleeps) >= 4 and all(s >= 1.5 for s in sleeps[-4:])
    assert "pause" in calls and "resume" in calls and "heartbeat" in calls


def test_ac8_vlm_worker_non_429_retryable_exhausts_at_vlm_max_retries(engine: Engine) -> None:
    VLMWorker = _api("worker", "VLMWorker")
    sid, _seed_id, hid, cid = _seed_cut_clip(engine)
    store = MemoryS3()
    tar_uris, ev_uris, _jpegs = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    attempts = {"count": 0}

    class FailingProvider:
        name = "failing"

        def extract_product(self, _request):
            attempts["count"] += 1
            raise VLMRetryableError("503 Service Unavailable")

    worker = VLMWorker(
        _settings(vlm_max_retries=2),
        engine,
        store,
        provider=FailingProvider(),
        producer=RecordingProducer(),
        sleep_fn=lambda _s: None,
        rng=lambda: 0.0,
    )
    event = ClipCutEvent(
        session_id=sid, clip_id=cid, highlight_id=hid, batch_seq=0, is_final_batch=False,
        start_sec=10.0, end_sec=50.0, seed_sec=30.0,
        clip_minio_uri=build_s3_uri(BUCKET, clip_video_key(sid, hid)),
        features_uri=build_s3_uri(BUCKET, features_prefix(sid)),
        frames_tar_uris=tar_uris, events_jsonl_uris=ev_uris,
    )
    result = worker.handle_event(event)
    assert attempts["count"] == 3  # 1 initial + 2 retries
    assert result.vlm_status == "FAILED"


def test_ac8_vlm_worker_run_forever_pauses_and_resumes_kafka_consumer(engine: Engine) -> None:
    VLMWorker = _api("worker", "VLMWorker")
    _api("worker", "main")
    assert VLMWorker.CONSUMER_GROUP == "vlm-worker"

    sid, _seed_id, hid, cid = _seed_cut_clip(engine)
    store = MemoryS3()
    tar_uris, ev_uris, _jpegs = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    attempts = {"count": 0}

    class OneRetryProvider:
        name = "one-retry"

        def extract_product(self, request):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise VLMRetryableError("HTTP 429 rate limited", retry_after_sec=0.5)
            return VLMExtractResponse(
                provider="one-retry", model="m1", latency_ms=10,
                product_name="Ao thun", price_text="99k",
                product_confidence=0.9, best_frame_index=request.keyframes[0].frame_index,
            )

    event = ClipCutEvent(
        session_id=sid, clip_id=cid, highlight_id=hid, batch_seq=0, is_final_batch=False,
        start_sec=10.0, end_sec=50.0, seed_sec=30.0,
        clip_minio_uri=build_s3_uri(BUCKET, clip_video_key(sid, hid)),
        features_uri=build_s3_uri(BUCKET, features_prefix(sid)),
        frames_tar_uris=tar_uris, events_jsonl_uris=ev_uris,
    )
    msg = Mock()
    msg.error.return_value = None
    msg.topic.return_value = _settings().kafka_topic_clips_cut
    msg.partition.return_value = 0
    msg.offset.return_value = 5
    msg.key.return_value = cid.encode()
    msg.value.return_value = event.model_dump_json().encode()

    assigned = [TopicPartition(_settings().kafka_topic_clips_cut, 0)]
    consumer = Mock()
    consumer.assignment.return_value = assigned
    consumer.poll.side_effect = [msg, None]

    worker = VLMWorker(
        _settings(vlm_max_retries=1), engine, store,
        provider=OneRetryProvider(), producer=RecordingProducer(), consumer=consumer,
        sleep_fn=lambda _s: None, rng=lambda: 0.0,
    )
    worker.run_forever(max_messages=1)
    consumer.pause.assert_called_with(assigned)
    consumer.resume.assert_called_with(assigned)
    assert consumer.commit.call_count == 1
    consumer.close.assert_called_once()


@pytest.mark.parametrize(("is_final_batch", "expected_status"), [(False, "STREAMING"), (True, "READY")])
def test_ac9_vlm_worker_enriches_uploads_product_jpg_and_emits_clips_ready(
    engine: Engine, is_final_batch: bool, expected_status: str,
) -> None:
    VLMWorker = _api("worker", "VLMWorker")

    now = datetime(2026, 12, 29, 10, 2, 0, tzinfo=UTC)
    sid, _seed_id, hid, cid = _seed_cut_clip(engine, seed_created_at=now - timedelta(seconds=15))
    store = MemoryS3()
    tar_uris, ev_uris, jpeg_by_frame = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    snap = ActiveShoppingSnapshot(product_id="p-99", title="Ao thun cotton", price_text="99.000d", pinned_at_sec=5.0)
    event = ClipCutEvent(
        session_id=sid, clip_id=cid, highlight_id=hid, batch_seq=0, is_final_batch=is_final_batch,
        start_sec=10.0, end_sec=50.0, seed_sec=30.0,
        clip_minio_uri=build_s3_uri(BUCKET, clip_video_key(sid, hid)),
        features_uri=build_s3_uri(BUCKET, features_prefix(sid)),
        active_shopping_snapshot_at_start=snap,
        frames_tar_uris=tar_uris, events_jsonl_uris=ev_uris,
    )
    producer = RecordingProducer()
    worker = VLMWorker(
        _settings(vlm_provider="mock"), engine, store, producer=producer, clock=lambda: now,
    )
    emitted = worker.handle_event(event, kafka_lag=2)

    assert isinstance(emitted, ClipsReadyEvent)
    assert emitted.status == expected_status and emitted.is_final_batch == is_final_batch
    assert emitted.vlm_status == "READY" and emitted.clip_count == 1
    assert emitted.product_name == "Ao thun cotton" and emitted.price_text == "99.000d"

    prod_key = clip_product_image_key(sid, hid)
    assert (BUCKET, prod_key) in store.objects
    assert store.objects[(BUCKET, prod_key)] == jpeg_by_frame[6]

    topic, key, payload = producer.events[-1]
    assert topic == _settings().kafka_topic_clips_ready
    assert key == clips_ready_key(sid).encode()
    assert ClipsReadyEvent.model_validate_json(payload) == emitted

    with engine.connect() as conn:
        row = conn.execute(
            text(
                "SELECT vlm_status, product_name, price_text, product_image_uri, "
                "best_frame_index, vlm_error FROM clips WHERE id = :cid"
            ),
            {"cid": cid},
        ).one()
        assert row == ("READY", "Ao thun cotton", "99.000d", build_s3_uri(BUCKET, prod_key), 6, None)
        metrics = conn.execute(
            text("SELECT stage, duration_ms, kafka_lag FROM pipeline_metrics WHERE session_id = :sid ORDER BY id"),
            {"sid": sid},
        ).all()
        assert [m[0] for m in metrics] == ["vlm_enrich", "end_to_end_vlm"]
        assert metrics[1][1] >= 15000
        assert metrics[0][2] == 2


@pytest.mark.parametrize(
    "failure_exc",
    [
        VLMConfigurationError("missing credentials"),
        VLMError("invalid json"),
        VLMRetryableError("500 internal error"),
    ],
)
def test_ac10_permanent_vlm_failure_preserves_clip_playback_and_session_ready(
    engine: Engine, failure_exc: Exception,
) -> None:
    VLMWorker = _api("worker", "VLMWorker")
    sid, _seed_id, hid, cid = _seed_cut_clip(engine)
    store = MemoryS3()
    tar_uris, ev_uris, _jpegs = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    class AlwaysFailProvider:
        name = "fail-provider"

        def extract_product(self, _request):
            raise failure_exc

    producer = RecordingProducer()
    worker = VLMWorker(
        _settings(vlm_max_retries=0), engine, store,
        provider=AlwaysFailProvider(), producer=producer, sleep_fn=lambda _s: None,
    )
    clip_uri = build_s3_uri(BUCKET, clip_video_key(sid, hid))
    event = ClipCutEvent(
        session_id=sid, clip_id=cid, highlight_id=hid, batch_seq=0, is_final_batch=True,
        start_sec=10.0, end_sec=50.0, seed_sec=30.0,
        clip_minio_uri=clip_uri, features_uri=build_s3_uri(BUCKET, features_prefix(sid)),
        frames_tar_uris=tar_uris, events_jsonl_uris=ev_uris,
    )
    emitted = worker.handle_event(event)
    assert isinstance(emitted, ClipsReadyEvent)
    assert emitted.vlm_status == "FAILED" and emitted.status == "READY" and emitted.clip_count == 1

    topics = [t for t, _k, _v in producer.events]
    assert _settings().kafka_topic_dlq in topics
    assert _settings().kafka_topic_clips_ready in topics
    dlq_events = [
        (k, PipelineDlqEvent.model_validate_json(v))
        for t, k, v in producer.events
        if t == _settings().kafka_topic_dlq
    ]
    assert len(dlq_events) == 1
    assert dlq_events[0][0] == dlq_key(sid).encode()
    assert dlq_events[0][1].stage == "vlm_enrich"
    assert dlq_events[0][1].original_payload.clip_minio_uri == clip_uri

    with engine.connect() as conn:
        clip_row = conn.execute(
            text("SELECT cut_status, clip_minio_uri, vlm_status, vlm_error FROM clips WHERE id = :cid"),
            {"cid": cid},
        ).one()
        assert clip_row[0] == "READY" and clip_row[1] == clip_uri
        assert clip_row[2] == "FAILED" and clip_row[3]
        sess_status = conn.execute(text("SELECT status FROM sessions WHERE id = :sid"), {"sid": sid}).scalar_one()
        assert sess_status == "READY"


def test_ac11_vlm_worker_exports_and_lightweight_dockerfile() -> None:
    for symbol in (
        "VLMConfigurationError",
        "VLMError",
        "VLMExtractRequest",
        "VLMExtractResponse",
        "VLMKeyframeInput",
        "VLMProvider",
        "VLMRetryableError",
        "VLMWorker",
        "TokenBucket",
        "create_vlm_provider",
        "select_keyframes",
    ):
        _api("", symbol)
    dockerfile_path = ROOT / "serving" / "vlm_worker" / "Dockerfile"
    assert dockerfile_path.is_file(), "serving/vlm_worker/Dockerfile must exist"
    dockerfile = dockerfile_path.read_text(encoding="utf-8")
    assert "ffmpeg" not in dockerfile.lower()
    assert "serving/common/" in dockerfile
    assert "serving/stt/" in dockerfile
    assert "serving/vlm_worker/" in dockerfile
    assert "serving/collector/" not in dockerfile
    assert "serving.vlm_worker.worker" in dockerfile


def test_mock_vlm_caps_fallback_product_name_on_long_transcript() -> None:
    from serving.vlm_worker.providers.mock import MockVLMProvider

    VLMExtractRequest = _api("", "VLMExtractRequest")
    VLMKeyframeInput = _api("", "VLMKeyframeInput")
    sid = str(uuid4())
    kf = [VLMKeyframeInput(frame_index=0, image_bytes=b"\xff\xd8\xff\xd9", mime_type="image/jpeg")]
    long_transcript = (
        "Mình đọc bình luận của mọi người một chút nhé. "
        "Xin chào mọi người, hôm nay mình lên sóng sớm. "
        * 12
    )
    provider = MockVLMProvider()
    res = provider.extract_product(
        VLMExtractRequest(
            clip_id=str(uuid4()),
            session_id=sid,
            highlight_id=make_highlight_id(sid, 0.0, 30.0),
            start_sec=0.0,
            end_sec=30.0,
            transcript=long_transcript,
            keyframes=kf,
        )
    )
    assert res.product_name == "Mình đọc bình luận của mọi người một chút nhé"

    runon_transcript = " ".join(["sản phẩm rất đẹp cho mẹ bỉm sữa"] * 8)
    res2 = provider.extract_product(
        VLMExtractRequest(
            clip_id=str(uuid4()),
            session_id=sid,
            highlight_id=make_highlight_id(sid, 0.0, 30.0),
            start_sec=0.0,
            end_sec=30.0,
            transcript=runon_transcript,
            keyframes=kf,
        )
    )
    assert res2.product_name is not None
    assert len(res2.product_name) <= 80


@pytest.fixture
def traced_engine(tmp_path: Path) -> Iterator[Engine]:
    db = create_engine(f"sqlite:///{tmp_path / 'vlm_worker_traced.sqlite'}")

    @event.listens_for(db, "connect")
    def _configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    with db.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)
    yield db
    db.dispose()


def _seed_traced_clip(traced_engine: Engine) -> tuple[str, str, str, str]:
    sid = str(uuid4())
    seed_id = make_seed_id(sid, 4, 6)
    hid = make_highlight_id(sid, 10.0, 50.0)
    cid = str(uuid4())
    seed_ts = datetime(2026, 12, 29, 10, 0, 0, tzinfo=UTC).isoformat()
    clip_uri = build_s3_uri(BUCKET, clip_video_key(sid, hid))
    with traced_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO sessions (id, source_mode, status) VALUES (:id, 'replay', 'READY')"),
            {"id": sid},
        )
        conn.execute(
            text(
                "INSERT INTO highlight_seeds "
                "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                "run_frame_count, confidence, model_version, status, created_at) "
                "VALUES (:id, :sid, 4, 6, 6, 30.0, 3, 0.9, 'model2-v1-mock', 'EXPANDED', :ts)"
            ),
            {"id": seed_id, "sid": sid, "ts": seed_ts},
        )
        conn.execute(
            text(
                "INSERT INTO highlights "
                "(id, session_id, batch_seq, source_seed_id, start_sec, end_sec, "
                "confidence, expansion_mode, head_version) "
                "VALUES (:id, :sid, 0, :seed_id, 10.0, 50.0, 0.9, 'learned', 'head-v1')"
            ),
            {"id": hid, "sid": sid, "seed_id": seed_id},
        )
        conn.execute(
            text(
                "INSERT INTO clips "
                "(id, session_id, highlight_id, cut_status, clip_minio_uri, cut_mode, "
                "actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms, vlm_status) "
                "VALUES (:id, :sid, :hid, 'READY', :uri, 'stream_copy', 10.0, 50.0, 40.0, 4096, 120, 'PENDING')"
            ),
            {"id": cid, "sid": sid, "hid": hid, "uri": clip_uri},
        )
        conn.execute(
            text(
                "INSERT INTO timeline_frames_5s "
                "(session_id, frame_index, segment_index, start_sec, end_sec, "
                "frames_tar_uri, frame_entry, comments_count, sales_keywords_count, "
                "likes_count, viewer_count, model2_score) "
                "VALUES (:sid, 6, 3, 30.0, 35.0, 's3://b/t.tar', 'frame_000006.jpg', 25, 7, 90, 410, 0.91)"
            ),
            {"sid": sid},
        )
    return sid, seed_id, hid, cid


def _build_clip_event(sid: str, cid: str, hid: str, tar_uris: list[str], ev_uris: list[str]) -> ClipCutEvent:
    return ClipCutEvent(
        session_id=sid,
        clip_id=cid,
        highlight_id=hid,
        batch_seq=0,
        is_final_batch=True,
        start_sec=10.0,
        end_sec=50.0,
        seed_sec=30.0,
        clip_minio_uri=build_s3_uri(BUCKET, clip_video_key(sid, hid)),
        features_uri=build_s3_uri(BUCKET, features_prefix(sid)),
        active_shopping_snapshot_at_start=ActiveShoppingSnapshot(
            product_id="p-99",
            title="Ao thun cotton",
            price_text="99.000d",
            pinned_at_sec=5.0,
        ),
        frames_tar_uris=tar_uris,
        events_jsonl_uris=ev_uris,
    )


def _fetch_vlm_enrich_trace(traced_engine: Engine, clip_id: str) -> dict:
    with traced_engine.connect() as conn:
        row = conn.execute(
            text(
                "SELECT status, error_message, metadata_json "
                "FROM pipeline_trace_events WHERE stage = 'vlm_enrich' AND entity_id = :cid"
            ),
            {"cid": clip_id},
        ).one()
    meta = json.loads(row[2]) if isinstance(row[2], str) else row[2]
    return {"status": row[0], "error_message": row[1], "metadata_json": meta}


def test_phase3_two_stage_worker_passes_step1_visual_summary_to_step2_and_traces_models(
    traced_engine: Engine,
) -> None:
    VLMWorker = _api("worker", "VLMWorker")
    HighlightExplanation = import_module("serving.common.stt").HighlightExplanation
    HighlightExplanationResponse = getattr(import_module("serving.common.stt"), "HighlightExplanationResponse", None)
    if HighlightExplanationResponse is None:
        pytest.fail("HighlightExplanationResponse not implemented in serving.common.stt", pytrace=False)

    sid, _seed_id, hid, cid = _seed_traced_clip(traced_engine)
    store = MemoryS3()
    tar_uris, ev_uris, _jpegs = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    captured_expl_requests = []

    class SpyStep1VLM:
        name = "gemini"

        def extract_product(self, request):
            return VLMExtractResponse(
                provider="gemini",
                model="gemini-2.5-flash",
                latency_ms=30,
                product_name="Ao thun cotton",
                price_text="99.000d",
                promo_text="Freeship hom nay",
                product_confidence=0.95,
                best_frame_index=request.keyframes[0].frame_index,
                visual_summary="Host stretches white cotton tee with 99k sticker.",
                explanation=None,
            )

    class SpyStep2LLM:
        name = "openai_compatible"

        def explain(self, request):
            captured_expl_requests.append(request)
            return HighlightExplanationResponse(
                provider="openai_compatible",
                model="codex",
                latency_ms=42,
                explanation=HighlightExplanation(
                    highlight_type="flash_deal",
                    summary="Deal hời áo thun cotton 99k freeship ngay trên live.",
                    special_reason="Host thử co giãn trực tiếp kèm bình luận chốt đơn tăng cao.",
                    call_to_action="Bấm giỏ hàng ngay.",
                    uncertainties=[],
                    confidence=0.92,
                ),
            )

    producer = RecordingProducer()
    worker = VLMWorker(
        _settings(vlm_provider="mock", explanation_llm_provider="openai_compatible"),
        traced_engine,
        store,
        provider=SpyStep1VLM(),
        explanation_provider=SpyStep2LLM(),
        producer=producer,
    )
    emitted = worker.handle_event(_build_clip_event(sid, cid, hid, tar_uris, ev_uris))

    assert emitted.vlm_status == "READY"
    assert len(captured_expl_requests) == 1
    expl_req = captured_expl_requests[0]
    assert expl_req.product_name == "Ao thun cotton"
    assert expl_req.price_text == "99.000d"
    assert expl_req.promo_text == "Freeship hom nay"
    assert expl_req.product_confidence == pytest.approx(0.95)
    assert expl_req.best_frame_index == 6
    assert expl_req.visual_summary == "Host stretches white cotton tee with 99k sticker."
    assert expl_req.clip_start_sec == pytest.approx(10.0)
    assert expl_req.clip_end_sec == pytest.approx(50.0)
    assert expl_req.transcript_segments and len(expl_req.transcript_segments) >= 1
    assert expl_req.interaction_stats is not None
    assert expl_req.boundary_context is not None

    with traced_engine.connect() as conn:
        row = conn.execute(
            text("SELECT vlm_status, product_name, vlm_model, explanation_json FROM clips WHERE id = :cid"),
            {"cid": cid},
        ).one()
    assert row[0] == "READY"
    assert row[1] == "Ao thun cotton"
    assert row[2] == "gemini-2.5-flash"
    saved_expl = json.loads(row[3]) if isinstance(row[3], str) else row[3]
    assert saved_expl["summary"] == "Deal hời áo thun cotton 99k freeship ngay trên live."

    trace = _fetch_vlm_enrich_trace(traced_engine, cid)
    assert trace["status"] == "SUCCEEDED"
    meta = trace["metadata_json"]
    assert meta["vlm_model"] == "gemini-2.5-flash"
    assert meta["explanation_model"] == "codex"
    assert meta["explanation_latency_ms"] == 42
    assert meta["explanation_status"] == "SUCCEEDED"
    assert not any(t == _settings().kafka_topic_dlq for t, _k, _v in producer.events)


@pytest.mark.parametrize(
    ("cfg_overrides", "pass_none_explicitly"),
    [
        ({"explanation_llm_provider": "disabled"}, False),
        ({"explanation_llm_provider": "mock"}, True),
    ],
)
def test_phase3_worker_skips_step2_when_disabled_or_explanation_provider_none(
    traced_engine: Engine,
    cfg_overrides: dict,
    pass_none_explicitly: bool,
) -> None:
    VLMWorker = _api("worker", "VLMWorker")
    sid, _seed_id, hid, cid = _seed_traced_clip(traced_engine)
    store = MemoryS3()
    tar_uris, ev_uris, _jpegs = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    producer = RecordingProducer()
    kwargs = {"producer": producer}
    if pass_none_explicitly:
        kwargs["explanation_provider"] = None

    worker = VLMWorker(_settings(**cfg_overrides), traced_engine, store, **kwargs)
    assert worker.explanation_provider is None

    emitted = worker.handle_event(_build_clip_event(sid, cid, hid, tar_uris, ev_uris))
    assert emitted.vlm_status == "READY"
    assert not any(t == _settings().kafka_topic_dlq for t, _k, _v in producer.events)

    with traced_engine.connect() as conn:
        row = conn.execute(
            text("SELECT vlm_status, product_name, explanation_json FROM clips WHERE id = :cid"),
            {"cid": cid},
        ).one()
    assert row[0] == "READY"
    assert row[1] == "Ao thun cotton"
    assert row[2] is None


def test_phase3_step2_explanation_429_pauses_resumes_and_uses_explanation_token_bucket(
    traced_engine: Engine,
) -> None:
    VLMWorker = _api("worker", "VLMWorker")
    TokenBucket = _api("throttling", "TokenBucket")
    HighlightExplanation = import_module("serving.common.stt").HighlightExplanation
    HighlightExplanationResponse = getattr(import_module("serving.common.stt"), "HighlightExplanationResponse", None)
    if HighlightExplanationResponse is None:
        pytest.fail("HighlightExplanationResponse not implemented in serving.common.stt", pytrace=False)

    sid, _seed_id, hid, cid = _seed_traced_clip(traced_engine)
    store = MemoryS3()
    tar_uris, ev_uris, _jpegs = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    attempts = {"count": 0}

    class ThrottledStep2LLM:
        name = "openai_compatible"

        def explain(self, _request):
            attempts["count"] += 1
            if attempts["count"] <= 3:  # Exceeds explanation_llm_max_retries=1
                raise VLMRetryableError("429 Too Many Requests", retry_after_sec=1.2)
            return HighlightExplanationResponse(
                provider="openai_compatible",
                model="codex",
                latency_ms=19,
                explanation=HighlightExplanation(
                    highlight_type="flash_deal",
                    summary="Áo thun cotton 99k chốt nhanh.",
                    special_reason="Tương tác tăng cao.",
                    confidence=0.9,
                ),
            )

    sleeps: list[float] = []
    calls: list[str] = []
    worker = VLMWorker(
        _settings(vlm_max_retries=0, explanation_llm_max_retries=1, explanation_llm_rate_limit_rpm=60),
        traced_engine,
        store,
        explanation_provider=ThrottledStep2LLM(),
        explanation_token_bucket=TokenBucket(rpm=60, capacity=1.0),
        producer=RecordingProducer(),
        sleep_fn=sleeps.append,
        rng=lambda: 0.0,
    )
    emitted = worker.handle_event(
        _build_clip_event(sid, cid, hid, tar_uris, ev_uris),
        pause_cb=lambda: calls.append("pause"),
        resume_cb=lambda: calls.append("resume"),
        heartbeat_cb=lambda: calls.append("heartbeat"),
    )
    assert attempts["count"] == 4
    assert emitted.vlm_status == "READY"
    assert len(sleeps) >= 3 and all(s >= 1.2 for s in sleeps[-3:])
    assert "pause" in calls and "resume" in calls and "heartbeat" in calls


def test_phase3_step2_non_429_retryable_exhausts_at_explanation_llm_max_retries(
    traced_engine: Engine,
) -> None:
    VLMWorker = _api("worker", "VLMWorker")
    sid, _seed_id, hid, cid = _seed_traced_clip(traced_engine)
    store = MemoryS3()
    tar_uris, ev_uris, _jpegs = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    attempts = {"count": 0}

    class FailingStep2LLM:
        name = "openai_compatible"

        def explain(self, _request):
            attempts["count"] += 1
            raise VLMRetryableError("503 Service Unavailable")

    producer = RecordingProducer()
    worker = VLMWorker(
        _settings(vlm_max_retries=5, explanation_llm_max_retries=2),
        traced_engine,
        store,
        explanation_provider=FailingStep2LLM(),
        producer=producer,
        sleep_fn=lambda _s: None,
        rng=lambda: 0.0,
    )
    emitted = worker.handle_event(_build_clip_event(sid, cid, hid, tar_uris, ev_uris))
    assert attempts["count"] == 3  # 1 initial + explanation_llm_max_retries=2 (not vlm_max_retries=5)
    assert emitted.vlm_status == "READY"
    assert not any(t == _settings().kafka_topic_dlq for t, _k, _v in producer.events)


@pytest.mark.parametrize(
    "failure_exc",
    [
        VLMConfigurationError("missing credentials sk-secret-expl-123"),
        VLMError("invalid json"),
        VLMRetryableError("503 upstream timeout"),
    ],
)
def test_phase3_step2_failure_preserves_step1_product_ready_and_emits_zero_dlq(
    traced_engine: Engine,
    failure_exc: Exception,
) -> None:
    VLMWorker = _api("worker", "VLMWorker")
    sid, _seed_id, hid, cid = _seed_traced_clip(traced_engine)
    store = MemoryS3()
    tar_uris, ev_uris, jpeg_by_frame = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    class AlwaysFailStep2LLM:
        name = "openai_compatible"

        def explain(self, _request):
            raise failure_exc

    producer = RecordingProducer()
    worker = VLMWorker(
        _settings(
            vlm_provider="mock",
            explanation_llm_provider="openai_compatible",
            explanation_llm_api_key="sk-secret-expl-123",
            explanation_llm_max_retries=0,
        ),
        traced_engine,
        store,
        explanation_provider=AlwaysFailStep2LLM(),
        producer=producer,
        sleep_fn=lambda _s: None,
    )
    emitted = worker.handle_event(_build_clip_event(sid, cid, hid, tar_uris, ev_uris))

    assert emitted.vlm_status == "READY"
    assert emitted.product_name == "Ao thun cotton"
    assert emitted.price_text == "99.000d"
    assert not any(t == _settings().kafka_topic_dlq for t, _k, _v in producer.events)
    assert any(t == _settings().kafka_topic_clips_ready for t, _k, _v in producer.events)

    prod_key = clip_product_image_key(sid, hid)
    assert store.objects.get((BUCKET, prod_key)) == jpeg_by_frame[6]

    with traced_engine.connect() as conn:
        row = conn.execute(
            text(
                "SELECT vlm_status, product_name, price_text, product_image_uri, "
                "best_frame_index, vlm_error, explanation_json FROM clips WHERE id = :cid"
            ),
            {"cid": cid},
        ).one()
    assert row[0] == "READY"
    assert row[1] == "Ao thun cotton"
    assert row[2] == "99.000d"
    assert row[3] == build_s3_uri(BUCKET, prod_key)
    assert row[4] == 6
    assert row[5] is None
    assert row[6] is None

    trace = _fetch_vlm_enrich_trace(traced_engine, cid)
    assert trace["status"] == "SUCCEEDED"
    meta = trace["metadata_json"]
    assert meta["explanation_status"] == "FAILED"
    assert meta.get("explanation_error")
    assert "sk-secret-expl-123" not in str(meta["explanation_error"])


def test_phase3_step2_failure_retains_legacy_step1_explanation_when_present(traced_engine: Engine) -> None:
    VLMWorker = _api("worker", "VLMWorker")
    HighlightExplanation = import_module("serving.common.stt").HighlightExplanation

    sid, _seed_id, hid, cid = _seed_traced_clip(traced_engine)
    store = MemoryS3()
    tar_uris, ev_uris, _jpegs = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    legacy_expl = HighlightExplanation(
        highlight_type="price_drop",
        summary="Legacy Step 1 summary fallback.",
        special_reason="Legacy Step 1 reason.",
        confidence=0.81,
    )

    class LegacyStep1VLM:
        name = "legacy-vlm"

        def extract_product(self, request):
            return VLMExtractResponse(
                provider="legacy-vlm",
                model="legacy-m",
                latency_ms=10,
                product_name="Ao thun cotton",
                price_text="99.000d",
                product_confidence=0.9,
                best_frame_index=request.keyframes[0].frame_index,
                explanation=legacy_expl,
            )

    class FailingStep2LLM:
        name = "openai_compatible"

        def explain(self, _request):
            raise VLMError("step 2 parse failed")

    worker = VLMWorker(
        _settings(explanation_llm_max_retries=0),
        traced_engine,
        store,
        provider=LegacyStep1VLM(),
        explanation_provider=FailingStep2LLM(),
        producer=RecordingProducer(),
        sleep_fn=lambda _s: None,
    )
    emitted = worker.handle_event(_build_clip_event(sid, cid, hid, tar_uris, ev_uris))
    assert emitted.vlm_status == "READY"

    with traced_engine.connect() as conn:
        raw_expl = conn.execute(text("SELECT explanation_json FROM clips WHERE id = :cid"), {"cid": cid}).scalar_one()
    parsed = json.loads(raw_expl) if isinstance(raw_expl, str) else raw_expl
    assert parsed["summary"] == "Legacy Step 1 summary fallback."


def test_phase3_step1_failure_does_not_invoke_step2(traced_engine: Engine) -> None:
    VLMWorker = _api("worker", "VLMWorker")
    sid, _seed_id, hid, cid = _seed_traced_clip(traced_engine)
    store = MemoryS3()
    tar_uris, ev_uris, _jpegs = _populate_clip_artifacts(store, sid, start_frame=2, end_frame=9)

    step2_calls = {"count": 0}

    class FailingStep1VLM:
        name = "fail-vlm"

        def extract_product(self, _request):
            raise VLMError("step 1 failed")

    class SpyStep2LLM:
        name = "openai_compatible"

        def explain(self, _request):
            step2_calls["count"] += 1
            raise AssertionError("Step 2 must not be called when Step 1 fails")

    producer = RecordingProducer()
    worker = VLMWorker(
        _settings(vlm_max_retries=0),
        traced_engine,
        store,
        provider=FailingStep1VLM(),
        explanation_provider=SpyStep2LLM(),
        producer=producer,
        sleep_fn=lambda _s: None,
    )
    emitted = worker.handle_event(_build_clip_event(sid, cid, hid, tar_uris, ev_uris))
    assert emitted.vlm_status == "FAILED"
    assert step2_calls["count"] == 0
    assert any(t == _settings().kafka_topic_dlq for t, _k, _v in producer.events)


@pytest.mark.parametrize("explanation_enabled", [True, False])
def test_phase3_main_exit_stack_closes_both_providers(
    monkeypatch: pytest.MonkeyPatch,
    explanation_enabled: bool,
) -> None:
    worker_mod = import_module("serving.vlm_worker.worker")
    cfg = _settings(
        vlm_provider="mock",
        explanation_llm_provider="mock" if explanation_enabled else "disabled",
    )

    fake_engine = Mock()
    fake_store = Mock()
    step1_provider = Mock(name="step1_provider")
    step2_provider = Mock(name="step2_provider") if explanation_enabled else None
    seen_during_run: dict[str, object] = {}

    def _fake_run_forever(self) -> None:
        seen_during_run["provider"] = self.provider
        seen_during_run["explanation_provider"] = self.explanation_provider
        assert step1_provider.close.call_count == 0
        if step2_provider is not None:
            assert step2_provider.close.call_count == 0

    monkeypatch.setattr(worker_mod, "get_settings", lambda: cfg)
    monkeypatch.setattr(worker_mod, "create_db_engine", lambda _cfg: fake_engine)
    monkeypatch.setattr(worker_mod, "create_s3_client", lambda _cfg, public=False: fake_store)
    monkeypatch.setattr(worker_mod, "create_vlm_provider", lambda _cfg: step1_provider)
    monkeypatch.setattr(worker_mod, "create_explanation_provider", lambda _cfg: step2_provider)
    monkeypatch.setattr(worker_mod.signal, "signal", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker_mod.VLMWorker, "run_forever", _fake_run_forever)

    worker_mod.main()

    assert seen_during_run["provider"] is step1_provider
    assert seen_during_run["explanation_provider"] is step2_provider
    step1_provider.close.assert_called_once_with()
    if step2_provider is not None:
        step2_provider.close.assert_called_once_with()
    fake_store.close.assert_called_once_with()
    fake_engine.dispose.assert_called_once_with()

