"""Phase 5 blind TDD contract tests for zero-edit multi-segment FFmpeg cutting and CutterWorker."""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from importlib import import_module
from importlib.util import find_spec
from io import BytesIO
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import KafkaError, KafkaException, TopicPartition
from sqlalchemy import Engine, create_engine, event, text

from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements
from serving.common.events import (
    ActiveShoppingSnapshot,
    ClipCutEvent,
    ClipsReadyEvent,
    HighlightItem,
    HighlightSegmentRef,
    HighlightsReadyEvent,
    PipelineDlqEvent,
    clip_cut_key,
    clips_ready_key,
    dlq_key,
    make_highlight_id,
    make_seed_id,
)
from serving.common.storage import (
    build_s3_uri,
    clip_video_key,
    features_prefix,
    parse_s3_uri,
    session_events_jsonl_key,
    session_frames_tar_key,
    session_segment_ts_key,
)

BUCKET = "highlight-lake"
ROOT = Path(__file__).resolve().parents[1]

_SQLITE_SCHEMA = """
CREATE TABLE sessions (
    id TEXT PRIMARY KEY,
    source_mode TEXT NOT NULL DEFAULT 'replay',
    status TEXT NOT NULL,
    ws_status TEXT NOT NULL DEFAULT 'CONNECTED',
    duration_sec REAL,
    highlights_finalized INTEGER NOT NULL DEFAULT 0,
    expected_clips INTEGER,
    started_at TEXT NOT NULL DEFAULT '2026-12-29T10:00:00+00:00',
    updated_at TEXT NOT NULL DEFAULT '2026-12-29T10:00:00+00:00',
    completed_at TEXT
);
CREATE TABLE media_segments (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    segment_index INTEGER NOT NULL,
    actual_start_sec REAL NOT NULL,
    actual_end_sec REAL NOT NULL,
    audio_overlap_sec REAL NOT NULL DEFAULT 2.0,
    is_final_segment INTEGER NOT NULL DEFAULT 0,
    video_ts_uri TEXT NOT NULL,
    audio_flac_uri TEXT NOT NULL,
    frames_tar_uri TEXT NOT NULL,
    events_jsonl_uri TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'FEATURES_READY',
    UNIQUE (session_id, segment_index)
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
    metadata TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT '2026-12-29T10:00:00+00:00'
);
CREATE TABLE clips (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    highlight_id TEXT NOT NULL UNIQUE REFERENCES highlights(id) ON DELETE CASCADE,
    cut_status TEXT NOT NULL DEFAULT 'READY' CHECK (cut_status IN ('READY', 'FAILED')),
    cut_error TEXT,
    clip_minio_uri TEXT,
    cut_mode TEXT CHECK (cut_mode IS NULL OR cut_mode IN ('stream_copy', 'accurate_reencode')),
    actual_start_sec REAL,
    actual_end_sec REAL,
    duration_sec REAL,
    file_size_bytes INTEGER,
    cut_latency_ms INTEGER,
    vlm_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (vlm_status IN ('PENDING', 'READY', 'FAILED')),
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
    updated_at TEXT NOT NULL DEFAULT '2026-12-29T10:00:00+00:00',
    CHECK (
        cut_status = 'FAILED'
        OR (
            clip_minio_uri IS NOT NULL
            AND cut_mode IS NOT NULL
            AND actual_start_sec IS NOT NULL
            AND actual_end_sec IS NOT NULL
            AND duration_sec IS NOT NULL
            AND file_size_bytes IS NOT NULL
            AND cut_latency_ms IS NOT NULL
        )
    )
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
    """Resolve a Phase 5 public contract lazily so missing targets fail rather than breaking collection."""
    path = f"serving.cutter.{module}" if module else "serving.cutter"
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
    """In-memory S3 port double recording reads and uploads by bucket/key."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.downloads: list[tuple[str, str]] = []
        self.uploads: list[tuple[str, str, dict[str, str]]] = []
        self.download_error: Exception | None = None

    def put_bytes(self, uri: str, payload: bytes) -> None:
        bucket, key = parse_s3_uri(uri)
        self.objects[(bucket, key)] = payload

    def get_object(self, *, Bucket: str, Key: str, **_kwargs):
        self.downloads.append((Bucket, Key))
        if self.download_error is not None:
            raise self.download_error
        if (Bucket, Key) not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                "GetObject",
            )
        return {"Body": BytesIO(self.objects[(Bucket, Key)])}

    def download_file(self, bucket: str, key: str, filename: str) -> None:
        self.downloads.append((bucket, key))
        if self.download_error is not None:
            raise self.download_error
        if (bucket, key) not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                "GetObject",
            )
        Path(filename).write_bytes(self.objects[(bucket, key)])

    def upload_file(self, filename: str, bucket: str, key: str, *, ExtraArgs: dict[str, str] | None = None) -> None:
        self.uploads.append((bucket, key, dict(ExtraArgs or {})))
        self.objects[(bucket, key)] = Path(filename).read_bytes()

    def put_object(self, *, Bucket: str, Key: str, Body, **kwargs):
        payload = Body.read() if hasattr(Body, "read") else Body
        data = payload.encode() if isinstance(payload, str) else bytes(payload)
        self.uploads.append((Bucket, Key, dict(kwargs)))
        self.objects[(Bucket, Key)] = data
        return {"ETag": '"synthetic-etag"'}


class RecordingProducer:
    """In-memory Kafka producer double compatible with publish_event(producer, topic, key, event, flush=...)."""

    def __init__(self) -> None:
        self.events: list[tuple[str, bytes, bytes]] = []
        self.flushes: int = 0
        self.fail_on_delivery: KafkaError | None = None

    def produce(self, topic: str, *, key: bytes, value: bytes, on_delivery=None) -> None:
        self.events.append((topic, key, value))
        if on_delivery is not None:
            on_delivery(self.fail_on_delivery, None)

    def poll(self, _timeout: float) -> int:
        return 0

    def flush(self, _timeout: float) -> int:
        self.flushes += 1
        return 0


def _build_ts_segments(
    directory: Path,
    *,
    gop_frames: int,
    sample_rate_hz: int = 16000,
    no_bframes: bool = False,
    output_ts_offset_sec: float | None = None,
    duration_sec: int = 30,
) -> list[tuple[int, Path, float, float]]:
    """Generate real 10s MPEG-TS segments with controlled GOP interval via ffmpeg."""
    source = directory / f"source_g{gop_frames}_sr{sample_rate_hz}.mp4"
    video_args = [
        "-c:v", "libx264", "-g", str(gop_frames), "-keyint_min", str(gop_frames), "-sc_threshold", "0",
    ]
    if no_bframes:
        video_args.extend(["-bf", "0"])
    subprocess.run(
        [
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-f", "lavfi", "-i", "testsrc2=size=128x96:rate=15",
            "-f", "lavfi", "-i", f"sine=frequency=440:sample_rate={sample_rate_hz}",
            "-t", str(duration_sec),
            *video_args,
            "-c:a", "aac",
            str(source),
        ],
        check=True,
        timeout=30,
    )
    seg_pattern = directory / f"seg_g{gop_frames}_sr{sample_rate_hz}_%05d.ts"
    seg_cmd = [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
        "-i", str(source),
        "-c", "copy", "-f", "segment", "-segment_time", "10", "-reset_timestamps", "0",
    ]
    if output_ts_offset_sec is not None:
        seg_cmd.extend(["-output_ts_offset", str(output_ts_offset_sec)])
    seg_cmd.append(str(seg_pattern))
    subprocess.run(seg_cmd, check=True, timeout=20)
    probe_clip = _api("ffmpeg_cut", "probe_clip")
    segments: list[tuple[int, Path, float, float]] = []
    cursor = 0.0
    for idx, seg_path in enumerate(sorted(directory.glob(f"seg_g{gop_frames}_sr{sample_rate_hz}_*.ts"))):
        probed = probe_clip(seg_path)
        end = round(cursor + probed.duration_sec, 3)
        segments.append((idx, seg_path, cursor, end))
        cursor = end
    return segments


@pytest.fixture(scope="module")
def ts_segments_fast_gop(tmp_path_factory: pytest.TempPathFactory) -> list[tuple[int, Path, float, float]]:
    return _build_ts_segments(tmp_path_factory.mktemp("ts_fast"), gop_frames=15)


@pytest.fixture(scope="module")
def ts_segments_keyframed(tmp_path_factory: pytest.TempPathFactory) -> list[tuple[int, Path, float, float]]:
    return _build_ts_segments(
        tmp_path_factory.mktemp("ts_keyframed"),
        gop_frames=15,
        sample_rate_hz=48000,
        no_bframes=True,
    )


@pytest.fixture(scope="module")
def ts_segments_sparse_gop(tmp_path_factory: pytest.TempPathFactory) -> list[tuple[int, Path, float, float]]:
    return _build_ts_segments(tmp_path_factory.mktemp("ts_sparse"), gop_frames=150)


@pytest.fixture(scope="module")
def ts_segments_nonzero_pts_4s_gop(tmp_path_factory: pytest.TempPathFactory) -> list[tuple[int, Path, float, float]]:
    return _build_ts_segments(
        tmp_path_factory.mktemp("ts_nonzero_pts"),
        gop_frames=60,
        sample_rate_hz=48000,
        no_bframes=True,
        output_ts_offset_sec=100.0,
        duration_sec=32,
    )


@pytest.fixture
def engine(tmp_path: Path) -> Iterator[Engine]:
    db = create_engine(f"sqlite:///{tmp_path / 'cutter_v2.db'}")
    with db.begin() as conn:
        for stmt in _SQLITE_SCHEMA.strip().split(";"):
            cleaned = stmt.strip()
            if cleaned:
                conn.exec_driver_sql(cleaned)
    yield db
    db.dispose()


def _seed_session(
    engine: Engine,
    *,
    session_id: str | None = None,
    status: str = "STREAMING",
    ws_status: str = "CONNECTED",
    finalized: bool = False,
    seed_created_at: datetime | None = None,
) -> tuple[str, str]:
    sid = session_id or str(uuid4())
    seed_id = make_seed_id(sid, 4, 8)
    seed_ts = (seed_created_at or datetime(2026, 12, 29, 10, 0, 0, tzinfo=UTC)).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO sessions (id, status, ws_status, highlights_finalized) "
                "VALUES (:id, :status, :ws_status, :finalized)"
            ),
            {"id": sid, "status": status, "ws_status": ws_status, "finalized": int(finalized)},
        )
        conn.execute(
            text(
                "INSERT INTO highlight_seeds "
                "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                "run_frame_count, confidence, model_version, status, created_at) "
                "VALUES (:id, :sid, 4, 8, 8, 40.0, 5, 0.9, 'model2-v1-mock', 'EXPANDED', :created_at)"
            ),
            {"id": seed_id, "sid": sid, "created_at": seed_ts},
        )
    return sid, seed_id


def _seed_media_segments(
    engine: Engine,
    session_id: str,
    segments: list[tuple[int, Path, float, float]],
    *,
    custom_events_uri: dict[int, str] | None = None,
) -> None:
    with engine.begin() as conn:
        for idx, _path, start, end in segments:
            ev_uri = (custom_events_uri or {}).get(
                idx, build_s3_uri(BUCKET, session_events_jsonl_key(session_id, idx)),
            )
            conn.execute(
                text(
                    "INSERT INTO media_segments "
                    "(id, session_id, segment_index, actual_start_sec, actual_end_sec, "
                    "video_ts_uri, audio_flac_uri, frames_tar_uri, events_jsonl_uri) "
                    "VALUES (:id, :sid, :idx, :start, :end, :vuri, :auri, :furi, :euri)"
                ),
                {
                    "id": str(uuid4()),
                    "sid": session_id,
                    "idx": idx,
                    "start": start,
                    "end": end,
                    "vuri": build_s3_uri(BUCKET, session_segment_ts_key(session_id, idx)),
                    "auri": build_s3_uri(BUCKET, f"sessions/{session_id}/audio/seg_{idx:05d}.flac"),
                    "furi": build_s3_uri(BUCKET, session_frames_tar_key(session_id, idx)),
                    "euri": ev_uri,
                },
            )


def _make_highlight(
    engine: Engine,
    session_id: str,
    seed_id: str,
    start_sec: float,
    end_sec: float,
    segments: list[HighlightSegmentRef],
    *,
    seed_sec: float = 10.0,
    snapshot: ActiveShoppingSnapshot | None = None,
    insert_db: bool = True,
) -> HighlightItem:
    hid = make_highlight_id(session_id, start_sec, end_sec)
    if insert_db:
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO highlights "
                    "(id, session_id, batch_seq, source_seed_id, start_sec, end_sec, "
                    "confidence, expansion_mode, head_version) "
                    "VALUES (:id, :sid, 0, :seed_id, :start, :end, 0.91, 'learned', 'head-v1') "
                    "ON CONFLICT DO NOTHING"
                ),
                {"id": hid, "sid": session_id, "seed_id": seed_id, "start": start_sec, "end": end_sec},
            )
    return HighlightItem(
        highlight_id=hid,
        source_seed_id=seed_id,
        run_start_sec=max(0.0, seed_sec - 10.0),
        seed_sec=seed_sec,
        start_sec=start_sec,
        end_sec=end_sec,
        confidence=0.91,
        expansion_mode="learned",
        head_version="head-v1",
        active_shopping_snapshot_at_start=snapshot,
        segments=segments,
    )


def _seg_refs(session_id: str, raw_segments: list[tuple[int, Path, float, float]]) -> list[HighlightSegmentRef]:
    return [
        HighlightSegmentRef(
            segment_index=idx,
            actual_start_sec=start,
            actual_end_sec=end,
            video_ts_uri=build_s3_uri(BUCKET, session_segment_ts_key(session_id, idx)),
            frames_tar_uri=build_s3_uri(BUCKET, session_frames_tar_key(session_id, idx)),
        )
        for idx, _path, start, end in raw_segments
    ]


def test_ac1_ac2_concat_command_builders_and_zero_edit_guardrail(tmp_path: Path) -> None:
    default_snap = _api("ffmpeg_cut", "DEFAULT_MAX_KEYFRAME_SNAP_SEC")
    write_concat_manifest = _api("ffmpeg_cut", "write_concat_manifest")
    build_copy = _api("ffmpeg_cut", "build_concat_stream_copy_command")
    build_reencode = _api("ffmpeg_cut", "build_concat_reencode_command")
    assert default_snap == 3.5

    seg_a = tmp_path / "seg_00000.ts"
    seg_b = tmp_path / "seg'quote 00001.ts"
    seg_a.write_bytes(b"ts0")
    seg_b.write_bytes(b"ts1")
    manifest = write_concat_manifest([seg_a, seg_b], tmp_path / "concat.txt")
    manifest_text = manifest.read_text(encoding="utf-8")
    assert "file '" in manifest_text
    assert "'\\''" in manifest_text

    output = tmp_path / "out.mp4"
    copy_cmd = build_copy(manifest, output, 2.5, 14.0)
    reencode_cmd = build_reencode(manifest, output, 2.5, 14.0)

    banned = {"-vf", "-af", "-filter_complex", "drawtext", "subtitles=", "crop=", "overlay=", "setpts=", "loudnorm",
              "scale="}
    for cmd in (copy_cmd, reencode_cmd):
        assert not (banned & set(cmd))
        assert "-f" in cmd and cmd[cmd.index("-f") + 1] == "concat"
        assert "-safe" in cmd and cmd[cmd.index("-safe") + 1] == "0"
        assert "-i" in cmd and cmd[cmd.index("-i") + 1] == str(manifest)
        assert "-ss" in cmd and "-to" in cmd
        assert cmd[-3:] == ["-movflags", "+faststart", str(output)]

    assert copy_cmd[copy_cmd.index("-c"):-3] == ["-c", "copy", "-avoid_negative_ts", "make_zero"]
    assert reencode_cmd[reencode_cmd.index("-c:v"):-3] == [
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "20", "-c:a", "aac",
    ]


@pytest.mark.parametrize(
    ("local_start", "local_end"),
    [(-0.1, 5.0), (5.0, 5.0), (6.0, 4.0), (float("nan"), 5.0), (0.0, float("inf"))],
)
def test_ac1_command_builders_reject_single_invalid_bound(tmp_path: Path, local_start: float, local_end: float) -> None:
    build_copy = _api("ffmpeg_cut", "build_concat_stream_copy_command")
    build_reencode = _api("ffmpeg_cut", "build_concat_reencode_command")
    manifest = tmp_path / "concat.txt"
    manifest.write_text("file 'seg_00000.ts'\n", encoding="utf-8")
    out = tmp_path / "out.mp4"
    with pytest.raises(ValueError):
        build_copy(manifest, out, local_start, local_end)
    with pytest.raises(ValueError):
        build_reencode(manifest, out, local_start, local_end)


def test_ac1_multi_segment_stream_copy_cut_real_ffmpeg(ts_segments_keyframed, tmp_path: Path) -> None:
    SegmentSource = _api("ffmpeg_cut", "SegmentSource")
    cut_clip_from_segments = _api("ffmpeg_cut", "cut_clip_from_segments")
    probe_clip = _api("ffmpeg_cut", "probe_clip")

    sources = [
        SegmentSource(segment_index=idx, local_path=path, actual_start_sec=start, actual_end_sec=end)
        for idx, path, start, end in ts_segments_keyframed[:2]
    ]
    out = tmp_path / "fast_copy.mp4"
    result = cut_clip_from_segments(sources, out, 2.0, 16.0)
    assert result.cut_mode == "stream_copy"
    assert result.duration_sec > 0
    assert result.keyframe_drift_sec <= 3.5
    assert result.av_sync_drift_sec <= 0.05
    assert result.file_size_bytes == out.stat().st_size
    probed = probe_clip(out)
    assert probed.has_video and probed.has_audio and probed.duration_sec > 0
    assert probed.av_sync_drift_sec <= 0.05


def test_ac2_drift_over_3_5s_triggers_filter_free_reencode_fallback(ts_segments_sparse_gop, tmp_path: Path) -> None:
    SegmentSource = _api("ffmpeg_cut", "SegmentSource")
    cut_clip_from_segments = _api("ffmpeg_cut", "cut_clip_from_segments")
    MediaProbeError = _api("ffmpeg_cut", "MediaProbeError")
    probe_clip = _api("ffmpeg_cut", "probe_clip")

    sources = [
        SegmentSource(segment_index=idx, local_path=path, actual_start_sec=start, actual_end_sec=end)
        for idx, path, start, end in ts_segments_sparse_gop[:2]
    ]
    out_strict = tmp_path / "strict_fail.mp4"
    with pytest.raises(MediaProbeError):
        cut_clip_from_segments(sources, out_strict, 5.0, 15.0, allow_fallback=False)

    out_fallback = tmp_path / "fallback.mp4"
    result = cut_clip_from_segments(sources, out_fallback, 5.0, 15.0, allow_fallback=True)
    assert result.cut_mode == "accurate_reencode"
    assert result.keyframe_drift_sec > 3.5
    assert result.duration_sec == pytest.approx(10.0, abs=0.35)
    assert probe_clip(out_fallback).has_video

    # Custom tighter max_keyframe_snap_sec triggers fallback even when default 3.5 would allow
    out_tight = tmp_path / "tight_snap.mp4"
    tight = cut_clip_from_segments(
        sources, out_tight, 8.5, 15.0, max_keyframe_snap_sec=1.0, allow_fallback=True,
    )
    assert tight.cut_mode == "accurate_reencode"


def test_ac1_probe_rejects_corrupt_media_and_cache_lifecycle(tmp_path: Path) -> None:
    probe_clip = _api("ffmpeg_cut", "probe_clip")
    MediaProbeError = _api("ffmpeg_cut", "MediaProbeError")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")

    corrupt = tmp_path / "corrupt.mp4"
    corrupt.write_bytes(b"not-a-valid-mp4")
    with pytest.raises(MediaProbeError):
        probe_clip(corrupt)

    s3 = MemoryS3()
    sid_keep = str(uuid4())
    sid_stale = str(uuid4())
    key_keep = session_segment_ts_key(sid_keep, 0)
    key_stale = session_segment_ts_key(sid_stale, 0)
    s3.objects[(BUCKET, key_keep)] = b"ts-keep"
    s3.objects[(BUCKET, key_stale)] = b"ts-stale"

    cache = SegmentInputCache(tmp_path / "cache", ttl_sec=10.0, max_bytes=16)
    p1 = cache.ensure_cached_segment(s3, BUCKET, key_keep, sid_keep, 0)
    p2 = cache.ensure_cached_segment(s3, BUCKET, key_keep, sid_keep, 0)
    assert p1 == p2 == cache.session_segment_path(sid_keep, 0)
    assert len(s3.downloads) == 1  # Cached on second access

    p_stale = cache.ensure_cached_segment(s3, BUCKET, key_stale, sid_stale, 0)
    os.utime(p_stale, (10.0, 10.0))
    os.utime(p1, (10.0, 10.0))
    evicted = cache.sweep_stale(now=50.0, protect_session_id=sid_keep)
    assert evicted >= 1
    assert p1.exists() and not p_stale.exists()

    cache.cleanup_session(sid_keep)
    assert not p1.exists()


def test_ac3_cutter_worker_cuts_persists_metrics_and_emits_clip_cut(
    engine: Engine, ts_segments_keyframed, tmp_path: Path,
) -> None:
    CutterWorker = _api("worker", "CutterWorker")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")
    probe_clip = _api("ffmpeg_cut", "probe_clip")

    now = datetime(2026, 12, 29, 10, 1, 0, tzinfo=UTC)
    sid, seed_id = _seed_session(engine, seed_created_at=now - timedelta(seconds=12))
    _seed_media_segments(
        engine, sid, ts_segments_keyframed[:2],
        custom_events_uri={0: f"s3://{BUCKET}/custom/events_00000.jsonl"},
    )
    store = MemoryS3()
    for idx, path, _s, _e in ts_segments_keyframed:
        store.put_bytes(build_s3_uri(BUCKET, session_segment_ts_key(sid, idx)), path.read_bytes())

    snap = ActiveShoppingSnapshot(
        product_id="prod-101", title="Ao thun cotton", price_text="99.000d", pinned_at_sec=1.5,
    )
    refs = _seg_refs(sid, ts_segments_keyframed[:2])
    item = _make_highlight(engine, sid, seed_id, 2.0, 16.0, refs, seed_sec=8.0, snapshot=snap)
    event = HighlightsReadyEvent(
        session_id=sid, batch_seq=0, is_final_batch=False, finalized_until_sec=30.0,
        total_highlights_emitted=1, highlights=[item],
    )
    producer = RecordingProducer()
    worker = CutterWorker(
        _settings(), engine, store, producer=producer,
        cache=SegmentInputCache(tmp_path / "cache"), clock=lambda: now,
    )
    emitted = worker.handle_event(event, kafka_lag=4)

    assert len(emitted) == 1
    assert isinstance(emitted[0], ClipCutEvent)
    clip_cut = emitted[0]
    assert clip_cut.highlight_id == item.highlight_id
    assert clip_cut.active_shopping_snapshot_at_start == snap
    assert clip_cut.features_uri == build_s3_uri(BUCKET, features_prefix(sid))
    assert clip_cut.frames_tar_uris == [ref.frames_tar_uri for ref in refs]
    assert clip_cut.events_jsonl_uris == [
        f"s3://{BUCKET}/custom/events_00000.jsonl",
        build_s3_uri(BUCKET, session_events_jsonl_key(sid, 1)),
    ]

    # Downloaded ONLY covering segments 0 and 1, never segment 2
    downloaded_keys = {key for _b, key in store.downloads}
    assert downloaded_keys == {session_segment_ts_key(sid, 0), session_segment_ts_key(sid, 1)}

    # Uploaded MP4 is valid and playable
    expected_clip_key = clip_video_key(sid, item.highlight_id)
    assert clip_cut.clip_minio_uri == build_s3_uri(BUCKET, expected_clip_key)
    clip_local = tmp_path / "downloaded.mp4"
    clip_local.write_bytes(store.objects[(BUCKET, expected_clip_key)])
    assert probe_clip(clip_local).has_video

    # Kafka publication keyed by clip_cut_key(clip_id)
    topic, key, payload = producer.events[-1]
    assert topic == _settings().kafka_topic_clips_cut
    assert key == clip_cut_key(clip_cut.clip_id).encode()
    assert ClipCutEvent.model_validate_json(payload) == clip_cut

    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT id, cut_status, vlm_status, cut_mode FROM clips WHERE highlight_id = :hid"),
            {"hid": item.highlight_id},
        ).one()
        assert row == (clip_cut.clip_id, "READY", "PENDING", "stream_copy")
        sess_status = conn.execute(text("SELECT status FROM sessions WHERE id = :sid"), {"sid": sid}).scalar_one()
        assert sess_status == "STREAMING"
        metrics = conn.execute(
            text("SELECT stage, duration_ms, kafka_lag FROM pipeline_metrics WHERE session_id = :sid ORDER BY id"),
            {"sid": sid},
        ).all()
        assert [m[0] for m in metrics] == ["clip_cut", "end_to_end_cut"]
        assert metrics[1][1] >= 12000
        assert metrics[0][2] == 4


def test_ac3_cutter_worker_replay_preserves_clip_id(engine: Engine, ts_segments_fast_gop, tmp_path: Path) -> None:
    CutterWorker = _api("worker", "CutterWorker")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")

    sid, seed_id = _seed_session(engine)
    store = MemoryS3()
    for idx, path, _s, _e in ts_segments_fast_gop[:2]:
        store.put_bytes(build_s3_uri(BUCKET, session_segment_ts_key(sid, idx)), path.read_bytes())

    item = _make_highlight(engine, sid, seed_id, 2.0, 14.0, _seg_refs(sid, ts_segments_fast_gop[:2]))
    event = HighlightsReadyEvent(
        session_id=sid, batch_seq=0, is_final_batch=False, finalized_until_sec=30.0,
        total_highlights_emitted=1, highlights=[item],
    )
    worker = CutterWorker(
        _settings(), engine, store, producer=RecordingProducer(),
        cache=SegmentInputCache(tmp_path / "cache"),
    )
    first = worker.handle_event(event)
    second = worker.handle_event(event)
    assert first[0].clip_id == second[0].clip_id
    with engine.connect() as conn:
        ids = conn.execute(
            text("SELECT id FROM clips WHERE highlight_id = :hid"), {"hid": item.highlight_id},
        ).scalars().all()
        assert ids == [first[0].clip_id]


@pytest.mark.parametrize("failure_kind", ["missing_segment", "corrupt_segment", "empty_segments"])
def test_ac4_permanent_cut_failure_upserts_failed_clip_and_emits_dlq(
    engine: Engine, tmp_path: Path, failure_kind: str,
) -> None:
    CutterWorker = _api("worker", "CutterWorker")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")

    sid, seed_id = _seed_session(engine)
    store = MemoryS3()
    refs = [
        HighlightSegmentRef(
            segment_index=0, actual_start_sec=0.0, actual_end_sec=10.0,
            video_ts_uri=build_s3_uri(BUCKET, session_segment_ts_key(sid, 0)),
            frames_tar_uri=build_s3_uri(BUCKET, session_frames_tar_key(sid, 0)),
        ),
    ]
    if failure_kind == "corrupt_segment":
        store.put_bytes(refs[0].video_ts_uri, b"corrupt-ts-bytes")
    elif failure_kind == "empty_segments":
        refs = []

    item = _make_highlight(engine, sid, seed_id, 1.0, 8.0, refs, seed_sec=5.0)
    event = HighlightsReadyEvent(
        session_id=sid, batch_seq=0, is_final_batch=False, finalized_until_sec=20.0,
        total_highlights_emitted=1, highlights=[item],
    )
    producer = RecordingProducer()
    worker = CutterWorker(
        _settings(), engine, store, producer=producer, cache=SegmentInputCache(tmp_path / "cache"),
    )
    emitted_first = worker.handle_event(event)
    emitted_replay = worker.handle_event(event)

    assert len(emitted_first) == 1 and isinstance(emitted_first[0], PipelineDlqEvent)
    dlq = emitted_first[0]
    assert dlq.stage == "clip_cut"
    assert dlq.error_code and dlq.error_message
    assert not any(isinstance(ev, ClipCutEvent) for ev in emitted_first)
    assert all(t != _settings().kafka_topic_clips_cut for t, _k, _v in producer.events)
    dlq_topic, dlq_k, _dlq_v = producer.events[-1]
    assert dlq_topic == _settings().kafka_topic_dlq and dlq_k == dlq_key(sid).encode()
    assert len(emitted_replay) == 1 and isinstance(emitted_replay[0], PipelineDlqEvent)

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT id, cut_status, vlm_status, cut_error, clip_minio_uri, cut_mode, "
                "actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms "
                "FROM clips WHERE highlight_id = :hid"
            ),
            {"hid": item.highlight_id},
        ).all()
        assert len(rows) == 1
        row = rows[0]
        assert row[1] == "FAILED" and row[2] == "FAILED" and row[3]
        assert all(col is None for col in row[4:])


def test_ac4_partial_batch_failure_does_not_block_sibling_highlight(
    engine: Engine, ts_segments_fast_gop, tmp_path: Path,
) -> None:
    CutterWorker = _api("worker", "CutterWorker")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")

    sid, seed_id = _seed_session(engine)
    store = MemoryS3()
    # Provide segment 1 only, segment 0 missing
    store.put_bytes(build_s3_uri(BUCKET, session_segment_ts_key(sid, 1)), ts_segments_fast_gop[1][1].read_bytes())

    bad_item = _make_highlight(engine, sid, seed_id, 1.0, 5.0, _seg_refs(sid, ts_segments_fast_gop[:1]), seed_sec=3.0)
    good_item = _make_highlight(
        engine, sid, seed_id, 11.0, 17.0, _seg_refs(sid, ts_segments_fast_gop[1:2]), seed_sec=14.0,
    )
    event = HighlightsReadyEvent(
        session_id=sid, batch_seq=0, is_final_batch=False, finalized_until_sec=20.0,
        total_highlights_emitted=2, highlights=[bad_item, good_item],
    )
    worker = CutterWorker(
        _settings(), engine, store, producer=RecordingProducer(), cache=SegmentInputCache(tmp_path / "cache"),
    )
    emitted = worker.handle_event(event)
    assert any(isinstance(ev, PipelineDlqEvent) for ev in emitted)
    assert any(isinstance(ev, ClipCutEvent) and ev.highlight_id == good_item.highlight_id for ev in emitted)


@pytest.mark.parametrize(
    ("ws_status", "fail_cut", "expected_status"),
    [
        ("CONNECTED", False, "READY"),
        ("DEGRADED", False, "PARTIAL"),
        ("CONNECTED", True, "PARTIAL"),
    ],
)
def test_ac5_final_batch_transitions_ready_or_partial_and_cleans_cache(
    engine: Engine, ts_segments_fast_gop, tmp_path: Path, ws_status: str, fail_cut: bool, expected_status: str,
) -> None:
    CutterWorker = _api("worker", "CutterWorker")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")

    sid, seed_id = _seed_session(engine, status="FINALIZING", ws_status=ws_status, finalized=True)
    store = MemoryS3()
    if not fail_cut:
        store.put_bytes(build_s3_uri(BUCKET, session_segment_ts_key(sid, 0)), ts_segments_fast_gop[0][1].read_bytes())

    cache = SegmentInputCache(tmp_path / "cache")
    cached_path = cache.session_segment_path(sid, 0)
    cached_path.parent.mkdir(parents=True, exist_ok=True)
    if not fail_cut:
        cached_path.write_bytes(ts_segments_fast_gop[0][1].read_bytes())

    item = _make_highlight(engine, sid, seed_id, 1.0, 6.0, _seg_refs(sid, ts_segments_fast_gop[:1]), seed_sec=3.0)
    event = HighlightsReadyEvent(
        session_id=sid, batch_seq=0, is_final_batch=True, finalized_until_sec=10.0,
        total_highlights_emitted=1, highlights=[item],
    )
    worker = CutterWorker(_settings(), engine, store, producer=RecordingProducer(), cache=cache)
    worker.handle_event(event)

    assert not cached_path.exists()
    with engine.connect() as conn:
        status, completed_at = conn.execute(
            text("SELECT status, completed_at FROM sessions WHERE id = :sid"), {"sid": sid},
        ).one()
        assert status == expected_status
        assert completed_at is not None


def test_ac5_final_batch_count_mismatch_does_not_finalize_session(engine: Engine, tmp_path: Path) -> None:
    CutterWorker = _api("worker", "CutterWorker")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")

    sid, _seed_id = _seed_session(engine, status="FINALIZING", finalized=True)
    event = HighlightsReadyEvent(
        session_id=sid, batch_seq=1, is_final_batch=True, finalized_until_sec=30.0,
        total_highlights_emitted=2, highlights=[],
    )
    worker = CutterWorker(
        _settings(), engine, MemoryS3(), producer=RecordingProducer(), cache=SegmentInputCache(tmp_path / "cache"),
    )
    worker.handle_event(event)
    with engine.connect() as conn:
        status, completed_at = conn.execute(
            text("SELECT status, completed_at FROM sessions WHERE id = :sid"), {"sid": sid},
        ).one()
        assert status == "FINALIZING" and completed_at is None


def test_ac5_empty_final_sentinel_emits_clips_ready_tombstone(engine: Engine, tmp_path: Path) -> None:
    CutterWorker = _api("worker", "CutterWorker")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")

    sid, _seed_id = _seed_session(engine, status="FINALIZING", finalized=True)
    event = HighlightsReadyEvent(
        session_id=sid, batch_seq=0, is_final_batch=True, finalized_until_sec=10.0,
        total_highlights_emitted=0, highlights=[],
    )
    producer = RecordingProducer()
    worker = CutterWorker(
        _settings(), engine, MemoryS3(), producer=producer, cache=SegmentInputCache(tmp_path / "cache"),
    )
    emitted = worker.handle_event(event)

    assert len(emitted) == 1 and isinstance(emitted[0], ClipsReadyEvent)
    tombstone = emitted[0]
    assert tombstone.clip_id is None and tombstone.highlight_id is None and tombstone.vlm_status is None
    assert tombstone.is_final_batch is True and tombstone.status == "READY" and tombstone.clip_count == 0
    topic, key, payload = producer.events[-1]
    assert topic == _settings().kafka_topic_clips_ready and key == clips_ready_key(sid).encode()
    assert ClipsReadyEvent.model_validate_json(payload) == tombstone
    with engine.connect() as conn:
        status, completed_at = conn.execute(
            text("SELECT status, completed_at FROM sessions WHERE id = :sid"), {"sid": sid},
        ).one()
        assert status == "READY" and completed_at is not None


def test_ac5_cutter_run_forever_commits_only_after_success(
    engine: Engine, ts_segments_fast_gop, tmp_path: Path,
) -> None:
    CutterWorker = _api("worker", "CutterWorker")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")
    _api("worker", "main")
    assert CutterWorker.CONSUMER_GROUP == "clip-cutter"

    sid, seed_id = _seed_session(engine, status="FINALIZING", finalized=True)
    store = MemoryS3()
    store.put_bytes(build_s3_uri(BUCKET, session_segment_ts_key(sid, 0)), ts_segments_fast_gop[0][1].read_bytes())
    item = _make_highlight(engine, sid, seed_id, 1.0, 5.0, _seg_refs(sid, ts_segments_fast_gop[:1]), seed_sec=3.0)
    event = HighlightsReadyEvent(
        session_id=sid, batch_seq=0, is_final_batch=True, finalized_until_sec=10.0,
        total_highlights_emitted=1, highlights=[item],
    )
    msg = Mock()
    msg.error.return_value = None
    msg.topic.return_value = _settings().kafka_topic_highlights_ready
    msg.partition.return_value = 0
    msg.offset.return_value = 11
    msg.key.return_value = sid.encode()
    msg.value.return_value = event.model_dump_json().encode()

    consumer = Mock()
    consumer.assignment.return_value = [TopicPartition(_settings().kafka_topic_highlights_ready, 0)]
    consumer.poll.side_effect = [msg, None]
    producer = RecordingProducer()
    worker = CutterWorker(
        _settings(), engine, store, producer=producer, consumer=consumer,
        cache=SegmentInputCache(tmp_path / "cache"),
    )
    worker.run_forever(max_messages=1)
    assert consumer.commit.call_count == 1
    consumer.close.assert_called_once()

    # Broker poll error does not commit
    err_consumer = Mock()
    err_msg = Mock()
    err_msg.error.return_value = KafkaError(KafkaError._TRANSPORT)
    err_consumer.poll.return_value = err_msg
    err_worker = CutterWorker(
        _settings(), engine, store, producer=producer, consumer=err_consumer,
        cache=SegmentInputCache(tmp_path / "cache"),
    )
    with pytest.raises(KafkaException):
        err_worker.run_forever(max_messages=1)
    err_consumer.commit.assert_not_called()
    err_consumer.close.assert_called_once()


def test_ac11_cutter_exports_and_dockerfile_guardrails() -> None:
    expected = (
        "DEFAULT_CUT_POLICY",
        "DEFAULT_MAX_AV_SYNC_DRIFT_SEC",
        "DEFAULT_MAX_KEYFRAME_SNAP_SEC",
        "ClipProbeResult",
        "CutMode",
        "CutResult",
        "CutSubprocessPolicy",
        "CutTimeoutError",
        "CutterError",
        "MediaProbeError",
        "SegmentInputCache",
        "SegmentSource",
        "build_concat_reencode_command",
        "build_concat_stream_copy_command",
        "clamp_interval",
        "cut_clip_from_segments",
        "probe_clip",
        "sweep_stale_caches",
        "write_concat_manifest",
    )
    for name in expected:
        _api("", name)
    dockerfile = (ROOT / "serving" / "cutter" / "Dockerfile").read_text(encoding="utf-8")
    assert "serving.cutter.worker" in dockerfile
    assert "ffmpeg" in dockerfile


def test_cutter_worker_backfills_missing_covering_segments_from_db(
    engine: Engine, ts_segments_fast_gop, tmp_path: Path,
) -> None:
    CutterWorker = _api("worker", "CutterWorker")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")

    now = datetime(2026, 12, 29, 10, 5, 0, tzinfo=UTC)
    sid, seed_id = _seed_session(engine, seed_created_at=now - timedelta(seconds=12))
    # Seed all 3 segments in DB, but pass only segments 0 and 2 in highlight.segments
    _seed_media_segments(engine, sid, ts_segments_fast_gop[:3])
    store = MemoryS3()
    for idx, path, _s, _e in ts_segments_fast_gop[:3]:
        store.put_bytes(build_s3_uri(BUCKET, session_segment_ts_key(sid, idx)), path.read_bytes())

    full_refs = _seg_refs(sid, ts_segments_fast_gop[:3])
    sparse_refs = [full_refs[0], full_refs[2]]
    item = _make_highlight(
        engine,
        sid,
        seed_id,
        1.0,
        float(ts_segments_fast_gop[2][3]) - 0.5,
        sparse_refs,
        seed_sec=8.0,
    )
    event = HighlightsReadyEvent(
        session_id=sid, batch_seq=0, is_final_batch=False, finalized_until_sec=30.0,
        total_highlights_emitted=1, highlights=[item],
    )
    producer = RecordingProducer()
    worker = CutterWorker(
        _settings(), engine, store, producer=producer,
        cache=SegmentInputCache(tmp_path / "cache"), clock=lambda: now,
    )
    emitted = worker.handle_event(event)
    assert len(emitted) == 1
    assert isinstance(emitted[0], ClipCutEvent)
    # Segment 1 must have been backfilled from media_segments and downloaded
    downloaded_keys = {key for _b, key in store.downloads}
    assert downloaded_keys == {
        session_segment_ts_key(sid, 0),
        session_segment_ts_key(sid, 1),
        session_segment_ts_key(sid, 2),
    }


def test_ac2_mpegts_command_builders_and_zero_edit_guardrail(tmp_path: Path) -> None:
    default_av_drift = _api("ffmpeg_cut", "DEFAULT_MAX_AV_SYNC_DRIFT_SEC")
    join_mpegts = _api("ffmpeg_cut", "join_mpegts_segments")
    build_mpegts_copy = _api("ffmpeg_cut", "build_mpegts_stream_copy_command")
    build_mpegts_reencode = _api("ffmpeg_cut", "build_mpegts_reencode_command")
    build_concat_reencode = _api("ffmpeg_cut", "build_concat_reencode_command")
    assert default_av_drift == 0.05

    seg_a = tmp_path / "seg_00000.ts"
    seg_b = tmp_path / "seg_00001.ts"
    seg_a.write_bytes(b"ts-part-a|")
    seg_b.write_bytes(b"ts-part-b")
    joined = join_mpegts([seg_a, seg_b], tmp_path / "joined.ts")
    assert joined.read_bytes() == b"ts-part-a|ts-part-b"

    with pytest.raises(ValueError):
        join_mpegts([], tmp_path / "empty.ts")

    output = tmp_path / "out.mp4"
    copy_cmd = build_mpegts_copy(joined, output, 2.5, 14.0)
    reencode_cmd = build_mpegts_reencode(joined, output, 2.5, 14.0)
    concat_manifest = tmp_path / "concat.txt"
    concat_manifest.write_text("file 'seg_00000.ts'\n", encoding="utf-8")
    concat_reencode_cmd = build_concat_reencode(concat_manifest, output, 2.5, 14.0)

    banned = {
        "-vf", "-af", "-filter_complex", "drawtext", "subtitles=",
        "crop=", "overlay=", "setpts=", "loudnorm", "scale=",
    }
    for cmd in (copy_cmd, reencode_cmd, concat_reencode_cmd):
        assert not (banned & set(cmd))
        assert "-ss" in cmd and "-to" in cmd
        assert cmd[-3:] == ["-movflags", "+faststart", str(output)]

    for cmd in (copy_cmd, reencode_cmd):
        assert "-f" in cmd and cmd[cmd.index("-f") + 1] == "mpegts"
        assert "-fflags" in cmd and cmd[cmd.index("-fflags") + 1] == "+genpts"
        assert "-i" in cmd and cmd[cmd.index("-i") + 1] == str(joined)

    assert copy_cmd[copy_cmd.index("-c"):-3] == ["-c", "copy", "-avoid_negative_ts", "make_zero"]
    assert "-avoid_negative_ts" not in reencode_cmd
    assert reencode_cmd[reencode_cmd.index("-fps_mode"):-3] == [
        "-fps_mode", "cfr", "-c:v", "libx264", "-preset", "veryfast", "-crf", "20", "-c:a", "aac",
    ]
    assert "-fps_mode" in concat_reencode_cmd
    assert concat_reencode_cmd[concat_reencode_cmd.index("-fps_mode") + 1] == "cfr"
    assert "-fflags" in concat_reencode_cmd
    assert concat_reencode_cmd[concat_reencode_cmd.index("-fflags") + 1] == "+genpts"


@pytest.mark.parametrize(
    ("local_start", "local_end"),
    [(-0.1, 5.0), (5.0, 5.0), (6.0, 4.0), (float("nan"), 5.0), (0.0, float("inf"))],
)
def test_ac2_mpegts_command_builders_reject_single_invalid_bound(
    tmp_path: Path, local_start: float, local_end: float,
) -> None:
    build_mpegts_copy = _api("ffmpeg_cut", "build_mpegts_stream_copy_command")
    build_mpegts_reencode = _api("ffmpeg_cut", "build_mpegts_reencode_command")
    joined = tmp_path / "joined.ts"
    joined.write_bytes(b"ts")
    out = tmp_path / "out.mp4"
    with pytest.raises(ValueError):
        build_mpegts_copy(joined, out, local_start, local_end)
    with pytest.raises(ValueError):
        build_mpegts_reencode(joined, out, local_start, local_end)


def test_ac3_probe_clip_exposes_audio_metrics_and_handles_video_only(
    ts_segments_keyframed, tmp_path: Path,
) -> None:
    probe_clip = _api("ffmpeg_cut", "probe_clip")
    ClipProbeResult = _api("ffmpeg_cut", "ClipProbeResult")
    CutResult = _api("ffmpeg_cut", "CutResult")

    # Positional compatibility with pre-Phase-2 dataclass signatures
    legacy_probe = ClipProbeResult(10.0, 0.0, True, False)
    assert legacy_probe.audio_start_sec is None and legacy_probe.av_sync_drift_sec == 0.0
    legacy_cut = CutResult(tmp_path / "a.mp4", "stream_copy", 0.0, 10.0, 10.0, 123, 50, 0.0)
    assert legacy_cut.retry_count == 0 and legacy_cut.av_sync_drift_sec == 0.0

    # Real video+audio TS segment
    probed_av = probe_clip(ts_segments_keyframed[0][1])
    assert probed_av.has_video is True and probed_av.has_audio is True
    assert probed_av.video_duration_sec > 0.0
    assert probed_av.audio_start_sec is not None
    assert probed_av.audio_duration_sec is not None and probed_av.audio_duration_sec > 0.0
    assert probed_av.av_sync_drift_sec == pytest.approx(
        abs(probed_av.video_start_sec - probed_av.audio_start_sec), abs=1e-6,
    )

    # Real video-only MP4 (-an)
    video_only = tmp_path / "video_only.mp4"
    subprocess.run(
        [
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-f", "lavfi", "-i", "testsrc2=size=128x96:rate=15",
            "-t", "2", "-an", "-c:v", "libx264",
            str(video_only),
        ],
        check=True,
        timeout=20,
    )
    probed_v = probe_clip(video_only)
    assert probed_v.has_video is True and probed_v.has_audio is False
    assert probed_v.video_duration_sec > 0.0
    assert probed_v.audio_start_sec is None
    assert probed_v.audio_duration_sec is None
    assert probed_v.av_sync_drift_sec == 0.0


@pytest.mark.parametrize("bad_audio_duration", ["0.0", "-0.5", "N/A"])
def test_ac3_probe_clip_rejects_invalid_audio_duration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bad_audio_duration: str,
) -> None:
    probe_clip = _api("ffmpeg_cut", "probe_clip")
    MediaProbeError = _api("ffmpeg_cut", "MediaProbeError")
    ffmpeg_cut_mod = import_module("serving.cutter.ffmpeg_cut")

    sample = tmp_path / "sample.mp4"
    sample.write_bytes(b"mp4-placeholder")
    payload = {
        "streams": [
            {"codec_type": "video", "start_time": "0.000000", "duration": "10.000000"},
            {"codec_type": "audio", "start_time": "0.000000", "duration": bad_audio_duration},
        ],
        "format": {"start_time": "0.000000", "duration": "10.000000"},
    }
    completed = subprocess.CompletedProcess(
        args=["ffprobe"], returncode=0, stdout=json.dumps(payload), stderr="",
    )
    monkeypatch.setattr(ffmpeg_cut_mod.subprocess, "run", lambda *_args, **_kwargs: completed)

    with pytest.raises(MediaProbeError):
        probe_clip(sample)


def test_ac4_continuous_mpegts_3plus_segments_nonzero_pts_av_sync(
    ts_segments_nonzero_pts_4s_gop, tmp_path: Path,
) -> None:
    SegmentSource = _api("ffmpeg_cut", "SegmentSource")
    cut_clip_from_segments = _api("ffmpeg_cut", "cut_clip_from_segments")
    probe_clip = _api("ffmpeg_cut", "probe_clip")

    assert len(ts_segments_nonzero_pts_4s_gop) >= 3
    sources = [
        SegmentSource(segment_index=idx, local_path=path, actual_start_sec=start, actual_end_sec=end)
        for idx, path, start, end in ts_segments_nonzero_pts_4s_gop
    ]
    out = tmp_path / "nonzero_3seg_sync.mp4"
    result = cut_clip_from_segments(sources, out, 2.5, 26.5)
    assert result.cut_mode == "accurate_reencode"
    assert result.av_sync_drift_sec <= 0.05
    assert result.duration_sec == pytest.approx(24.0, abs=0.35)

    probed = probe_clip(out)
    assert probed.has_video and probed.has_audio
    assert probed.audio_start_sec is not None and probed.audio_duration_sec is not None
    assert probed.av_sync_drift_sec <= 0.05
    assert abs(probed.video_start_sec - probed.audio_start_sec) <= 0.05
    assert probed.video_duration_sec == pytest.approx(24.0, abs=0.35)
    assert probed.audio_duration_sec == pytest.approx(24.0, abs=0.35)
    assert abs(probed.video_duration_sec - probed.audio_duration_sec) <= 0.15


@pytest.mark.parametrize(
    "bad_drift",
    [-0.01, float("nan"), float("inf"), float("-inf"), True, False],
)
def test_ac5_rejects_invalid_max_av_sync_drift_sec(
    ts_segments_keyframed, tmp_path: Path, bad_drift,
) -> None:
    SegmentSource = _api("ffmpeg_cut", "SegmentSource")
    cut_clip_from_segments = _api("ffmpeg_cut", "cut_clip_from_segments")

    sources = [
        SegmentSource(segment_index=idx, local_path=path, actual_start_sec=start, actual_end_sec=end)
        for idx, path, start, end in ts_segments_keyframed[:2]
    ]
    with pytest.raises(ValueError):
        cut_clip_from_segments(
            sources, tmp_path / "bad_drift.mp4", 2.0, 14.0, max_av_sync_drift_sec=bad_drift,
        )


def test_ac5_av_sync_skew_triggers_reencode_even_when_keyframe_snap_within_limit(
    ts_segments_fast_gop, tmp_path: Path,
) -> None:
    SegmentSource = _api("ffmpeg_cut", "SegmentSource")
    cut_clip_from_segments = _api("ffmpeg_cut", "cut_clip_from_segments")
    MediaProbeError = _api("ffmpeg_cut", "MediaProbeError")
    probe_clip = _api("ffmpeg_cut", "probe_clip")

    sources = [
        SegmentSource(segment_index=idx, local_path=path, actual_start_sec=start, actual_end_sec=end)
        for idx, path, start, end in ts_segments_fast_gop[:2]
    ]
    # 1s GOP cut at 3.2..14.5 has <=1s keyframe snap (<= 3.5s) but > 0.05s A/V skew
    with pytest.raises(MediaProbeError):
        cut_clip_from_segments(
            sources,
            tmp_path / "skew_strict.mp4",
            3.2,
            14.5,
            mode="stream_copy",
            max_av_sync_drift_sec=0.05,
            allow_fallback=False,
        )

    out_reencoded = tmp_path / "skew_fallback.mp4"
    result = cut_clip_from_segments(
        sources,
        out_reencoded,
        3.2,
        14.5,
        mode="stream_copy",
        max_av_sync_drift_sec=0.05,
        allow_fallback=True,
    )
    assert result.cut_mode == "accurate_reencode"
    assert result.av_sync_drift_sec <= 0.05
    probed = probe_clip(out_reencoded)
    assert probed.audio_duration_sec is not None
    assert probed.av_sync_drift_sec <= 0.05
    assert abs(probed.video_duration_sec - probed.audio_duration_sec) <= 0.15


def test_ac5_duration_mismatch_beyond_tolerance_raises_or_rechecks_fallback(tmp_path: Path) -> None:
    SegmentSource = _api("ffmpeg_cut", "SegmentSource")
    cut_clip_from_segments = _api("ffmpeg_cut", "cut_clip_from_segments")
    MediaProbeError = _api("ffmpeg_cut", "MediaProbeError")
    probe_clip = _api("ffmpeg_cut", "probe_clip")

    # 15s video + 10s audio so start_time aligns (<= 0.05s) and only duration difference (> 0.15s) fails
    mismatch_ts = tmp_path / "mismatch.ts"
    subprocess.run(
        [
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-f", "lavfi", "-i", "testsrc2=size=128x96:rate=15:duration=15",
            "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:duration=10",
            "-c:v", "libx264", "-g", "15", "-keyint_min", "15", "-sc_threshold", "0", "-bf", "0",
            "-c:a", "aac", "-f", "mpegts", str(mismatch_ts),
        ],
        check=True,
        timeout=30,
    )
    probed_src = probe_clip(mismatch_ts)
    sources = [
        SegmentSource(
            segment_index=0,
            local_path=mismatch_ts,
            actual_start_sec=0.0,
            actual_end_sec=round(probed_src.duration_sec, 3),
        )
    ]

    with pytest.raises(MediaProbeError):
        cut_clip_from_segments(
            sources,
            tmp_path / "mismatch_strict.mp4",
            0.0,
            14.0,
            mode="stream_copy",
            max_av_sync_drift_sec=0.05,
            allow_fallback=False,
        )

    with pytest.raises(MediaProbeError):
        cut_clip_from_segments(
            sources,
            tmp_path / "mismatch_fallback.mp4",
            0.0,
            14.0,
            mode="stream_copy",
            max_av_sync_drift_sec=0.05,
            allow_fallback=True,
        )


def test_ac7_cutter_worker_forwards_max_av_sync_drift_and_records_trace_telemetry(
    ts_segments_fast_gop, tmp_path: Path,
) -> None:
    CutterWorker = _api("worker", "CutterWorker")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")

    trace_engine = create_engine(f"sqlite:///{tmp_path / 'cutter_trace.db'}")

    @event.listens_for(trace_engine, "connect")
    def _configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.create_function("NOW", 0, lambda: datetime.now(UTC).isoformat())
        connection.create_function("GREATEST", 2, max)

    try:
        with trace_engine.begin() as conn:
            for stmt in sqlite_compat_schema_statements():
                conn.exec_driver_sql(stmt)

        for label, max_drift, expected_mode in (
            ("strict_005", 0.05, "accurate_reencode"),
            ("relaxed_20", 2.0, "stream_copy"),
        ):
            sid = str(uuid4())
            seed_id = make_seed_id(sid, 4, 8)
            now_iso = datetime(2026, 12, 29, 10, 0, 0, tzinfo=UTC).isoformat()
            with trace_engine.begin() as conn:
                conn.execute(
                    text(
                        "INSERT INTO sessions (id, source_mode, status, ws_status, started_at, updated_at) "
                        "VALUES (:id, 'replay', 'STREAMING', 'CONNECTED', :at, :at)"
                    ),
                    {"id": sid, "at": now_iso},
                )
                conn.execute(
                    text(
                        "INSERT INTO highlight_seeds "
                        "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                        "run_frame_count, confidence, model_version, status, created_at) "
                        "VALUES (:id, :sid, 4, 8, 8, 40.0, 5, 0.9, 'model2-v1-mock', 'EXPANDED', :at)"
                    ),
                    {"id": seed_id, "sid": sid, "at": now_iso},
                )
            store = MemoryS3()
            for idx, path, _s, _e in ts_segments_fast_gop[:2]:
                store.put_bytes(build_s3_uri(BUCKET, session_segment_ts_key(sid, idx)), path.read_bytes())

            refs = _seg_refs(sid, ts_segments_fast_gop[:2])
            item = _make_highlight(trace_engine, sid, seed_id, 2.0, 16.0, refs, seed_sec=8.0)
            hl_event = HighlightsReadyEvent(
                session_id=sid,
                batch_seq=0,
                is_final_batch=False,
                finalized_until_sec=25.0,
                total_highlights_emitted=1,
                highlights=[item],
            )
            worker = CutterWorker(
                _settings(clip_max_av_sync_drift_sec=max_drift),
                trace_engine,
                store,
                producer=RecordingProducer(),
                cache=SegmentInputCache(tmp_path / f"cache_{label}"),
            )
            emitted = worker.handle_event(hl_event)
            assert len(emitted) == 1 and isinstance(emitted[0], ClipCutEvent)

            with trace_engine.connect() as conn:
                cut_mode = conn.execute(
                    text("SELECT cut_mode FROM clips WHERE highlight_id = :hid"),
                    {"hid": item.highlight_id},
                ).scalar_one()
                assert cut_mode == expected_mode

                raw_meta = conn.execute(
                    text(
                        "SELECT metadata_json FROM pipeline_trace_events "
                        "WHERE session_id = :sid AND stage = 'clip_cut' AND status = 'SUCCEEDED'"
                    ),
                    {"sid": sid},
                ).scalar_one()
                meta = json.loads(raw_meta) if isinstance(raw_meta, str) else raw_meta
                assert "av_sync_drift_sec" in meta
                assert isinstance(meta["av_sync_drift_sec"], float)
                if max_drift == 0.05:
                    assert meta["av_sync_drift_sec"] <= 0.05
                else:
                    assert meta["av_sync_drift_sec"] > 0.05
    finally:
        trace_engine.dispose()


def test_ac8_reencode_allows_bounded_overhang_shortfall_but_rejects_large_gap(tmp_path: Path) -> None:
    SegmentSource = _api("ffmpeg_cut", "SegmentSource")
    cut_clip_from_segments = _api("ffmpeg_cut", "cut_clip_from_segments")
    MediaProbeError = _api("ffmpeg_cut", "MediaProbeError")
    probe_clip = _api("ffmpeg_cut", "probe_clip")

    # Build 10 contiguous 1s segments (total ~10s) so max_overhang_shortfall = max(0.5, 0.08 * 10) = 0.8s.
    seg_dir = tmp_path / "segs"
    seg_dir.mkdir()
    subprocess.run(
        [
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-f", "lavfi", "-i", "testsrc2=size=128x96:rate=15:duration=10",
            "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:duration=10",
            "-c:v", "libx264", "-g", "15", "-keyint_min", "15", "-sc_threshold", "0", "-bf", "0",
            "-c:a", "aac", "-f", "segment", "-segment_time", "1", "-segment_format", "mpegts",
            "-reset_timestamps", "0", str(seg_dir / "seg_%02d.ts"),
        ],
        check=True,
        timeout=30,
    )
    seg_paths = sorted(seg_dir.glob("seg_*.ts"))
    assert len(seg_paths) >= 10
    sources: list = []
    cursor = 0.0
    for idx, p in enumerate(seg_paths):
        dur = probe_clip(p).duration_sec
        sources.append(
            SegmentSource(segment_index=idx, local_path=p, actual_start_sec=cursor, actual_end_sec=cursor + dur)
        )
        cursor += dur

    # Request 0.7s past the real media end: exceeds the 0.5s reencode_drift limit,
    # but sits within max_overhang_shortfall (0.08 * len(sources) >= 0.8s).
    out_ok = tmp_path / "bounded_overhang.mp4"
    res = cut_clip_from_segments(
        sources,
        out_ok,
        1.0,
        cursor + 0.7,
        mode="accurate_reencode",
        max_av_sync_drift_sec=0.05,
    )
    assert res.cut_mode == "accurate_reencode"
    assert res.av_sync_drift_sec <= 0.05

    # Shortfall of 5.0s exceeds max_overhang_shortfall -> must still fail with MediaProbeError.
    with pytest.raises(MediaProbeError, match="re-encode output bounds differ"):
        cut_clip_from_segments(
            sources,
            tmp_path / "missing_segment_gap.mp4",
            1.0,
            cursor + 5.0,
            mode="accurate_reencode",
            max_av_sync_drift_sec=0.05,
        )


def test_ac8_cutter_worker_loads_trailing_safety_segment_without_polluting_event(
    engine: Engine, ts_segments_fast_gop, tmp_path: Path,
) -> None:
    CutterWorker = _api("worker", "CutterWorker")
    SegmentInputCache = _api("ffmpeg_cut", "SegmentInputCache")

    now = datetime(2026, 12, 29, 10, 5, 0, tzinfo=UTC)
    sid, seed_id = _seed_session(engine, seed_created_at=now - timedelta(seconds=12))
    # Seed segments 0, 1, 2 in DB.
    _seed_media_segments(engine, sid, ts_segments_fast_gop[:3])
    store = MemoryS3()
    for idx, path, _s, _e in ts_segments_fast_gop[:3]:
        store.put_bytes(build_s3_uri(BUCKET, session_segment_ts_key(sid, idx)), path.read_bytes())

    full_refs = _seg_refs(sid, ts_segments_fast_gop[:3])
    # Highlight ends 0.2s before seg 1 end (< trailing_margin of 1.5s), so seg 2 is a trailing safety segment.
    seg1_end = float(ts_segments_fast_gop[1][3])
    item = _make_highlight(
        engine,
        sid,
        seed_id,
        1.0,
        seg1_end - 0.2,
        full_refs[:2],
        seed_sec=5.0,
    )
    event = HighlightsReadyEvent(
        session_id=sid, batch_seq=0, is_final_batch=False, finalized_until_sec=30.0,
        total_highlights_emitted=1, highlights=[item],
    )
    captured_source_indices: list[int] = []
    real_cut = _api("ffmpeg_cut", "cut_clip_from_segments")

    def _spy_cut(sources, *args, **kwargs):
        captured_source_indices.extend(src.segment_index for src in sources)
        return real_cut(sources, *args, **kwargs)

    worker = CutterWorker(
        _settings(), engine, store, producer=RecordingProducer(),
        cache=SegmentInputCache(tmp_path / "cache_safety"),
        cut_fn=_spy_cut,
        clock=lambda: now,
    )
    emitted = worker.handle_event(event)
    assert len(emitted) == 1
    assert isinstance(emitted[0], ClipCutEvent)
    assert captured_source_indices == [0, 1, 2]
    assert emitted[0].frames_tar_uris == [ref.frames_tar_uri for ref in full_refs[:2]]
