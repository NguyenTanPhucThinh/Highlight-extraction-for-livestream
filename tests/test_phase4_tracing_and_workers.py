"""Phase 4 blind TDD Red tests for Track A: non-blocking tracing and 5-worker instrumentation."""

from __future__ import annotations

import importlib
import json
import logging
import subprocess
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError
from phase4_fixtures import (
    BUCKET,
    SESSION,
    Models,
    Producer,
    Speech,
    api,
    media,
    ready,
    settings,
    step,
)
from sqlalchemy import Engine, create_engine, event, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import OperationalError

from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements
from serving.common.events import (
    ActiveShoppingSnapshot,
    ClipCutEvent,
    HighlightItem,
    HighlightSegmentRef,
    HighlightsReadyEvent,
    make_highlight_id,
    make_seed_id,
)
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
    session_segment_ts_key,
)
from serving.stt.contracts import STTError
from serving.vlm_worker import VLMError, VLMExtractResponse, VLMRetryableError


def _tracing_mod():
    return importlib.import_module("serving.common.tracing")


def _make_sqlite_engine(db_path: Path) -> Engine:
    engine = create_engine(f"sqlite:///{db_path}")

    @event.listens_for(engine, "connect")
    def _configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.create_function("NOW", 0, lambda: datetime.now(UTC).isoformat())
        connection.create_function("GREATEST", 2, max)

    with engine.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)
    return engine


def _seed_session(engine: Engine, *, session_id: str | None = None, status: str = "STREAMING") -> str:
    sid = session_id or str(uuid4())
    now_iso = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO sessions (id, source_mode, status, ws_status, started_at, updated_at) "
                "VALUES (:id, 'replay', :status, 'CONNECTED', :at, :at)"
            ),
            {"id": sid, "status": status, "at": now_iso},
        )
    return sid


def _fetch_trace_rows(engine: Engine, *, session_id: str | None = None) -> list[dict]:
    query = (
        "SELECT id, session_id, entity_type, entity_id, stage, service_name, worker_id, "
        "status, queued_at, started_at, finished_at, wait_ms, processing_ms, retry_count, "
        "metadata_json, error_message "
        "FROM pipeline_trace_events"
    )
    params = {}
    if session_id is not None:
        query += " WHERE session_id = :sid"
        params["sid"] = session_id
    query += " ORDER BY id ASC"
    with engine.connect() as conn:
        rows = conn.execute(text(query), params).mappings().all()
    parsed = []
    for row in rows:
        item = dict(row)
        raw_meta = item["metadata_json"]
        item["metadata_json"] = json.loads(raw_meta) if isinstance(raw_meta, str) else raw_meta
        parsed.append(item)
    return parsed


@pytest.fixture
def engine(tmp_path: Path) -> Iterator[Engine]:
    db = _make_sqlite_engine(tmp_path / "phase4_trace.sqlite")
    yield db
    db.dispose()


# ===========================================================================
# AC 1: Trace Recorder Auto-Durations & Dialect Parity
# ===========================================================================


def test_ac1_compute_duration_ms_handles_none_and_clamps_negative():
    tracing = _tracing_mod()
    t0 = datetime(2026, 12, 30, 10, 0, 0, tzinfo=UTC)
    t1 = t0 + timedelta(milliseconds=275)

    assert tracing.compute_duration_ms(None, t1) is None
    assert tracing.compute_duration_ms(t0, None) is None
    assert tracing.compute_duration_ms(t0, t1) == 275
    assert tracing.compute_duration_ms(t1, t0) == 0


def test_ac1_record_trace_event_auto_derives_durations_and_clamps_clock_skew(engine: Engine):
    tracing = _tracing_mod()
    sid = _seed_session(engine)
    t_queued = datetime(2026, 12, 30, 10, 0, 0, tzinfo=UTC)
    t_started = t_queued + timedelta(milliseconds=140)
    t_finished = t_started + timedelta(milliseconds=3100)

    ok = tracing.record_trace_event(
        engine,
        session_id=sid,
        entity_type="clip",
        entity_id="clip-1",
        stage="vlm_enrich",
        service_name="vlm-worker",
        worker_id="vlm-worker-1",
        status="SUCCEEDED",
        queued_at=t_queued,
        started_at=t_started,
        finished_at=t_finished,
        retry_count=0,
        metadata_json={"provider": "gemini", "keyframes": 5},
    )
    assert ok is True

    # Negative timestamps (clock skew) clamp wait_ms and processing_ms to >= 0
    skew_ok = tracing.record_trace_event(
        engine,
        session_id=sid,
        entity_type="segment",
        entity_id="2",
        stage="stt_api",
        service_name="spark",
        status="SUCCEEDED",
        queued_at=t_finished,
        started_at=t_started,
        finished_at=t_queued,
    )
    assert skew_ok is True

    rows = _fetch_trace_rows(engine, session_id=sid)
    assert len(rows) == 2
    assert rows[0]["entity_type"] == "clip"
    assert rows[0]["entity_id"] == "clip-1"
    assert rows[0]["stage"] == "vlm_enrich"
    assert rows[0]["service_name"] == "vlm-worker"
    assert rows[0]["worker_id"] == "vlm-worker-1"
    assert rows[0]["status"] == "SUCCEEDED"
    assert rows[0]["wait_ms"] == 140
    assert rows[0]["processing_ms"] == 3100
    assert rows[0]["metadata_json"] == {"provider": "gemini", "keyframes": 5}

    assert rows[1]["wait_ms"] == 0
    assert rows[1]["processing_ms"] == 0


def test_ac1_record_trace_event_supports_postgresql_dialect_bindings():
    tracing = _tracing_mod()
    pg_conn = Mock()
    pg_conn.dialect = postgresql.dialect()
    nested = MagicMock()
    pg_conn.in_transaction.return_value = True
    pg_conn.begin_nested.return_value.__enter__ = Mock(return_value=nested)
    pg_conn.begin_nested.return_value.__exit__ = Mock(return_value=False)

    t0 = datetime(2026, 12, 30, 10, 0, 0, tzinfo=UTC)
    ok = tracing.record_trace_event(
        pg_conn,
        session_id=SESSION,
        entity_type="clip",
        entity_id="clip-pg",
        stage="clip_cut",
        service_name="cutter",
        status="SUCCEEDED",
        queued_at=t0,
        started_at=t0 + timedelta(milliseconds=50),
        finished_at=t0 + timedelta(milliseconds=350),
        metadata_json={"cut_mode": "stream_copy"},
    )
    assert ok is True
    assert pg_conn.execute.called
    sql_str = str(pg_conn.execute.call_args.args[0])
    assert "pipeline_trace_events" in sql_str.lower()


# ===========================================================================
# AC 2: Metadata Sanitization & Error Truncation
# ===========================================================================


@pytest.mark.parametrize(
    "banned_key",
    [
        "video_bytes",
        "audio_bytes",
        "raw_pcm",
        "base64_video",
        "base64_audio",
        "frame_bytes",
        "base64_frame",
        "image_vector_bytes",
        "api_key",
        "token",
        "password",
        "authorization",
        "viewer_id",
        "viewer_username",
        "username",
    ],
)
def test_ac2_sanitize_trace_metadata_strips_each_banned_secret_and_pii_key(banned_key: str):
    tracing = _tracing_mod()
    dirty = {
        banned_key: "sensitive-value",
        "nested": {banned_key: "nested-sensitive", "ok": 1},
        "file_size_bytes": 4096,
        "segment_index": 3,
    }
    cleaned = tracing.sanitize_trace_metadata(dirty)
    assert banned_key not in cleaned
    assert banned_key not in cleaned["nested"]
    assert cleaned["nested"]["ok"] == 1
    assert cleaned["file_size_bytes"] == 4096
    assert cleaned["segment_index"] == 3


def test_ac2_sanitize_trace_metadata_strips_raw_bytes_and_truncates_oversized_strings():
    tracing = _tracing_mod()
    oversized = "x" * 400
    cleaned = tracing.sanitize_trace_metadata(
        {
            "raw_payload": b"\x00\x01binary",
            "long_note": oversized,
            "file_size_bytes": 2048,
        }
    )
    assert "raw_payload" not in cleaned
    assert cleaned["file_size_bytes"] == 2048
    assert len(cleaned["long_note"]) <= 256


def test_ac2_sanitize_error_message_strips_tracebacks_and_secrets_and_persists_cleanly(engine: Engine):
    tracing = _tracing_mod()
    sid = _seed_session(engine)
    fake_sk = "sk-" + "a" * 30
    raw_err = (
        "Traceback (most recent call last):\n"
        '  File "/app/serving/vlm_worker/worker.py", line 42, in handle_event\n'
        f"RuntimeError: upstream auth failed for key {fake_sk} " + ("detail " * 90)
    )

    sanitized = tracing.sanitize_error_message(raw_err, max_len=500)
    assert sanitized is not None
    assert "Traceback (most recent call last)" not in sanitized
    assert fake_sk not in sanitized
    assert len(sanitized) <= 500

    assert tracing.sanitize_error_message(None) is None

    ok = tracing.record_trace_event(
        engine,
        session_id=sid,
        entity_type="clip",
        entity_id="clip-err",
        stage="vlm_enrich",
        service_name="vlm-worker",
        status="FAILED",
        metadata_json={"api_key": fake_sk, "video_bytes": "deadbeef", "file_size_bytes": 1024},
        error_message=raw_err,
    )
    assert ok is True
    rows = _fetch_trace_rows(engine, session_id=sid)
    assert len(rows) == 1
    assert rows[0]["metadata_json"] == {"file_size_bytes": 1024}
    assert "Traceback" not in (rows[0]["error_message"] or "")
    assert fake_sk not in (rows[0]["error_message"] or "")


# ===========================================================================
# AC 3: Strict Failure Isolation
# ===========================================================================


def test_ac3_record_trace_event_never_raises_on_none_or_broken_engine(caplog):
    tracing = _tracing_mod()

    assert (
        tracing.record_trace_event(
            None,
            session_id=SESSION,
            entity_type="session",
            entity_id=SESSION,
            stage="collect_segment",
            service_name="collector",
            status="SUCCEEDED",
        )
        is False
    )

    broken_engine = MagicMock(spec=Engine)
    broken_engine.dialect = postgresql.dialect()
    broken_engine.begin.side_effect = OperationalError("INSERT", {}, RuntimeError("db down"))

    with caplog.at_level(logging.WARNING):
        ok = tracing.record_trace_event(
            broken_engine,
            session_id=SESSION,
            entity_type="clip",
            entity_id="c1",
            stage="clip_cut",
            service_name="cutter",
            status="SUCCEEDED",
        )
    assert ok is False
    assert caplog.records


def test_ac3_record_trace_event_uses_savepoint_and_never_poisons_outer_transaction(engine: Engine, caplog):
    tracing = _tracing_mod()
    sid = str(uuid4())
    missing_sid = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()

    with caplog.at_level(logging.WARNING):
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO sessions (id, source_mode, status, ws_status, started_at, updated_at) "
                    "VALUES (:id, 'replay', 'STREAMING', 'CONNECTED', :at, :at)"
                ),
                {"id": sid, "at": now_iso},
            )
            # Trigger FK failure inside active transaction by referencing non-existent session_id
            failed = tracing.record_trace_event(
                conn,
                session_id=missing_sid,
                entity_type="segment",
                entity_id="0",
                stage="collect_segment",
                service_name="collector",
                status="SUCCEEDED",
            )
            assert failed is False

            # Outer transaction must remain intact and commit cleanly
            conn.execute(
                text("UPDATE sessions SET processed_segments = 1 WHERE id = :id"),
                {"id": sid},
            )

    with engine.connect() as conn:
        processed = conn.execute(
            text("SELECT processed_segments FROM sessions WHERE id = :id"),
            {"id": sid},
        ).scalar_one()
    assert processed == 1


# ===========================================================================
# AC 4: Worker Instrumentation Parity - All 5 Workers
# ===========================================================================


class _MemoryS3:
    """Minimal S3 double supporting Collector, Spark, Cutter, and VLMWorker tests."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_bytes(self, uri: str, payload: bytes) -> None:
        bucket, key = parse_s3_uri(uri)
        self.objects[(bucket, key)] = payload

    def put_object(self, *, Bucket: str, Key: str, Body, **_kwargs):
        data = Body.read() if hasattr(Body, "read") else Body
        self.objects[(Bucket, Key)] = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        return {"ETag": '"etag"'}

    def upload_file(self, filename: str, bucket: str, key: str, **_kwargs) -> None:
        self.objects[(bucket, key)] = Path(filename).read_bytes()

    def upload_fileobj(self, fileobj, bucket: str, key: str, **_kwargs) -> None:
        self.objects[(bucket, key)] = bytes(fileobj.read())

    def get_object(self, *, Bucket: str, Key: str, **_kwargs):
        if (Bucket, Key) not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                "GetObject",
            )
        return {"Body": BytesIO(self.objects[(Bucket, Key)])}

    def download_file(self, bucket: str, key: str, filename: str) -> None:
        if (bucket, key) not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                "GetObject",
            )
        Path(filename).write_bytes(self.objects[(bucket, key)])

    def list_objects_v2(self, *, Bucket: str, Prefix: str = "", **_kwargs):
        return {
            "Contents": [
                {"Key": key, "Size": len(payload)}
                for (bucket, key), payload in sorted(self.objects.items())
                if bucket == Bucket and key.startswith(Prefix)
            ],
            "IsTruncated": False,
        }


def _build_synthetic_ts_segments(
    directory: Path,
    *,
    duration_sec: int = 20,
    sample_rate_hz: int = 16000,
    no_bframes: bool = False,
) -> list[tuple[int, Path, float, float]]:
    directory.mkdir(parents=True, exist_ok=True)
    source = directory / "src.mp4"
    video_args = ["-c:v", "libx264", "-g", "15", "-keyint_min", "15", "-sc_threshold", "0"]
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
    seg_pattern = directory / "seg_%05d.ts"
    subprocess.run(
        [
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-i", str(source),
            "-c", "copy", "-f", "segment", "-segment_time", "10", "-reset_timestamps", "0",
            str(seg_pattern),
        ],
        check=True,
        timeout=20,
    )
    probe_clip = importlib.import_module("serving.cutter.ffmpeg_cut").probe_clip
    segments = []
    cursor = 0.0
    for idx, seg_path in enumerate(sorted(directory.glob("seg_*.ts"))):
        dur = probe_clip(seg_path).duration_sec
        end = round(cursor + dur, 3)
        segments.append((idx, seg_path, cursor, end))
        cursor = end
    return segments


def test_ac4_collector_recorder_writes_collect_segment_trace_events_success_and_failure(
    engine: Engine, tmp_path: Path,
):
    recorder_mod = importlib.import_module("serving.collector.recorder")
    ts_list = _build_synthetic_ts_segments(tmp_path / "segs", duration_sec=11)
    sid = _seed_session(engine, status="RECORDING")
    s3 = _MemoryS3()
    producer = Producer()
    cfg = Settings(_env_file=None)

    recorder = recorder_mod.RollingSegmentRecorder(
        session_id=sid,
        source_mode="live",
        settings=cfg,
        recording_started_at="2026-12-30T10:00:00Z",
        s3_client=s3,
        kafka_producer=producer,
        db_engine=engine,
        ws_status="CONNECTED",
        has_chat_enabled=True,
        work_dir=tmp_path / "work",
    )
    recorder.process_closed_segment(0, ts_list[0][1], [], is_final_segment=False)

    corrupt = tmp_path / "corrupt.ts"
    corrupt.write_bytes(b"corrupt-mpegts")
    with pytest.raises(recorder_mod.MediaError):
        recorder.process_closed_segment(
            1,
            corrupt,
            [],
            is_final_segment=True,
        )

    rows = _fetch_trace_rows(engine, session_id=sid)
    collect_rows = [r for r in rows if r["stage"] == "collect_segment"]
    assert len(collect_rows) == 2

    ok_row, fail_row = collect_rows
    assert ok_row["entity_type"] == "segment"
    assert ok_row["service_name"] == "collector"
    assert ok_row["status"] == "SUCCEEDED"
    assert ok_row["processing_ms"] is not None and ok_row["processing_ms"] >= 0
    meta = ok_row["metadata_json"]
    assert meta["segment_index"] == 0
    assert meta["actual_start_sec"] == 0.0
    assert meta["actual_end_sec"] > 0.0
    assert meta["duration_sec"] > 0.0
    assert meta["frame_count"] >= 1
    assert meta["file_size_bytes"] > 0
    for forbidden in ("video_bytes", "audio_bytes", "frame_bytes"):
        assert forbidden not in meta

    assert fail_row["entity_type"] == "segment"
    assert fail_row["service_name"] == "collector"
    assert fail_row["status"] == "FAILED"
    assert fail_row["error_message"]


def test_ac4_spark_fanout_and_sink_persist_stt_api_and_feature_encode_traces(engine: Engine):
    sid = _seed_session(engine)
    event = media(0)
    # Use seeded sid matching MediaSegmentEvent validation
    event = event.model_copy(update={"session_id": sid})
    store = _MemoryS3()
    store.objects[BUCKET, event.audio_flac_uri.split(f"{BUCKET}/")[1]] = b"synthetic-flac"

    cfg = settings()
    result = api("feature_fanout", "process_media_segment")(
        event, settings=cfg, stt_provider=Speech(), model_client=Models(), s3_client=store,
    )
    assert getattr(result, "trace_events", None), "FanoutBatchResult must populate trace_events"

    sink = api("sinks", "SparkSinkWriter")(
        cfg, engine=engine, s3_client=store, producer=Producer(),
    )
    sink.write_fanout_result(result, segment_event=event)

    rows = _fetch_trace_rows(engine, session_id=sid)
    by_stage = {r["stage"]: r for r in rows}
    assert {"stt_api", "feature_encode"}.issubset(by_stage)

    stt_row = by_stage["stt_api"]
    assert stt_row["entity_type"] == "segment"
    assert stt_row["status"] == "SUCCEEDED"
    assert stt_row["wait_ms"] is not None and stt_row["wait_ms"] >= 0
    assert stt_row["processing_ms"] is not None and stt_row["processing_ms"] >= 0
    assert "provider" in stt_row["metadata_json"]
    assert "segment_count" in stt_row["metadata_json"]
    assert "transcript_length" in stt_row["metadata_json"]
    assert "retry_count" in stt_row["metadata_json"]

    enc_row = by_stage["feature_encode"]
    assert enc_row["entity_type"] == "segment"
    assert enc_row["status"] == "SUCCEEDED"
    assert enc_row["wait_ms"] is not None and enc_row["wait_ms"] >= 0
    assert enc_row["processing_ms"] is not None and enc_row["processing_ms"] >= 0
    assert "encoder_mode" in enc_row["metadata_json"]
    assert "model_version" in enc_row["metadata_json"]
    assert "frame_count" in enc_row["metadata_json"]
    assert "retry_count" in enc_row["metadata_json"]

    # Failure path for STT records FAILED stt_api trace event while encode remains SUCCEEDED
    sid_fail = _seed_session(engine)
    fail_event = media(1).model_copy(update={"session_id": sid_fail})
    store.objects[BUCKET, fail_event.audio_flac_uri.split(f"{BUCKET}/")[1]] = b"synthetic-flac"
    failed_result = api("feature_fanout", "process_media_segment")(
        fail_event,
        settings=cfg,
        stt_provider=Speech(error=STTError("permanent failure", provider="contract-stt")),
        model_client=Models(),
        s3_client=store,
    )
    sink.write_fanout_result(failed_result, segment_event=fail_event)
    fail_rows = {r["stage"]: r for r in _fetch_trace_rows(engine, session_id=sid_fail)}
    assert fail_rows["stt_api"]["status"] == "FAILED"
    assert fail_rows["stt_api"]["error_message"]
    assert fail_rows["feature_encode"]["status"] == "SUCCEEDED"


def test_ac4_spark_stateful_traces_roundtrip_encode_decode_and_persist_model2_and_expand(engine: Engine):
    sid = _seed_session(engine)
    # Positive run (frames 0..2 -> 0..100s) + overlapping run (frames 6..8 -> SKIPPED; gap=3 > 2)
    models = Models(
        {0: 0.9, 1: 0.9, 2: 0.9, 6: 0.85, 7: 0.85, 8: 0.85},
        spans={2: (0.0, 100.0), 8: (20.0, 80.0)},
    )
    stream_state = api("interval_decoder", "SessionStreamState")(sid)
    events = [
        ev.model_copy(update={"session_id": sid})
        for index in range(25)
        for ev in ready(index, final=index == 24)
    ]
    output = step(stream_state, events, models)
    assert getattr(output, "trace_events", None), "StatefulStepOutput must populate trace_events"

    encode_output = api("streaming_job", "_encode_output")
    decode_output = api("streaming_job", "_decode_output")
    decoded = decode_output(encode_output(output))
    assert len(decoded.trace_events) == len(output.trace_events)

    sink = api("sinks", "SparkSinkWriter")(
        settings(), engine=engine, s3_client=_MemoryS3(), producer=Producer(),
    )
    sink.write_step_output(decoded)

    rows = _fetch_trace_rows(engine, session_id=sid)
    m2_rows = [r for r in rows if r["stage"] == "model2_predict"]
    exp_rows = [r for r in rows if r["stage"] == "expand_clip"]
    assert len(m2_rows) >= 1
    assert any(r["status"] == "SUCCEEDED" for r in m2_rows)
    assert "model_version" in m2_rows[0]["metadata_json"]

    exp_statuses = {r["status"] for r in exp_rows}
    assert "SUCCEEDED" in exp_statuses
    assert "SKIPPED" in exp_statuses
    succeeded_exp = next(r for r in exp_rows if r["status"] == "SUCCEEDED")
    assert succeeded_exp["metadata_json"]["expansion_mode"] == "learned"
    assert "highlight_id" in succeeded_exp["metadata_json"]
    assert "duration_sec" in succeeded_exp["metadata_json"]


def test_ac4_cutter_worker_writes_clip_cut_trace_events_success_and_failure(
    engine: Engine, tmp_path: Path,
):
    CutterWorker = importlib.import_module("serving.cutter.worker").CutterWorker
    SegmentInputCache = importlib.import_module("serving.cutter.ffmpeg_cut").SegmentInputCache

    ts_segments = _build_synthetic_ts_segments(
        tmp_path / "cutter_segs",
        duration_sec=20,
        sample_rate_hz=48000,
        no_bframes=True,
    )
    sid = _seed_session(engine)
    seed_id = make_seed_id(sid, 1, 2)
    hid_ok = make_highlight_id(sid, 2.0, 16.0)
    hid_fail = make_highlight_id(sid, 1.0, 8.0)

    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO highlight_seeds "
                "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                "run_frame_count, confidence, model_version, status) "
                "VALUES (:id, :sid, 1, 2, 2, 10.0, 2, 0.9, 'm2', 'EXPANDED')"
            ),
            {"id": seed_id, "sid": sid},
        )
        for hid, s_sec, e_sec in [(hid_ok, 2.0, 16.0), (hid_fail, 1.0, 8.0)]:
            conn.execute(
                text(
                    "INSERT INTO highlights "
                    "(id, session_id, batch_seq, source_seed_id, start_sec, end_sec, "
                    "confidence, expansion_mode, head_version) "
                    "VALUES (:id, :sid, 0, :seed_id, :s, :e, 0.9, 'learned', 'head-v1')"
                ),
                {"id": hid, "sid": sid, "seed_id": seed_id, "s": s_sec, "e": e_sec},
            )

    store = _MemoryS3()
    for idx, path, _s, _e in ts_segments[:2]:
        store.put_bytes(build_s3_uri(BUCKET, session_segment_ts_key(sid, idx)), path.read_bytes())

    refs_ok = [
        HighlightSegmentRef(
            segment_index=idx,
            actual_start_sec=s,
            actual_end_sec=e,
            video_ts_uri=build_s3_uri(BUCKET, session_segment_ts_key(sid, idx)),
            frames_tar_uri=build_s3_uri(BUCKET, session_frames_tar_key(sid, idx)),
        )
        for idx, _p, s, e in ts_segments[:2]
    ]
    worker = CutterWorker(
        Settings(_env_file=None),
        engine,
        store,
        producer=Producer(),
        cache=SegmentInputCache(tmp_path / "cache"),
    )
    ok_event = HighlightsReadyEvent(
        session_id=sid,
        batch_seq=0,
        is_final_batch=False,
        finalized_until_sec=20.0,
        total_highlights_emitted=1,
        highlights=[
            HighlightItem(
                highlight_id=hid_ok,
                source_seed_id=seed_id,
                run_start_sec=5.0,
                seed_sec=10.0,
                start_sec=2.0,
                end_sec=16.0,
                confidence=0.9,
                expansion_mode="learned",
                head_version="head-v1",
                segments=refs_ok,
            )
        ],
    )
    emitted_ok = worker.handle_event(ok_event)
    clip_id = emitted_ok[0].clip_id

    # Failure case: missing segment 99
    fail_event = HighlightsReadyEvent(
        session_id=sid,
        batch_seq=1,
        is_final_batch=False,
        finalized_until_sec=25.0,
        total_highlights_emitted=2,
        highlights=[
            HighlightItem(
                highlight_id=hid_fail,
                source_seed_id=seed_id,
                run_start_sec=0.0,
                seed_sec=5.0,
                start_sec=1.0,
                end_sec=8.0,
                confidence=0.85,
                expansion_mode="fixed",
                head_version="head-v1",
                segments=[
                    HighlightSegmentRef(
                        segment_index=99,
                        actual_start_sec=0.0,
                        actual_end_sec=10.0,
                        video_ts_uri=build_s3_uri(BUCKET, session_segment_ts_key(sid, 99)),
                        frames_tar_uri=build_s3_uri(BUCKET, session_frames_tar_key(sid, 99)),
                    )
                ],
            )
        ],
    )
    worker.handle_event(fail_event)

    cut_rows = [r for r in _fetch_trace_rows(engine, session_id=sid) if r["stage"] == "clip_cut"]
    assert len(cut_rows) == 2

    ok_row, fail_row = cut_rows
    assert ok_row["entity_type"] == "clip"
    assert ok_row["service_name"] == "cutter"
    assert ok_row["status"] == "SUCCEEDED"
    assert ok_row["wait_ms"] is not None and ok_row["wait_ms"] >= 0
    assert ok_row["processing_ms"] is not None and ok_row["processing_ms"] >= 0
    assert ok_row["metadata_json"]["clip_id"] == clip_id
    assert ok_row["metadata_json"]["highlight_id"] == hid_ok
    assert ok_row["metadata_json"]["cut_mode"] == "stream_copy"
    assert ok_row["metadata_json"]["av_sync_drift_sec"] <= 0.05
    assert ok_row["metadata_json"]["duration_sec"] > 0
    assert ok_row["metadata_json"]["file_size_bytes"] > 0

    assert fail_row["entity_type"] == "clip"
    assert fail_row["service_name"] == "cutter"
    assert fail_row["status"] == "FAILED"
    assert fail_row["error_message"]


def test_ac4_vlm_worker_writes_vlm_enrich_trace_events_retry_success_and_failure(engine: Engine):
    import tarfile

    VLMWorker = importlib.import_module("serving.vlm_worker.worker").VLMWorker

    sid = _seed_session(engine, status="READY")
    seed_id = make_seed_id(sid, 4, 6)
    hid_ok = make_highlight_id(sid, 10.0, 50.0)
    hid_fail = make_highlight_id(sid, 60.0, 100.0)
    cid_ok = str(uuid4())
    cid_fail = str(uuid4())

    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO highlight_seeds "
                "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                "run_frame_count, confidence, model_version, status) "
                "VALUES (:id, :sid, 4, 6, 6, 30.0, 3, 0.9, 'm2', 'EXPANDED')"
            ),
            {"id": seed_id, "sid": sid},
        )
        for hid, cid, s_sec, e_sec in [(hid_ok, cid_ok, 10.0, 50.0), (hid_fail, cid_fail, 60.0, 100.0)]:
            conn.execute(
                text(
                    "INSERT INTO highlights "
                    "(id, session_id, batch_seq, source_seed_id, start_sec, end_sec, "
                    "confidence, expansion_mode, head_version) "
                    "VALUES (:id, :sid, 0, :seed_id, :s, :e, 0.9, 'learned', 'head-v1')"
                ),
                {"id": hid, "sid": sid, "seed_id": seed_id, "s": s_sec, "e": e_sec},
            )
            conn.execute(
                text(
                    "INSERT INTO clips "
                    "(id, session_id, highlight_id, cut_status, clip_minio_uri, cut_mode, "
                    "actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms, vlm_status) "
                    "VALUES (:cid, :sid, :hid, 'READY', :uri, 'stream_copy', :s, :e, 40.0, 4096, 120, 'PENDING')"
                ),
                {
                    "cid": cid,
                    "sid": sid,
                    "hid": hid,
                    "uri": build_s3_uri(BUCKET, clip_video_key(sid, hid)),
                    "s": s_sec,
                    "e": e_sec,
                },
            )

    store = _MemoryS3()
    rng = np.random.default_rng(7)
    pq_table = pa.table(
        {
            "frame_index": pa.array(list(range(2, 10)), type=pa.int64()),
            "has_image": pa.array([True] * 8, type=pa.bool_()),
            "image_vector": pa.array(
                [rng.normal(size=768).astype(np.float16).tolist() for _ in range(8)],
                type=pa.list_(pa.float16(), 768),
            ),
        }
    )
    pq_buf = BytesIO()
    pq.write_table(pq_table, pq_buf)
    store.put_bytes(build_s3_uri(BUCKET, features_frames_parquet_key(sid, 2, 9)), pq_buf.getvalue())
    store.put_bytes(
        build_s3_uri(BUCKET, features_segments_jsonl_key(sid, 0)),
        json.dumps({"start_sec": 12.0, "end_sec": 15.0, "text": "Ao thun 99k"}).encode("utf-8"),
    )
    tar_buf = BytesIO()
    with tarfile.open(fileobj=tar_buf, mode="w") as tf:
        for idx in range(2, 10):
            jpg = b"\xff\xd8\xff\xe0MOCKJPEG\xff\xd9"
            info = tarfile.TarInfo(name=frame_entry_name(idx))
            info.size = len(jpg)
            tf.addfile(info, BytesIO(jpg))
    tar_uri = build_s3_uri(BUCKET, session_frames_tar_key(sid, 0))
    ev_uri = build_s3_uri(BUCKET, session_events_jsonl_key(sid, 0))
    store.put_bytes(tar_uri, tar_buf.getvalue())
    store.put_bytes(ev_uri, b"{}\n")

    attempts = {"n": 0}

    class _FlakyThenOkProvider:
        name = "mock-flaky"

        def extract_product(self, request):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise VLMRetryableError("503 temporary")
            return VLMExtractResponse(
                provider="mock-flaky",
                model="gemini-test",
                latency_ms=25,
                product_name="Ao thun",
                price_text="99k",
                product_confidence=0.93,
                best_frame_index=request.keyframes[0].frame_index,
            )

    cfg = Settings(_env_file=None, vlm_max_retries=2)
    worker_ok = VLMWorker(
        cfg,
        engine,
        store,
        provider=_FlakyThenOkProvider(),
        producer=Producer(),
        sleep_fn=lambda _s: None,
        rng=lambda: 0.0,
    )
    worker_ok.handle_event(
        ClipCutEvent(
            session_id=sid,
            clip_id=cid_ok,
            highlight_id=hid_ok,
            batch_seq=0,
            is_final_batch=False,
            start_sec=10.0,
            end_sec=50.0,
            seed_sec=30.0,
            clip_minio_uri=build_s3_uri(BUCKET, clip_video_key(sid, hid_ok)),
            features_uri=build_s3_uri(BUCKET, features_prefix(sid)),
            active_shopping_snapshot_at_start=ActiveShoppingSnapshot(
                product_id="p1", title="Ao thun", price_text="99k", pinned_at_sec=1.0,
            ),
            frames_tar_uris=[tar_uri],
            events_jsonl_uris=[ev_uri],
        )
    )

    class _PermanentFailProvider:
        name = "mock-fail"

        def extract_product(self, _request):
            raise VLMError("invalid response schema")

    worker_fail = VLMWorker(
        Settings(_env_file=None, vlm_max_retries=0),
        engine,
        store,
        provider=_PermanentFailProvider(),
        producer=Producer(),
        sleep_fn=lambda _s: None,
    )
    worker_fail.handle_event(
        ClipCutEvent(
            session_id=sid,
            clip_id=cid_fail,
            highlight_id=hid_fail,
            batch_seq=1,
            is_final_batch=True,
            start_sec=60.0,
            end_sec=100.0,
            seed_sec=80.0,
            clip_minio_uri=build_s3_uri(BUCKET, clip_video_key(sid, hid_fail)),
            features_uri=build_s3_uri(BUCKET, features_prefix(sid)),
            frames_tar_uris=[tar_uri],
            events_jsonl_uris=[ev_uri],
        )
    )

    vlm_rows = [r for r in _fetch_trace_rows(engine, session_id=sid) if r["stage"] == "vlm_enrich"]
    assert len(vlm_rows) == 2

    ok_row, fail_row = vlm_rows
    assert ok_row["entity_type"] == "clip"
    assert ok_row["entity_id"] == cid_ok
    assert ok_row["service_name"] == "vlm-worker"
    assert ok_row["status"] == "SUCCEEDED"
    assert ok_row["retry_count"] >= 1
    assert ok_row["wait_ms"] is not None and ok_row["wait_ms"] >= 0
    assert ok_row["processing_ms"] is not None and ok_row["processing_ms"] >= 0
    assert ok_row["metadata_json"]["clip_id"] == cid_ok
    assert ok_row["metadata_json"]["provider"] == "mock-flaky"
    assert ok_row["metadata_json"]["model"] == "gemini-test"
    assert ok_row["metadata_json"]["keyframe_count"] >= 1
    assert ok_row["metadata_json"]["confidence"] == pytest.approx(0.93)

    assert fail_row["entity_type"] == "clip"
    assert fail_row["entity_id"] == cid_fail
    assert fail_row["service_name"] == "vlm-worker"
    assert fail_row["status"] == "FAILED"
    assert fail_row["error_message"]
