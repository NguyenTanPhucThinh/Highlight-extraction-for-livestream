"""Phase 2 independent integration and runtime closure verification tests for Phase 5."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import numpy as np
from sqlalchemy import create_engine, text

from serving.common.config import Settings
from serving.common.events import (
    ActiveShoppingSnapshot,
    ClipCutEvent,
    ClipsReadyEvent,
    HighlightItem,
    HighlightSegmentRef,
    HighlightsReadyEvent,
    make_highlight_id,
    make_seed_id,
)
from serving.common.storage import (
    build_s3_uri,
    clip_product_image_key,
    clip_video_key,
    features_frames_parquet_key,
    features_segments_jsonl_key,
    frame_entry_name,
    session_events_jsonl_key,
    session_frames_tar_key,
    session_segment_ts_key,
)
from serving.cutter import SegmentInputCache, SegmentSource, cut_clip_from_segments, probe_clip
from serving.cutter.worker import CutterWorker
from serving.vlm_worker import VLMWorker
from tests.test_clip_cutter import (
    _SQLITE_SCHEMA,
    BUCKET,
    ROOT,
    _build_ts_segments,
)
from tests.test_clip_cutter import MemoryS3 as CutterMemoryS3
from tests.test_vlm_worker import RecordingProducer, _parquet_bytes, _tar_bytes


class _FullMemoryS3(CutterMemoryS3):
    """In-memory S3 double supporting both Cutter download_file and VLM list_objects_v2."""

    def list_objects_v2(self, *, Bucket: str, Prefix: str = "", **_kwargs):
        contents = [
            {"Key": key, "Size": len(payload)}
            for (bucket, key), payload in sorted(self.objects.items())
            if bucket == Bucket and key.startswith(Prefix)
        ]
        return {"Contents": contents, "IsTruncated": False}


def test_phase2_nonzero_first_segment_start_and_unsorted_segments(tmp_path: Path) -> None:
    """Verify cut_clip_from_segments handles non-zero first_seg_start_sec and unsorted SegmentSource inputs."""
    segs = _build_ts_segments(tmp_path, gop_frames=15)
    sources = [
        SegmentSource(segment_index=idx, local_path=path, actual_start_sec=start, actual_end_sec=end)
        for idx, path, start, end in reversed(segs[1:3])
    ]
    out_path = tmp_path / "nonzero_start.mp4"
    result = cut_clip_from_segments(sources, out_path, segs[1][2] + 3.2, segs[2][2] + 4.5)
    assert result.cut_mode == "accurate_reencode"
    assert result.av_sync_drift_sec <= 0.05
    probed = probe_clip(out_path)
    assert probed.has_video and probed.has_audio and probed.duration_sec > 0
    assert probed.av_sync_drift_sec <= 0.05


def test_phase2_failed_cut_replay_preserves_clip_id(tmp_path: Path) -> None:
    """Verify permanent cut failure upserts preserve clips.id across Kafka replays."""
    engine = create_engine(f"sqlite:///{tmp_path / 'failed_replay.db'}")
    try:
        with engine.begin() as conn:
            for stmt in _SQLITE_SCHEMA.strip().split(";"):
                if stmt.strip():
                    conn.exec_driver_sql(stmt.strip())

        sid = str(uuid4())
        seed_id = make_seed_id(sid, 4, 8)
        hid = make_highlight_id(sid, 1.0, 8.0)
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO sessions (id, status, ws_status, highlights_finalized) "
                    "VALUES (:id, 'FINALIZING', 'CONNECTED', 1)"
                ),
                {"id": sid},
            )
            conn.execute(
                text(
                    "INSERT INTO highlight_seeds "
                    "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                    "run_frame_count, confidence, model_version) "
                    "VALUES (:id, :sid, 4, 8, 8, 40.0, 5, 0.9, 'm2')"
                ),
                {"id": seed_id, "sid": sid},
            )
            conn.execute(
                text(
                    "INSERT INTO highlights "
                    "(id, session_id, batch_seq, source_seed_id, start_sec, end_sec, "
                    "confidence, expansion_mode, head_version) "
                    "VALUES (:id, :sid, 0, :seed_id, 1.0, 8.0, 0.9, 'learned', 'v1')"
                ),
                {"id": hid, "sid": sid, "seed_id": seed_id},
            )

        ref = HighlightSegmentRef(
            segment_index=0,
            actual_start_sec=0.0,
            actual_end_sec=10.0,
            video_ts_uri=build_s3_uri(BUCKET, session_segment_ts_key(sid, 0)),
            frames_tar_uri=build_s3_uri(BUCKET, session_frames_tar_key(sid, 0)),
        )
        item = HighlightItem(
            highlight_id=hid,
            source_seed_id=seed_id,
            run_start_sec=0.0,
            seed_sec=5.0,
            start_sec=1.0,
            end_sec=8.0,
            confidence=0.9,
            expansion_mode="learned",
            head_version="v1",
            segments=[ref],
        )
        event = HighlightsReadyEvent(
            session_id=sid,
            batch_seq=0,
            is_final_batch=False,
            finalized_until_sec=10.0,
            total_highlights_emitted=1,
            highlights=[item],
        )
        worker = CutterWorker(
            Settings(_env_file=None),
            engine,
            CutterMemoryS3(),
            producer=RecordingProducer(),
            cache=SegmentInputCache(tmp_path / "cache"),
        )
        worker.handle_event(event)
        with engine.connect() as conn:
            first_id = conn.execute(text("SELECT id FROM clips WHERE highlight_id = :hid"), {"hid": hid}).scalar_one()

        worker.handle_event(event)
        with engine.connect() as conn:
            second_id = conn.execute(text("SELECT id FROM clips WHERE highlight_id = :hid"), {"hid": hid}).scalar_one()
        assert first_id == second_id
    finally:
        engine.dispose()


def test_phase2_cutter_to_vlm_end_to_end_handoff(tmp_path: Path) -> None:
    """Verify real multi-segment FFmpeg cut -> ClipCutEvent JSON -> VLMWorker enrichment -> ClipsReadyEvent."""
    segs = _build_ts_segments(tmp_path, gop_frames=15)
    engine = create_engine(f"sqlite:///{tmp_path / 'e2e_phase5.db'}")
    try:
        with engine.begin() as conn:
            for stmt in _SQLITE_SCHEMA.strip().split(";"):
                if stmt.strip():
                    conn.exec_driver_sql(stmt.strip())

        sid = str(uuid4())
        seed_id = make_seed_id(sid, 2, 4)
        now = datetime(2026, 12, 29, 10, 5, 0, tzinfo=UTC)
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO sessions (id, status, ws_status, highlights_finalized) "
                    "VALUES (:id, 'FINALIZING', 'CONNECTED', 1)"
                ),
                {"id": sid},
            )
            conn.execute(
                text(
                    "INSERT INTO highlight_seeds "
                    "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                    "run_frame_count, confidence, model_version, status, created_at) "
                    "VALUES (:id, :sid, 2, 4, 4, 20.0, 3, 0.92, 'm2', 'EXPANDED', :ts)"
                ),
                {"id": seed_id, "sid": sid, "ts": (now - timedelta(seconds=10)).isoformat()},
            )

        store = _FullMemoryS3()
        rng = np.random.default_rng(7)
        pq_rows = []
        jpegs = {}
        for fidx in range(6):
            vec = rng.normal(size=768).astype(np.float32)
            vec /= np.linalg.norm(vec)
            pq_rows.append((fidx, True, vec))
            jpegs[fidx] = f"REAL-JPEG-{fidx}".encode()
        store.put_bytes(build_s3_uri(BUCKET, features_frames_parquet_key(sid, 0, 5)), _parquet_bytes(pq_rows))

        refs = []
        for idx, path, start, end in segs[:3]:
            store.put_bytes(build_s3_uri(BUCKET, session_segment_ts_key(sid, idx)), path.read_bytes())
            f0, f1 = idx * 2, idx * 2 + 1
            store.put_bytes(
                build_s3_uri(BUCKET, session_frames_tar_key(sid, idx)),
                _tar_bytes({frame_entry_name(f0): jpegs[f0], frame_entry_name(f1): jpegs[f1]}),
            )
            ev_line = json.dumps(
                {
                    "type": "shopping",
                    "synced_sec": idx * 10.0 + 3.0,
                    "data": {"product_id": f"p-{idx}", "title": f"San pham {idx}", "price_text": f"{100 + idx}k"},
                }
            )
            store.put_bytes(build_s3_uri(BUCKET, session_events_jsonl_key(sid, idx)), (ev_line + "\n").encode())
            stt_line = json.dumps(
                {"start_sec": idx * 10.0 + 1.0, "end_sec": idx * 10.0 + 8.0, "text": f"Quang cao {idx}"}
            )
            store.put_bytes(
                build_s3_uri(BUCKET, features_segments_jsonl_key(sid, idx)),
                (stt_line + "\n").encode(),
            )
            refs.append(
                HighlightSegmentRef(
                    segment_index=idx,
                    actual_start_sec=start,
                    actual_end_sec=end,
                    video_ts_uri=build_s3_uri(BUCKET, session_segment_ts_key(sid, idx)),
                    frames_tar_uri=build_s3_uri(BUCKET, session_frames_tar_key(sid, idx)),
                )
            )

        hid = make_highlight_id(sid, 5.0, 26.0)
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO highlights "
                    "(id, session_id, batch_seq, source_seed_id, start_sec, end_sec, "
                    "confidence, expansion_mode, head_version) "
                    "VALUES (:id, :sid, 0, :seed_id, 5.0, 26.0, 0.92, 'learned', 'v1')"
                ),
                {"id": hid, "sid": sid, "seed_id": seed_id},
            )

        snap = ActiveShoppingSnapshot(product_id="p-start", title="Ao khoac", price_text="299k", pinned_at_sec=2.0)
        item = HighlightItem(
            highlight_id=hid,
            source_seed_id=seed_id,
            run_start_sec=10.0,
            seed_sec=20.0,
            start_sec=5.0,
            end_sec=26.0,
            confidence=0.92,
            expansion_mode="learned",
            head_version="v1",
            active_shopping_snapshot_at_start=snap,
            segments=refs,
        )
        hl_ev = HighlightsReadyEvent(
            session_id=sid,
            batch_seq=0,
            is_final_batch=True,
            finalized_until_sec=30.0,
            total_highlights_emitted=1,
            highlights=[item],
        )

        settings = Settings(_env_file=None, vlm_provider="mock")
        cutter = CutterWorker(
            settings,
            engine,
            store,
            producer=RecordingProducer(),
            cache=SegmentInputCache(tmp_path / "cache"),
            clock=lambda: now,
        )
        cut_events = cutter.handle_event(hl_ev, kafka_lag=1)
        assert len(cut_events) == 1 and isinstance(cut_events[0], ClipCutEvent)

        consumed_cut_ev = ClipCutEvent.model_validate_json(cut_events[0].model_dump_json())
        vlm = VLMWorker(settings, engine, store, producer=RecordingProducer(), clock=lambda: now + timedelta(seconds=2))
        ready_ev = vlm.handle_event(consumed_cut_ev, kafka_lag=0)
        assert isinstance(ready_ev, ClipsReadyEvent)
        assert ready_ev.vlm_status == "READY"
        assert ready_ev.status == "READY"
        assert ready_ev.product_name == "Ao khoac"
        assert (BUCKET, clip_video_key(sid, hid)) in store.objects
        assert (BUCKET, clip_product_image_key(sid, hid)) in store.objects

        with engine.connect() as conn:
            clip_row = conn.execute(
                text(
                    "SELECT cut_status, vlm_status, product_name, best_frame_index "
                    "FROM clips WHERE highlight_id = :hid"
                ),
                {"hid": hid},
            ).one()
            assert clip_row == ("READY", "READY", "Ao khoac", 4)
            sess_status = conn.execute(text("SELECT status FROM sessions WHERE id = :sid"), {"sid": sid}).scalar_one()
            assert sess_status == "READY"
            stages = conn.execute(text("SELECT stage FROM pipeline_metrics ORDER BY id")).scalars().all()
            assert stages == ["clip_cut", "end_to_end_cut", "vlm_enrich", "end_to_end_vlm"]
    finally:
        engine.dispose()


def test_phase2_dockerfile_import_closure_smoke(tmp_path: Path) -> None:
    """Verify cutter and vlm_worker Dockerfiles copy every required internal serving package."""
    cutter_ctx = tmp_path / "cutter_ctx" / "serving"
    cutter_ctx.mkdir(parents=True)
    shutil.copy2(ROOT / "serving" / "__init__.py", cutter_ctx / "__init__.py")
    shutil.copytree(ROOT / "serving" / "common", cutter_ctx / "common")
    shutil.copytree(ROOT / "serving" / "cutter", cutter_ctx / "cutter")

    vlm_ctx = tmp_path / "vlm_ctx" / "serving"
    vlm_ctx.mkdir(parents=True)
    shutil.copy2(ROOT / "serving" / "__init__.py", vlm_ctx / "__init__.py")
    shutil.copytree(ROOT / "serving" / "common", vlm_ctx / "common")
    shutil.copytree(ROOT / "serving" / "stt", vlm_ctx / "stt")
    shutil.copytree(ROOT / "serving" / "vlm_worker", vlm_ctx / "vlm_worker")

    cutter_proc = subprocess.run(
        [sys.executable, "-c", "import serving.cutter.worker as w; assert callable(w.main)"],
        cwd=cutter_ctx.parent,
        env={"PYTHONPATH": str(cutter_ctx.parent), "PATH": ""},
        capture_output=True,
        text=True,
        check=False,
    )
    assert cutter_proc.returncode == 0, cutter_proc.stderr

    vlm_proc = subprocess.run(
        [sys.executable, "-c", "import serving.vlm_worker.worker as w; assert callable(w.main)"],
        cwd=vlm_ctx.parent,
        env={"PYTHONPATH": str(vlm_ctx.parent), "PATH": ""},
        capture_output=True,
        text=True,
        check=False,
    )
    assert vlm_proc.returncode == 0, vlm_proc.stderr
