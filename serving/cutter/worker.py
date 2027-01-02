"""Kafka consumer worker for zero-edit multi-segment highlight cutting."""

from __future__ import annotations

import json
import logging
import os
import signal
import socket
from collections.abc import Callable
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic
from typing import Any
from uuid import UUID, uuid4

from botocore.exceptions import ClientError
from confluent_kafka import KafkaException
from pydantic import ValidationError
from sqlalchemy import Connection, Engine, Row, text

from serving.common.config import Settings, get_settings
from serving.common.db import (
    ClipCutStatus,
    ClipVlmStatus,
    DeploymentMode,
    PipelineMetricStage,
    SessionStatus,
    create_db_engine,
    insert_pipeline_metric,
    upsert_clip_cut,
)
from serving.common.events import (
    ClipCutEvent,
    ClipsReadyEvent,
    DlqClaimCheckPayload,
    HighlightItem,
    HighlightSegmentRef,
    HighlightsReadyEvent,
    PipelineDlqEvent,
    clip_cut_key,
    clips_ready_key,
    dlq_key,
)
from serving.common.kafka import create_consumer, create_producer, publish_event
from serving.common.storage import (
    build_s3_uri,
    clip_video_key,
    create_s3_client,
    features_prefix,
    parse_s3_uri,
    session_events_jsonl_key,
    validate_uuid_str,
)
from serving.common.tracing import record_trace_event

from .ffmpeg_cut import (
    DEFAULT_CUT_POLICY,
    CutResult,
    CutSubprocessPolicy,
    CutterError,
    CutTimeoutError,
    MediaProbeError,
    SegmentInputCache,
    SegmentSource,
    cut_clip_from_segments,
)

logger = logging.getLogger(__name__)
_CACHE_SWEEP_INTERVAL_SEC = 60.0
_UNKNOWN_SESSION_ID = str(UUID(int=0))

_SESSION_SQL = (
    "SELECT id, status, ws_status, duration_sec, highlights_finalized, started_at "
    "FROM sessions WHERE id = :session_id"
)
_MEDIA_SEGMENTS_SQL = text(
    "SELECT segment_index, events_jsonl_uri FROM media_segments WHERE session_id = :session_id"
)
_COVERING_SEGMENTS_SQL = text(
    """
    SELECT segment_index, actual_start_sec, actual_end_sec, video_ts_uri, frames_tar_uri
    FROM media_segments
    WHERE session_id = :session_id
      AND actual_end_sec > :start_sec
      AND actual_start_sec < :end_sec
    ORDER BY segment_index
    """
)
_SEGMENT_BY_INDEX_SQL = text(
    """
    SELECT segment_index, actual_start_sec, actual_end_sec, video_ts_uri, frames_tar_uri
    FROM media_segments
    WHERE session_id = :session_id AND segment_index = :segment_index
    """
)
_CLIP_ID_SQL = text("SELECT id FROM clips WHERE highlight_id = :highlight_id")
_SEED_CREATED_AT_SQL = text(
    """
    SELECT COALESCE(hs.created_at, h.created_at) AS anchor_at
    FROM highlights h
    LEFT JOIN highlight_seeds hs ON hs.id = h.source_seed_id
    WHERE h.id = :highlight_id
    """
)
_SEED_DIRECT_CREATED_AT_SQL = text("SELECT created_at FROM highlight_seeds WHERE id = :seed_id")
_CLIP_COUNTS_SQL = text(
    """
    SELECT
        COUNT(*) AS total_count,
        COALESCE(SUM(CASE WHEN cut_status = 'FAILED' THEN 1 ELSE 0 END), 0) AS failed_count
    FROM clips
    WHERE session_id = :session_id
    """
)
_UPSERT_CLIP_SQLITE = text(
    """
    INSERT INTO clips (
        id, session_id, highlight_id, cut_status, cut_error, clip_minio_uri, cut_mode,
        actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms,
        vlm_status, updated_at
    )
    VALUES (
        :id, :session_id, :highlight_id, :cut_status, :cut_error, :clip_minio_uri, :cut_mode,
        :actual_start_sec, :actual_end_sec, :duration_sec, :file_size_bytes, :cut_latency_ms,
        :vlm_status, :updated_at
    )
    ON CONFLICT (highlight_id) DO UPDATE SET
        cut_status = EXCLUDED.cut_status,
        cut_error = EXCLUDED.cut_error,
        clip_minio_uri = EXCLUDED.clip_minio_uri,
        cut_mode = EXCLUDED.cut_mode,
        actual_start_sec = EXCLUDED.actual_start_sec,
        actual_end_sec = EXCLUDED.actual_end_sec,
        duration_sec = EXCLUDED.duration_sec,
        file_size_bytes = EXCLUDED.file_size_bytes,
        cut_latency_ms = EXCLUDED.cut_latency_ms,
        vlm_status = EXCLUDED.vlm_status,
        updated_at = EXCLUDED.updated_at
    """
)
_UPDATE_VLM_STATUS_PG = text(
    "UPDATE clips SET vlm_status = :vlm_status, updated_at = NOW() WHERE highlight_id = :highlight_id"
)
_FINALIZE_SESSION_SQL = text(
    """
    UPDATE sessions
    SET status = :status, completed_at = :completed_at, updated_at = :updated_at
    WHERE id = :session_id AND status NOT IN ('FAILED')
    """
)


def _as_utc(value: datetime | str) -> datetime:
    parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _error_code(exc: Exception) -> str:
    if isinstance(exc, CutTimeoutError):
        return "CUT_TIMEOUT"
    if isinstance(exc, MediaProbeError):
        return "INVALID_CLIP"
    if isinstance(exc, ClientError):
        return "OBJECT_NOT_FOUND"
    return "CLIP_CUT_FAILED"


def _is_not_found_client_error(exc: ClientError) -> bool:
    code = exc.response.get("Error", {}).get("Code")
    status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in {"404", "NoSuchKey", "NotFound"} or status == 404


def _invalid_message_session_id(raw_value: bytes | None, key: bytes | None) -> str:
    try:
        data = json.loads(raw_value) if raw_value is not None else None
        if isinstance(data, dict) and isinstance(data.get("session_id"), str):
            return validate_uuid_str(data["session_id"], "session_id")
    except (ValueError, RecursionError):
        pass
    if key is not None:
        try:
            return validate_uuid_str(key.decode(), "session_id")
        except ValueError:
            pass
    return _UNKNOWN_SESSION_ID


class CutterWorker:
    """Consume finalized highlights, cut MP4 clips without filters, and emit clip-cut events."""

    CONSUMER_GROUP = "clip-cutter"

    def __init__(
        self,
        settings: Settings,
        engine: Engine,
        s3_client: Any,
        *,
        producer: Any | None = None,
        consumer: Any | None = None,
        cache: SegmentInputCache | None = None,
        cut_fn: Callable[..., CutResult] = cut_clip_from_segments,
        policy: CutSubprocessPolicy = DEFAULT_CUT_POLICY,
        deployment_mode: str | None = None,
        clock: Callable[[], datetime] | None = None,
        worker_id: str | None = None,
    ) -> None:
        self.settings = settings
        self.engine = engine
        self.s3_client = s3_client
        self._owns_producer = producer is None
        self.producer = producer
        self.consumer = consumer
        self.cache = cache if cache is not None else SegmentInputCache(
            Path(os.getenv("CUTTER_CACHE_DIR", "/tmp/cutter")),
            ttl_sec=float(os.getenv("CUTTER_CACHE_TTL_SEC", "3600")),
            max_bytes=int(os.getenv("CUTTER_CACHE_MAX_BYTES", str(4 * 1024**3))),
        )
        self._cut_fn = cut_fn
        self.policy = policy
        resolved_mode = deployment_mode if deployment_mode is not None else os.getenv(
            "DEPLOYMENT_MODE", DeploymentMode.served_ai.value,
        )
        if resolved_mode not in {DeploymentMode.served_ai.value, DeploymentMode.embedded_ai.value}:
            raise ValueError(f"unknown cutter deployment mode: {resolved_mode!r}")
        self.deployment_mode = resolved_mode
        self._clock = clock if clock is not None else (lambda: datetime.now(UTC))
        self.worker_id = worker_id or os.getenv("WORKER_ID") or f"cutter-{socket.gethostname()}-{os.getpid()}"
        self._stopping = Event()
        self._next_sweep = 0.0

    def _get_producer(self) -> Any:
        if self.producer is None:
            self.producer = create_producer(self.settings)
        return self.producer

    def _publish(self, topic: str, key: str, event: ClipCutEvent | ClipsReadyEvent | PipelineDlqEvent) -> None:
        publish_event(self._get_producer(), topic, key, event, flush=True)

    def _sweep_cache(self, protect_session_id: str | None = None) -> None:
        now = monotonic()
        if now >= self._next_sweep:
            self.cache.sweep_stale(protect_session_id=protect_session_id)
            self._next_sweep = now + _CACHE_SWEEP_INTERVAL_SEC

    def _load_session(self, conn: Connection, session_id: str, *, lock: bool = False) -> Row | None:
        clause = " FOR UPDATE" if lock and conn.dialect.name == "postgresql" else ""
        return conn.execute(text(_SESSION_SQL + clause), {"session_id": session_id}).one_or_none()

    def _load_events_uris(self, conn: Connection, session_id: str) -> dict[int, str]:
        rows = conn.execute(_MEDIA_SEGMENTS_SQL, {"session_id": session_id}).all()
        return {int(row.segment_index): str(row.events_jsonl_uri) for row in rows}

    def _load_covering_segments(
        self,
        conn: Connection,
        session_id: str,
        start_sec: float,
        end_sec: float,
    ) -> list[HighlightSegmentRef]:
        rows = conn.execute(
            _COVERING_SEGMENTS_SQL,
            {"session_id": session_id, "start_sec": start_sec, "end_sec": end_sec},
        ).mappings().all()
        refs: list[HighlightSegmentRef] = []
        for row in rows:
            video_ts_uri = row.get("video_ts_uri")
            frames_tar_uri = row.get("frames_tar_uri")
            if not video_ts_uri or not frames_tar_uri:
                continue
            refs.append(
                HighlightSegmentRef(
                    segment_index=int(row["segment_index"]),
                    actual_start_sec=float(row["actual_start_sec"]),
                    actual_end_sec=float(row["actual_end_sec"]),
                    video_ts_uri=str(video_ts_uri),
                    frames_tar_uri=str(frames_tar_uri),
                )
            )
        return refs

    def _load_trailing_safety_segment(
        self,
        conn: Connection,
        session_id: str,
        last_segment_index: int,
    ) -> HighlightSegmentRef | None:
        row = conn.execute(
            _SEGMENT_BY_INDEX_SQL,
            {"session_id": session_id, "segment_index": last_segment_index + 1},
        ).mappings().one_or_none()
        if row is None:
            return None
        video_ts_uri = row.get("video_ts_uri")
        frames_tar_uri = row.get("frames_tar_uri")
        if not video_ts_uri or not frames_tar_uri:
            return None
        return HighlightSegmentRef(
            segment_index=int(row["segment_index"]),
            actual_start_sec=float(row["actual_start_sec"]),
            actual_end_sec=float(row["actual_end_sec"]),
            video_ts_uri=str(video_ts_uri),
            frames_tar_uri=str(frames_tar_uri),
        )

    def _resolve_end_to_end_anchor(
        self,
        conn: Connection,
        highlight: HighlightItem,
        event: HighlightsReadyEvent,
        session: Row,
    ) -> datetime:
        anchor = conn.execute(_SEED_CREATED_AT_SQL, {"highlight_id": highlight.highlight_id}).scalar_one_or_none()
        if anchor is None:
            anchor = conn.execute(
                _SEED_DIRECT_CREATED_AT_SQL, {"seed_id": highlight.source_seed_id},
            ).scalar_one_or_none()
        if anchor is not None:
            return _as_utc(anchor)
        if event.emitted_at is not None:
            return _as_utc(event.emitted_at)
        return _as_utc(session.started_at)

    def _upsert_clip(
        self,
        conn: Connection,
        *,
        session_id: str,
        highlight_id: str,
        cut_status: str,
        cut_error: str | None,
        clip_minio_uri: str | None,
        cut_mode: str | None,
        actual_start_sec: float | None,
        actual_end_sec: float | None,
        duration_sec: float | None,
        file_size_bytes: int | None,
        cut_latency_ms: int | None,
        vlm_status: str,
        now: datetime,
    ) -> str:
        existing_id = conn.execute(_CLIP_ID_SQL, {"highlight_id": highlight_id}).scalar_one_or_none()
        payload = {
            "id": str(existing_id) if existing_id is not None else str(uuid4()),
            "session_id": session_id,
            "highlight_id": highlight_id,
            "cut_status": cut_status,
            "cut_error": cut_error,
            "clip_minio_uri": clip_minio_uri,
            "cut_mode": cut_mode,
            "actual_start_sec": actual_start_sec,
            "actual_end_sec": actual_end_sec,
            "duration_sec": duration_sec,
            "file_size_bytes": file_size_bytes,
            "cut_latency_ms": cut_latency_ms,
        }
        if conn.dialect.name == "postgresql":
            upsert_clip_cut(conn, payload)
            if vlm_status != ClipVlmStatus.PENDING.value or existing_id is not None:
                conn.execute(_UPDATE_VLM_STATUS_PG, {"highlight_id": highlight_id, "vlm_status": vlm_status})
        else:
            conn.execute(
                _UPSERT_CLIP_SQLITE,
                {**payload, "vlm_status": vlm_status, "updated_at": now.isoformat()},
            )
        clip_id = conn.execute(_CLIP_ID_SQL, {"highlight_id": highlight_id}).scalar_one()
        return str(clip_id)

    def _build_dlq_payload(self, session_id: str, highlight: HighlightItem) -> DlqClaimCheckPayload:
        ordered = sorted(highlight.segments, key=lambda seg: seg.segment_index)
        first = ordered[0] if ordered else None
        return DlqClaimCheckPayload(
            video_ts_uri=first.video_ts_uri if first is not None else None,
            frames_tar_uri=first.frames_tar_uri if first is not None else None,
            features_uri=build_s3_uri(self.settings.minio_bucket, features_prefix(session_id)),
            frames_tar_uris=[seg.frames_tar_uri for seg in ordered],
        )

    def _process_single_highlight(
        self,
        event: HighlightsReadyEvent,
        highlight: HighlightItem,
        session: Row,
        events_uri_by_segment: dict[int, str],
        scratch_dir: Path,
    ) -> ClipCutEvent | PipelineDlqEvent:
        session_id = event.session_id
        merged_by_index: dict[int, HighlightSegmentRef] = {
            seg.segment_index: seg for seg in highlight.segments
        }
        backfilled_segments = 0
        try:
            with self.engine.connect() as conn:
                db_covering = self._load_covering_segments(
                    conn, session_id, highlight.start_sec, highlight.end_sec,
                )
        except Exception:
            db_covering = []
        for ref in db_covering:
            if ref.segment_index not in merged_by_index:
                merged_by_index[ref.segment_index] = ref
                backfilled_segments += 1
        ordered_segs = [merged_by_index[idx] for idx in sorted(merged_by_index)]
        requested_duration = highlight.end_sec - highlight.start_sec
        trailing_margin = max(1.5, requested_duration * 0.015)
        cut_segs = list(ordered_segs)
        if ordered_segs and (ordered_segs[-1].actual_end_sec - highlight.end_sec) < trailing_margin:
            try:
                with self.engine.connect() as conn:
                    safety_seg = self._load_trailing_safety_segment(
                        conn, session_id, ordered_segs[-1].segment_index,
                    )
            except Exception:
                safety_seg = None
            if safety_seg is not None and safety_seg.segment_index not in merged_by_index:
                cut_segs.append(safety_seg)
        started_at = _as_utc(self._clock())
        queued_at = _as_utc(event.emitted_at) if event.emitted_at is not None else started_at
        try:
            if not ordered_segs:
                raise CutterError("highlight item has no covering MPEG-TS segments")
            sources: list[SegmentSource] = []
            for seg in cut_segs:
                bucket, key = parse_s3_uri(seg.video_ts_uri)
                local_path = self.cache.ensure_cached_segment(
                    self.s3_client, bucket, key, session_id, seg.segment_index,
                )
                sources.append(
                    SegmentSource(
                        segment_index=seg.segment_index,
                        local_path=local_path,
                        actual_start_sec=seg.actual_start_sec,
                        actual_end_sec=seg.actual_end_sec,
                    )
                )

            out_path = scratch_dir / f"{highlight.highlight_id}.mp4"
            cut = self._cut_fn(
                sources,
                out_path,
                highlight.start_sec,
                highlight.end_sec,
                mode=self.settings.clip_cut_mode,
                max_keyframe_snap_sec=self.settings.clip_max_keyframe_snap_sec,
                max_av_sync_drift_sec=self.settings.clip_max_av_sync_drift_sec,
                policy=self.policy,
            )

            out_bucket = self.settings.minio_bucket
            out_key = clip_video_key(session_id, highlight.highlight_id)
            self.s3_client.upload_file(
                str(cut.output_path), out_bucket, out_key, ExtraArgs={"ContentType": "video/mp4"},
            )
            clip_uri = build_s3_uri(out_bucket, out_key)
            now = _as_utc(self._clock())

            with self.engine.begin() as conn:
                clip_id = self._upsert_clip(
                    conn,
                    session_id=session_id,
                    highlight_id=highlight.highlight_id,
                    cut_status=ClipCutStatus.READY.value,
                    cut_error=None,
                    clip_minio_uri=clip_uri,
                    cut_mode=cut.cut_mode,
                    actual_start_sec=cut.actual_start_sec,
                    actual_end_sec=cut.actual_end_sec,
                    duration_sec=cut.duration_sec,
                    file_size_bytes=cut.file_size_bytes,
                    cut_latency_ms=cut.cut_latency_ms,
                    vlm_status=ClipVlmStatus.PENDING.value,
                    now=now,
                )
                anchor = self._resolve_end_to_end_anchor(conn, highlight, event, session)
                e2e_ms = max(0, round((now - anchor).total_seconds() * 1000))
                insert_pipeline_metric(
                    conn,
                    {
                        "session_id": session_id,
                        "stage": PipelineMetricStage.clip_cut.value,
                        "deployment_mode": self.deployment_mode,
                        "duration_ms": cut.cut_latency_ms,
                        "kafka_lag": self._current_kafka_lag,
                        "items_processed": 1,
                    },
                )
                insert_pipeline_metric(
                    conn,
                    {
                        "session_id": session_id,
                        "stage": PipelineMetricStage.end_to_end_cut.value,
                        "deployment_mode": self.deployment_mode,
                        "duration_ms": e2e_ms,
                        "kafka_lag": self._current_kafka_lag,
                        "items_processed": 1,
                    },
                )
                record_trace_event(
                    conn,
                    session_id=session_id,
                    entity_type="clip",
                    entity_id=clip_id,
                    stage=PipelineMetricStage.clip_cut.value,
                    service_name="cutter",
                    worker_id=self.worker_id,
                    status="SUCCEEDED",
                    queued_at=queued_at,
                    started_at=started_at,
                    finished_at=now,
                    processing_ms=cut.cut_latency_ms,
                    retry_count=int(getattr(cut, "retry_count", 0) or 0),
                    metadata_json={
                        "clip_id": clip_id,
                        "highlight_id": highlight.highlight_id,
                        "cut_mode": cut.cut_mode,
                        "duration_sec": cut.duration_sec,
                        "file_size_bytes": cut.file_size_bytes,
                        "keyframe_drift_sec": cut.keyframe_drift_sec,
                        "av_sync_drift_sec": float(getattr(cut, "av_sync_drift_sec", 0.0) or 0.0),
                        **({"backfilled_segments": backfilled_segments} if backfilled_segments > 0 else {}),
                    },
                )

            events_uris: list[str] = []
            for seg in ordered_segs:
                ev_uri = events_uri_by_segment.get(seg.segment_index)
                if ev_uri is None:
                    seg_bucket, _ = parse_s3_uri(seg.video_ts_uri)
                    ev_uri = build_s3_uri(seg_bucket, session_events_jsonl_key(session_id, seg.segment_index))
                events_uris.append(ev_uri)

            clip_cut_event = ClipCutEvent(
                session_id=session_id,
                clip_id=clip_id,
                highlight_id=highlight.highlight_id,
                batch_seq=event.batch_seq,
                is_final_batch=event.is_final_batch,
                start_sec=highlight.start_sec,
                end_sec=highlight.end_sec,
                seed_sec=highlight.seed_sec,
                clip_minio_uri=clip_uri,
                features_uri=build_s3_uri(self.settings.minio_bucket, features_prefix(session_id)),
                active_shopping_snapshot_at_start=highlight.active_shopping_snapshot_at_start,
                frames_tar_uris=[seg.frames_tar_uri for seg in ordered_segs],
                events_jsonl_uris=events_uris,
            )
            self._publish(self.settings.kafka_topic_clips_cut, clip_cut_key(clip_id), clip_cut_event)
            return clip_cut_event
        except (CutterError, ClientError, ValueError) as exc:
            if isinstance(exc, ClientError) and not _is_not_found_client_error(exc):
                raise
            code = _error_code(exc)
            message = str(exc).strip() or code
            now = _as_utc(self._clock())
            with self.engine.begin() as conn:
                clip_id = self._upsert_clip(
                    conn,
                    session_id=session_id,
                    highlight_id=highlight.highlight_id,
                    cut_status=ClipCutStatus.FAILED.value,
                    cut_error=message,
                    clip_minio_uri=None,
                    cut_mode=None,
                    actual_start_sec=None,
                    actual_end_sec=None,
                    duration_sec=None,
                    file_size_bytes=None,
                    cut_latency_ms=None,
                    vlm_status=ClipVlmStatus.FAILED.value,
                    now=now,
                )
                record_trace_event(
                    conn,
                    session_id=session_id,
                    entity_type="clip",
                    entity_id=clip_id,
                    stage=PipelineMetricStage.clip_cut.value,
                    service_name="cutter",
                    worker_id=self.worker_id,
                    status="FAILED",
                    queued_at=queued_at,
                    started_at=started_at,
                    finished_at=now,
                    retry_count=0,
                    metadata_json={
                        "clip_id": clip_id,
                        "highlight_id": highlight.highlight_id,
                        "error_code": code,
                    },
                    error_message=exc,
                )
            dlq_event = PipelineDlqEvent(
                session_id=session_id,
                stage=PipelineMetricStage.clip_cut.value,
                error_code=code,
                error_message=message,
                original_payload=self._build_dlq_payload(session_id, highlight),
            )
            self._publish(self.settings.kafka_topic_dlq, dlq_key(session_id), dlq_event)
            return dlq_event

    def _finalize_session_if_complete(self, event: HighlightsReadyEvent) -> ClipsReadyEvent | None:
        now = _as_utc(self._clock())
        with self.engine.begin() as conn:
            session = self._load_session(conn, event.session_id, lock=True)
            if session is None:
                return None
            counts = conn.execute(_CLIP_COUNTS_SQL, {"session_id": event.session_id}).one()
            total_count = int(counts.total_count or 0)
            failed_count = int(counts.failed_count or 0)
            if total_count != event.total_highlights_emitted:
                logger.warning(
                    "Session %s final batch count mismatch: expected %d clips, found %d",
                    event.session_id, event.total_highlights_emitted, total_count,
                )
                return None

            target_status = (
                SessionStatus.PARTIAL.value
                if session.ws_status == "DEGRADED" or failed_count > 0
                else SessionStatus.READY.value
            )
            timestamp_val: Any = now if conn.dialect.name == "postgresql" else now.isoformat()
            conn.execute(
                _FINALIZE_SESSION_SQL,
                {
                    "session_id": event.session_id,
                    "status": target_status,
                    "completed_at": timestamp_val,
                    "updated_at": timestamp_val,
                },
            )

        self.cache.cleanup_session(event.session_id)

        if event.total_highlights_emitted == 0 or total_count == 0:
            tombstone = ClipsReadyEvent(
                session_id=event.session_id,
                clip_id=None,
                highlight_id=None,
                batch_seq=event.batch_seq,
                is_final_batch=True,
                status="READY",
                vlm_status=None,
                clip_count=0,
            )
            self._publish(self.settings.kafka_topic_clips_ready, clips_ready_key(event.session_id), tombstone)
            return tombstone
        return None

    def handle_event(
        self,
        event: HighlightsReadyEvent,
        *,
        kafka_lag: int | None = None,
    ) -> list[ClipCutEvent | ClipsReadyEvent | PipelineDlqEvent]:
        """Cut all highlights in the batch, emit per-clip outcomes, and finalize when complete."""
        self._current_kafka_lag = kafka_lag
        self._sweep_cache(protect_session_id=event.session_id)

        with self.engine.connect() as conn:
            session = self._load_session(conn, event.session_id)
            if session is None:
                dlq_event = PipelineDlqEvent(
                    session_id=event.session_id,
                    stage=PipelineMetricStage.clip_cut.value,
                    error_code="UNKNOWN_SESSION",
                    error_message="highlight batch refers to an unknown session",
                    original_payload=DlqClaimCheckPayload(
                        features_uri=build_s3_uri(self.settings.minio_bucket, features_prefix(event.session_id)),
                    ),
                )
                self._publish(self.settings.kafka_topic_dlq, dlq_key(event.session_id), dlq_event)
                return [dlq_event]
            events_uri_by_segment = self._load_events_uris(conn, event.session_id)

        emitted: list[ClipCutEvent | ClipsReadyEvent | PipelineDlqEvent] = []
        with TemporaryDirectory(prefix="cutter-batch-") as scratch:
            scratch_dir = Path(scratch)
            for highlight in event.highlights:
                emitted.append(
                    self._process_single_highlight(
                        event, highlight, session, events_uri_by_segment, scratch_dir,
                    )
                )

        if event.is_final_batch:
            tombstone = self._finalize_session_if_complete(event)
            if tombstone is not None:
                emitted.append(tombstone)

        return emitted

    def stop(self) -> None:
        """Request graceful termination of the polling loop."""
        self._stopping.set()

    def run_forever(self, *, max_messages: int | None = None) -> None:
        """Poll ``livestream.highlights.ready`` and commit offsets only after processing."""
        if self.consumer is None:
            consumer = create_consumer(
                self.settings, self.CONSUMER_GROUP, [self.settings.kafka_topic_highlights_ready],
            )
        else:
            consumer = self.consumer
            if not consumer.assignment():
                consumer.subscribe([self.settings.kafka_topic_highlights_ready])

        processed = 0
        try:
            while not self._stopping.is_set():
                if max_messages is not None and processed >= max_messages:
                    break
                self._sweep_cache()
                message = consumer.poll(0.25)
                if message is None:
                    if max_messages is not None:
                        break
                    continue
                if message.error() is not None:
                    raise KafkaException(message.error())
                try:
                    event = HighlightsReadyEvent.model_validate_json(message.value())
                except ValidationError:
                    sid = _invalid_message_session_id(message.value(), message.key())
                    dlq_event = PipelineDlqEvent(
                        session_id=sid,
                        stage=PipelineMetricStage.clip_cut.value,
                        error_code="INVALID_HIGHLIGHTS_EVENT",
                        error_message="invalid highlights.ready payload",
                    )
                    self._publish(self.settings.kafka_topic_dlq, dlq_key(sid), dlq_event)
                else:
                    self.handle_event(event)
                consumer.commit(message=message, asynchronous=False)
                processed += 1
        finally:
            consumer.close()
            if self._owns_producer and self.producer is not None:
                self.producer.flush(15.0)


def main() -> None:
    """Run the zero-edit cutter worker with configured production dependencies."""
    settings = get_settings()
    logging.basicConfig(level=settings.log_level)
    with ExitStack() as cleanup:
        engine = create_db_engine(settings)
        cleanup.callback(engine.dispose)
        store = create_s3_client(settings, public=False)
        cleanup.callback(store.close)
        worker = CutterWorker(settings, engine, store)

        def stop(_signal: int, _frame: object) -> None:
            worker.stop()

        signal.signal(signal.SIGINT, stop)
        signal.signal(signal.SIGTERM, stop)
        worker.run_forever()


if __name__ == "__main__":
    main()
