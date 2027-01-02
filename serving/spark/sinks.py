"""Transactional v2 persistence followed by acknowledged claim-check publication."""

from __future__ import annotations

import io
import json
import logging
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from datetime import UTC, datetime
from functools import lru_cache
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy import Connection, Engine, create_engine, text

from serving.common.config import Settings
from serving.common.db import (
    SPARK_CHECKPOINT_LAG_SETTING_KEY,
    create_db_engine,
    insert_pipeline_metric,
    upsert_highlight,
    upsert_highlight_seed,
    upsert_media_segment,
    upsert_system_setting,
    upsert_timeline_frame_5s,
)
from serving.common.events import (
    HighlightItem,
    HighlightsReadyEvent,
    MediaSegmentEvent,
    PipelineDlqEvent,
    dlq_key,
    frames_ready_key,
    highlight_seed_key,
    highlights_ready_key,
)
from serving.common.kafka import create_producer, publish_event
from serving.common.storage import (
    analytics_metrics_key,
    create_s3_client,
    features_prefix,
    session_transcript_jsonl_key,
)
from serving.common.tracing import record_trace_event
from serving.model_service.encoders import read_object

from .interval_decoder import ResolvedSeedDecision, StatefulStepOutput

if TYPE_CHECKING:
    from .feature_fanout import FanoutBatchResult

logger = logging.getLogger(__name__)

_LOCK_SESSION = text("SELECT id FROM sessions WHERE id = :session_id FOR UPDATE")
_LOCK_SESSION_SQLITE = text("SELECT id FROM sessions WHERE id = :session_id")


def _is_sqlite(conn: Connection) -> bool:
    dialect_obj = getattr(conn, "dialect", None)
    return getattr(dialect_obj, "name", None) == "sqlite"


def _lock_session_sql(conn: Connection):
    return _LOCK_SESSION_SQLITE if _is_sqlite(conn) else _LOCK_SESSION
_PROGRESS = text("""
UPDATE sessions SET
    processed_segments = GREATEST(processed_segments, (
        SELECT COUNT(*) FROM media_segments WHERE session_id = :session_id AND status = 'SCORED'
    )),
    processed_minutes = GREATEST(processed_minutes, :processed_minutes),
    status = CASE WHEN status = 'RECORDING' THEN 'STREAMING' ELSE status END,
    updated_at = NOW()
WHERE id = :session_id
""")
_FINALIZE = text("""
UPDATE sessions SET highlights_finalized = TRUE,
    expected_clips = GREATEST(COALESCE(expected_clips, 0), :expected_clips),
    duration_sec = :duration_sec,
    status = CASE WHEN status IN ('RECORDING', 'STREAMING') THEN :status ELSE status END,
    updated_at = NOW()
WHERE id = :session_id
""")
_LOAD_RESOLVED_SEED = text("""
SELECT
    s.id AS seed_id,
    s.status AS seed_status,
    s.run_start_frame AS run_start_frame,
    s.seed_sec AS seed_sec,
    h.id AS highlight_id,
    h.batch_seq AS batch_seq,
    h.source_seed_id AS source_seed_id,
    h.start_sec AS start_sec,
    h.end_sec AS end_sec,
    h.confidence AS confidence,
    h.expansion_mode AS expansion_mode,
    h.head_version AS head_version,
    h.metadata AS metadata
FROM highlight_seeds s
LEFT JOIN highlights h
    ON h.session_id = s.session_id AND h.source_seed_id = s.id
WHERE s.session_id = :session_id AND s.id = :seed_id
ORDER BY h.created_at ASC NULLS LAST, h.id ASC NULLS LAST
LIMIT 1
""")
_LOAD_SESSION_RESOLVED_SEEDS = text("""
SELECT
    s.id AS seed_id,
    s.status AS seed_status,
    s.run_start_frame AS run_start_frame,
    s.seed_sec AS seed_sec,
    h.id AS highlight_id,
    h.batch_seq AS batch_seq,
    h.source_seed_id AS source_seed_id,
    h.start_sec AS start_sec,
    h.end_sec AS end_sec,
    h.confidence AS confidence,
    h.expansion_mode AS expansion_mode,
    h.head_version AS head_version,
    h.metadata AS metadata
FROM highlight_seeds s
LEFT JOIN highlights h
    ON h.session_id = s.session_id AND h.source_seed_id = s.id
WHERE s.session_id = :session_id
ORDER BY h.created_at ASC NULLS LAST, h.id ASC NULLS LAST
""")


def _highlight_from_row(row: Mapping[str, Any]) -> HighlightItem:
    raw_meta = row.get("metadata")
    if isinstance(raw_meta, str):
        meta = json.loads(raw_meta) if raw_meta else {}
    elif isinstance(raw_meta, Mapping):
        meta = dict(raw_meta)
    else:
        meta = {}
    payload: dict[str, Any] = {
        **meta,
        "highlight_id": str(meta.get("highlight_id") or row["highlight_id"]),
        "source_seed_id": str(meta.get("source_seed_id") or row.get("source_seed_id") or row["seed_id"]),
        "start_sec": float(row["start_sec"]),
        "end_sec": float(row["end_sec"]),
        "confidence": float(row["confidence"]),
        "expansion_mode": str(row["expansion_mode"]),
        "head_version": str(row["head_version"]),
    }
    if "run_start_sec" not in payload and row.get("run_start_frame") is not None:
        payload["run_start_sec"] = float(row["run_start_frame"]) * 5.0
    if "seed_sec" not in payload and row.get("seed_sec") is not None:
        payload["seed_sec"] = float(row["seed_sec"])
    return HighlightItem.model_validate(payload)


def _decision_from_row(row: Mapping[str, Any]) -> ResolvedSeedDecision | None:
    if row.get("highlight_id") is not None:
        batch_seq = row.get("batch_seq")
        return ResolvedSeedDecision(
            status="EXPANDED",
            highlight=_highlight_from_row(row),
            batch_seq=int(batch_seq) if batch_seq is not None else None,
        )
    status = row.get("seed_status")
    if status in {"SKIPPED_COVERED", "DROPPED_SHORT"}:
        return ResolvedSeedDecision(status=str(status))
    return None


def _load_session_resolved_seeds(conn: Connection, session_id: str) -> dict[str, ResolvedSeedDecision]:
    rows = conn.execute(_LOAD_SESSION_RESOLVED_SEEDS, {"session_id": session_id}).mappings().all()
    if not isinstance(rows, Sequence):
        return {}
    decisions: dict[str, ResolvedSeedDecision] = {}
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        seed_id = str(row["seed_id"])
        if seed_id in decisions:
            continue
        decision = _decision_from_row(row)
        if decision is not None:
            decisions[seed_id] = decision
    return decisions


@lru_cache(maxsize=4)
def worker_db_engine(postgres_dsn: str) -> Engine:
    """Keep one pooled SQLAlchemy engine per worker process for seed lookups."""
    return create_engine(postgres_dsn, pool_pre_ping=True)


def load_resolved_seed_decision_from_engine(
    engine: Engine, session_id: str, seed_id: str,
) -> ResolvedSeedDecision | None:
    """Read durable first-writer seed resolution from PostgreSQL for crash recovery."""
    with engine.connect() as conn:
        row = conn.execute(_LOAD_RESOLVED_SEED, {"session_id": session_id, "seed_id": seed_id}).mappings().one_or_none()
    if not isinstance(row, Mapping):
        return None
    return _decision_from_row(row)


class SparkSinkWriter:
    """Persist idempotent rows before publishing any dependent downstream events."""

    def __init__(
        self, settings: Settings, *, engine: Engine | None = None, s3_client: Any | None = None,
        producer: Any | None = None, deployment_mode: str = "served_ai",
    ) -> None:
        self.settings = settings
        self.engine = engine if engine is not None else create_db_engine(settings)
        self.s3_client = s3_client if s3_client is not None else create_s3_client(settings)
        self.producer = producer if producer is not None else create_producer(settings)
        self.deployment_mode = deployment_mode

    def _metric_payload(self, metric: dict[str, Any], session_id: str | None) -> dict[str, Any]:
        return {"session_id": session_id, "deployment_mode": self.deployment_mode, "kafka_lag": None,
                "items_processed": 1, **metric}

    def _archive_metrics(self, metrics: list[dict[str, Any]]) -> None:
        if not metrics:
            return
        now = datetime.now(UTC)
        schema = pa.schema([
            ("session_id", pa.string()), ("deployment_mode", pa.string()), ("stage", pa.string()),
            ("duration_ms", pa.int64()), ("kafka_lag", pa.int64()), ("items_processed", pa.int64()),
            ("recorded_at", pa.timestamp("us", tz="UTC")),
        ])
        payload = io.BytesIO()
        pq.write_table(pa.Table.from_pylist([{**metric, "recorded_at": now} for metric in metrics], schema=schema),
                       payload)
        try:
            self.s3_client.put_object(
                Bucket=self.settings.minio_bucket, Key=analytics_metrics_key(now.date(), f"{uuid4()}.parquet"),
                Body=payload.getvalue(), ContentType="application/vnd.apache.parquet",
            )
        except (ClientError, BotoCoreError, OSError) as exc:
            logger.warning("Skipping analytics metric archive due to storage error (%s)", type(exc).__name__)

    def _consolidate_transcript(self, session_id: str) -> None:
        bucket = self.settings.minio_bucket
        prefix = features_prefix(session_id) + "segments_"
        keys: list[str] = []
        if callable(getattr(self.s3_client, "get_paginator", None)):
            pages = self.s3_client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        else:
            pages = []
            token: str | None = None
            while True:
                kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
                if token is not None:
                    kwargs["ContinuationToken"] = token
                page = self.s3_client.list_objects_v2(**kwargs)
                pages.append(page)
                if not page.get("IsTruncated"):
                    break
                token = page.get("NextContinuationToken")
                if not token:
                    break
        for page in pages:
            keys.extend(item["Key"] for item in page.get("Contents", []) if item["Key"].endswith(".jsonl"))
        transcript = b"".join(read_object(self.s3_client, bucket, key) for key in sorted(keys))
        try:
            self.s3_client.put_object(
                Bucket=bucket, Key=session_transcript_jsonl_key(session_id), Body=transcript,
                ContentType="application/x-ndjson", IfNoneMatch="*",
            )
        except ClientError as error:
            if error.response.get("Error", {}).get("Code") not in {"412", "PreconditionFailed"}:
                raise

    def load_resolved_seed_decision(self, session_id: str, seed_id: str) -> ResolvedSeedDecision | None:
        """Load the durable terminal decision for a seed from PostgreSQL if already committed."""
        return load_resolved_seed_decision_from_engine(self.engine, session_id, seed_id)

    def write_step_output(self, output: StatefulStepOutput) -> None:
        """Write seeds before highlight foreign keys, then publish in pipeline order."""
        metrics = [self._metric_payload(metric, output.session_id) for metric in output.metrics]
        events_to_publish: list[HighlightsReadyEvent] = []
        with self.engine.begin() as conn:
            conn.execute(
                _lock_session_sql(conn),
                {"session_id": output.session_id},
            )
            for frame in output.timeline_frames:
                upsert_timeline_frame_5s(conn, asdict(frame))
            existing_decisions = (
                _load_session_resolved_seeds(conn, output.session_id)
                if (output.seed_updates or output.highlights_ready_events)
                else {}
            )
            for update in output.seed_updates:
                if update.seed_id in existing_decisions:
                    continue
                row = asdict(update)
                row["id"] = row.pop("seed_id")
                upsert_highlight_seed(conn, row)
            for event in output.highlights_ready_events:
                if not event.highlights:
                    events_to_publish.append(event)
                    continue
                published_items: list[HighlightItem] = []
                event_batch_seq = event.batch_seq
                for item in event.highlights:
                    decision = existing_decisions.get(item.source_seed_id)
                    if decision is not None:
                        if decision.status == "EXPANDED" and decision.highlight is not None:
                            published_items.append(decision.highlight)
                            if decision.batch_seq is not None and len(event.highlights) == 1:
                                event_batch_seq = decision.batch_seq
                        continue
                    upsert_highlight(conn, {
                        "id": item.highlight_id, "session_id": output.session_id, "batch_seq": event.batch_seq,
                        "source_seed_id": item.source_seed_id, "start_sec": item.start_sec, "end_sec": item.end_sec,
                        "confidence": item.confidence, "expansion_mode": item.expansion_mode,
                        "head_version": item.head_version, "metadata": item.model_dump(mode="json"),
                    })
                    existing_decisions[item.source_seed_id] = ResolvedSeedDecision(
                        status="EXPANDED", highlight=item, batch_seq=event.batch_seq,
                    )
                    published_items.append(item)
                if published_items or event.is_final_batch:
                    events_to_publish.append(event.model_copy(update={
                        "batch_seq": event_batch_seq,
                        "highlights": published_items,
                    }))
            for index in sorted({frame.segment_index for frame in output.timeline_frames}):
                conn.execute(text("""
                    UPDATE media_segments SET status = 'SCORED', updated_at = NOW()
                    WHERE session_id = :session_id AND segment_index = :segment_index
                """), {"session_id": output.session_id, "segment_index": index})
            conn.execute(_PROGRESS, {"session_id": output.session_id, "processed_minutes": output.processed_minutes})
            if output.is_finalized:
                conn.execute(_FINALIZE, {"session_id": output.session_id, "expected_clips": output.expected_clips,
                                         "duration_sec": output.duration_sec, "status": "FINALIZING"})
            for metric in metrics:
                insert_pipeline_metric(conn, metric)
            for trace in getattr(output, "trace_events", ()):
                record_trace_event(conn, **trace)
        self._archive_metrics(metrics)
        if output.is_finalized:
            self._consolidate_transcript(output.session_id)
        for seed in output.seed_events:
            publish_event(self.producer, self.settings.kafka_topic_highlights_seeds,
                          highlight_seed_key(output.session_id), seed, flush=True)
        for event in events_to_publish:
            publish_event(self.producer, self.settings.kafka_topic_highlights_ready,
                          highlights_ready_key(output.session_id), event, flush=True)
        for event in output.dlq_events:
            self.publish_dlq(event)

    def write_fanout_result(self, result: FanoutBatchResult, *, segment_event: MediaSegmentEvent) -> None:
        """Persist the segment and both modality metrics before publishing completion."""
        event = segment_event
        metrics = [self._metric_payload({"stage": metric.stage, "duration_ms": metric.duration_ms,
                                        "items_processed": metric.items_processed}, event.session_id)
                   for metric in result.metrics]
        by_modality = {item.modality: item for item in result.frames_ready_events}
        with self.engine.begin() as conn:
            conn.execute(
                _lock_session_sql(conn),
                {"session_id": event.session_id},
            )
            previous = conn.execute(text(
                "SELECT status FROM media_segments WHERE session_id = :session_id AND segment_index = :segment_index"
            ), {"session_id": event.session_id, "segment_index": event.segment_index}).scalar_one_or_none()
            upsert_media_segment(conn, {
                **event.model_dump(include={
                    "session_id", "segment_index", "actual_start_sec", "actual_end_sec", "audio_overlap_sec",
                    "is_final_segment", "video_ts_uri", "audio_flac_uri", "frames_tar_uri", "events_jsonl_uri",
                }),
                "status": "SCORED" if previous == "SCORED" else "FEATURES_READY",
                "stt_latency_ms": by_modality["stt"].latency_ms,
                "encode_latency_ms": by_modality["encode"].latency_ms,
                "error_message": "feature extraction degraded" if result.dlq_events else None,
            })
            for metric in metrics:
                insert_pipeline_metric(conn, metric)
            for trace in getattr(result, "trace_events", ()):
                record_trace_event(conn, **trace)
        self._archive_metrics(metrics)
        for dead in result.dlq_events:
            self.publish_dlq(dead)
        for ready in result.frames_ready_events:
            publish_event(self.producer, self.settings.kafka_topic_frames_ready, frames_ready_key(event.session_id),
                          ready, flush=True)

    def record_microbatch_metric(
        self,
        *,
        duration_ms: int,
        kafka_lag: int | None,
        items_processed: int,
        session_id: str | None = None,
        checkpoint_lag_payload: Mapping[str, Any] | None = None,
    ) -> None:
        """Persist the Spark stage using the same ten-stage metric contract."""
        has_work = items_processed > 0
        if not has_work and checkpoint_lag_payload is None:
            return
        metric = self._metric_payload({"stage": "spark_microbatch", "duration_ms": duration_ms,
                                       "kafka_lag": kafka_lag, "items_processed": items_processed}, session_id)
        with self.engine.begin() as conn:
            if has_work:
                insert_pipeline_metric(conn, metric)
            if checkpoint_lag_payload is not None:
                upsert_system_setting(conn, SPARK_CHECKPOINT_LAG_SETTING_KEY, dict(checkpoint_lag_payload))
        if has_work:
            self._archive_metrics([metric])

    def publish_dlq(self, event: PipelineDlqEvent) -> None:
        """Publish only the validated claim-check DLQ DTO."""
        publish_event(self.producer, self.settings.kafka_topic_dlq, dlq_key(event.session_id), event, flush=True)


def process_stateful_microbatch(
    outputs: Sequence[StatefulStepOutput],
    *,
    sink: SparkSinkWriter,
    batch_id: int = 0,
    duration_ms: int | None = None,
    kafka_lag: int | None = None,
    checkpoint_lag_payload: Mapping[str, Any] | None = None,
) -> int:
    """Write every state output and exactly one aggregate metric for the micro-batch."""
    count = 0
    for output in outputs:
        sink.write_step_output(output)
        count += len(output.timeline_frames) + len(output.seed_events) + len(output.highlights_ready_events)
    sink.record_microbatch_metric(
        duration_ms=duration_ms or 0,
        kafka_lag=kafka_lag,
        items_processed=count,
        checkpoint_lag_payload=checkpoint_lag_payload,
    )
    return count
