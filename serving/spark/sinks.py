"""Transactional v2 persistence followed by acknowledged claim-check publication."""

from __future__ import annotations

import io
from collections.abc import Sequence
from dataclasses import asdict
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from sqlalchemy import Engine, text

from serving.common.config import Settings
from serving.common.db import (
    create_db_engine,
    insert_pipeline_metric,
    upsert_highlight,
    upsert_highlight_seed,
    upsert_media_segment,
    upsert_timeline_frame_5s,
)
from serving.common.events import (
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
from serving.model_service.encoders import read_object

from .interval_decoder import StatefulStepOutput

if TYPE_CHECKING:
    from .feature_fanout import FanoutBatchResult

_LOCK_SESSION = text("SELECT id FROM sessions WHERE id = :session_id FOR UPDATE")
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
        self.s3_client.put_object(
            Bucket=self.settings.minio_bucket, Key=analytics_metrics_key(now.date(), f"{uuid4()}.parquet"),
            Body=payload.getvalue(), ContentType="application/vnd.apache.parquet",
        )

    def _consolidate_transcript(self, session_id: str) -> None:
        bucket = self.settings.minio_bucket
        prefix = features_prefix(session_id) + "segments_"
        keys = []
        for page in self.s3_client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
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

    def write_step_output(self, output: StatefulStepOutput) -> None:
        """Write seeds before highlight foreign keys, then publish in pipeline order."""
        metrics = [self._metric_payload(metric, output.session_id) for metric in output.metrics]
        with self.engine.begin() as conn:
            conn.execute(_LOCK_SESSION, {"session_id": output.session_id})
            for frame in output.timeline_frames:
                upsert_timeline_frame_5s(conn, asdict(frame))
            for update in output.seed_updates:
                row = asdict(update)
                row["id"] = row.pop("seed_id")
                upsert_highlight_seed(conn, row)
            for event in output.highlights_ready_events:
                for item in event.highlights:
                    upsert_highlight(conn, {
                        "id": item.highlight_id, "session_id": output.session_id, "batch_seq": event.batch_seq,
                        "source_seed_id": item.source_seed_id, "start_sec": item.start_sec, "end_sec": item.end_sec,
                        "confidence": item.confidence, "expansion_mode": item.expansion_mode,
                        "head_version": item.head_version, "metadata": item.model_dump(mode="json"),
                    })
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
        self._archive_metrics(metrics)
        if output.is_finalized:
            self._consolidate_transcript(output.session_id)
        for seed in output.seed_events:
            publish_event(self.producer, self.settings.kafka_topic_highlights_seeds,
                          highlight_seed_key(output.session_id), seed, flush=True)
        for event in output.highlights_ready_events:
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
            conn.execute(_LOCK_SESSION, {"session_id": event.session_id})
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
        self._archive_metrics(metrics)
        for dead in result.dlq_events:
            self.publish_dlq(dead)
        for ready in result.frames_ready_events:
            publish_event(self.producer, self.settings.kafka_topic_frames_ready, frames_ready_key(event.session_id),
                          ready, flush=True)

    def record_microbatch_metric(
        self, *, duration_ms: int, kafka_lag: int | None, items_processed: int, session_id: str | None = None,
    ) -> None:
        """Persist the Spark stage using the same ten-stage metric contract."""
        metric = self._metric_payload({"stage": "spark_microbatch", "duration_ms": duration_ms,
                                       "kafka_lag": kafka_lag, "items_processed": items_processed}, session_id)
        with self.engine.begin() as conn:
            insert_pipeline_metric(conn, metric)
        self._archive_metrics([metric])

    def publish_dlq(self, event: PipelineDlqEvent) -> None:
        """Publish only the validated claim-check DLQ DTO."""
        publish_event(self.producer, self.settings.kafka_topic_dlq, dlq_key(event.session_id), event, flush=True)


def process_stateful_microbatch(
    outputs: Sequence[StatefulStepOutput], *, sink: SparkSinkWriter, batch_id: int = 0,
    duration_ms: int | None = None, kafka_lag: int | None = None,
) -> int:
    """Write every state output and exactly one aggregate metric for the micro-batch."""
    count = 0
    for output in outputs:
        sink.write_step_output(output)
        count += len(output.timeline_frames) + len(output.seed_events) + len(output.highlights_ready_events)
    sink.record_microbatch_metric(duration_ms=duration_ms or 0, kafka_lag=kafka_lag, items_processed=count)
    return count
