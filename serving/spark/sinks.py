"""Persist committed stream outputs and publish downstream claim-check events."""

from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import uuid4

from sqlalchemy import Connection, Engine, bindparam, text

from serving.common.config import Settings
from serving.common.db import (
    create_db_engine,
    insert_pipeline_metric,
    upsert_highlight,
    upsert_transcript_segment,
    upsert_video_chunk,
)
from serving.common.events import (
    HighlightItem,
    HighlightsReadyEvent,
    PipelineDlqEvent,
    dlq_key,
    highlights_ready_key,
)
from serving.common.kafka import create_producer, publish_event
from serving.common.storage import analytics_metrics_key, create_s3_client, transcript_jsonl_key, transcript_parquet_key

from .interval_decoder import CHUNK_OVERLAP_ERROR_CODE
from .transcript_merger import GlobalTranscriptSegment, to_transcript_jsonl_line

Record = Mapping[str, Any]

_JOB = text("SELECT video_minio_uri FROM jobs WHERE id = :job_id FOR UPDATE")
_CHUNKS = text("""
    SELECT chunk_index, chunk_start_sec, chunk_end_sec, overlap_sec, audio_minio_uri,
           status, stt_latency_ms, error_message
    FROM video_chunks WHERE job_id = :job_id ORDER BY chunk_index
""")
_CHUNK_STATUSES = text("""
    SELECT chunk_index, status FROM video_chunks
    WHERE job_id = :job_id AND chunk_index IN :indices
""").bindparams(bindparam("indices", expanding=True))
_SEGMENTS = text("""
    SELECT chunk_index, segment_index, start_sec, end_sec, text, confidence
    FROM transcript_segments WHERE job_id = :job_id ORDER BY segment_index
""")
_UPDATE_PROGRESS = text("""
    UPDATE jobs SET processed_chunks = (
        SELECT COUNT(*) FROM video_chunks WHERE job_id = :job_id AND status <> 'PENDING'
    ), updated_at = NOW() WHERE id = :job_id
""")
_FINISH = text("""
    UPDATE jobs SET highlights_finalized = TRUE, expected_clips = :expected_clips,
        status = CASE WHEN status IN ('UPLOADED', 'CHUNKING', 'STREAMING') THEN 'CUTTING' ELSE status END,
        updated_at = NOW() WHERE id = :job_id AND NOT highlights_finalized
""")
_CLASSIFY = text("""
    UPDATE video_chunks SET status = 'CLASSIFIED', updated_at = NOW()
    WHERE job_id = :job_id AND chunk_index = :chunk_index AND status = 'TRANSCRIBED'
""")
_FAIL_MODEL = text("""
    UPDATE video_chunks SET status = 'FAILED', error_message = :error_message, updated_at = NOW()
    WHERE job_id = :job_id AND chunk_index = :chunk_index RETURNING audio_minio_uri
""")


def process_microbatch_records(records: Sequence[Record]) -> dict[str, tuple[list[Record], list[Record]]]:
    """Group the two stream output kinds by job, writing chunks before decoder outputs."""
    jobs: dict[str, tuple[list[Record], list[Record]]] = {}
    for record in records:
        payload = record["payload"]
        chunks, decoded = jobs.setdefault(payload["job_id"], ([], []))
        match record["kind"]:
            case "chunk":
                chunks.append(payload)
            case "decoded":
                decoded.append(payload)
            case _:
                raise ValueError("unrecognized microbatch output kind")
    return jobs


def _parquet_bytes(rows: list[dict[str, Any]], schema: Any) -> bytes:
    import pyarrow as pa
    import pyarrow.parquet as pq

    with pa.BufferOutputStream() as output:
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), output)
        return output.getvalue().to_pybytes()


class SparkSinkWriter:
    def __init__(
        self, settings: Settings, *, deployment_mode: Literal["served_ai", "embedded_ai"] = "served_ai",
        engine: Engine | None = None, s3_client: Any | None = None, producer: Any | None = None,
    ) -> None:
        self._settings = settings
        self._deployment_mode = deployment_mode
        self._engine = engine if engine is not None else create_db_engine(settings)
        self._storage = s3_client if s3_client is not None else create_s3_client(settings)
        self._producer = producer if producer is not None else create_producer(settings)
        self._owns_engine = engine is None
        self._owns_storage = s3_client is None
        self._metric_namespace = uuid4().hex

    def close(self) -> None:
        if self._owns_engine:
            self._engine.dispose()
        if self._owns_storage:
            self._storage.close()

    def _put(self, key: str, data: bytes, content_type: str) -> None:
        self._storage.put_object(Bucket=self._settings.minio_bucket, Key=key, Body=data, ContentType=content_type)

    def _metric(self, conn: Connection, stage: str, duration_ms: int, **fields: Any) -> None:
        insert_pipeline_metric(conn, {
            "stage": stage, "duration_ms": duration_ms, "deployment_mode": self._deployment_mode, **fields,
        })

    def _write_chunk(self, conn: Connection, chunk: Record, current_status: str | None) -> PipelineDlqEvent | None:
        job_id, index = chunk["job_id"], chunk["chunk_index"]
        geometry_failure = chunk["error_code"] == CHUNK_OVERLAP_ERROR_CODE
        new_chunk = current_status in (None, "PENDING")
        if new_chunk or geometry_failure:
            upsert_video_chunk(conn, {
                "job_id": job_id, "chunk_index": index, "chunk_start_sec": chunk["chunk_start_sec"],
                "chunk_end_sec": chunk["chunk_end_sec"], "overlap_sec": chunk["overlap_sec"],
                "audio_minio_uri": chunk["audio_minio_uri"], "status": "FAILED" if chunk["failed"] else "TRANSCRIBED",
                "stt_latency_ms": chunk["stt_latency_ms"], "error_message": chunk["error_message"],
            })
            if new_chunk and chunk["stt_latency_ms"] is not None:
                self._metric(conn, "stt_api", chunk["stt_latency_ms"], job_id=job_id)
        if chunk["failed"]:
            return PipelineDlqEvent(
                job_id=job_id, chunk_index=index, stage="stateful_decode" if geometry_failure else "stt",
                error_code=chunk["error_code"],
                error_message=chunk["error_message"], original_payload={"audio_minio_uri": chunk["audio_minio_uri"]},
            )
        return None

    def _write_decoded(
        self, conn: Connection, batch: Record, video_uri: str,
    ) -> tuple[HighlightsReadyEvent | None, list[PipelineDlqEvent]]:
        job_id = batch["job_id"]
        for segment in batch["new_segments"]:
            upsert_transcript_segment(conn, segment)
        for highlight in batch["highlights"]:
            upsert_highlight(conn, {
                **highlight, "id": highlight["highlight_id"], "job_id": job_id,
                "batch_seq": batch["batch_seq"], "model_version": batch["model_version"],
            })
        for index in batch["classified_chunks"]:
            conn.execute(_CLASSIFY, {"job_id": job_id, "chunk_index": index})
        failures = []
        error_message = "Model could not score a transcript window"
        for index in batch["model_failed_chunks"]:
            uri = conn.execute(_FAIL_MODEL, {
                "job_id": job_id, "chunk_index": index, "error_message": error_message,
            }).scalar_one()
            failures.append(PipelineDlqEvent(
                job_id=job_id, chunk_index=index, stage="model", error_code="MODEL_INFERENCE_FAILED",
                error_message=error_message, original_payload={"audio_minio_uri": uri},
            ))
        if batch["model_latency_ms"] > 0:
            self._metric(conn, "model_predict", batch["model_latency_ms"], job_id=job_id)
        if batch["is_final_batch"]:
            conn.execute(_FINISH, {"job_id": job_id, "expected_clips": batch["total_highlights_emitted"]})
        if not (batch["highlights"] or batch["is_final_batch"]):
            return None, failures
        event = HighlightsReadyEvent(
            job_id=job_id, batch_seq=batch["batch_seq"], is_final_batch=batch["is_final_batch"],
            finalized_until_sec=batch["finalized_until_sec"],
            total_highlights_emitted=batch["total_highlights_emitted"],
            video_minio_uri=video_uri, model_version=batch["model_version"],
            highlights=[HighlightItem.model_validate({
                key: value for key, value in item.items() if key != "metadata"
            }) for item in batch["highlights"]],
        )
        return event, failures

    def _write_transcript_snapshot(self, job_id: str) -> None:
        import pyarrow as pa

        with self._engine.connect() as conn:
            params = {"job_id": job_id}
            segments = conn.execute(_SEGMENTS, params).mappings().all()
            chunks = conn.execute(_CHUNKS, params).mappings().all()
        jsonl = "".join(
            to_transcript_jsonl_line(GlobalTranscriptSegment(job_id=job_id, **row)) + "\n" for row in segments
        )
        per_chunk = defaultdict(list)
        for segment in segments:
            per_chunk[segment["chunk_index"]].append(dict(segment))
        segment_type = pa.struct([
            ("chunk_index", pa.int64()), ("segment_index", pa.int64()), ("start_sec", pa.float64()),
            ("end_sec", pa.float64()), ("text", pa.string()), ("confidence", pa.float64()),
        ])
        schema = pa.schema([
            ("job_id", pa.string()), ("chunk_index", pa.int64()), ("chunk_start_sec", pa.float64()),
            ("chunk_end_sec", pa.float64()), ("overlap_sec", pa.float64()), ("audio_minio_uri", pa.string()),
            ("status", pa.string()), ("stt_latency_ms", pa.int64()), ("error_message", pa.string()),
            ("segments", pa.list_(segment_type)),
        ])
        parquet_rows = [{**row, "job_id": job_id, "segments": per_chunk[row["chunk_index"]]} for row in chunks]
        self._put(transcript_jsonl_key(job_id), jsonl.encode(), "application/x-ndjson")
        self._put(
            transcript_parquet_key(job_id), _parquet_bytes(parquet_rows, schema), "application/vnd.apache.parquet",
        )

    def write_batch(self, batch_id: int, records: Sequence[Record]) -> dict[str, int]:
        jobs = process_microbatch_records(records)
        dead_letters: list[PipelineDlqEvent] = []
        ready: list[HighlightsReadyEvent] = []
        changed_jobs = []
        with self._engine.begin() as conn:
            for job_id, (chunks, batches) in sorted(jobs.items()):
                params = {"job_id": job_id}
                video_uri = conn.execute(_JOB, params).scalar_one_or_none()
                if video_uri is None:
                    continue
                changed_jobs.append(job_id)
                indices = sorted({chunk["chunk_index"] for chunk in chunks})
                existing = {
                    row.chunk_index: row.status
                    for row in conn.execute(_CHUNK_STATUSES, {**params, "indices": indices})
                } if indices else {}
                for chunk in chunks:
                    event = self._write_chunk(conn, chunk, existing.get(chunk["chunk_index"]))
                    if event is not None:
                        dead_letters.append(event)
                for batch in sorted(batches, key=lambda item: item["batch_seq"]):
                    event, failures = self._write_decoded(conn, batch, video_uri)
                    dead_letters.extend(failures)
                    if event is not None:
                        ready.append(event)
                conn.execute(_UPDATE_PROGRESS, params)
        for job_id in sorted({event.job_id for event in ready if event.is_final_batch}):
            self._write_transcript_snapshot(job_id)
        for event in dead_letters:
            publish_event(self._producer, self._settings.kafka_topic_dlq, dlq_key(event.job_id), event, flush=True)
        for event in ready:
            publish_event(
                self._producer, self._settings.kafka_topic_highlights_ready, highlights_ready_key(event.job_id),
                event, flush=True,
            )
        return {
            "batch_id": batch_id, "jobs": len(changed_jobs), "highlights_ready": len(ready), "dlq": len(dead_letters),
        }

    def write_microbatch_metric(
        self, *, duration_ms: int, items_processed: int, kafka_lag: int | None = None, batch_id: int | None = None,
    ) -> None:
        import pyarrow as pa

        now = datetime.now(UTC)
        name = f"spark-{self._metric_namespace}-{batch_id if batch_id is not None else uuid4().hex}.parquet"
        fields = {"items_processed": items_processed, "kafka_lag": kafka_lag}
        rows = [{
            **fields, "stage": "spark_microbatch", "deployment_mode": self._deployment_mode, "duration_ms": duration_ms,
            "batch_id": batch_id, "recorded_at": now,
        }]
        schema = pa.schema([
            ("stage", pa.string()), ("deployment_mode", pa.string()), ("duration_ms", pa.int64()),
            ("items_processed", pa.int64()), ("kafka_lag", pa.int64()), ("batch_id", pa.int64()),
            ("recorded_at", pa.timestamp("us", tz="UTC")),
        ])
        self._put(
            analytics_metrics_key(now.date(), name), _parquet_bytes(rows, schema), "application/vnd.apache.parquet",
        )
        with self._engine.begin() as conn:
            self._metric(conn, "spark_microbatch", duration_ms, **fields)
