"""Consume finalized highlights and persist playable clips incrementally."""

import json
import logging
import os
import signal
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic
from typing import Any
from uuid import UUID, uuid4

from botocore.exceptions import ClientError
from confluent_kafka import KafkaException, Message, TopicPartition
from pydantic import ValidationError
from sqlalchemy import Connection, Engine, text

from serving.common.config import Settings, get_settings
from serving.common.db import create_db_engine, insert_pipeline_metric, upsert_clip
from serving.common.events import ClipsReadyEvent, HighlightsReadyEvent, PipelineDlqEvent, clips_ready_key, dlq_key
from serving.common.kafka import create_consumer, create_producer, publish_event
from serving.common.storage import build_s3_uri, clip_object_key, create_s3_client, parse_s3_uri, validate_uuid_str

from .ffmpeg_cut import (
    DEFAULT_CUT_POLICY,
    CutResult,
    CutSubprocessPolicy,
    CutterError,
    CutTimeoutError,
    MediaProbeError,
    VideoInputCache,
    clamp_interval,
    cut_clip,
)

logger = logging.getLogger(__name__)
_CACHE_SWEEP_INTERVAL_SEC = 60.0
_UNKNOWN_JOB_ID = str(UUID(int=0))
_JOB = "SELECT status, duration_sec, highlights_finalized FROM jobs WHERE id = :job_id"
_CLIP_ID = text("SELECT id FROM clips WHERE highlight_id = :highlight_id")
_CLIP_COUNT = text("SELECT COUNT(*) FROM clips WHERE job_id = :job_id")
_READY = text("""
    UPDATE jobs SET status = 'READY', completed_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
    WHERE id = :job_id AND status NOT IN ('FAILED', 'READY') AND highlights_finalized = TRUE
      AND (SELECT COUNT(*) FROM clips WHERE job_id = :job_id) = :expected_count
    RETURNING created_at, completed_at
""")
_UPSERT_CLIP_SQLITE = text("""
    INSERT INTO clips (id, job_id, highlight_id, clip_minio_uri, cut_mode, actual_start_sec, actual_end_sec,
                       duration_sec, file_size_bytes, cut_latency_ms)
    VALUES (:id, :job_id, :highlight_id, :clip_minio_uri, :cut_mode, :actual_start_sec, :actual_end_sec,
            :duration_sec, :file_size_bytes, :cut_latency_ms)
    ON CONFLICT (highlight_id) DO UPDATE SET
        clip_minio_uri = EXCLUDED.clip_minio_uri,
        cut_mode = EXCLUDED.cut_mode,
        actual_start_sec = EXCLUDED.actual_start_sec,
        actual_end_sec = EXCLUDED.actual_end_sec,
        duration_sec = EXCLUDED.duration_sec,
        file_size_bytes = EXCLUDED.file_size_bytes,
        cut_latency_ms = EXCLUDED.cut_latency_ms
""")


@dataclass(frozen=True)
class _StoredClip:
    highlight_id: str
    uri: str
    cut: CutResult


def _permanent_error_code(error: CutterError) -> str:
    if isinstance(error, CutTimeoutError):
        return "CUT_TIMEOUT"
    if isinstance(error, MediaProbeError):
        return "INVALID_CLIP"
    return "CLIP_CUT_FAILED"


def _invalid_message_job_id(raw_value: bytes | None, key: bytes | None) -> str:
    try:
        data = json.loads(raw_value) if raw_value is not None else None
        if isinstance(data, dict) and isinstance(data.get("job_id"), str):
            return validate_uuid_str(data["job_id"], "job_id")
    except (ValueError, RecursionError):
        pass
    if key is not None:
        try:
            return validate_uuid_str(key.decode(), "job_id")
        except ValueError:
            pass
    return _UNKNOWN_JOB_ID


def _as_datetime(value: datetime | str) -> datetime:
    timestamp = datetime.fromisoformat(value) if isinstance(value, str) else value
    return timestamp if timestamp.tzinfo is not None else timestamp.replace(tzinfo=UTC)


class CutterWorker:
    """Handle one ordered highlight batch per partition and publish durable results."""

    def __init__(
        self,
        settings: Settings,
        *,
        db_engine: Engine,
        s3_client: Any,
        producer: Any,
        consumer: Any | None = None,
        cache: VideoInputCache | None = None,
        policy: CutSubprocessPolicy = DEFAULT_CUT_POLICY,
        presigned_expiry_sec: int | None = None,
        deployment_mode: str | None = None,
    ) -> None:
        self.settings = settings
        self.db_engine = db_engine
        self.s3_client = s3_client
        self.producer = producer
        self.consumer = consumer
        self.cache = cache if cache is not None else VideoInputCache(
            Path(os.getenv("CUTTER_CACHE_DIR", "/tmp/cutter")),
            ttl_sec=float(os.getenv("CUTTER_CACHE_TTL_SEC", "3600")),
            max_bytes=int(os.getenv("CUTTER_CACHE_MAX_BYTES", str(4 * 1024**3))),
        )
        self.policy = policy
        self.presigned_expiry_sec = presigned_expiry_sec if presigned_expiry_sec is not None else int(
            os.getenv("CUTTER_PRESIGNED_EXPIRY_SEC", str(min(900, settings.upload_presigned_expiry_sec)))
        )
        if self.presigned_expiry_sec <= 0:
            raise ValueError("presigned URL expiry must be positive")
        self.deployment_mode = deployment_mode if deployment_mode is not None else os.getenv(
            "DEPLOYMENT_MODE", "served_ai"
        )
        if self.deployment_mode not in {"served_ai", "embedded_ai"}:
            raise ValueError("unknown cutter deployment mode")
        self._stopping = Event()
        self._next_sweep = 0.0

    def _sweep_cache(self, active_job_id: str | None = None) -> None:
        now = monotonic()
        if now >= self._next_sweep:
            self.cache.sweep_stale(active_job_ids={active_job_id} if active_job_id is not None else None)
            self._next_sweep = now + _CACHE_SWEEP_INTERVAL_SEC

    def _publish_failure(self, job_id: str, code: str, message: str, video_uri: str | None = None) -> None:
        logger.warning("Cutter rejected job %s (%s)", job_id, code)
        event = PipelineDlqEvent(
            job_id=job_id, stage="clip_cut", error_code=code, error_message=message,
            original_payload={"video_minio_uri": video_uri} if video_uri is not None else {},
        )
        publish_event(self.producer, self.settings.kafka_topic_dlq, dlq_key(job_id), event, flush=True)

    def _job_duration(self, event: HighlightsReadyEvent) -> float | None:
        with self.db_engine.connect() as connection:
            job = connection.execute(text(_JOB), {"job_id": event.job_id}).one_or_none()
        if job is None:
            raise CutterError("highlight batch refers to an unknown job")
        if job.status == "FAILED":
            raise CutterError("job has already failed")
        if event.is_final_batch and not job.highlights_finalized:
            raise CutterError("final batch arrived before highlights were finalized")
        return job.duration_sec

    def _cut_batch(self, event: HighlightsReadyEvent, duration_sec: float | None) -> list[_StoredClip]:
        source = None
        source_is_remote = False
        stored: list[_StoredClip] = []
        bucket, key = parse_s3_uri(event.video_minio_uri)
        for highlight in event.highlights:
            bounds = clamp_interval(highlight.start_sec, highlight.end_sec, duration_sec)
            if bounds is None:
                continue
            if source is None:
                if self.cache.has_cached_video(event.job_id):
                    source = str(self.cache.ensure_cached_video(self.s3_client, bucket, key, event.job_id))
                else:
                    source = self.s3_client.generate_presigned_url(
                        "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=self.presigned_expiry_sec,
                    )
                    source_is_remote = True
            with TemporaryDirectory(prefix="cutter-clip-") as scratch:
                output_path = Path(scratch) / "clip.mp4"
                try:
                    cut = self._cut_source(source, output_path, bounds)
                except CutterError:
                    if not source_is_remote:
                        raise
                    source = str(self.cache.ensure_cached_video(self.s3_client, bucket, key, event.job_id))
                    source_is_remote = False
                    cut = self._cut_source(source, output_path, bounds)
                clip_key = clip_object_key(event.job_id, highlight.highlight_id)
                clip_bucket = self.settings.minio_bucket
                self.s3_client.upload_file(
                    str(output_path), clip_bucket, clip_key, ExtraArgs={"ContentType": "video/mp4"},
                )
                stored.append(_StoredClip(highlight.highlight_id, build_s3_uri(clip_bucket, clip_key), cut))
        return stored

    def _cut_source(self, source: str, output_path: Path, bounds: tuple[float, float]) -> CutResult:
        return cut_clip(
            source, output_path, *bounds, mode=self.settings.clip_cut_mode,
            max_keyframe_snap_sec=self.settings.clip_max_keyframe_snap_sec, policy=self.policy,
        )

    def _persist_clip(self, connection: Connection, job_id: str, stored: _StoredClip) -> str:
        cut = stored.cut
        params = {"highlight_id": stored.highlight_id}
        existing_id = connection.execute(_CLIP_ID, params).scalar_one_or_none()
        payload = {
            **params, "job_id": job_id, "clip_minio_uri": stored.uri, "cut_mode": cut.cut_mode,
            "actual_start_sec": cut.actual_start_sec, "actual_end_sec": cut.actual_end_sec,
            "duration_sec": cut.duration_sec, "file_size_bytes": cut.file_size_bytes,
            "cut_latency_ms": cut.cut_latency_ms,
        }
        if connection.dialect.name == "sqlite":
            connection.execute(_UPSERT_CLIP_SQLITE, {"id": str(uuid4()), **payload})
        else:
            upsert_clip(connection, payload)
        if existing_id is None:
            insert_pipeline_metric(connection, {
                "job_id": job_id, "stage": "clip_cut", "deployment_mode": self.deployment_mode,
                "duration_ms": cut.cut_latency_ms,
            })
            existing_id = connection.execute(_CLIP_ID, params).scalar_one()
        return str(existing_id)

    def _persist_batch(self, event: HighlightsReadyEvent, stored: list[_StoredClip]) -> ClipsReadyEvent:
        params = {"job_id": event.job_id}
        expected = event.total_highlights_emitted
        with self.db_engine.begin() as connection:
            lock = " FOR UPDATE" if connection.dialect.name == "postgresql" else ""
            job = connection.execute(text(_JOB + lock), params).one_or_none()
            if job is None or job.status == "FAILED":
                raise CutterError("cannot persist clips for a missing or failed job")
            clip_ids = list(dict.fromkeys(self._persist_clip(connection, event.job_id, item) for item in stored))
            count = connection.execute(_CLIP_COUNT, params).scalar_one()
            final_verified = job.highlights_finalized and count == expected
            if event.is_final_batch and final_verified and job.status != "READY":
                completed = connection.execute(_READY, {**params, "expected_count": expected}).one()
                elapsed = _as_datetime(completed.completed_at) - _as_datetime(completed.created_at)
                insert_pipeline_metric(connection, {
                    **params, "stage": "end_to_end", "deployment_mode": self.deployment_mode,
                    "duration_ms": max(0, round(elapsed.total_seconds() * 1000)), "items_processed": count,
                })
        if event.is_final_batch and not final_verified:
            raise CutterError(f"final batch failed verification: expected {expected} clips, found {count}")
        return ClipsReadyEvent(
            job_id=event.job_id, batch_seq=event.batch_seq, is_final_batch=event.is_final_batch,
            status="READY" if event.is_final_batch else "STREAMING", new_clip_ids=clip_ids, clip_count=count,
        )

    def process_highlights_ready(self, event: HighlightsReadyEvent) -> ClipsReadyEvent | None:
        """Cut, persist, and publish a batch or send a claim-check dead letter."""
        try:
            self._sweep_cache(event.job_id)
            duration = self._job_duration(event)
            stored = self._cut_batch(event, duration) if event.highlights else []
            result = self._persist_batch(event, stored)
        except CutterError as error:
            self._publish_failure(event.job_id, _permanent_error_code(error), str(error), event.video_minio_uri)
            return None
        except ClientError as error:
            code = error.response.get("Error", {}).get("Code")
            status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code not in {"404", "NoSuchKey", "NotFound"} and status != 404:
                raise
            self._publish_failure(event.job_id, "OBJECT_NOT_FOUND", "source object not found", event.video_minio_uri)
            return None
        finally:
            if event.is_final_batch:
                self.cache.cleanup_job(event.job_id)

        publish_event(
            self.producer, self.settings.kafka_topic_clips_ready, clips_ready_key(event.job_id), result, flush=True,
        )
        return result

    def process_message(self, raw_value: bytes | None, *, key: bytes | None = None) -> ClipsReadyEvent | None:
        """Validate Kafka JSON before handing off to the clip worker."""
        try:
            event = HighlightsReadyEvent.model_validate_json(raw_value)
        except ValidationError:
            job_id = _invalid_message_job_id(raw_value, key)
            self._publish_failure(job_id, "INVALID_HIGHLIGHTS_EVENT", "invalid highlights-ready message")
            return None
        return self.process_highlights_ready(event)

    def stop(self) -> None:
        """Stop accepting new messages and finish in-flight work."""
        self._stopping.set()

    def run_forever(self) -> None:
        """Keep polling during long cuts and commit only delivered results or dead letters."""
        consumer = self.consumer if self.consumer is not None else create_consumer(self.settings, "clip-cutter")
        active: dict[Future[ClipsReadyEvent | None], Message] = {}
        owned: dict[tuple[str, int], Future[ClipsReadyEvent | None]] = {}

        def revoke(_consumer: Any, partitions: list[TopicPartition]) -> None:
            for partition in partitions:
                future = owned.pop((partition.topic, partition.partition), None)
                if future is not None:
                    future.cancel()

        try:
            consumer.subscribe([self.settings.kafka_topic_highlights_ready], on_revoke=revoke, on_lost=revoke)
            with ThreadPoolExecutor(max_workers=1) as executor:
                while not self._stopping.is_set() or active:
                    if not active:
                        self._sweep_cache()
                    message = consumer.poll(0.25)
                    if message is not None and message.error() is not None:
                        raise KafkaException(message.error())
                    if message is not None and not self._stopping.is_set():
                        topic_partition = (message.topic(), message.partition())
                        consumer.pause([TopicPartition(*topic_partition)])
                        future = executor.submit(self.process_message, message.value(), key=message.key())
                        active[future] = message
                        owned[topic_partition] = future
                    for future, finished in list(active.items()):
                        if not future.done():
                            continue
                        topic_partition = (finished.topic(), finished.partition())
                        if not future.cancelled():
                            future.result()
                        if owned.get(topic_partition) is future:
                            offsets = consumer.commit(message=finished, asynchronous=False)
                            for offset in offsets:
                                if offset.error is not None:
                                    raise KafkaException(offset.error)
                            if not self._stopping.is_set():
                                consumer.resume([TopicPartition(*topic_partition)])
                            del owned[topic_partition]
                        del active[future]
        finally:
            consumer.close()


def main() -> None:
    """Run the cutter process with the configured production clients."""
    settings = get_settings()
    logging.basicConfig(level=settings.log_level)
    with ExitStack() as cleanup:
        engine = create_db_engine(settings)
        cleanup.callback(engine.dispose)
        store = create_s3_client(settings, public=False)
        cleanup.callback(store.close)
        producer = create_producer(settings)
        cleanup.callback(producer.flush, 15.0)
        worker = CutterWorker(settings, db_engine=engine, s3_client=store, producer=producer)

        def stop(_signal: int, _frame: object) -> None:
            worker.stop()

        signal.signal(signal.SIGINT, stop)
        signal.signal(signal.SIGTERM, stop)
        worker.run_forever()


if __name__ == "__main__":
    main()
