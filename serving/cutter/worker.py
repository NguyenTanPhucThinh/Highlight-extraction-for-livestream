"""Consume finalized highlights and persist playable clips incrementally."""

import json
import logging
import os
import signal
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock
from time import monotonic
from typing import Any
from uuid import UUID, uuid4

from botocore.exceptions import ClientError
from confluent_kafka import KafkaException, Message, TopicPartition
from pydantic import ValidationError
from sqlalchemy import Connection, Engine, Row, text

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
_JOB = "SELECT status, duration_sec, highlights_finalized, video_minio_uri FROM jobs WHERE id = :job_id"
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
class _PreparedClip:
    highlight_id: str
    cut: CutResult


class _SourceMismatch(CutterError):
    """The event does not refer to the job's registered source."""


class _PartitionRevoked(RuntimeError):
    """The broker revoked ownership of this batch before it could finish."""


class _PartitionLease:
    """Fence a delivery independently of subsequent assignments of its partition."""

    def __init__(self) -> None:
        self._revoked = Event()
        self._lock = Lock()

    def revoke(self) -> None:
        with self._lock:
            self._revoked.set()

    def check(self) -> None:
        if self._revoked.is_set():
            raise _PartitionRevoked("partition ownership ended")

    @contextmanager
    def fence(self) -> Iterator[None]:
        with self._lock:
            self.check()
            yield


def _permanent_error_code(error: CutterError) -> str:
    if isinstance(error, _SourceMismatch):
        return "SOURCE_URI_MISMATCH"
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

    def _publish_failure(
        self, lease: _PartitionLease, job_id: str, code: str, message: str, video_uri: str | None = None,
    ) -> None:
        logger.warning("Cutter rejected job %s (%s)", job_id, code)
        event = PipelineDlqEvent(
            job_id=job_id, stage="clip_cut", error_code=code, error_message=message,
            original_payload={"video_minio_uri": video_uri} if video_uri is not None else {},
        )
        with lease.fence():
            publish_event(self.producer, self.settings.kafka_topic_dlq, dlq_key(job_id), event, flush=True)

    def _job(self, connection: Connection, event: HighlightsReadyEvent, *, lock: bool = False) -> Row:
        clause = " FOR UPDATE" if lock and connection.dialect.name == "postgresql" else ""
        job = connection.execute(text(_JOB + clause), {"job_id": event.job_id}).one_or_none()
        if job is None:
            raise CutterError("highlight batch refers to an unknown job")
        if job.video_minio_uri != event.video_minio_uri:
            raise _SourceMismatch("batch source does not match the registered job video")
        if job.status == "FAILED":
            raise CutterError("job has already failed")
        if event.is_final_batch and not job.highlights_finalized:
            raise CutterError("final batch arrived before highlights were finalized")
        return job

    def _cut_batch(
        self, event: HighlightsReadyEvent, duration_sec: float | None, scratch: Path, lease: _PartitionLease,
    ) -> list[_PreparedClip]:
        source = None
        source_is_remote = False
        prepared: list[_PreparedClip] = []
        bucket, key = parse_s3_uri(event.video_minio_uri)
        for index, highlight in enumerate(event.highlights):
            lease.check()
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
            output_path = scratch / f"{index}.mp4"
            try:
                cut = self._cut_source(source, output_path, bounds)
            except CutterError:
                lease.check()
                if not source_is_remote:
                    raise
                source = str(self.cache.ensure_cached_video(self.s3_client, bucket, key, event.job_id))
                source_is_remote = False
                cut = self._cut_source(source, output_path, bounds)
            prepared.append(_PreparedClip(highlight.highlight_id, cut))
        return prepared

    def _cut_source(self, source: str, output_path: Path, bounds: tuple[float, float]) -> CutResult:
        return cut_clip(
            source, output_path, *bounds, mode=self.settings.clip_cut_mode,
            max_keyframe_snap_sec=self.settings.clip_max_keyframe_snap_sec, policy=self.policy,
        )

    def _persist_clip(self, connection: Connection, job_id: str, prepared: _PreparedClip, uri: str) -> str:
        cut = prepared.cut
        params = {"highlight_id": prepared.highlight_id}
        existing_id = connection.execute(_CLIP_ID, params).scalar_one_or_none()
        payload = {
            **params, "job_id": job_id, "clip_minio_uri": uri, "cut_mode": cut.cut_mode,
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

    def _persist_batch(
        self, event: HighlightsReadyEvent, prepared: list[_PreparedClip], lease: _PartitionLease,
    ) -> ClipsReadyEvent | None:
        params = {"job_id": event.job_id}
        expected = event.total_highlights_emitted
        lease.check()
        with self.db_engine.connect() as connection, connection.begin() as transaction:
            job = self._job(connection, event, lock=True)
            lease.check()
            if job.status == "READY" and not event.is_final_batch:
                return None
            clip_ids: list[str] = []
            bucket = self.settings.minio_bucket
            for item in prepared:
                lease.check()
                key = clip_object_key(event.job_id, item.highlight_id)
                self.s3_client.upload_file(
                    str(item.cut.output_path), bucket, key, ExtraArgs={"ContentType": "video/mp4"},
                )
                item.cut.output_path.unlink()
                lease.check()
                clip_ids.append(self._persist_clip(connection, event.job_id, item, build_s3_uri(bucket, key)))
            count = connection.execute(_CLIP_COUNT, params).scalar_one()
            final_verified = job.highlights_finalized and count == expected
            if event.is_final_batch and final_verified and job.status != "READY":
                completed = connection.execute(_READY, {**params, "expected_count": expected}).one()
                elapsed = _as_datetime(completed.completed_at) - _as_datetime(completed.created_at)
                insert_pipeline_metric(connection, {
                    **params, "stage": "end_to_end", "deployment_mode": self.deployment_mode,
                    "duration_ms": max(0, round(elapsed.total_seconds() * 1000)), "items_processed": count,
                })
            with lease.fence():
                transaction.commit()
        if event.is_final_batch and not final_verified:
            raise CutterError(f"final batch failed verification: expected {expected} clips, found {count}")
        return ClipsReadyEvent(
            job_id=event.job_id, batch_seq=event.batch_seq, is_final_batch=event.is_final_batch,
            status="READY" if event.is_final_batch else "STREAMING",
            new_clip_ids=list(dict.fromkeys(clip_ids)), clip_count=count,
        )

    def process_highlights_ready(
        self, event: HighlightsReadyEvent, *, lease: _PartitionLease | None = None,
    ) -> ClipsReadyEvent | None:
        """Cut, persist, and publish a batch or send a claim-check dead letter."""
        lease = lease if lease is not None else _PartitionLease()
        source_mismatch = False
        try:
            lease.check()
            with self.db_engine.connect() as connection:
                job = self._job(connection, event)
            if job.status == "READY" and not event.is_final_batch:
                return None
            self._sweep_cache(event.job_id)
            with TemporaryDirectory(prefix="cutter-batch-") as scratch:
                prepared = self._cut_batch(event, job.duration_sec, Path(scratch), lease)
                result = self._persist_batch(event, prepared, lease)
            if result is None:
                return None
            lease.check()
            with self.db_engine.begin() as connection:
                current = self._job(connection, event, lock=True)
                if current.status == "READY" and not event.is_final_batch:
                    return None
                with lease.fence():
                    publish_event(
                        self.producer, self.settings.kafka_topic_clips_ready,
                        clips_ready_key(event.job_id), result, flush=True,
                    )
        except CutterError as error:
            source_mismatch = isinstance(error, _SourceMismatch)
            video_uri = None if source_mismatch else event.video_minio_uri
            self._publish_failure(lease, event.job_id, _permanent_error_code(error), str(error), video_uri)
            return None
        except ClientError as error:
            code = error.response.get("Error", {}).get("Code")
            status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code not in {"404", "NoSuchKey", "NotFound"} and status != 404:
                raise
            self._publish_failure(
                lease, event.job_id, "OBJECT_NOT_FOUND", "source object not found", event.video_minio_uri,
            )
            return None
        finally:
            if event.is_final_batch and not source_mismatch:
                with lease.fence():
                    self.cache.cleanup_job(event.job_id)
        return result

    def process_message(
        self, raw_value: bytes | None, *, key: bytes | None = None, lease: _PartitionLease | None = None,
    ) -> ClipsReadyEvent | None:
        """Validate Kafka JSON before handing off to the clip worker."""
        try:
            event = HighlightsReadyEvent.model_validate_json(raw_value)
        except ValidationError:
            job_id = _invalid_message_job_id(raw_value, key)
            self._publish_failure(lease or _PartitionLease(), job_id, "INVALID_HIGHLIGHTS_EVENT",
                                  "invalid highlights-ready message")
            return None
        return self.process_highlights_ready(event, lease=lease)

    def stop(self) -> None:
        """Stop accepting new messages and finish in-flight work."""
        self._stopping.set()

    def run_forever(self) -> None:
        """Keep polling during long cuts and commit only delivered results or dead letters."""
        consumer = self.consumer if self.consumer is not None else create_consumer(self.settings, "clip-cutter")
        active: dict[Future[ClipsReadyEvent | None], Message] = {}
        owned: dict[tuple[str, int], tuple[_PartitionLease, Future[ClipsReadyEvent | None]]] = {}

        def revoke(_consumer: Any, partitions: list[TopicPartition]) -> None:
            for partition in partitions:
                delivery = owned.pop((partition.topic, partition.partition), None)
                if delivery is not None:
                    lease, future = delivery
                    lease.revoke()
                    future.cancel()

        try:
            consumer.subscribe([self.settings.kafka_topic_highlights_ready], on_revoke=revoke, on_lost=revoke)
            with ThreadPoolExecutor(max_workers=1) as executor, ExitStack() as delivery_cleanup:
                def discard_unfinished() -> None:
                    for lease, future in owned.values():
                        lease.revoke()
                        future.cancel()

                delivery_cleanup.callback(discard_unfinished)
                while not self._stopping.is_set() or active:
                    if not active:
                        self._sweep_cache()
                    message = consumer.poll(0.25)
                    if message is not None and message.error() is not None:
                        raise KafkaException(message.error())
                    if message is not None and not self._stopping.is_set():
                        topic_partition = (message.topic(), message.partition())
                        consumer.pause([TopicPartition(*topic_partition)])
                        lease = _PartitionLease()
                        future = executor.submit(self.process_message, message.value(), key=message.key(), lease=lease)
                        active[future] = message
                        owned[topic_partition] = (lease, future)
                    for future, finished in list(active.items()):
                        if not future.done():
                            continue
                        topic_partition = (finished.topic(), finished.partition())
                        delivery = owned.get(topic_partition)
                        if delivery is not None and delivery[1] is future:
                            lease = delivery[0]
                            lease.check()
                            future.result()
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
