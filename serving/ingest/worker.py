"""Consume confirmed uploads and publish claim-check references to their audio."""

import logging
import os
import signal
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic, perf_counter, sleep
from typing import Any, Literal

from confluent_kafka import Consumer, KafkaException, Message, TopicPartition
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from serving.common.config import Settings, get_settings
from serving.common.db import create_db_engine, insert_pipeline_metric, upsert_video_chunk
from serving.common.events import (
    AudioChunkEvent,
    PipelineDlqEvent,
    VideoUploadedEvent,
    audio_chunk_key,
    dlq_key,
    video_uploaded_key,
)
from serving.common.kafka import create_consumer, create_producer, publish_event
from serving.common.storage import audio_chunk_object_key, build_s3_uri, create_s3_client, parse_s3_uri
from serving.ingest.chunk_planner import AudioChunkPlan, plan_audio_chunks
from serving.ingest.splitter import (
    DEFAULT_MEDIA_POLICY,
    MediaError,
    MediaSubprocessPolicy,
    MediaTimeoutError,
    extract_audio_chunk,
    probe_media,
)

logger = logging.getLogger(__name__)

_START_JOB = text("""
    UPDATE jobs SET status = 'CHUNKING', updated_at = CURRENT_TIMESTAMP
    WHERE id = :job_id AND status IN ('UPLOADED', 'CHUNKING')
    RETURNING id
""")
_JOB_STATUS = text("SELECT status FROM jobs WHERE id = :job_id")
_SET_PLAN = text("""
    UPDATE jobs SET duration_sec = :duration_sec, total_chunks = :total_chunks, updated_at = CURRENT_TIMESTAMP
    WHERE id = :job_id AND status = 'CHUNKING'
""")
_SET_STREAMING = text("""
    UPDATE jobs SET status = 'STREAMING', updated_at = CURRENT_TIMESTAMP
    WHERE id = :job_id AND status = 'CHUNKING'
""")
_SET_FAILED = text("""
    UPDATE jobs SET status = 'FAILED', error_message = :error_message,
                    updated_at = CURRENT_TIMESTAMP, completed_at = CURRENT_TIMESTAMP
    WHERE id = :job_id AND status = 'CHUNKING'
""")
_CHUNK_EXISTS = text("SELECT 1 FROM video_chunks WHERE job_id = :job_id AND chunk_index = :chunk_index")
_CLAIM_STALE_UPLOAD = text("""
    SELECT id AS job_id, source_filename, video_minio_uri, file_size_bytes
    FROM jobs
    WHERE status = 'UPLOADED' AND updated_at <= CURRENT_TIMESTAMP - make_interval(secs => :grace_sec)
    ORDER BY updated_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
""")
_CLAIM_STALE_UPLOAD_SQLITE = text("""
    UPDATE jobs SET updated_at = updated_at
    WHERE id = (
        SELECT id FROM jobs
        WHERE status = 'UPLOADED' AND julianday(updated_at) <= julianday('now') - :grace_sec / 86400.0
        ORDER BY updated_at, id LIMIT 1
    )
    RETURNING id AS job_id, source_filename, video_minio_uri, file_size_bytes
""")
_TOUCH_UPLOAD = text("UPDATE jobs SET updated_at = CURRENT_TIMESTAMP WHERE id = :job_id")


def _max_workers(override: int | None) -> int:
    try:
        workers = int(os.environ.get("INGEST_MAX_WORKERS", "2")) if override is None else override
    except ValueError as exc:
        raise ValueError("INGEST_MAX_WORKERS must be a positive integer") from exc
    if workers < 1:
        raise ValueError("INGEST_MAX_WORKERS must be a positive integer")
    return workers


def _recovery_seconds(name: str, default: str, override: float | None, *, allow_zero: bool = False) -> float:
    requirement = "non-negative" if allow_zero else "positive"
    error = f"{name} must be finite and {requirement}"
    try:
        seconds = float(os.environ.get(name, default)) if override is None else override
    except ValueError as exc:
        raise ValueError(error) from exc
    if not isfinite(seconds) or seconds < 0 or (seconds == 0 and not allow_zero):
        raise ValueError(error)
    return seconds


class IngestWorker:
    """Extract a bounded number of videos concurrently and acknowledge completed work."""

    def __init__(
        self,
        settings: Settings,
        *,
        db_engine: Any,
        s3_client: Any,
        producer: Any,
        consumer: Any | None = None,
        max_workers: int | None = None,
        job_lookup_timeout_sec: float = 5.0,
        media_policy: MediaSubprocessPolicy = DEFAULT_MEDIA_POLICY,
        upload_recovery_interval_sec: float | None = None,
        upload_recovery_grace_sec: float | None = None,
    ) -> None:
        if not isfinite(job_lookup_timeout_sec) or job_lookup_timeout_sec < 0:
            raise ValueError("job lookup timeout must be finite and non-negative")
        self.settings = settings
        self.db_engine = db_engine
        self.s3_client = s3_client
        self.producer = producer
        self.consumer = consumer
        self.max_workers = _max_workers(max_workers)
        self.job_lookup_timeout_sec = job_lookup_timeout_sec
        self.media_policy = media_policy
        self.upload_recovery_interval_sec = _recovery_seconds(
            "INGEST_UPLOAD_RECOVERY_INTERVAL_SEC", "5", upload_recovery_interval_sec,
        )
        self.upload_recovery_grace_sec = _recovery_seconds(
            "INGEST_UPLOAD_RECOVERY_GRACE_SEC", "15", upload_recovery_grace_sec, allow_zero=True,
        )
        self._stopping = Event()

    def recover_stale_uploads(self) -> bool:
        """Try one stale dispatch under a database lock, bounding each tick to one Kafka flush."""
        try:
            with self.db_engine.begin() as connection:
                claim = _CLAIM_STALE_UPLOAD_SQLITE if connection.dialect.name == "sqlite" else _CLAIM_STALE_UPLOAD
                row = connection.execute(claim, {"grace_sec": self.upload_recovery_grace_sec}).mappings().one_or_none()
                if row is None:
                    return False
                event = VideoUploadedEvent.model_validate({**row, "job_id": str(row["job_id"])})
                publish_event(
                    self.producer, self.settings.kafka_topic_video_uploaded,
                    video_uploaded_key(event.job_id), event, flush=True,
                )
                connection.execute(_TOUCH_UPLOAD, {"job_id": event.job_id})
            return True
        except (SQLAlchemyError, KafkaException, BufferError, TimeoutError):
            logger.warning("Upload recovery sweep failed; will retry on the next tick", exc_info=True)
            return False

    def _start_job(self, job_id: str) -> Literal["claimed", "settled", "missing"]:
        """Claim an active job or distinguish an orphan from a duplicate delivery."""
        params = {"job_id": job_id}
        deadline = monotonic() + self.job_lookup_timeout_sec
        while True:
            with self.db_engine.begin() as connection:
                if connection.execute(_START_JOB, params).scalar_one_or_none() is not None:
                    return "claimed"
                status = connection.execute(_JOB_STATUS, params).scalar_one_or_none()
                if status is not None and status not in {"UPLOADED", "CHUNKING"}:
                    return "settled"
            remaining = deadline - monotonic()
            if remaining <= 0:
                return "missing"
            sleep(min(0.05, remaining))

    def _publish_failure(
        self, event: VideoUploadedEvent, code: str, message: str, chunk_index: int | None = None,
    ) -> None:
        dlq_event = PipelineDlqEvent(
            job_id=event.job_id,
            stage="ingest_chunk",
            chunk_index=chunk_index,
            error_code=code,
            error_message=message,
            original_payload={"video_minio_uri": event.video_minio_uri},
        )
        publish_event(self.producer, self.settings.kafka_topic_dlq, dlq_key(event.job_id), dlq_event, flush=True)

    def _fail_media(self, event: VideoUploadedEvent, error: MediaError, chunk_index: int | None) -> None:
        code = "MEDIA_TIMEOUT" if isinstance(error, MediaTimeoutError) else "INVALID_MEDIA"
        with self.db_engine.begin() as connection:
            result = connection.execute(_SET_FAILED, {"job_id": event.job_id, "error_message": str(error)})
            if result.rowcount:
                self._publish_failure(event, code, str(error), chunk_index)

    def _process_chunk(self, job_id: str, plan: AudioChunkPlan, video_path: Path) -> AudioChunkEvent:
        bucket = self.settings.minio_bucket
        object_key = audio_chunk_object_key(job_id, plan.chunk_index)
        audio_uri = build_s3_uri(bucket, object_key)
        chunk_pk = {"job_id": job_id, "chunk_index": plan.chunk_index}
        with self.db_engine.connect() as connection:
            chunk_exists = connection.execute(_CHUNK_EXISTS, chunk_pk).scalar_one_or_none() is not None
        if not chunk_exists:
            started = perf_counter()
            chunk_path = video_path.parent / Path(object_key).name
            extract_audio_chunk(video_path, chunk_path, plan.chunk_start_sec, plan.chunk_end_sec,
                                self.settings.audio_sample_rate_hz, policy=self.media_policy)
            self.s3_client.upload_file(str(chunk_path), bucket, object_key, ExtraArgs={"ContentType": "audio/flac"})
            chunk_path.unlink()
            with self.db_engine.begin() as connection:
                upsert_video_chunk(connection, {
                    **chunk_pk,
                    "chunk_start_sec": plan.chunk_start_sec,
                    "chunk_end_sec": plan.chunk_end_sec,
                    "overlap_sec": plan.overlap_sec,
                    "audio_minio_uri": audio_uri,
                    "status": "PENDING",
                })
                insert_pipeline_metric(connection, {
                    "job_id": job_id, "stage": "ingest_chunk", "duration_ms": round((perf_counter() - started) * 1000),
                })

        event = AudioChunkEvent(
            job_id=job_id,
            chunk_index=plan.chunk_index,
            total_chunks=plan.total_chunks,
            is_last_chunk=plan.is_last_chunk,
            chunk_start_sec=plan.chunk_start_sec,
            chunk_end_sec=plan.chunk_end_sec,
            overlap_sec=plan.overlap_sec,
            sample_rate_hz=self.settings.audio_sample_rate_hz,
            audio_minio_uri=audio_uri,
        )
        partition_key = audio_chunk_key(job_id, plan.chunk_index % self.settings.kafka_chunk_partitions)
        publish_event(self.producer, self.settings.kafka_topic_audio_chunks, partition_key, event, flush=True)
        return event

    def process_video_uploaded(self, event: VideoUploadedEvent) -> list[AudioChunkEvent]:
        """Process a confirmed video; return emitted chunk events or an empty result on a no-op or DLQ."""
        claim = self._start_job(event.job_id)
        if claim == "missing":
            self._publish_failure(event, "JOB_NOT_FOUND", "No job record was found for the uploaded video.")
        if claim != "claimed":
            return []
        bucket, object_key = parse_s3_uri(event.video_minio_uri)
        with TemporaryDirectory(prefix="livestream-ingest-") as scratch:
            video_path = Path(scratch) / "video.mp4"
            self.s3_client.download_file(bucket, object_key, str(video_path))
            chunk_index = None
            try:
                probe = probe_media(video_path, policy=self.media_policy)
                if not probe.has_audio:
                    raise MediaError("The uploaded video has no audio stream.")
                plan = plan_audio_chunks(probe.duration_sec, self.settings.chunk_duration_sec,
                                         self.settings.chunk_overlap_sec)
                with self.db_engine.begin() as connection:
                    connection.execute(_SET_PLAN, {
                        "job_id": event.job_id, "duration_sec": probe.duration_sec, "total_chunks": len(plan),
                    })
                events = []
                for chunk in plan:
                    chunk_index = chunk.chunk_index
                    events.append(self._process_chunk(event.job_id, chunk, video_path))
            except MediaError as exc:
                self._fail_media(event, exc, chunk_index)
                return []

        with self.db_engine.begin() as connection:
            connection.execute(_SET_STREAMING, {"job_id": event.job_id})
        return events

    def process_message(self, raw_value: bytes) -> bool:
        """Decode an upload event; let retriable infrastructure errors reach the consumer loop."""
        try:
            event = VideoUploadedEvent.model_validate_json(raw_value)
        except ValidationError:
            logger.warning("Discarding an invalid upload event")
            return False
        return bool(self.process_video_uploaded(event))

    def stop(self) -> None:
        """Stop claiming new videos and allow current videos to finish."""
        self._stopping.set()

    def run_forever(self) -> None:
        """Poll continuously and commit each partition only after its current job finishes."""
        consumer = self.consumer if self.consumer is not None else create_consumer(self.settings, "livestream-ingest")
        active: dict[Future[bool], Message] = {}
        owned: dict[tuple[str, int], Future[bool]] = {}

        def revoke(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
            for partition in partitions:
                owned.pop((partition.topic, partition.partition), None)

        try:
            consumer.subscribe([self.settings.kafka_topic_video_uploaded], on_revoke=revoke, on_lost=revoke)
            next_recovery = monotonic() + self.upload_recovery_interval_sec
            with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
                while not self._stopping.is_set() or active:
                    if not self._stopping.is_set() and monotonic() >= next_recovery:
                        self.recover_stale_uploads()
                        next_recovery = monotonic() + self.upload_recovery_interval_sec
                    if self._stopping.is_set():
                        partitions = consumer.assignment()
                        if partitions:
                            consumer.pause(partitions)
                    message = consumer.poll(0.25)
                    if message is not None:
                        if message.error() is not None:
                            raise KafkaException(message.error())
                        if not self._stopping.is_set():
                            partition_key = (message.topic(), message.partition())
                            consumer.pause([TopicPartition(*partition_key)])
                            future = executor.submit(self.process_message, message.value())
                            active[future] = message
                            owned[partition_key] = future
                    for future, finished in list(active.items()):
                        if not future.done():
                            continue
                        future.result()
                        partition_key = (finished.topic(), finished.partition())
                        if owned.get(partition_key) is future:
                            offsets = consumer.commit(message=finished, asynchronous=False)
                            for offset in offsets:
                                if offset.error is not None:
                                    raise KafkaException(offset.error)
                            if not self._stopping.is_set():
                                consumer.resume([TopicPartition(*partition_key)])
                            del owned[partition_key]
                        del active[future]
        finally:
            consumer.close()


def main() -> None:
    """Run the ingest process with the configured production clients."""
    settings = get_settings()
    logging.basicConfig(level=settings.log_level)
    with ExitStack() as cleanup:
        engine = create_db_engine(settings)
        cleanup.callback(engine.dispose)
        store = create_s3_client(settings)
        cleanup.callback(store.close)
        producer = create_producer(settings)
        cleanup.callback(producer.flush, 15.0)
        worker = IngestWorker(settings, db_engine=engine, s3_client=store, producer=producer)

        def stop(_signal: int, _frame: object) -> None:
            worker.stop()

        signal.signal(signal.SIGINT, stop)
        signal.signal(signal.SIGTERM, stop)
        worker.run_forever()


if __name__ == "__main__":
    main()
