"""Stateless, independently degradable speech and feature extraction workers."""

import logging
import math
import os
import signal
import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from time import monotonic
from typing import Any

from pydantic import ValidationError

from serving.common.config import Settings, get_settings
from serving.common.events import (
    DlqClaimCheckPayload,
    Frame5sSummary,
    FramesReadyEvent,
    MediaSegmentEvent,
    PipelineDlqEvent,
    SegmentMetadata,
)
from serving.common.inference import EncodeFrameInput, EncodeRequest, EncodeTextFrameInput, EncodeTextRequest
from serving.common.kafka import create_consumer, create_producer
from serving.common.storage import build_s3_uri, create_s3_client, features_prefix
from serving.common.stt import STTProvider, TranscriptSegment
from serving.stt.factory import create_stt_provider

from .model_client import ModelServiceClient, create_model_service_client
from .stt_adapter import transcribe_media_segment

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class FanoutMetricRecord:
    """Latency and degradation status of one independent modality."""

    session_id: str
    segment_index: int
    stage: str
    duration_ms: int
    items_processed: int
    status: str


@dataclass(frozen=True)
class FanoutBatchResult:
    """Claim-check publications resulting from one collected segment."""

    frames_ready_events: list[FramesReadyEvent]
    dlq_events: list[PipelineDlqEvent]
    metrics: list[FanoutMetricRecord]
    trace_events: list[dict[str, Any]] = field(default_factory=list)


def build_segment_metadata(event: MediaSegmentEvent) -> SegmentMetadata:
    """Forward the same complete compact metadata on both modality results."""
    return SegmentMetadata.model_validate({name: getattr(event, name) for name in SegmentMetadata.model_fields})


def _midpoint_frame_texts(
    segments: list[TranscriptSegment],
    frame_indices: list[int],
    *,
    frame_sec: int,
) -> dict[int, str]:
    words_by_frame: dict[int, list[str]] = {idx: [] for idx in frame_indices}
    for segment in segments:
        words = segment.text.split()
        if not words or segment.end_sec <= segment.start_sec:
            continue
        width = (segment.end_sec - segment.start_sec) / len(words)
        for offset, word in enumerate(words):
            midpoint = segment.start_sec + (offset + 0.5) * width
            frame_idx = int(midpoint // frame_sec)
            if frame_idx in words_by_frame:
                words_by_frame[frame_idx].append(word)
    return {idx: " ".join(words) for idx, words in words_by_frame.items()}


def process_media_segment(
    event: MediaSegmentEvent, *, settings: Settings, stt_provider: STTProvider,
    model_client: ModelServiceClient, s3_client: Any, sink: Any | None = None,
) -> FanoutBatchResult:
    """Run both modalities independently, replacing permanent failures with tombstones."""
    frames = sorted(event.frames_5s, key=lambda frame: frame.frame_index)
    if not frames:
        raise ValueError("a media segment must carry at least one frame summary")
    common = dict(
        session_id=event.session_id, segment_index=event.segment_index,
        is_final_segment=event.is_final_segment, frame_indices=[frame.frame_index for frame in frames],
        features_uri=build_s3_uri(settings.minio_bucket, features_prefix(event.session_id)),
        segment_metadata=build_segment_metadata(event),
    )

    worker_id = os.getenv("WORKER_ID") or f"feature-fanout-{socket.gethostname()}-{os.getpid()}"
    queued_at_iso = event.emitted_at.isoformat() if event.emitted_at is not None else None

    def extract(modality: str) -> tuple[FramesReadyEvent, PipelineDlqEvent | None, FanoutMetricRecord, dict[str, Any]]:
        started = monotonic()
        started_at = datetime.now(UTC)
        stage = "stt_api" if modality == "stt" else "feature_encode"
        service_name = "stt" if modality == "stt" else "model-service"
        dead = None
        trace_meta: dict[str, Any]
        retry_count = 0
        trace_error: Exception | None = None
        try:
            if modality == "stt":
                speech = transcribe_media_segment(
                    event, settings=settings, stt_provider=stt_provider, s3_client=s3_client,
                )
                retry_count = int(getattr(stt_provider, "last_retry_count", 0) or 0)
                speech_artifact_uri: str | None = None
                if settings.enable_speech_embedding:
                    frame_texts = _midpoint_frame_texts(
                        speech.segments,
                        [frame.frame_index for frame in frames],
                        frame_sec=settings.frame_sec,
                    )
                    try:
                        text_resp = model_client.encode_text(EncodeTextRequest(
                            session_id=event.session_id,
                            segment_index=event.segment_index,
                            frames=[
                                EncodeTextFrameInput(frame_index=frame.frame_index, text=frame_texts[frame.frame_index])
                                for frame in frames
                            ],
                        ))
                        speech_artifact_uri = text_resp.artifact_uri
                    except Exception as text_error:
                        logger.warning("Speech embedding degraded cleanly (%s)", type(text_error).__name__)
                        speech_artifact_uri = None
                result = FramesReadyEvent(
                    **common, modality="stt", status="OK", has_text=True,
                    artifact_uri=speech.artifact_uri, speech_artifact_uri=speech_artifact_uri,
                    latency_ms=speech.latency_ms,
                )
                trace_meta = {
                    "segment_index": event.segment_index,
                    "provider": getattr(stt_provider, "name", settings.stt_provider),
                    "segment_count": len(speech.segments),
                    "transcript_length": sum(len(seg.text) for seg in speech.segments),
                    "retry_count": retry_count,
                    "speech_embedding": speech_artifact_uri is not None,
                }
            else:
                encoded = model_client.encode(EncodeRequest(
                    session_id=event.session_id, segment_index=event.segment_index,
                    frames_tar_uri=event.frames_tar_uri, audio_flac_uri=event.audio_flac_uri,
                    frames=[EncodeFrameInput(frame_index=frame.frame_index, frame_entry=frame.frame_entry)
                            for frame in frames],
                    actual_start_sec=event.actual_start_sec,
                    audio_overlap_sec=event.audio_overlap_sec,
                    events_jsonl_uri=event.events_jsonl_uri,
                    enable_comment_embedding=settings.enable_comment_embedding,
                ))
                retry_count = int(getattr(model_client, "last_retry_count", 0) or 0)
                result = FramesReadyEvent(
                    **common, modality="encode", status="OK", has_image_flags=encoded.has_image_flags,
                    artifact_uri=encoded.artifact_uri, latency_ms=encoded.inference_latency_ms,
                )
                trace_meta = {
                    "segment_index": event.segment_index,
                    "encoder_mode": settings.encoder_mode,
                    "model_version": settings.encoder_model_version,
                    "frame_count": len(frames),
                    "retry_count": retry_count,
                }
        except Exception as error:
            duration = max(0, int((monotonic() - started) * 1000))
            trace_error = error
            result = FramesReadyEvent(
                **common, modality=modality, status="DEGRADED", artifact_uri=None, latency_ms=duration,
                has_text=False if modality == "stt" else None,
                has_image_flags=[False] * len(frames) if modality == "encode" else None,
            )
            dead = PipelineDlqEvent(
                session_id=event.session_id, segment_index=event.segment_index, stage=stage,
                error_code=type(error).__name__, error_message=f"{stage} permanently failed",
                original_payload=DlqClaimCheckPayload(
                    video_ts_uri=event.video_ts_uri, audio_flac_uri=event.audio_flac_uri,
                    frames_tar_uri=event.frames_tar_uri, events_jsonl_uri=event.events_jsonl_uri,
                    features_uri=common["features_uri"],
                ),
            )
            if modality == "stt":
                retry_count = int(getattr(stt_provider, "last_retry_count", 0) or 0)
                trace_meta = {
                    "segment_index": event.segment_index,
                    "provider": getattr(stt_provider, "name", settings.stt_provider),
                    "segment_count": 0,
                    "transcript_length": 0,
                    "retry_count": retry_count,
                }
            else:
                retry_count = int(getattr(model_client, "last_retry_count", 0) or 0)
                trace_meta = {
                    "segment_index": event.segment_index,
                    "encoder_mode": settings.encoder_mode,
                    "model_version": settings.encoder_model_version,
                    "frame_count": len(frames),
                    "retry_count": retry_count,
                }
        duration_ms = max(0, int((monotonic() - started) * 1000))
        finished_at = datetime.now(UTC)
        metric = FanoutMetricRecord(
            event.session_id, event.segment_index, stage, duration_ms,
            len(frames), result.status,
        )
        trace_event = {
            "session_id": event.session_id,
            "entity_type": "segment",
            "entity_id": str(event.segment_index),
            "stage": stage,
            "service_name": service_name,
            "worker_id": worker_id,
            "status": "FAILED" if trace_error is not None else "SUCCEEDED",
            "queued_at": queued_at_iso,
            "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat(),
            "processing_ms": duration_ms,
            "retry_count": retry_count,
            "metadata_json": trace_meta,
            "error_message": trace_error,
        }
        return result, dead, metric, trace_event

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(extract, ("stt", "encode")))
    output = FanoutBatchResult(
        [result for result, _, _, _ in results],
        [dead for _, dead, _, _ in results if dead is not None],
        [metric for _, _, metric, _ in results],
        [trace_ev for _, _, _, trace_ev in results],
    )
    if sink is not None:
        sink.write_fanout_result(output, segment_event=event)
    return output


class FeatureFanoutWorker:
    """Consume collected segments and commit offsets only after durable publication."""

    def __init__(
        self, settings: Settings, *, group_id: str = "feature-fanout", stt_provider: STTProvider | None = None,
        model_client: ModelServiceClient | None = None, s3_client: Any | None = None,
        producer: Any | None = None, sink: Any | None = None,
    ) -> None:
        from .sinks import SparkSinkWriter

        self.settings = settings
        self.group_id = group_id
        self.s3_client = s3_client if s3_client is not None else create_s3_client(settings)
        self.producer = producer if producer is not None else create_producer(settings)
        self.stt_provider = stt_provider if stt_provider is not None else create_stt_provider(settings)
        self.model_client = model_client if model_client is not None else create_model_service_client(
            settings, deployment_mode=os.getenv("DEPLOYMENT_MODE", "served_ai"), s3_client=self.s3_client,
            timeout_sec=float(os.getenv("MODEL_REQUEST_TIMEOUT_SEC", "30")),
            max_retries=int(os.getenv("MODEL_MAX_RETRIES", "3")),
        )
        self.sink = sink if sink is not None else SparkSinkWriter(
            settings, s3_client=self.s3_client, producer=self.producer,
            deployment_mode=os.getenv("DEPLOYMENT_MODE", "served_ai"),
        )

    def handle_event(self, event: MediaSegmentEvent) -> FanoutBatchResult:
        """Apply the same extraction and persistence path used by direct callers."""
        return process_media_segment(
            event, settings=self.settings, stt_provider=self.stt_provider, model_client=self.model_client,
            s3_client=self.s3_client, sink=self.sink,
        )

    def _emit_empty_final_tombstones(self, event: MediaSegmentEvent) -> FanoutBatchResult:
        fallback_index = max(0, math.floor(max(0.0, event.actual_end_sec - 1e-6) / self.settings.frame_sec))
        fallback_frame = Frame5sSummary(
            frame_index=fallback_index,
            frame_entry=f"frame_{fallback_index:06d}.jpg",
        )
        patched_event = event.model_copy(update={"frames_5s": [fallback_frame]})
        features_uri = build_s3_uri(self.settings.minio_bucket, features_prefix(patched_event.session_id))
        metadata = build_segment_metadata(patched_event)
        common = dict(
            session_id=patched_event.session_id,
            segment_index=patched_event.segment_index,
            is_final_segment=True,
            frame_indices=[fallback_index],
            features_uri=features_uri,
            segment_metadata=metadata,
            status="DEGRADED",
            artifact_uri=None,
            latency_ms=0,
        )
        stt_tombstone = FramesReadyEvent(**common, modality="stt", has_text=False)
        encode_tombstone = FramesReadyEvent(**common, modality="encode", has_image_flags=[False])
        metrics = [
            FanoutMetricRecord(patched_event.session_id, patched_event.segment_index, "stt_api", 0, 1, "DEGRADED"),
            FanoutMetricRecord(
                patched_event.session_id, patched_event.segment_index, "feature_encode", 0, 1, "DEGRADED",
            ),
        ]
        output = FanoutBatchResult([stt_tombstone, encode_tombstone], [], metrics, [])
        if self.sink is not None:
            self.sink.write_fanout_result(output, segment_event=patched_event)
        return output

    def run_once(self, consumer: Any, *, timeout_sec: float = 1.0) -> int:
        """Handle at most one record, committing synchronously after both results."""
        message = consumer.poll(timeout_sec)
        if message is None:
            return 0
        if message.error():
            raise RuntimeError("feature fan-out consumer failed")
        try:
            event = MediaSegmentEvent.model_validate_json(message.value())
        except (ValidationError, ValueError) as exc:
            logger.error("Skipping malformed media segment event: %s", type(exc).__name__)
            consumer.commit(message=message, asynchronous=False)
            return 0
        if not event.frames_5s:
            if event.is_final_segment:
                logger.warning(
                    "Emitting degraded final tombstones for media segment %s:%s with empty frames_5s",
                    event.session_id,
                    event.segment_index,
                )
                self._emit_empty_final_tombstones(event)
                consumer.commit(message=message, asynchronous=False)
                return 1
            logger.warning(
                "Skipping media segment %s:%s with empty frames_5s (is_final_segment=%s)",
                event.session_id,
                event.segment_index,
                event.is_final_segment,
            )
            consumer.commit(message=message, asynchronous=False)
            return 0
        self.handle_event(event)
        consumer.commit(message=message, asynchronous=False)
        return 1


def _run_fanout_loop(settings: Settings, group_id: str, stop_event: threading.Event) -> None:
    worker = FeatureFanoutWorker(settings, group_id=group_id)
    consumer = create_consumer(settings, group_id, [settings.kafka_topic_media_segments])
    try:
        while not stop_event.is_set():
            worker.run_once(consumer)
    finally:
        consumer.close()
        worker.producer.flush(15)
        worker.model_client.close()


def run_feature_fanout_worker(
    settings: Settings | None = None,
    *,
    group_id: str = "feature-fanout",
    num_workers: int | None = None,
) -> None:
    """Run one or more stateless consumer threads until interrupted."""
    settings = settings or get_settings()
    if num_workers is None:
        raw_workers = os.getenv("FANOUT_WORKERS", "2")
        try:
            parsed_workers = int(raw_workers)
        except ValueError:
            parsed_workers = 2
        worker_count = max(1, min(6, parsed_workers))
    else:
        worker_count = max(1, min(6, int(num_workers)))

    stop_event = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(signum, lambda *_: stop_event.set())
        except ValueError:
            pass

    if worker_count == 1:
        _run_fanout_loop(settings, group_id, stop_event)
        return

    threads: list[threading.Thread] = []
    errors: list[BaseException] = []
    errors_lock = threading.Lock()

    def _target() -> None:
        try:
            _run_fanout_loop(settings, group_id, stop_event)
        except BaseException as exc:
            with errors_lock:
                errors.append(exc)
            stop_event.set()

    for idx in range(worker_count):
        thread = threading.Thread(target=_target, name=f"feature-fanout-{idx}", daemon=True)
        thread.start()
        threads.append(thread)

    try:
        while not stop_event.is_set():
            stop_event.wait(0.5)
    except KeyboardInterrupt:
        stop_event.set()
    finally:
        stop_event.set()
        for thread in threads:
            thread.join(timeout=20)
    if errors:
        raise errors[0]


if __name__ == "__main__":
    run_feature_fanout_worker()
