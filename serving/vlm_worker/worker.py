"""Async Pipeline 3 Kafka consumer worker for post-clip VLM product enrichment."""

from __future__ import annotations

import json
import logging
import os
import random
import signal
import socket
import time
from collections.abc import Callable
from contextlib import ExitStack
from datetime import UTC, datetime
from threading import Event
from typing import Any, TypeVar
from uuid import UUID

from confluent_kafka import KafkaException
from pydantic import ValidationError
from sqlalchemy import Connection, Engine, text

from serving.common.config import Settings, get_settings
from serving.common.db import (
    ClipVlmStatus,
    DeploymentMode,
    PipelineMetricStage,
    create_db_engine,
    insert_pipeline_metric,
    update_clip_vlm,
)
from serving.common.events import (
    ClipCutEvent,
    ClipsReadyEvent,
    DlqClaimCheckPayload,
    PipelineDlqEvent,
    clips_ready_key,
    dlq_key,
)
from serving.common.kafka import create_consumer, create_producer, publish_event
from serving.common.storage import build_s3_uri, clip_product_image_key, create_s3_client, validate_uuid_str
from serving.common.stt import (
    HighlightExplanationProvider,
    HighlightExplanationRequest,
    VLMExtractRequest,
    VLMExtractResponse,
    VLMProvider,
)
from serving.common.tracing import record_trace_event, sanitize_error_message

from .context import (
    load_clip_boundary_context,
    load_clip_interaction_stats,
    load_clip_shopping_snapshots,
    load_clip_transcript_segments,
)
from .contracts import VLMConfigurationError, VLMError, VLMRetryableError
from .keyframes import select_keyframes
from .providers import create_explanation_provider, create_vlm_provider
from .throttling import TokenBucket, compute_backoff_sec, is_rate_limit_error

logger = logging.getLogger(__name__)
_UNKNOWN_SESSION_ID = str(UUID(int=0))
_HEARTBEAT_SLICE_SEC = 5.0
_UNSET = object()
_T = TypeVar("_T")

_SEED_ANCHOR_SQL = text(
    """
    SELECT COALESCE(hs.created_at, h.created_at) AS anchor_at
    FROM highlights h
    LEFT JOIN highlight_seeds hs ON hs.id = h.source_seed_id
    WHERE h.id = :highlight_id
    """
)
_CLIP_COUNT_SQL = text("SELECT COUNT(*) FROM clips WHERE session_id = :session_id AND cut_status = 'READY'")
_UPDATE_CLIP_VLM_SQLITE = text(
    """
    UPDATE clips
    SET vlm_status = :vlm_status,
        product_name = :product_name,
        price_text = :price_text,
        promo_text = :promo_text,
        product_confidence = :product_confidence,
        product_image_uri = :product_image_uri,
        best_frame_index = :best_frame_index,
        vlm_model = :vlm_model,
        vlm_latency_ms = :vlm_latency_ms,
        vlm_error = :vlm_error,
        explanation_json = :explanation_json,
        updated_at = :updated_at
    WHERE id = :id AND highlight_id = :highlight_id
    """
)


def _as_utc(value: datetime | str) -> datetime:
    parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _invalid_message_session_id(raw_value: bytes | None) -> str:
    try:
        data = json.loads(raw_value) if raw_value is not None else None
        if isinstance(data, dict) and isinstance(data.get("session_id"), str):
            return validate_uuid_str(data["session_id"], "session_id")
    except (ValueError, RecursionError):
        pass
    return _UNKNOWN_SESSION_ID


def _sanitize_explanation_error(exc: Exception, *, secrets: tuple[str, ...]) -> str:
    cleaned = sanitize_error_message(exc) or type(exc).__name__
    for secret in secrets:
        if secret and secret in cleaned:
            cleaned = cleaned.replace(secret, "[REDACTED]")
    return cleaned


class VLMWorker:
    """Consume ``livestream.clips.cut``, enrich products via VLM, explain via LLM, and publish ``clips.ready``."""

    CONSUMER_GROUP = "vlm-worker"

    def __init__(
        self,
        settings: Settings,
        engine: Engine,
        s3_client: Any,
        *,
        provider: VLMProvider | None = None,
        explanation_provider: HighlightExplanationProvider | None | Any = _UNSET,
        producer: Any | None = None,
        consumer: Any | None = None,
        token_bucket: TokenBucket | None = None,
        explanation_token_bucket: TokenBucket | None = None,
        deployment_mode: str | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock: Callable[[], datetime] | None = None,
        rng: Callable[[], float] = random.random,
        base_backoff_sec: float = 1.0,
        max_backoff_sec: float = 60.0,
        max_throttle_waits: int = 12,
        min_keyframes: int = 4,
        max_keyframes: int = 6,
        worker_id: str | None = None,
    ) -> None:
        self.settings = settings
        self.engine = engine
        self.s3_client = s3_client
        self.provider = provider if provider is not None else create_vlm_provider(settings)
        self.explanation_provider: HighlightExplanationProvider | None = (
            create_explanation_provider(settings)
            if explanation_provider is _UNSET
            else explanation_provider
        )
        self._owns_producer = producer is None
        self.producer = producer
        self.consumer = consumer
        self.token_bucket = token_bucket if token_bucket is not None else TokenBucket(settings.vlm_rate_limit_rpm)
        self.explanation_token_bucket = (
            explanation_token_bucket
            if explanation_token_bucket is not None
            else TokenBucket(settings.explanation_llm_rate_limit_rpm)
        )
        resolved_mode = deployment_mode if deployment_mode is not None else os.getenv(
            "DEPLOYMENT_MODE", DeploymentMode.served_ai.value,
        )
        if resolved_mode not in {DeploymentMode.served_ai.value, DeploymentMode.embedded_ai.value}:
            raise ValueError(f"unknown vlm worker deployment mode: {resolved_mode!r}")
        self.deployment_mode = resolved_mode
        self._sleep = sleep_fn
        self._clock = clock if clock is not None else (lambda: datetime.now(UTC))
        self._rng = rng
        self.base_backoff_sec = base_backoff_sec
        self.max_backoff_sec = max_backoff_sec
        self.max_throttle_waits = max_throttle_waits
        self.min_keyframes = min_keyframes
        self.max_keyframes = max_keyframes
        self.worker_id = worker_id or os.getenv("WORKER_ID") or f"vlm-worker-{socket.gethostname()}-{os.getpid()}"
        self._stopping = Event()

    def _get_producer(self) -> Any:
        if self.producer is None:
            self.producer = create_producer(self.settings)
        return self.producer

    def _publish(self, topic: str, key: str, event: ClipsReadyEvent | PipelineDlqEvent) -> None:
        publish_event(self._get_producer(), topic, key, event, flush=True)

    def _sleep_with_heartbeat(
        self,
        total_sec: float,
        heartbeat_cb: Callable[[], None] | None,
        token_bucket: TokenBucket | None = None,
    ) -> None:
        if total_sec <= 0:
            return
        bucket = token_bucket or self.token_bucket
        remaining = total_sec
        while remaining > 0:
            chunk = min(remaining, _HEARTBEAT_SLICE_SEC)
            if heartbeat_cb is not None:
                heartbeat_cb()
            t0 = bucket.now()
            self._sleep(chunk)
            t1 = bucket.now()
            if self._sleep is not time.sleep:
                shortfall = chunk - max(0.0, t1 - t0)
                if shortfall > 0.0:
                    bucket.credit_elapsed(shortfall)
            remaining -= chunk

    def _invoke_with_throttling(
        self,
        fn: Callable[[], _T],
        *,
        bucket: TokenBucket,
        max_retries: int,
        label: str,
        pause_cb: Callable[[], None] | None,
        resume_cb: Callable[[], None] | None,
        heartbeat_cb: Callable[[], None] | None,
        attempt_stats: dict[str, int] | None = None,
    ) -> _T:
        paused = False
        throttle_waits = 0
        non_429_retries = 0

        def ensure_paused() -> None:
            nonlocal paused
            if not paused:
                if pause_cb is not None:
                    pause_cb()
                paused = True

        try:
            while True:
                wait_sec = bucket.acquire_wait_sec()
                if wait_sec > 0.0:
                    ensure_paused()
                    self._sleep_with_heartbeat(wait_sec, heartbeat_cb, bucket)
                    continue

                try:
                    return fn()
                except VLMConfigurationError:
                    raise
                except VLMRetryableError as exc:
                    if is_rate_limit_error(exc):
                        throttle_waits += 1
                        if throttle_waits > self.max_throttle_waits:
                            raise VLMError(f"{label} rate-limit throttling exceeded max waits") from exc
                        ensure_paused()
                        delay = compute_backoff_sec(
                            throttle_waits,
                            retry_after_sec=exc.retry_after_sec,
                            base_delay_sec=self.base_backoff_sec,
                            max_delay_sec=self.max_backoff_sec,
                            rng=self._rng,
                        )
                        self._sleep_with_heartbeat(delay, heartbeat_cb, bucket)
                        continue

                    non_429_retries += 1
                    if non_429_retries > max_retries:
                        raise
                    delay = compute_backoff_sec(
                        non_429_retries,
                        retry_after_sec=exc.retry_after_sec,
                        base_delay_sec=self.base_backoff_sec,
                        max_delay_sec=self.max_backoff_sec,
                        rng=self._rng,
                    )
                    self._sleep_with_heartbeat(delay, heartbeat_cb, bucket)
        finally:
            if attempt_stats is not None:
                attempt_stats["retry_count"] = non_429_retries + throttle_waits
            if paused and resume_cb is not None:
                resume_cb()

    def _extract_with_throttling(
        self,
        request: VLMExtractRequest,
        *,
        pause_cb: Callable[[], None] | None,
        resume_cb: Callable[[], None] | None,
        heartbeat_cb: Callable[[], None] | None,
        attempt_stats: dict[str, int] | None = None,
    ) -> VLMExtractResponse:
        return self._invoke_with_throttling(
            lambda: self.provider.extract_product(request),
            bucket=self.token_bucket,
            max_retries=self.settings.vlm_max_retries,
            label="VLM",
            pause_cb=pause_cb,
            resume_cb=resume_cb,
            heartbeat_cb=heartbeat_cb,
            attempt_stats=attempt_stats,
        )

    def _update_clip_vlm(self, conn: Connection, payload: dict[str, Any], now: datetime) -> None:
        if conn.dialect.name == "postgresql":
            update_clip_vlm(conn, payload)
        else:
            expl = payload.get("explanation_json")
            expl_text = json.dumps(expl, ensure_ascii=False) if expl is not None and not isinstance(expl, str) else expl
            conn.execute(
                _UPDATE_CLIP_VLM_SQLITE,
                {**payload, "explanation_json": expl_text, "updated_at": now.isoformat()},
            )

    def _resolve_end_to_end_anchor(self, conn: Connection, event: ClipCutEvent) -> datetime:
        anchor = conn.execute(_SEED_ANCHOR_SQL, {"highlight_id": event.highlight_id}).scalar_one_or_none()
        if anchor is not None:
            return _as_utc(anchor)
        return _as_utc(event.emitted_at)

    def _resolve_clip_count(self, conn: Connection, session_id: str) -> int:
        count = int(conn.execute(_CLIP_COUNT_SQL, {"session_id": session_id}).scalar_one() or 0)
        return max(1, count)

    def handle_event(
        self,
        event: ClipCutEvent,
        *,
        kafka_lag: int | None = None,
        pause_cb: Callable[[], None] | None = None,
        resume_cb: Callable[[], None] | None = None,
        heartbeat_cb: Callable[[], None] | None = None,
    ) -> ClipsReadyEvent:
        """Assemble clip context, invoke VLM with rate limiting, persist, and publish ``clips.ready``."""
        batch_status = "READY" if event.is_final_batch else "STREAMING"
        started_at = _as_utc(self._clock())
        queued_at = _as_utc(event.emitted_at) if event.emitted_at is not None else started_at
        attempt_stats: dict[str, int] = {"retry_count": 0}
        keyframe_count = 0
        try:
            keyframes = select_keyframes(
                self.s3_client,
                features_uri=event.features_uri,
                frames_tar_uris=event.frames_tar_uris,
                start_sec=event.start_sec,
                end_sec=event.end_sec,
                seed_sec=event.seed_sec,
                frame_sec=self.settings.frame_sec,
                min_keyframes=self.min_keyframes,
                max_keyframes=self.max_keyframes,
            )
            keyframe_count = len(keyframes)
            if not keyframes:
                raise VLMError("no keyframes available for clip enrichment")

            transcript_segments = load_clip_transcript_segments(
                self.s3_client,
                event.features_uri,
                event.start_sec,
                event.end_sec,
                session_id=event.session_id,
            )
            transcript = " ".join(seg["text"] for seg in transcript_segments)
            shopping_snapshots = load_clip_shopping_snapshots(
                self.s3_client,
                active_shopping_snapshot_at_start=event.active_shopping_snapshot_at_start,
                events_jsonl_uris=event.events_jsonl_uris,
                start_sec=event.start_sec,
                end_sec=event.end_sec,
            )
            interaction_stats = load_clip_interaction_stats(
                self.engine,
                session_id=event.session_id,
                start_sec=event.start_sec,
                end_sec=event.end_sec,
            )
            boundary_context = load_clip_boundary_context(
                self.engine,
                highlight_id=event.highlight_id,
            )
            request = VLMExtractRequest(
                session_id=event.session_id,
                clip_id=event.clip_id,
                highlight_id=event.highlight_id,
                start_sec=event.start_sec,
                end_sec=event.end_sec,
                clip_start_sec=event.start_sec,
                clip_end_sec=event.end_sec,
                transcript=transcript,
                transcript_segments=transcript_segments,
                shopping_snapshots=shopping_snapshots,
                interaction_stats=interaction_stats,
                boundary_context=boundary_context,
                keyframes=keyframes,
            )
            response = self._extract_with_throttling(
                request,
                pause_cb=pause_cb,
                resume_cb=resume_cb,
                heartbeat_cb=heartbeat_cb,
                attempt_stats=attempt_stats,
            )

            frame_map = {kf.frame_index: kf.image_bytes for kf in keyframes}
            best_idx = response.best_frame_index if response.best_frame_index in frame_map else keyframes[0].frame_index

            final_explanation = response.explanation
            explanation_model: str | None = None
            explanation_latency_ms: int | None = None
            explanation_status = "SKIPPED"
            explanation_error: str | None = None
            expl_attempt_stats: dict[str, int] = {"retry_count": 0}
            if self.explanation_provider is not None:
                expl_request = HighlightExplanationRequest(
                    session_id=event.session_id,
                    clip_id=event.clip_id,
                    highlight_id=event.highlight_id,
                    start_sec=event.start_sec,
                    end_sec=event.end_sec,
                    clip_start_sec=event.start_sec,
                    clip_end_sec=event.end_sec,
                    product_name=response.product_name,
                    price_text=response.price_text,
                    promo_text=response.promo_text,
                    product_confidence=response.product_confidence,
                    best_frame_index=best_idx,
                    visual_summary=response.visual_summary,
                    transcript=transcript,
                    transcript_segments=transcript_segments,
                    shopping_snapshots=shopping_snapshots,
                    interaction_stats=interaction_stats,
                    boundary_context=boundary_context,
                )
                try:
                    expl_response = self._invoke_with_throttling(
                        lambda: self.explanation_provider.explain(expl_request),
                        bucket=self.explanation_token_bucket,
                        max_retries=self.settings.explanation_llm_max_retries,
                        label="Explanation LLM",
                        pause_cb=pause_cb,
                        resume_cb=resume_cb,
                        heartbeat_cb=heartbeat_cb,
                        attempt_stats=expl_attempt_stats,
                    )
                    explanation_model = expl_response.model
                    explanation_latency_ms = expl_response.latency_ms
                    if expl_response.explanation is not None:
                        final_explanation = expl_response.explanation
                    explanation_status = "SUCCEEDED"
                except VLMError as expl_exc:
                    explanation_status = "FAILED"
                    explanation_error = _sanitize_explanation_error(
                        expl_exc,
                        secrets=(self.settings.explanation_llm_api_key, self.settings.vlm_api_key),
                    )
                    logger.warning(
                        "Explanation LLM failed for clip %s (session %s); retaining Step 1 product metadata: %s",
                        event.clip_id,
                        event.session_id,
                        explanation_error,
                    )

            product_key = clip_product_image_key(event.session_id, event.highlight_id)
            self.s3_client.put_object(
                Bucket=self.settings.minio_bucket,
                Key=product_key,
                Body=frame_map[best_idx],
                ContentType="image/jpeg",
            )
            product_image_uri = build_s3_uri(self.settings.minio_bucket, product_key)
            now = _as_utc(self._clock())
            explanation_payload = (
                final_explanation.model_dump(mode="json") if final_explanation is not None else None
            )

            with self.engine.begin() as conn:
                self._update_clip_vlm(
                    conn,
                    {
                        "id": event.clip_id,
                        "highlight_id": event.highlight_id,
                        "vlm_status": ClipVlmStatus.READY.value,
                        "product_name": response.product_name,
                        "price_text": response.price_text,
                        "promo_text": response.promo_text,
                        "product_confidence": response.product_confidence,
                        "product_image_uri": product_image_uri,
                        "best_frame_index": best_idx,
                        "vlm_model": response.model,
                        "vlm_latency_ms": response.latency_ms,
                        "vlm_error": None,
                        "explanation_json": explanation_payload,
                    },
                    now,
                )
                anchor = self._resolve_end_to_end_anchor(conn, event)
                e2e_ms = max(0, round((now - anchor).total_seconds() * 1000))
                insert_pipeline_metric(
                    conn,
                    {
                        "session_id": event.session_id,
                        "stage": PipelineMetricStage.vlm_enrich.value,
                        "deployment_mode": self.deployment_mode,
                        "duration_ms": response.latency_ms,
                        "kafka_lag": kafka_lag,
                        "items_processed": 1,
                    },
                )
                insert_pipeline_metric(
                    conn,
                    {
                        "session_id": event.session_id,
                        "stage": PipelineMetricStage.end_to_end_vlm.value,
                        "deployment_mode": self.deployment_mode,
                        "duration_ms": e2e_ms,
                        "kafka_lag": kafka_lag,
                        "items_processed": 1,
                    },
                )
                trace_metadata: dict[str, Any] = {
                    "clip_id": event.clip_id,
                    "highlight_id": event.highlight_id,
                    "provider": response.provider,
                    "model": response.model,
                    "vlm_model": response.model,
                    "keyframe_count": keyframe_count,
                    "confidence": response.product_confidence,
                    "explanation_status": explanation_status,
                }
                if explanation_model is not None:
                    trace_metadata["explanation_model"] = explanation_model
                if explanation_latency_ms is not None:
                    trace_metadata["explanation_latency_ms"] = explanation_latency_ms
                if explanation_error is not None:
                    trace_metadata["explanation_error"] = explanation_error
                record_trace_event(
                    conn,
                    session_id=event.session_id,
                    entity_type="clip",
                    entity_id=event.clip_id,
                    stage=PipelineMetricStage.vlm_enrich.value,
                    service_name="vlm-worker",
                    worker_id=self.worker_id,
                    status="SUCCEEDED",
                    queued_at=queued_at,
                    started_at=started_at,
                    finished_at=now,
                    processing_ms=response.latency_ms,
                    retry_count=attempt_stats["retry_count"] + expl_attempt_stats["retry_count"],
                    metadata_json=trace_metadata,
                )
                clip_count = self._resolve_clip_count(conn, event.session_id)

            ready_event = ClipsReadyEvent(
                session_id=event.session_id,
                clip_id=event.clip_id,
                highlight_id=event.highlight_id,
                batch_seq=event.batch_seq,
                is_final_batch=event.is_final_batch,
                status=batch_status,
                vlm_status="READY",
                product_name=response.product_name,
                price_text=response.price_text,
                clip_count=clip_count,
            )
            self._publish(self.settings.kafka_topic_clips_ready, clips_ready_key(event.session_id), ready_event)
            return ready_event

        except VLMError as exc:
            error_message = str(exc).strip() or type(exc).__name__
            now = _as_utc(self._clock())
            with self.engine.begin() as conn:
                self._update_clip_vlm(
                    conn,
                    {
                        "id": event.clip_id,
                        "highlight_id": event.highlight_id,
                        "vlm_status": ClipVlmStatus.FAILED.value,
                        "product_name": None,
                        "price_text": None,
                        "promo_text": None,
                        "product_confidence": None,
                        "product_image_uri": None,
                        "best_frame_index": None,
                        "vlm_model": None,
                        "vlm_latency_ms": None,
                        "vlm_error": error_message,
                        "explanation_json": None,
                    },
                    now,
                )
                record_trace_event(
                    conn,
                    session_id=event.session_id,
                    entity_type="clip",
                    entity_id=event.clip_id,
                    stage=PipelineMetricStage.vlm_enrich.value,
                    service_name="vlm-worker",
                    worker_id=self.worker_id,
                    status="FAILED",
                    queued_at=queued_at,
                    started_at=started_at,
                    finished_at=now,
                    retry_count=attempt_stats["retry_count"],
                    metadata_json={
                        "clip_id": event.clip_id,
                        "highlight_id": event.highlight_id,
                        "provider": getattr(self.provider, "name", self.settings.vlm_provider),
                        "model": self.settings.vlm_model,
                        "keyframe_count": keyframe_count,
                    },
                    error_message=exc,
                )
                clip_count = self._resolve_clip_count(conn, event.session_id)

            dlq_event = PipelineDlqEvent(
                session_id=event.session_id,
                stage=PipelineMetricStage.vlm_enrich.value,
                error_code=type(exc).__name__,
                error_message=error_message,
                original_payload=DlqClaimCheckPayload(
                    clip_minio_uri=event.clip_minio_uri,
                    features_uri=event.features_uri,
                    frames_tar_uris=event.frames_tar_uris,
                    events_jsonl_uris=event.events_jsonl_uris,
                ),
            )
            self._publish(self.settings.kafka_topic_dlq, dlq_key(event.session_id), dlq_event)

            failed_ready_event = ClipsReadyEvent(
                session_id=event.session_id,
                clip_id=event.clip_id,
                highlight_id=event.highlight_id,
                batch_seq=event.batch_seq,
                is_final_batch=event.is_final_batch,
                status=batch_status,
                vlm_status="FAILED",
                product_name=None,
                price_text=None,
                clip_count=clip_count,
            )
            self._publish(
                self.settings.kafka_topic_clips_ready,
                clips_ready_key(event.session_id),
                failed_ready_event,
            )
            return failed_ready_event

    def stop(self) -> None:
        """Request graceful termination of the polling loop."""
        self._stopping.set()

    def run_forever(self, *, max_messages: int | None = None) -> None:
        """Poll ``livestream.clips.cut`` with pause/resume throttling and post-success commits."""
        if self.consumer is None:
            consumer = create_consumer(
                self.settings, self.CONSUMER_GROUP, [self.settings.kafka_topic_clips_cut],
            )
        else:
            consumer = self.consumer
            if not consumer.assignment():
                consumer.subscribe([self.settings.kafka_topic_clips_cut])

        def pause_assigned() -> None:
            assigned = consumer.assignment()
            if assigned:
                consumer.pause(assigned)

        def resume_assigned() -> None:
            assigned = consumer.assignment()
            if assigned:
                consumer.resume(assigned)

        def keepalive() -> None:
            consumer.poll(0)

        processed = 0
        try:
            while not self._stopping.is_set():
                if max_messages is not None and processed >= max_messages:
                    break
                message = consumer.poll(0.25)
                if message is None:
                    if max_messages is not None:
                        break
                    continue
                if message.error() is not None:
                    raise KafkaException(message.error())
                try:
                    event = ClipCutEvent.model_validate_json(message.value())
                except ValidationError:
                    sid = _invalid_message_session_id(message.value())
                    dlq_event = PipelineDlqEvent(
                        session_id=sid,
                        stage=PipelineMetricStage.vlm_enrich.value,
                        error_code="INVALID_CLIP_CUT_EVENT",
                        error_message="invalid clips.cut payload",
                    )
                    self._publish(self.settings.kafka_topic_dlq, dlq_key(sid), dlq_event)
                else:
                    self.handle_event(
                        event,
                        pause_cb=pause_assigned,
                        resume_cb=resume_assigned,
                        heartbeat_cb=keepalive,
                    )
                consumer.commit(message=message, asynchronous=False)
                processed += 1
        finally:
            consumer.close()
            if self._owns_producer and self.producer is not None:
                self.producer.flush(15.0)


def main() -> None:
    """Run the async VLM enrichment worker with configured production clients."""
    settings = get_settings()
    logging.basicConfig(level=settings.log_level)
    with ExitStack() as cleanup:
        engine = create_db_engine(settings)
        cleanup.callback(engine.dispose)
        store = create_s3_client(settings, public=False)
        cleanup.callback(store.close)
        worker = VLMWorker(settings, engine, store)
        cleanup.callback(getattr(worker.provider, "close", lambda: None))
        if worker.explanation_provider is not None:
            cleanup.callback(getattr(worker.explanation_provider, "close", lambda: None))

        def stop(_signal: int, _frame: object) -> None:
            worker.stop()

        signal.signal(signal.SIGINT, stop)
        signal.signal(signal.SIGTERM, stop)
        worker.run_forever()


if __name__ == "__main__":
    main()
