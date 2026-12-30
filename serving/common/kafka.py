"""Broker clients, delivery, and idempotent topic initialization."""

import json
import logging
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from threading import Lock
from time import monotonic
from typing import Any

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
)
from confluent_kafka.admin import AdminClient, NewTopic

from .config import Settings
from .events import (
    KafkaEventBase,
    clip_cut_key,
    clips_ready_key,
    dlq_key,
    frames_ready_key,
    highlight_seed_key,
    highlights_ready_key,
    media_segment_key,
)

__all__ = [
    "ALL_TOPICS",
    "MAX_EVENT_BYTES",
    "TOPIC_CLIPS_CUT",
    "TOPIC_CLIPS_READY",
    "TOPIC_FRAMES_READY",
    "TOPIC_HIGHLIGHTS_READY",
    "TOPIC_HIGHLIGHTS_SEEDS",
    "TOPIC_MEDIA_SEGMENTS",
    "TOPIC_PIPELINE_DLQ",
    "TopicSpec",
    "build_consumer_config",
    "build_producer_config",
    "clip_cut_key",
    "clips_ready_key",
    "create_consumer",
    "create_producer",
    "default_spark_lag_provider",
    "default_topic_specs",
    "deployed_consumer_groups",
    "dlq_key",
    "ensure_topics",
    "frames_ready_key",
    "get_consumer_lag_total",
    "highlight_seed_key",
    "highlights_ready_key",
    "media_segment_key",
    "probe_kafka_topology",
    "publish_event",
]

MAX_EVENT_BYTES = 64 * 1024

TOPIC_MEDIA_SEGMENTS = "livestream.media.segments"
TOPIC_FRAMES_READY = "livestream.frames.ready"
TOPIC_HIGHLIGHTS_SEEDS = "livestream.highlights.seeds"
TOPIC_HIGHLIGHTS_READY = "livestream.highlights.ready"
TOPIC_CLIPS_CUT = "livestream.clips.cut"
TOPIC_CLIPS_READY = "livestream.clips.ready"
TOPIC_PIPELINE_DLQ = "livestream.pipeline.dlq"
ALL_TOPICS = (
    TOPIC_MEDIA_SEGMENTS,
    TOPIC_FRAMES_READY,
    TOPIC_HIGHLIGHTS_SEEDS,
    TOPIC_HIGHLIGHTS_READY,
    TOPIC_CLIPS_CUT,
    TOPIC_CLIPS_READY,
    TOPIC_PIPELINE_DLQ,
)

_logger = logging.getLogger(__name__)
_lag_lock = Lock()
_lag_sample: tuple[tuple[Any, ...], float, int | None] | None = None


def default_spark_lag_provider(_settings: Settings) -> int | None:
    """Return None because Spark Structured Streaming checkpoints offsets instead of committing group offsets."""
    return None


def get_consumer_lag_total(settings: Settings, timeout_sec: float = 1.0) -> int | None:
    """Share a short-lived lag sample across concurrent telemetry requests."""
    global _lag_sample
    groups = deployed_consumer_groups(settings)
    key = (settings.kafka_bootstrap_servers, *[f"{group}={topic}" for group, topic in groups], timeout_sec)
    with _lag_lock:
        if _lag_sample is not None and _lag_sample[0] == key and monotonic() < _lag_sample[1]:
            return _lag_sample[2]
        lag = _run_lag_probe(settings.kafka_bootstrap_servers, groups, timeout_sec)
        _lag_sample = (key, monotonic() + 1.0, lag)
        return lag


def deployed_consumer_groups(settings: Settings) -> tuple[tuple[str, str], ...]:
    """Return deployed consumers that commit broker offsets (Spark uses checkpoints)."""
    return (
        ("feature-fanout", settings.kafka_topic_media_segments),
        ("clip-cutter", settings.kafka_topic_highlights_ready),
        ("vlm-worker", settings.kafka_topic_clips_cut),
    )


def _run_lag_probe(broker: str, groups: tuple[tuple[str, str], ...], timeout_sec: float) -> int | None:
    """Isolate librdkafka so a native fault cannot terminate the API process."""
    try:
        command = [sys.executable, "-m", "serving.common.kafka_lag_probe", broker, str(timeout_sec)]
        command.extend(f"{group_id}={topic_name}" for group_id, topic_name in groups)
        result = subprocess.run(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=3 * timeout_sec + 1,
            check=False,
        )
        if result.returncode:
            _logger.warning("Kafka lag helper exited with status %d", result.returncode)
            return None
        value = result.stdout.strip()
        return int(value) if value.isascii() and value.isdecimal() else None
    except (OSError, subprocess.TimeoutExpired, ValueError):
        return None


def _unavailable_topology_payload(settings: Settings, reason: str) -> dict[str, Any]:
    topics = [spec.name for spec in default_topic_specs(settings)]
    groups = deployed_consumer_groups(settings)
    return {
        "probe_status": "unavailable",
        "status_reason": reason,
        "topics": [
            {
                "topic": topic_name,
                "status_reason": reason,
                "partitions": [],
                "total_messages": 0,
                "consumer_groups": [
                    {"group_id": gid, "committed_offset": None, "lag": None}
                    for gid, tname in groups
                    if tname == topic_name
                ],
            }
            for topic_name in topics
        ],
        "dlq_count": 0,
        "dlq_preview": [],
    }


def probe_kafka_topology(
    settings: Settings,
    timeout_sec: float = 2.0,
    dlq_sample_limit: int = 20,
) -> dict[str, Any]:
    """Probe 7-topic Kafka topology and sanitized DLQ preview in an isolated subprocess."""
    groups = deployed_consumer_groups(settings)
    try:
        command = [
            sys.executable,
            "-m",
            "serving.common.kafka_lag_probe",
            "--detailed-json",
            settings.kafka_bootstrap_servers,
            str(timeout_sec),
            f"--dlq-topic={settings.kafka_topic_dlq}",
            f"--dlq-limit={max(0, int(dlq_sample_limit))}",
        ]
        command.extend(f"{group_id}={topic_name}" for group_id, topic_name in groups)
        result = subprocess.run(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=3 * timeout_sec + 1,
            check=False,
        )
        if result.returncode:
            _logger.warning("Kafka topology probe exited with status %d", result.returncode)
            return _unavailable_topology_payload(settings, "probe_failed")
        parsed = json.loads(result.stdout.strip() or "{}")
        if not isinstance(parsed, dict) or "topics" not in parsed:
            return _unavailable_topology_payload(settings, "invalid_probe_response")
        return parsed
    except subprocess.TimeoutExpired:
        return _unavailable_topology_payload(settings, "probe_timeout")
    except (OSError, ValueError, json.JSONDecodeError):
        return _unavailable_topology_payload(settings, "broker_unreachable")


@dataclass(frozen=True)
class TopicSpec:
    """A configured topic and its local cluster sizing."""

    name: str
    num_partitions: int
    replication_factor: int = 1


def default_topic_specs(settings: Settings) -> list[TopicSpec]:
    """List the seven v2 claim-check topics in pipeline order."""
    return [
        TopicSpec(settings.kafka_topic_media_segments, settings.kafka_segment_partitions),
        TopicSpec(settings.kafka_topic_frames_ready, settings.kafka_frames_partitions),
        TopicSpec(settings.kafka_topic_highlights_seeds, settings.kafka_highlight_partitions),
        TopicSpec(settings.kafka_topic_highlights_ready, settings.kafka_highlight_partitions),
        TopicSpec(settings.kafka_topic_clips_cut, settings.kafka_highlight_partitions),
        TopicSpec(settings.kafka_topic_clips_ready, settings.kafka_highlight_partitions),
        TopicSpec(settings.kafka_topic_dlq, settings.kafka_highlight_partitions),
    ]


def build_producer_config(settings: Settings, **overrides: Any) -> dict[str, Any]:
    """Default to ordered, idempotent delivery to the configured broker."""
    return {"bootstrap.servers": settings.kafka_bootstrap_servers, "enable.idempotence": True, **overrides}


def build_consumer_config(settings: Settings, group_id: str, **overrides: Any) -> dict[str, Any]:
    """Read from the earliest offset for new groups and leave commits to callers."""
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        **overrides,
    }


def create_producer(settings: Settings, **overrides: Any) -> Producer:
    """Create a producer using shared defaults and per-service overrides."""
    return Producer(build_producer_config(settings, **overrides))


def create_consumer(
    settings: Settings,
    group_id: str,
    topics: Sequence[str] | None = None,
    **overrides: Any,
) -> Consumer:
    """Create a consumer and subscribe when topics are supplied."""
    consumer = Consumer(build_consumer_config(settings, group_id, **overrides))
    if topics:
        consumer.subscribe(list(topics))
    return consumer


def publish_event(producer: Any, topic: str, key: str, event: KafkaEventBase, *, flush: bool = False) -> bytes:
    """Enqueue UTF-8 JSON, optionally waiting for broker delivery of this event."""
    validated = type(event).model_validate(event.model_dump(mode="python", warnings="error"))
    value = validated.model_dump_json().encode("utf-8")
    if len(value) > MAX_EVENT_BYTES:
        raise ValueError(f"event exceeds the {MAX_EVENT_BYTES // 1024} KiB claim-check limit")

    if not flush:
        producer.produce(topic, key=key.encode("utf-8"), value=value)
        producer.poll(0)
        return value

    delivery_error: KafkaError | None = None

    def on_delivery(error: KafkaError | None, _message: Message) -> None:
        nonlocal delivery_error
        delivery_error = error

    producer.produce(topic, key=key.encode("utf-8"), value=value, on_delivery=on_delivery)
    remaining = producer.flush(15.0)
    if delivery_error is not None:
        raise KafkaException(delivery_error)
    if remaining:
        raise TimeoutError("producer did not drain within the delivery timeout")
    return value


def ensure_topics(settings: Settings, admin_client: Any | None = None, timeout_sec: float = 15.0) -> list[str]:
    """Create the configured topics and tolerate concurrent or repeated initialization."""
    admin = admin_client
    if admin is None:
        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    specs = default_topic_specs(settings)
    topics = [NewTopic(spec.name, spec.num_partitions, spec.replication_factor) for spec in specs]
    futures = admin.create_topics(topics, request_timeout=timeout_sec)
    for spec in specs:
        try:
            futures[spec.name].result(timeout=timeout_sec)
        except KafkaException as exc:
            error = exc.args[0] if exc.args else None
            if isinstance(error, KafkaError) and error.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                continue
            raise
    return [spec.name for spec in specs]
