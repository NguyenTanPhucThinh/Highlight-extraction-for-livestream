"""Broker clients, delivery, and idempotent topic initialization."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from confluent_kafka import (
    Consumer,
    ConsumerGroupTopicPartitions,
    IsolationLevel,
    KafkaError,
    KafkaException,
    Message,
    Producer,
)
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec

from .config import Settings
from .events import KafkaEventBase

MAX_EVENT_BYTES = 64 * 1024

def get_consumer_lag_total(settings: Settings, timeout_sec: float = 1.0) -> int | None:
    """Read lag for the Spark consumer's committed partitions without joining its group."""
    group_id = "spark-highlight-consumer"
    try:
        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
        request = ConsumerGroupTopicPartitions(group_id)
        committed = admin.list_consumer_group_offsets([request], request_timeout=timeout_sec)[group_id].result()
        partitions = [
            part for part in committed.topic_partitions or () if part.topic == settings.kafka_topic_audio_chunks
        ]
        if not partitions or any(part.error is not None or part.offset < 0 for part in partitions):
            return None
        latest = admin.list_offsets(
            {part: OffsetSpec.latest() for part in partitions},
            isolation_level=IsolationLevel.READ_COMMITTED,
            request_timeout=timeout_sec,
        )
        return sum(max(0, latest[part].result().offset - part.offset) for part in partitions)
    except (KafkaException, TimeoutError):
        return None


@dataclass(frozen=True)
class TopicSpec:
    """A configured topic and its local cluster sizing."""

    name: str
    num_partitions: int
    replication_factor: int = 1


def default_topic_specs(settings: Settings) -> list[TopicSpec]:
    """List the five claim-check topics in pipeline order."""
    return [
        TopicSpec(settings.kafka_topic_video_uploaded, 3),
        TopicSpec(settings.kafka_topic_audio_chunks, settings.kafka_chunk_partitions),
        TopicSpec(settings.kafka_topic_highlights_ready, 3),
        TopicSpec(settings.kafka_topic_clips_ready, 3),
        TopicSpec(settings.kafka_topic_dlq, 3),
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
    settings: Settings, group_id: str, topics: Sequence[str] | None = None, **overrides: Any
) -> Consumer:
    """Create a consumer and subscribe when topics are supplied."""
    consumer = Consumer(build_consumer_config(settings, group_id, **overrides))
    if topics:
        consumer.subscribe(list(topics))
    return consumer


def publish_event(producer: Any, topic: str, key: str, event: KafkaEventBase, *, flush: bool = False) -> bytes:
    """Enqueue UTF-8 JSON, optionally waiting for broker delivery of this event."""
    event = type(event).model_validate(event.model_dump(mode="python", warnings="error"))
    value = event.model_dump_json().encode("utf-8")
    if len(value) > MAX_EVENT_BYTES:
        raise ValueError("event exceeds the 64 KiB claim-check limit")

    if not flush:
        producer.produce(topic, key=key.encode("utf-8"), value=value)
        producer.poll(0)
        return value

    delivery_error = None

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
            error = exc.args[0]
            if not isinstance(error, KafkaError) or error.code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    return [spec.name for spec in specs]
