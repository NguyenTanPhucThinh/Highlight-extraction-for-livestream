"""Isolated Kafka offset probe for the dashboard telemetry endpoint."""

import sys

from confluent_kafka import Consumer, IsolationLevel, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

_GROUP_ID = "spark-highlight-consumer"


def read_lag(broker: str, topic_name: str, timeout_sec: float) -> int | None:
    """Fetch offsets for known partitions without joining the consumer group."""
    broker_config = {"bootstrap.servers": broker}
    admin = AdminClient(broker_config)
    topic = admin.list_topics(timeout=timeout_sec).topics.get(topic_name)
    if topic is None or topic.error is not None or not topic.partitions:
        return None
    partitions = [TopicPartition(topic_name, partition) for partition in topic.partitions]
    consumer = Consumer({**broker_config, "group.id": _GROUP_ID, "enable.auto.commit": False})
    try:
        offsets = consumer.committed(partitions, timeout=timeout_sec)
    finally:
        consumer.close()
    if any(part.error is not None for part in offsets):
        return None
    committed = {part: part.offset for part in offsets if part.offset >= 0}
    if not committed:
        return None
    latest = admin.list_offsets(
        {part: OffsetSpec.latest() for part in committed},
        isolation_level=IsolationLevel.READ_COMMITTED,
        request_timeout=timeout_sec,
    )
    return sum(max(0, future.result().offset - committed[part]) for part, future in latest.items())


def main() -> None:
    broker, topic, timeout = sys.argv[1:]
    try:
        lag = read_lag(broker, topic, float(timeout))
    except (KafkaException, TimeoutError):
        return
    if lag is not None:
        print(lag)


if __name__ == "__main__":
    main()
