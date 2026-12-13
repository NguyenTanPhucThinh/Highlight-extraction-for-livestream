"""Isolated Kafka offset probe for the dashboard telemetry endpoint."""

import sys

from confluent_kafka import Consumer, IsolationLevel, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec


def read_group_lag(broker: str, group_id: str, topic_name: str, timeout_sec: float) -> int | None:
    """Return a consumer group's committed lag, or None unless every partition is committed.

    Attributing lag from a partial partition subset would understate a real backlog, so the
    probe declines any group that has not committed to all of its topic's partitions.
    """
    broker_config = {"bootstrap.servers": broker}
    admin = AdminClient(broker_config)
    topic = admin.list_topics(timeout=timeout_sec).topics.get(topic_name)
    if topic is None or topic.error is not None or not topic.partitions:
        return None
    partitions = [TopicPartition(topic_name, partition) for partition in topic.partitions]
    consumer = Consumer({**broker_config, "group.id": group_id, "enable.auto.commit": False})
    try:
        offsets = consumer.committed(partitions, timeout=timeout_sec)
    finally:
        consumer.close()
    if len(offsets) != len(partitions) or any(part.error is not None for part in offsets):
        return None
    committed = {part: part.offset for part in offsets}
    if any(offset < 0 for offset in committed.values()):
        return None
    latest = admin.list_offsets(
        {part: OffsetSpec.latest() for part in committed},
        isolation_level=IsolationLevel.READ_COMMITTED,
        request_timeout=timeout_sec,
    )
    return sum(max(0, future.result().offset - committed[part]) for part, future in latest.items())


def read_lag(broker: str, groups: list[tuple[str, str]], timeout_sec: float) -> int | None:
    """Sum lag across the deployed consumer groups, or None when any group is unattributable."""
    total = 0
    for group_id, topic_name in groups:
        lag = read_group_lag(broker, group_id, topic_name, timeout_sec)
        if lag is None:
            return None
        total += lag
    return total


def main() -> None:
    broker, timeout, *pairs = sys.argv[1:]
    groups = [(group, topic) for group, topic in (pair.split("=", 1) for pair in pairs)]
    try:
        lag = read_lag(broker, groups, float(timeout))
    except (KafkaException, TimeoutError):
        return
    if lag is not None:
        print(lag)


if __name__ == "__main__":
    main()
