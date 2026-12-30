"""Isolated Kafka offset and 7-topic topology probe for operator telemetry."""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Consumer, IsolationLevel, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from serving.common.tracing import sanitize_error_message, sanitize_trace_metadata

DEFAULT_TOPICS = (
    "livestream.media.segments",
    "livestream.frames.ready",
    "livestream.highlights.seeds",
    "livestream.highlights.ready",
    "livestream.clips.cut",
    "livestream.clips.ready",
    "livestream.pipeline.dlq",
)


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


def _unavailable_topology(
    topics: Sequence[str],
    consumer_groups: Sequence[tuple[str, str]],
    reason: str,
) -> dict[str, Any]:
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
                    for gid, tname in consumer_groups
                    if tname == topic_name
                ],
            }
            for topic_name in topics
        ],
        "dlq_count": 0,
        "dlq_preview": [],
    }


def _sample_dlq_messages(
    broker_config: dict[str, Any],
    dlq_topic: str,
    partition_bounds: list[tuple[int, int, int]],
    *,
    sample_limit: int,
    timeout_sec: float,
) -> list[dict[str, Any]]:
    if sample_limit <= 0 or not any(high > low for _, low, high in partition_bounds):
        return []
    assignments = [
        TopicPartition(dlq_topic, part_id, max(low, high - sample_limit))
        for part_id, low, high in partition_bounds
        if high > low
    ]
    if not assignments:
        return []

    consumer = Consumer(
        {
            **broker_config,
            "group.id": "operator-dlq-preview",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    items: list[dict[str, Any]] = []
    try:
        consumer.assign(assignments)
        empty_polls = 0
        max_polls = sample_limit + 5
        for _ in range(max_polls):
            if len(items) >= sample_limit:
                break
            msg = consumer.poll(min(timeout_sec, 0.25))
            if msg is None:
                empty_polls += 1
                if empty_polls >= 2:
                    break
                continue
            if msg.error() is not None:
                continue
            raw_obj: dict[str, Any] = {}
            raw_bytes = msg.value()
            if raw_bytes is not None:
                try:
                    decoded = json.loads(raw_bytes.decode("utf-8", errors="replace"))
                    if isinstance(decoded, Mapping):
                        raw_obj = dict(decoded)
                except (ValueError, TypeError):
                    raw_obj = {}

            raw_err = raw_obj.get("error_message")
            cleaned = sanitize_trace_metadata(raw_obj)
            sanitized_err = sanitize_error_message(
                str(raw_err) if raw_err is not None else None,
                max_len=300,
            )

            ts_iso: str | None = None
            ts_pair = msg.timestamp()
            if isinstance(ts_pair, tuple) and len(ts_pair) == 2 and ts_pair[1] and ts_pair[1] > 0:
                ts_iso = datetime.fromtimestamp(ts_pair[1] / 1000.0, tz=UTC).isoformat()

            entity_id = cleaned.get("entity_id")
            if entity_id is None and cleaned.get("segment_index") is not None:
                entity_id = str(cleaned["segment_index"])

            entry: dict[str, Any] = {
                "topic": msg.topic() or dlq_topic,
                "partition": int(msg.partition()),
                "offset": int(msg.offset()),
                "timestamp": ts_iso,
                "source_stage": cleaned.get("source_stage") or cleaned.get("stage"),
                "error_code": cleaned.get("error_code"),
                "error_message": sanitized_err,
                "session_id": cleaned.get("session_id"),
                "entity_id": str(entity_id) if entity_id is not None else None,
            }
            items.append(entry)
    except Exception:
        return items
    finally:
        consumer.close()
    return items[:sample_limit]


def probe_broker_topology(
    broker: str,
    topics: Sequence[str],
    consumer_groups: Sequence[tuple[str, str]],
    timeout_sec: float = 2.0,
    dlq_topic: str | None = None,
    dlq_sample_limit: int = 20,
) -> dict[str, Any]:
    """Probe partition offsets, consumer group lag, and sanitized DLQ samples across topics."""
    broker_config = {"bootstrap.servers": broker}
    admin = AdminClient(broker_config)
    try:
        cluster_meta = admin.list_topics(timeout=timeout_sec)
    except (KafkaException, TimeoutError, OSError):
        return _unavailable_topology(topics, consumer_groups, "broker_unreachable")

    topic_map = getattr(cluster_meta, "topics", None) or {}
    groups_by_topic: dict[str, list[str]] = {}
    for gid, tname in consumer_groups:
        groups_by_topic.setdefault(tname, []).append(gid)

    topic_rows: list[dict[str, Any]] = []
    dlq_count = 0
    dlq_bounds: list[tuple[int, int, int]] = []

    for topic_name in topics:
        t_meta = topic_map.get(topic_name)
        topic_groups = groups_by_topic.get(topic_name, [])
        if t_meta is None or getattr(t_meta, "error", None) is not None or not getattr(t_meta, "partitions", None):
            topic_rows.append(
                {
                    "topic": topic_name,
                    "status_reason": "topic_not_found",
                    "partitions": [],
                    "total_messages": 0,
                    "consumer_groups": [
                        {"group_id": gid, "committed_offset": None, "lag": None}
                        for gid in topic_groups
                    ],
                }
            )
            continue

        part_ids = sorted(t_meta.partitions)
        tps = [TopicPartition(topic_name, pid) for pid in part_ids]
        try:
            earliest_futures = admin.list_offsets(
                {tp: OffsetSpec.earliest() for tp in tps},
                isolation_level=IsolationLevel.READ_COMMITTED,
                request_timeout=timeout_sec,
            )
            latest_futures = admin.list_offsets(
                {tp: OffsetSpec.latest() for tp in tps},
                isolation_level=IsolationLevel.READ_COMMITTED,
                request_timeout=timeout_sec,
            )
        except (KafkaException, TimeoutError, OSError):
            return _unavailable_topology(topics, consumer_groups, "broker_unreachable")

        partition_rows: list[dict[str, Any]] = []
        high_by_part: dict[int, int] = {}
        msg_count_by_part: dict[int, int] = {}
        bounds_for_topic: list[tuple[int, int, int]] = []
        for tp in tps:
            low = int(earliest_futures[tp].result().offset)
            high = int(latest_futures[tp].result().offset)
            msg_count = max(0, high - low)
            high_by_part[tp.partition] = high
            msg_count_by_part[tp.partition] = msg_count
            bounds_for_topic.append((tp.partition, low, high))
            partition_rows.append(
                {
                    "partition": tp.partition,
                    "low_offset": low,
                    "high_offset": high,
                    "message_count": msg_count,
                }
            )
        total_messages = sum(row["message_count"] for row in partition_rows)
        if dlq_topic is not None and topic_name == dlq_topic:
            dlq_count = total_messages
            dlq_bounds = bounds_for_topic

        group_rows: list[dict[str, Any]] = []
        any_uncommitted = False
        for gid in topic_groups:
            consumer = Consumer({**broker_config, "group.id": gid, "enable.auto.commit": False})
            try:
                committed_parts = consumer.committed(tps, timeout=timeout_sec)
            finally:
                consumer.close()
            has_uncommitted_nonempty = any(
                part.offset < 0 and msg_count_by_part.get(part.partition, 0) > 0
                for part in committed_parts
            )
            all_uncommitted = bool(committed_parts) and all(part.offset < 0 for part in committed_parts)
            if (
                len(committed_parts) != len(tps)
                or any(part.error is not None for part in committed_parts)
                or has_uncommitted_nonempty
                or (total_messages > 0 and all_uncommitted)
            ):
                any_uncommitted = True
                valid_offsets = [part.offset for part in committed_parts if part.error is None and part.offset >= 0]
                group_rows.append(
                    {
                        "group_id": gid,
                        "committed_offset": sum(valid_offsets) if valid_offsets else None,
                        "lag": None,
                    }
                )
            else:
                committed_sum = sum(part.offset for part in committed_parts if part.offset >= 0)
                lag_sum = sum(
                    max(0, high_by_part.get(part.partition, 0) - part.offset)
                    for part in committed_parts
                    if part.offset >= 0
                )
                group_rows.append(
                    {
                        "group_id": gid,
                        "committed_offset": committed_sum,
                        "lag": lag_sum,
                    }
                )

        if total_messages == 0:
            topic_reason = "topic_empty"
        elif any_uncommitted:
            topic_reason = "no_committed_offsets"
        else:
            topic_reason = "ok"

        topic_rows.append(
            {
                "topic": topic_name,
                "status_reason": topic_reason,
                "partitions": partition_rows,
                "total_messages": total_messages,
                "consumer_groups": group_rows,
            }
        )

    dlq_preview = (
        _sample_dlq_messages(
            broker_config,
            dlq_topic,
            dlq_bounds,
            sample_limit=dlq_sample_limit,
            timeout_sec=timeout_sec,
        )
        if dlq_topic is not None and dlq_bounds
        else []
    )

    return {
        "probe_status": "ok",
        "status_reason": "ok",
        "topics": topic_rows,
        "dlq_count": dlq_count,
        "dlq_preview": dlq_preview,
    }


def main() -> None:
    args = sys.argv[1:]
    if args and args[0] == "--detailed-json":
        broker = args[1]
        timeout = float(args[2])
        pairs = args[3:]
        dlq_sample_limit = 20
        groups: list[tuple[str, str]] = []
        topics = list(DEFAULT_TOPICS)
        dlq_topic = DEFAULT_TOPICS[-1]
        for pair in pairs:
            if pair.startswith("--dlq-topic="):
                dlq_topic = pair.split("=", 1)[1]
                if dlq_topic not in topics:
                    topics.append(dlq_topic)
            elif pair.startswith("--dlq-limit="):
                dlq_sample_limit = max(0, int(pair.split("=", 1)[1]))
            elif "=" in pair:
                group, topic = pair.split("=", 1)
                groups.append((group, topic))
                if topic not in topics:
                    topics.append(topic)
        payload = probe_broker_topology(
            broker,
            topics,
            groups,
            timeout_sec=timeout,
            dlq_topic=dlq_topic,
            dlq_sample_limit=dlq_sample_limit,
        )
        print(json.dumps(payload, ensure_ascii=False))
        return

    broker, timeout, *pairs = args
    groups = [(group, topic) for group, topic in (pair.split("=", 1) for pair in pairs)]
    try:
        lag = read_lag(broker, groups, float(timeout))
    except (KafkaException, TimeoutError):
        return
    if lag is not None:
        print(lag)


if __name__ == "__main__":
    main()
