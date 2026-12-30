"""Phase 4 blind TDD Red tests for Track B: 7-topic Kafka probe, DLQ preview, and Spark lag."""

from __future__ import annotations

import importlib
import json
import subprocess
import sys
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from confluent_kafka import KafkaException
from phase4_fixtures import MemoryS3, Producer, ready, settings, state, step
from sqlalchemy import Engine, create_engine, event, text
from sqlalchemy.dialects import postgresql

from serving.common import kafka, kafka_lag_probe
from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements
from serving.common.events import PipelineDlqEvent

ALL_7_TOPICS = (
    "livestream.media.segments",
    "livestream.frames.ready",
    "livestream.highlights.seeds",
    "livestream.highlights.ready",
    "livestream.clips.cut",
    "livestream.clips.ready",
    "livestream.pipeline.dlq",
)


@pytest.fixture
def engine(tmp_path: Path) -> Iterator[Engine]:
    db = create_engine(f"sqlite:///{tmp_path / 'phase4_lag.sqlite'}")

    @event.listens_for(db, "connect")
    def _configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.create_function("NOW", 0, lambda: datetime.now(UTC).isoformat())
        connection.create_function("GREATEST", 2, max)

    with db.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)
    yield db
    db.dispose()


class _CommittedPart:
    def __init__(self, topic: str, partition: int, offset: int) -> None:
        self.topic = topic
        self.partition = partition
        self.offset = offset
        self.error = None


class _FakeKafkaMsg:
    def __init__(
        self,
        *,
        topic: str,
        partition: int,
        offset: int,
        value: bytes,
        ts_ms: int = 1767088915000,
    ) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._value = value
        self._ts_ms = ts_ms

    def error(self):
        return None

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def value(self) -> bytes:
        return self._value

    def timestamp(self) -> tuple[int, int]:
        return (1, self._ts_ms)


def _install_topology_mocks(
    monkeypatch,
    *,
    topic_partitions: dict[str, dict[int, tuple[int, int]]],
    committed_by_group: dict[tuple[str, str, int], int],
    dlq_messages: list[_FakeKafkaMsg] | None = None,
    fail_list_topics: Exception | None = None,
):
    def admin_factory(_config):
        def list_topics(timeout=None):
            if fail_list_topics is not None:
                raise fail_list_topics
            topics_meta = {
                t: SimpleNamespace(partitions={p: None for p in parts}, error=None)
                for t, parts in topic_partitions.items()
            }
            return SimpleNamespace(topics=topics_meta)

        def list_offsets(parts_map, **kwargs):
            results = {}
            for tp, spec in parts_map.items():
                low, high = topic_partitions[tp.topic][tp.partition]
                # Spec differentiates earliest vs latest in confluent_kafka; support both OffsetSpec attrs/sentinel
                spec_name = repr(spec).lower()
                is_earliest = "earliest" in spec_name or getattr(spec, "value", None) == -2
                offset = low if is_earliest else high
                results[tp] = SimpleNamespace(result=lambda off=offset: SimpleNamespace(offset=off))
            return results

        return SimpleNamespace(list_topics=list_topics, list_offsets=list_offsets)

    def consumer_factory(config):
        group_id = config.get("group.id", "")
        poll_queue = list(dlq_messages or [])

        def committed(parts, timeout=None):
            return [
                _CommittedPart(
                    tp.topic,
                    tp.partition,
                    committed_by_group.get((group_id, tp.topic, tp.partition), -1001),
                )
                for tp in parts
            ]

        def get_watermark_offsets(tp, timeout=None, cached=False):
            return topic_partitions[tp.topic][tp.partition]

        def assign(parts):
            return None

        def poll(timeout=0.1):
            return poll_queue.pop(0) if poll_queue else None

        return SimpleNamespace(
            committed=committed,
            get_watermark_offsets=get_watermark_offsets,
            assign=assign,
            poll=poll,
            close=lambda: None,
        )

    monkeypatch.setattr(kafka_lag_probe, "AdminClient", admin_factory)
    monkeypatch.setattr(kafka_lag_probe, "Consumer", consumer_factory)


# ===========================================================================
# AC 5: Backward Compatibility of Lag Probe
# ===========================================================================


def test_ac5_legacy_read_group_lag_and_cli_remain_backward_compatible(monkeypatch):
    _install_topology_mocks(
        monkeypatch,
        topic_partitions={"livestream.media.segments": {0: (0, 10), 1: (0, 10)}},
        committed_by_group={
            ("feature-fanout", "livestream.media.segments", 0): 7,
            ("feature-fanout", "livestream.media.segments", 1): 8,
        },
    )
    assert (
        kafka_lag_probe.read_group_lag("broker:9092", "feature-fanout", "livestream.media.segments", 1.0)
        == 5
    )
    assert (
        kafka_lag_probe.read_lag(
            "broker:9092",
            [("feature-fanout", "livestream.media.segments")],
            1.0,
        )
        == 5
    )

    # Legacy CLI returns plain numeric lag (or blank on failure) without flags
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "serving.common.kafka_lag_probe",
            "127.0.0.1:1",
            "0.2",
            "feature-fanout=livestream.media.segments",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=5,
    )
    assert proc.returncode == 0
    assert proc.stdout.strip() == ""


# ===========================================================================
# AC 6: 7-Topic Broker Topology Probe & Explicit Reasons
# ===========================================================================


def test_ac6_probe_broker_topology_covers_all_7_topics_with_explicit_status_reasons(monkeypatch):
    topic_partitions = {
        "livestream.media.segments": {0: (0, 10), 1: (0, 12)},
        "livestream.frames.ready": {0: (0, 20)},
        "livestream.highlights.seeds": {0: (0, 0)},  # empty topic
        "livestream.highlights.ready": {0: (0, 5)},  # uncommitted consumer group
        "livestream.clips.cut": {0: (0, 8)},
        "livestream.clips.ready": {0: (0, 8)},
        # livestream.pipeline.dlq intentionally omitted -> topic_not_found
    }
    committed = {
        ("feature-fanout", "livestream.media.segments", 0): 8,
        ("feature-fanout", "livestream.media.segments", 1): 10,
        ("clip-cutter", "livestream.highlights.ready", 0): -1001,
        ("vlm-worker", "livestream.clips.cut", 0): 7,
        ("api-sse", "livestream.clips.ready", 0): 8,
    }
    _install_topology_mocks(
        monkeypatch,
        topic_partitions=topic_partitions,
        committed_by_group=committed,
    )

    consumer_groups = [
        ("feature-fanout", "livestream.media.segments"),
        ("clip-cutter", "livestream.highlights.ready"),
        ("vlm-worker", "livestream.clips.cut"),
        ("api-sse", "livestream.clips.ready"),
    ]
    result = kafka_lag_probe.probe_broker_topology(
        "broker:9092",
        ALL_7_TOPICS,
        consumer_groups,
        timeout_sec=1.0,
        dlq_topic="livestream.pipeline.dlq",
        dlq_sample_limit=20,
    )

    assert result["probe_status"] == "ok"
    assert result["status_reason"] != "N/A"
    topics_by_name = {t["topic"]: t for t in result["topics"]}
    assert set(topics_by_name) == set(ALL_7_TOPICS)

    seg_topic = topics_by_name["livestream.media.segments"]
    assert seg_topic["status_reason"] == "ok"
    assert seg_topic["total_messages"] == 22
    assert seg_topic["partitions"] == [
        {"partition": 0, "low_offset": 0, "high_offset": 10, "message_count": 10},
        {"partition": 1, "low_offset": 0, "high_offset": 12, "message_count": 12},
    ]
    assert seg_topic["consumer_groups"][0] == {
        "group_id": "feature-fanout",
        "committed_offset": 18,
        "lag": 4,
    }

    empty_topic = topics_by_name["livestream.highlights.seeds"]
    assert empty_topic["total_messages"] == 0
    assert empty_topic["status_reason"] == "topic_empty"

    uncommitted_topic = topics_by_name["livestream.highlights.ready"]
    assert uncommitted_topic["status_reason"] == "no_committed_offsets"
    assert uncommitted_topic["consumer_groups"][0]["lag"] is None

    missing_topic = topics_by_name["livestream.pipeline.dlq"]
    assert missing_topic["status_reason"] == "topic_not_found"

    # Never bare "N/A" anywhere
    for t in result["topics"]:
        assert t["status_reason"] != "N/A"


def test_ac6_probe_broker_topology_unreachable_broker_returns_explicit_unavailable(monkeypatch):
    _install_topology_mocks(
        monkeypatch,
        topic_partitions={},
        committed_by_group={},
        fail_list_topics=KafkaException("broker unreachable"),
    )

    result = kafka_lag_probe.probe_broker_topology(
        "broker:9092",
        ALL_7_TOPICS,
        [("feature-fanout", "livestream.media.segments")],
        timeout_sec=0.5,
        dlq_topic="livestream.pipeline.dlq",
    )
    assert result["probe_status"] == "unavailable"
    assert result["status_reason"] == "broker_unreachable"
    assert {t["topic"] for t in result["topics"]} == set(ALL_7_TOPICS)
    assert all(t["status_reason"] != "N/A" for t in result["topics"])


def test_ac6_probe_kafka_topology_wrapper_handles_subprocess_timeout_gracefully(monkeypatch):
    def _raise_timeout(command, **kwargs):
        raise subprocess.TimeoutExpired(command, kwargs.get("timeout", 2))

    monkeypatch.setattr(kafka.subprocess, "run", _raise_timeout)
    res = kafka.probe_kafka_topology(Settings(_env_file=None), timeout_sec=1.0)
    assert res["probe_status"] == "unavailable"
    assert res["status_reason"] != "N/A"
    assert {t["topic"] for t in res["topics"]} == set(ALL_7_TOPICS)


# ===========================================================================
# AC 7: Bounded Sanitized DLQ Preview & --detailed-json CLI Mode
# ===========================================================================


def test_ac7_dlq_preview_is_bounded_and_strips_raw_media_secrets_and_tracebacks(monkeypatch):
    sid = str(uuid4())
    fake_sk = "sk-" + "z" * 28
    valid_dlq = PipelineDlqEvent(
        session_id=sid,
        stage="vlm_enrich",
        segment_index=None,
        error_code="VLM_TIMEOUT",
        error_message="Timed out after 3 retries",
        original_payload={"clip_minio_uri": "s3://highlight-lake/clips/s/h.mp4"},
    ).model_dump_json().encode("utf-8")

    dirty_dlq = json.dumps(
        {
            "session_id": sid,
            "stage": "feature_encode",
            "error_code": "ENCODE_ERR",
            "error_message": (
                "Traceback (most recent call last):\n"
                '  File "worker.py", line 9\n'
                f"RuntimeError: bad token {fake_sk}"
            ),
            "video_bytes": "AAAA",
            "audio_bytes": "BBBB",
            "image_vector_bytes": "CCCC",
            "api_key": fake_sk,
            "viewer_username": "secret_viewer_99",
            "entity_id": "seg-4",
        }
    ).encode("utf-8")

    dlq_msgs = [
        _FakeKafkaMsg(topic="livestream.pipeline.dlq", partition=0, offset=0, value=dirty_dlq),
        _FakeKafkaMsg(topic="livestream.pipeline.dlq", partition=0, offset=1, value=valid_dlq),
        _FakeKafkaMsg(topic="livestream.pipeline.dlq", partition=0, offset=2, value=valid_dlq),
        _FakeKafkaMsg(topic="livestream.pipeline.dlq", partition=0, offset=3, value=valid_dlq),
        _FakeKafkaMsg(topic="livestream.pipeline.dlq", partition=0, offset=4, value=valid_dlq),
    ]
    topic_partitions = {t: {0: (0, 5 if t == "livestream.pipeline.dlq" else 1)} for t in ALL_7_TOPICS}
    _install_topology_mocks(
        monkeypatch,
        topic_partitions=topic_partitions,
        committed_by_group={},
        dlq_messages=dlq_msgs,
    )

    result = kafka_lag_probe.probe_broker_topology(
        "broker:9092",
        ALL_7_TOPICS,
        [],
        timeout_sec=1.0,
        dlq_topic="livestream.pipeline.dlq",
        dlq_sample_limit=2,
    )

    assert result["dlq_count"] == 5
    preview = result["dlq_preview"]
    assert len(preview) == 2

    allowed_keys = {
        "topic",
        "partition",
        "offset",
        "timestamp",
        "source_stage",
        "error_code",
        "error_message",
        "session_id",
        "entity_id",
    }
    serialized = json.dumps(preview)
    for forbidden in ("video_bytes", "audio_bytes", "image_vector_bytes", fake_sk, "secret_viewer_99", "Traceback"):
        assert forbidden not in serialized

    for item in preview:
        assert set(item).issubset(allowed_keys)
        assert item["topic"] == "livestream.pipeline.dlq"
        assert item["session_id"] == sid


def test_ac7_cli_detailed_json_outputs_valid_7_topic_topology():
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "serving.common.kafka_lag_probe",
            "--detailed-json",
            "127.0.0.1:1",
            "0.2",
            "feature-fanout=livestream.media.segments",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=5,
    )
    assert proc.returncode == 0
    payload = json.loads(proc.stdout)
    assert payload["probe_status"] == "unavailable"
    assert payload["status_reason"] == "broker_unreachable"
    assert {t["topic"] for t in payload["topics"]} == set(ALL_7_TOPICS)
    assert "dlq_count" in payload
    assert "dlq_preview" in payload


# ===========================================================================
# AC 8: Real Spark Checkpoint Lag Computation & Persistence
# ===========================================================================


def test_ac8_compute_spark_batch_lag_handles_flat_nested_and_none_offsets():
    streaming_job = importlib.import_module("serving.spark.streaming_job")
    compute = streaming_job.compute_spark_batch_lag

    flat = compute({"0": 15, "1": 20}, {"0": 12, "1": 18})
    assert flat["per_partition_lag"] == {"0": 3, "1": 2}
    assert flat["total_lag"] == 5

    nested = compute(
        {"livestream.frames.ready": {"0": 25, "1": 30}},
        {"livestream.frames.ready": {"0": 25, "1": 27}},
    )
    assert nested["per_partition_lag"] == {"0": 0, "1": 3}
    assert nested["total_lag"] == 3

    # Clamps negative lag to 0
    clamped = compute({"0": 5}, {"0": 10})
    assert clamped["per_partition_lag"] == {"0": 0}
    assert clamped["total_lag"] == 0

    empty = compute(None, None)
    assert empty["total_lag"] is None
    assert empty["per_partition_lag"] == {}


def test_ac8_extract_progress_offsets_parses_spark_last_progress_payload():
    streaming_job = importlib.import_module("serving.spark.streaming_job")
    progress = {
        "batchId": 42,
        "timestamp": "2026-12-30T10:15:00.000Z",
        "sources": [
            {
                "description": "KafkaV2[Subscribe[livestream.frames.ready]]",
                "startOffset": json.dumps({"livestream.frames.ready": {"0": 10, "1": 20}}),
                "endOffset": json.dumps({"livestream.frames.ready": {"0": 14, "1": 20}}),
                "latestOffset": json.dumps({"livestream.frames.ready": {"0": 16, "1": 23}}),
            }
        ],
    }
    committed, latest = streaming_job.extract_progress_offsets(progress)
    assert committed == {"0": 14, "1": 20}
    assert latest == {"0": 16, "1": 23}


def test_ac8_system_settings_and_persist_spark_checkpoint_lag_on_sqlite_and_postgres(engine: Engine):
    db_mod = importlib.import_module("serving.common.db")
    streaming_job = importlib.import_module("serving.spark.streaming_job")

    ts = datetime(2026, 12, 30, 10, 20, 0, tzinfo=UTC)
    payload = streaming_job.persist_spark_checkpoint_lag(
        engine,
        source_topic="livestream.frames.ready",
        latest_batch_id=128,
        committed_offsets={"0": 210, "1": 195},
        estimated_lag=4,
        per_partition_lag={"0": 1, "1": 3},
        last_batch_at=ts,
    )
    assert payload["source_topic"] == "livestream.frames.ready"
    assert payload["latest_batch_id"] == 128
    assert payload["estimated_lag"] == 4

    # Upsert a second time with updated batch_id and lag=0
    streaming_job.persist_spark_checkpoint_lag(
        engine,
        source_topic="livestream.frames.ready",
        latest_batch_id=129,
        committed_offsets={"0": 211, "1": 198},
        estimated_lag=0,
        per_partition_lag={"0": 0, "1": 0},
        last_batch_at=ts,
    )

    stored = db_mod.read_system_setting(engine, db_mod.SPARK_CHECKPOINT_LAG_SETTING_KEY)
    assert stored is not None
    assert stored["latest_batch_id"] == 129
    assert stored["estimated_lag"] == 0
    assert stored["committed_offsets"] == {"0": 211, "1": 198}
    assert stored["per_partition_lag"] == {"0": 0, "1": 0}

    # PostgreSQL dialect upsert parity check
    pg_conn = Mock()
    pg_conn.dialect = postgresql.dialect()
    db_mod.upsert_system_setting(pg_conn, "operator.spark_checkpoint_lag", {"estimated_lag": 2})
    pg_sql = str(pg_conn.execute.call_args.args[0]).upper()
    assert "ON CONFLICT" in pg_sql and "DO UPDATE" in pg_sql


def test_ac8_process_stateful_microbatch_persists_real_kafka_lag_and_checkpoint_setting(engine: Engine):
    db_mod = importlib.import_module("serving.common.db")
    sinks_mod = importlib.import_module("serving.spark.sinks")
    sid = str(uuid4())
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO sessions (id, source_mode, status) VALUES (:id, 'replay', 'STREAMING')"),
            {"id": sid},
        )
    events = [ev.model_copy(update={"session_id": sid}) for ev in ready(final=True)]
    stream_state = state()
    stream_state.session_id = sid
    output = step(stream_state, events)

    sink = sinks_mod.SparkSinkWriter(
        settings(),
        engine=engine,
        s3_client=MemoryS3(),
        producer=Producer(),
    )
    lag_payload = {
        "source_topic": "livestream.frames.ready",
        "latest_batch_id": 7,
        "committed_offsets": {"0": 10, "1": 12},
        "estimated_lag": 5,
        "per_partition_lag": {"0": 2, "1": 3},
        "last_batch_at": datetime.now(UTC).isoformat(),
    }
    sinks_mod.process_stateful_microbatch(
        [output],
        sink=sink,
        batch_id=7,
        duration_ms=25,
        kafka_lag=5,
        checkpoint_lag_payload=lag_payload,
    )

    with engine.connect() as conn:
        lag_val = conn.execute(
            text(
                "SELECT kafka_lag FROM pipeline_metrics "
                "WHERE stage = 'spark_microbatch' ORDER BY id DESC LIMIT 1"
            )
        ).scalar_one()
    assert lag_val == 5

    stored = db_mod.read_system_setting(engine, db_mod.SPARK_CHECKPOINT_LAG_SETTING_KEY)
    assert stored is not None
    assert stored["latest_batch_id"] == 7
    assert stored["estimated_lag"] == 5
