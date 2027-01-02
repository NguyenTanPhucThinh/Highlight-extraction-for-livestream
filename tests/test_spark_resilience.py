"""Regression tests for F1 crash-window first-writer stability and F2 bounded df_count."""

from __future__ import annotations

import io
from collections.abc import Mapping

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from phase4_fixtures import BUCKET, SESSION, Features, MemoryS3, Models, Producer, ready, settings, step, uri

from serving.common.events import HighlightSeedEvent, HighlightsReadyEvent
from serving.common.storage import features_frames_parquet_key, features_prefix, features_segments_jsonl_key
from serving.common.stt import TranscriptSegment
from serving.model_service.expansion import LinearClipExpander, default_sample_expansion_head
from serving.spark.interval_decoder import (
    PipelineConfig,
    ResolvedSeedDecision,
    SessionStreamState,
    StatefulStepOutput,
)
from serving.spark.model_client import ModelClientError
from serving.spark.sinks import SparkSinkWriter


class _FakeResult:
    def __init__(self, rows: list[dict] | None = None) -> None:
        self._rows = rows or []

    def mappings(self) -> _FakeResult:
        return self

    def all(self) -> list[dict]:
        return list(self._rows)

    def one_or_none(self) -> dict | None:
        return self._rows[0] if self._rows else None

    def scalar_one_or_none(self):
        if not self._rows:
            return None
        first = self._rows[0]
        return next(iter(first.values())) if isinstance(first, Mapping) else first


class _FakeConnection:
    def __init__(self, db: StatefulFakeDb) -> None:
        self._db = db

    def execute(self, statement, params=None) -> _FakeResult:
        sql = str(statement).lower()
        params = dict(params or {})
        if "from highlight_seeds s" in sql and "and s.id = :seed_id" in sql:
            return _FakeResult(self._db.query_seed(params["session_id"], params["seed_id"]))
        if "from highlight_seeds s" in sql:
            return _FakeResult(self._db.query_session_seeds(params["session_id"]))
        if "insert into highlight_seeds" in sql:
            self._db.upsert_seed(params)
        elif "insert into highlights" in sql:
            self._db.upsert_highlight(params)
        return _FakeResult()


class _TxContext:
    def __init__(self, db: StatefulFakeDb) -> None:
        self._db = db

    def __enter__(self) -> _FakeConnection:
        return _FakeConnection(self._db)

    def __exit__(self, exc_type, exc, tb) -> None:
        return None


class StatefulFakeDb:
    """Minimal SQLAlchemy-compatible stateful DB supporting F1 seed/highlight queries."""

    def __init__(self) -> None:
        self.seeds: dict[str, dict] = {}
        self.highlights: dict[str, dict] = {}
        self.highlight_inserts = 0

    def begin(self) -> _TxContext:
        return _TxContext(self)

    def connect(self) -> _TxContext:
        return _TxContext(self)

    def upsert_seed(self, params: dict) -> None:
        seed_id = str(params["id"])
        self.seeds[seed_id] = dict(params)

    def upsert_highlight(self, params: dict) -> None:
        self.highlight_inserts += 1
        highlight_id = str(params["id"])
        self.highlights[highlight_id] = dict(params)

    def _joined_row(self, seed_row: dict) -> dict:
        highlight = next(
            (row for row in self.highlights.values()
             if row["session_id"] == seed_row["session_id"] and row["source_seed_id"] == seed_row["id"]),
            None,
        )
        return {
            "seed_id": seed_row["id"],
            "seed_status": seed_row["status"],
            "run_start_frame": seed_row["run_start_frame"],
            "seed_sec": seed_row["seed_sec"],
            "highlight_id": highlight["id"] if highlight else None,
            "batch_seq": highlight["batch_seq"] if highlight else None,
            "source_seed_id": highlight["source_seed_id"] if highlight else None,
            "start_sec": highlight["start_sec"] if highlight else None,
            "end_sec": highlight["end_sec"] if highlight else None,
            "confidence": highlight["confidence"] if highlight else None,
            "expansion_mode": highlight["expansion_mode"] if highlight else None,
            "head_version": highlight["head_version"] if highlight else None,
            "metadata": highlight["metadata"] if highlight else None,
        }

    def query_seed(self, session_id: str, seed_id: str) -> list[dict]:
        seed_row = self.seeds.get(seed_id)
        if seed_row is None or seed_row["session_id"] != session_id:
            return []
        return [self._joined_row(seed_row)]

    def query_session_seeds(self, session_id: str) -> list[dict]:
        return [
            self._joined_row(seed_row)
            for seed_row in self.seeds.values()
            if seed_row["session_id"] == session_id
        ]


def test_f1_crash_after_sink_commit_restores_first_writer_decision_on_replay():
    """Crash after fixed-fallback sink commit/publish must preserve first-writer identity on learned retry."""
    db = StatefulFakeDb()
    store, producer = MemoryS3(), Producer()
    sink = SparkSinkWriter(settings(), engine=db, s3_client=store, producer=producer)

    scores = {0: 0.9, 1: 0.9, 2: 0.9, 21: 0.9, 22: 0.9, 23: 0.9}
    prefix = [event for index in range(20) for event in ready(index)]
    initial_state = SessionStreamState(SESSION)
    prefix_output = step(initial_state, prefix, Models(scores))
    sink.write_step_output(prefix_output)
    assert len(prefix_output.seed_events) == 2
    assert len(db.highlights) == 0
    pre_resolution_checkpoint = initial_state.to_json()

    # Attempt 1: expand times out -> fixed fallback [0.0, 130.0], committed to DB and published to Kafka,
    # then process crashes before Spark commits the micro-batch checkpoint.
    attempt1_state = SessionStreamState.from_json(pre_resolution_checkpoint)
    timeout_models = Models(scores, expand_error=ModelClientError("timeout", retryable=True))
    attempt1_output = attempt1_state.process_events(
        ready(20), model_client=timeout_models, feature_loader=Features(), now_ms=100_000,
        resolved_seed_lookup=lambda seed_id: sink.load_resolved_seed_decision(SESSION, seed_id),
    )
    assert len(attempt1_output.highlights_ready_events) == 1
    first_item = attempt1_output.highlights_ready_events[0].highlights[0]
    assert (first_item.start_sec, first_item.end_sec, first_item.expansion_mode) == (0.0, 130.0, "fixed")
    sink.write_step_output(attempt1_output)
    assert db.highlight_inserts == 1
    assert len(db.highlights) == 1

    # Attempt 2 (retry from identical pre-resolution checkpoint) with /v1/expand now returning learned [0, 100].
    retried_state = SessionStreamState.from_json(pre_resolution_checkpoint)
    learned_models = Models(scores, spans={2: (0.0, 100.0)})
    retried_output = retried_state.process_events(
        ready(20), model_client=learned_models, feature_loader=Features(), now_ms=100_000,
        resolved_seed_lookup=lambda seed_id: sink.load_resolved_seed_decision(SESSION, seed_id),
    )
    sink.write_step_output(retried_output)

    assert learned_models.expand_requests == []
    assert len(retried_output.highlights_ready_events) == 1
    retried_event = retried_output.highlights_ready_events[0]
    retried_item = retried_event.highlights[0]
    assert retried_item.highlight_id == first_item.highlight_id
    assert (retried_item.start_sec, retried_item.end_sec, retried_item.expansion_mode) == (0.0, 130.0, "fixed")
    assert retried_event.batch_seq == attempt1_output.highlights_ready_events[0].batch_seq == 0
    assert retried_state.last_emitted_end_sec == attempt1_state.last_emitted_end_sec == 130.0
    assert retried_state.total_highlights_emitted == attempt1_state.total_highlights_emitted == 1
    assert retried_state.batch_seq == attempt1_state.batch_seq == 1
    assert db.highlight_inserts == 1
    assert len(db.highlights) == 1

    published = [
        HighlightsReadyEvent.model_validate_json(payload)
        for topic, _, payload in producer.records
        if topic == settings().kafka_topic_highlights_ready
    ]
    assert [event.highlights[0].highlight_id for event in published] == [
        first_item.highlight_id, first_item.highlight_id,
    ]

    # Subsequent seed at frame 23 (115.0s < 130.0s) must follow restored chronological state -> SKIPPED_COVERED
    # (whereas un-restored learned [0, 100] would NOT have covered 115.0s).
    suffix = [event for index in range(21, 35) for event in ready(index, final=index == 34)]
    final_output = retried_state.process_events(
        suffix, model_client=learned_models, feature_loader=Features(), now_ms=200_000,
        resolved_seed_lookup=lambda seed_id: sink.load_resolved_seed_decision(SESSION, seed_id),
    )
    sink.write_step_output(final_output)
    assert retried_state.total_highlights_emitted == 1
    assert final_output.expected_clips == 1
    assert any(update.status == "SKIPPED_COVERED" for update in final_output.seed_updates)


def test_f1_sink_enforces_first_writer_stability_without_state_lookup():
    """Even direct conflicting sink writes cannot insert a second highlight or downgrade seed status."""
    db = StatefulFakeDb()
    store, producer = MemoryS3(), Producer()
    sink = SparkSinkWriter(settings(), engine=db, s3_client=store, producer=producer)

    scores = {0: 0.9, 1: 0.9, 2: 0.9}
    batch = [event for index in range(21) for event in ready(index, final=index == 20)]

    first_state = SessionStreamState(SESSION)
    first_output = step(first_state, batch, Models(scores, expand_error=ModelClientError("timeout", retryable=True)))
    sink.write_step_output(first_output)
    first_item = first_output.highlights_ready_events[0].highlights[0]
    assert db.highlight_inserts == 1
    assert db.seeds[first_item.source_seed_id]["status"] == "EXPANDED"

    # Second conflicting output computed without resolved_seed_lookup produces learned [0, 100].
    second_state = SessionStreamState(SESSION)
    second_output = step(second_state, batch, Models(scores, spans={2: (0.0, 100.0)}))
    second_item = second_output.highlights_ready_events[0].highlights[0]
    assert second_item.highlight_id != first_item.highlight_id
    sink.write_step_output(second_output)

    assert db.highlight_inserts == 1
    assert len(db.highlights) == 1
    assert db.seeds[first_item.source_seed_id]["status"] == "EXPANDED"
    published = [
        HighlightsReadyEvent.model_validate_json(payload)
        for topic, _, payload in producer.records
        if topic == settings().kafka_topic_highlights_ready and not HighlightsReadyEvent.model_validate_json(
            payload,
        ).is_final_batch
    ]
    assert [event.highlights[0].highlight_id for event in published] == [
        first_item.highlight_id, first_item.highlight_id,
    ]


def test_f1_terminal_skipped_and_dropped_decisions_restore_without_expand():
    """Committed SKIPPED_COVERED and DROPPED_SHORT decisions restore cleanly without calling expand."""
    db = StatefulFakeDb()
    sink = SparkSinkWriter(settings(), engine=db, s3_client=MemoryS3(), producer=Producer())

    state_dropped = SessionStreamState(SESSION)
    batch = [event for index in range(10) for event in ready(index, final=index == 9)]
    # With final=True at 100s and seed at frame 19 (95s), end - start = 100 - 35 = 65s,
    # so force DROPPED_SHORT with a short learned span [90, 95] (5s < 20s).
    scores = {17: 0.9, 18: 0.9, 19: 0.9}
    checkpoint = state_dropped.to_json()
    first_out = step(state_dropped, batch, Models(scores, spans={19: (90.0, 95.0)}))
    sink.write_step_output(first_out)
    seed_id = first_out.seed_events[0].seed_id
    decision = sink.load_resolved_seed_decision(SESSION, seed_id)
    assert decision == ResolvedSeedDecision(status="DROPPED_SHORT")

    retry_state = SessionStreamState.from_json(checkpoint)
    retry_models = Models(scores, spans={19: (0.0, 95.0)})
    retry_out = retry_state.process_events(
        batch, model_client=retry_models, feature_loader=Features(), now_ms=100_000,
        resolved_seed_lookup=lambda sid: sink.load_resolved_seed_decision(SESSION, sid),
    )
    assert retry_models.expand_requests == []
    assert retry_state.total_highlights_emitted == 0
    assert retry_out.expected_clips == 0
    assert any(update.status == "DROPPED_SHORT" for update in retry_out.seed_updates)

    # Also verify SKIPPED_COVERED restoration directly on _resolve_seeds.
    skip_state = SessionStreamState(SESSION)
    seed_event = HighlightSeedEvent(
        session_id=SESSION, model_version="m2", seed_id=seed_id,
        run_start_frame=17, run_end_frame=19, seed_frame=19, seed_sec=95.0,
        run_frame_count=3, confidence=0.9,
    )
    skip_state.pending_seeds.append({"event": seed_event.model_dump(mode="json"),
                                     "image_snapshot": None, "df_snapshot": None})
    skip_state.finalized_until_sec = 400.0
    out = StatefulStepOutput(SESSION)
    skip_models = Models()
    skip_state._resolve_seeds(
        skip_models, out, final=False,
        resolved_seed_lookup=lambda _: ResolvedSeedDecision(status="SKIPPED_COVERED"),
    )
    assert skip_models.expand_requests == []
    assert [u.status for u in out.seed_updates] == ["SKIPPED_COVERED"]


def _write_segment_artifacts(
    store: MemoryS3, segment_index: int, transcripts: list[TranscriptSegment], embedding: list[float],
) -> None:
    frame_indices = [segment_index * 2, segment_index * 2 + 1]
    table = pa.table({
        "frame_index": pa.array(frame_indices, type=pa.int64()),
        "has_image": pa.array([True, True], type=pa.bool_()),
        "image_vector": pa.array([embedding, embedding], type=pa.list_(pa.float32())),
        "audio_vector": pa.array([embedding[:16], embedding[:16]], type=pa.list_(pa.float32())),
    })
    buf = io.BytesIO()
    pq.write_table(table, buf)
    store.put_object(
        Bucket=BUCKET,
        Key=features_frames_parquet_key(SESSION, frame_indices[0], frame_indices[1]),
        Body=buf.getvalue(),
    )
    jsonl = "\n".join(segment.model_dump_json() for segment in transcripts) + "\n"
    store.put_object(
        Bucket=BUCKET,
        Key=features_segments_jsonl_key(SESSION, segment_index),
        Body=jsonl.encode("utf-8"),
    )


def test_f2_three_hour_growing_vocabulary_bounds_state_and_preserves_df4_math():
    """3-hour session with >30k growing grams stays <= max_df_vocab_size & <2 MB with identical df>=4 math."""
    total_segments = 1080  # 2,160 frames = 3 hours
    seed_frame = 1830  # around segment 915
    store = MemoryS3()
    rng = np.random.default_rng(42)
    embedding = (rng.normal(size=768) / 10.0).astype(np.float32).tolist()

    all_transcripts: dict[int, list[TranscriptSegment]] = {}
    for seg_idx in range(total_segments):
        start_sec = seg_idx * 10.0
        unique_words = " ".join(f"uniq{seg_idx}w{k}" for k in range(16))
        # Recurring df >= 4 product terms present across segments (and densely around seed_frame=1830).
        recurring = "ao thun cotton giam gia" if (seg_idx % 20 == 0 or 895 <= seg_idx <= 935) else "san pham moi"
        segs = [
            TranscriptSegment(start_sec=start_sec + 0.5, end_sec=start_sec + 4.5, text=f"{recurring} {unique_words}"),
            TranscriptSegment(start_sec=start_sec + 5.5, end_sec=start_sec + 9.5, text=f"{recurring} {unique_words}"),
        ]
        all_transcripts[seg_idx] = segs
        if 890 <= seg_idx <= 940:
            _write_segment_artifacts(store, seg_idx, segs, embedding)

    def loader(stt_event, encode_event):
        event = stt_event if stt_event is not None else encode_event
        return Features(transcripts=all_transcripts[event.segment_index])(stt_event, encode_event)

    scores = {seed_frame - 2: 0.9, seed_frame - 1: 0.9, seed_frame: 0.9}
    bounded = SessionStreamState(SESSION, PipelineConfig())
    unbounded = SessionStreamState(SESSION, PipelineConfig(max_df_vocab_size=200_000))
    assert bounded.config.max_df_vocab_size == 8192

    bounded_models = Models(scores)
    unbounded_models = Models(scores)

    peak_bounded_bytes = 0
    for batch_start in range(0, total_segments, 180):
        batch_events = [
            event
            for seg_idx in range(batch_start, batch_start + 180)
            for event in ready(seg_idx, final=seg_idx == total_segments - 1)
        ]
        step(bounded, batch_events, bounded_models, loader)
        step(unbounded, batch_events, unbounded_models, loader)
        assert len(bounded.df_count) <= bounded.config.max_df_vocab_size
        assert len(bounded.df_last_seen) <= bounded.config.max_df_vocab_size
        serialized_bytes = len(bounded.to_json().encode("utf-8"))
        peak_bounded_bytes = max(peak_bounded_bytes, serialized_bytes)
        assert serialized_bytes < 2_000_000

    assert len(unbounded.df_count) > 30_000
    assert len(bounded.df_count) <= 8192
    assert peak_bounded_bytes < 2_000_000

    restored = SessionStreamState.from_json(bounded.to_json())
    assert restored.df_count == bounded.df_count
    assert restored.df_last_seen == bounded.df_last_seen

    assert len(bounded_models.expand_requests) == len(unbounded_models.expand_requests) == 1
    bounded_req = bounded_models.expand_requests[0]
    unbounded_req = unbounded_models.expand_requests[0]

    for gram, count in unbounded_req.running_df_counts.items():
        if count >= 4:
            assert bounded_req.running_df_counts.get(gram) == count

    expander = LinearClipExpander(default_sample_expansion_head(), store)
    bounded_req_with_uri = bounded_req.model_copy(update={"features_uri": uri(features_prefix(SESSION))})
    unbounded_req_with_uri = unbounded_req.model_copy(update={"features_uri": uri(features_prefix(SESSION))})
    bounded_trace = expander.feature_trace(bounded_req_with_uri)
    unbounded_trace = expander.feature_trace(unbounded_req_with_uri)
    assert bounded_trace == unbounded_trace


def test_f2_deterministic_eviction_order_and_hot_window_preservation():
    """Eviction drops lowest (count, last_seen_frame, gram) outside active frame_grams first."""
    cfg = PipelineConfig(max_df_vocab_size=6)
    stream = SessionStreamState(SESSION, cfg)
    stream.frame_grams = {40: ["hot_a", "hot_b"]}
    stream.df_count = {
        "cold_z": 1,
        "cold_a": 1,
        "cold_newer": 1,
        "cold_freq2": 2,
        "hot_a": 1,
        "hot_b": 1,
        "cold_freq5": 5,
    }
    stream.df_last_seen = {
        "cold_z": 2,
        "cold_a": 2,
        "cold_newer": 10,
        "cold_freq2": 1,
        "hot_a": 40,
        "hot_b": 40,
        "cold_freq5": 1,
    }
    stream._prune_df_vocab()
    assert len(stream.df_count) == 6
    # Lowest count=1, oldest last_seen=2, lexicographical gram: "cold_a" < "cold_z".
    assert "cold_a" not in stream.df_count
    assert "hot_a" in stream.df_count and "hot_b" in stream.df_count
    assert "cold_freq5" in stream.df_count

    # When active hot-window grams alone exceed max_df_vocab_size, _local_df safely uses .get(token, 0).
    tiny = SessionStreamState(SESSION, PipelineConfig(max_df_vocab_size=2))
    tiny.frame_grams = {0: ["alpha", "beta", "gamma"]}
    tiny.df_count = {"alpha": 1, "beta": 1, "gamma": 1}
    tiny.df_last_seen = {"alpha": 0, "beta": 0, "gamma": 0}
    tiny._prune_df_vocab()
    assert len(tiny.df_count) == 2
    assert "alpha" not in tiny.df_count
    assert tiny._local_df(0, 1) == {"alpha": 0, "beta": 1, "gamma": 1}


def test_archive_metrics_swallows_slowdown_write_while_preserving_db_and_kafka(monkeypatch):
    """Transient MinIO SlowDownWrite during metric archiving must never crash the Spark sink."""
    from botocore.exceptions import ClientError

    from serving.common.storage import create_s3_client

    class _TrackingConnection(_FakeConnection):
        def __init__(self, db, sql_log: list[str]) -> None:
            super().__init__(db)
            self._sql_log = sql_log

        def execute(self, statement, params=None) -> _FakeResult:
            self._sql_log.append(str(statement).lower())
            return super().execute(statement, params)

    class _TrackingTx:
        def __init__(self, db, sql_log: list[str]) -> None:
            self._db = db
            self._sql_log = sql_log

        def __enter__(self) -> _TrackingConnection:
            return _TrackingConnection(self._db, self._sql_log)

        def __exit__(self, exc_type, exc, tb) -> None:
            return None

    class _TrackingDb(StatefulFakeDb):
        def __init__(self) -> None:
            super().__init__()
            self.sql_log: list[str] = []

        def begin(self) -> _TrackingTx:
            return _TrackingTx(self, self.sql_log)

    class _SlowDownS3(MemoryS3):
        def put_object(self, **kwargs):
            if kwargs["Key"].startswith("analytics/metrics/"):
                raise ClientError(
                    {"Error": {"Code": "SlowDownWrite", "Message": "Resource requested is unwritable"}},
                    "PutObject",
                )
            return super().put_object(**kwargs)

    db = _TrackingDb()
    store, producer = _SlowDownS3(), Producer()
    sink = SparkSinkWriter(settings(), engine=db, s3_client=store, producer=producer)

    output = step(SessionStreamState(SESSION), ready(0), Models({0: 0.9, 1: 0.9}))
    sink.write_step_output(output)
    sink.record_microbatch_metric(duration_ms=10, kafka_lag=0, items_processed=2, session_id=SESSION)

    assert any("insert into pipeline_metrics" in sql for sql in db.sql_log)
    assert any(topic == settings().kafka_topic_frames_ready or topic == settings().kafka_topic_highlights_seeds
               for topic, _, _ in producer.records) or len(output.timeline_frames) == 2
    assert not any(key.startswith("analytics/metrics/") for _, key in store.objects)

    # create_s3_client must configure standard retries >= 5 and bounded timeouts.
    captured: dict = {}

    def _fake_boto3_client(service, **kwargs):
        captured["service"] = service
        captured.update(kwargs)
        return object()

    import serving.common.storage as storage_mod

    monkeypatch.setattr(storage_mod.boto3, "client", _fake_boto3_client)
    create_s3_client(settings())
    cfg = captured["config"]
    assert cfg.retries["mode"] == "standard"
    assert cfg.retries["max_attempts"] >= 5
    assert cfg.connect_timeout == 5
    assert cfg.read_timeout == 30


def test_record_microbatch_metric_skips_idle_db_and_s3_writes_but_updates_heartbeat():
    """Zero-work ticks must refresh operator.spark_checkpoint_lag without DB/S3 metric spam."""
    from datetime import UTC, datetime

    from serving.common.db import SPARK_CHECKPOINT_LAG_SETTING_KEY

    executed: list[tuple[str, dict]] = []

    class _RecordingConn:
        dialect = type("Dialect", (), {"name": "postgresql"})()

        def execute(self, statement, params=None):
            executed.append((str(statement).lower(), dict(params or {})))
            return _FakeResult()

    class _RecordingTx:
        def __enter__(self):
            return _RecordingConn()

        def __exit__(self, exc_type, exc, tb):
            return None

    class _RecordingDb:
        def begin(self):
            return _RecordingTx()

    store = MemoryS3()
    sink = SparkSinkWriter(settings(), engine=_RecordingDb(), s3_client=store, producer=Producer())
    lag_payload = {
        "source_topic": "livestream.frames.ready",
        "latest_batch_id": 1051,
        "committed_offsets": {"0": 10},
        "estimated_lag": 0,
        "per_partition_lag": {"0": 0},
        "last_batch_at": datetime.now(UTC).isoformat(),
    }

    sink.record_microbatch_metric(
        duration_ms=5, kafka_lag=0, items_processed=0, checkpoint_lag_payload=lag_payload,
    )
    assert not any("insert into pipeline_metrics" in sql for sql, _ in executed)
    assert any(
        "system_settings" in sql and params.get("key") == SPARK_CHECKPOINT_LAG_SETTING_KEY
        for sql, params in executed
    )
    assert not any(key.startswith("analytics/metrics/") for _, key in store.objects)

    executed.clear()
    sink.record_microbatch_metric(
        duration_ms=12, kafka_lag=2, items_processed=3, checkpoint_lag_payload=lag_payload,
    )
    assert any("insert into pipeline_metrics" in sql for sql, _ in executed)
    assert any(
        "system_settings" in sql and params.get("key") == SPARK_CHECKPOINT_LAG_SETTING_KEY
        for sql, params in executed
    )
    assert any(key.startswith("analytics/metrics/") for _, key in store.objects)


def test_docker_compose_sets_restart_on_failure_for_spark_streaming():
    """spark-streaming must restart automatically on transient failures like other workers."""
    from pathlib import Path

    import yaml

    compose_path = Path(__file__).resolve().parents[1] / "serving" / "docker-compose.yml"
    data = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    assert data["services"]["spark-streaming"].get("restart") == "on-failure"
