"""RocksDB-backed v2 per-session Structured Streaming entrypoint."""

from __future__ import annotations

import io
import json
import logging
import os
from collections.abc import Iterator, Mapping
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from time import monotonic
from typing import Any

import pyarrow.parquet as pq
from sqlalchemy import Engine

from serving.common.config import Settings, get_settings
from serving.common.db import SPARK_CHECKPOINT_LAG_SETTING_KEY, upsert_system_setting
from serving.common.events import FramesReadyEvent, HighlightSeedEvent, HighlightsReadyEvent, PipelineDlqEvent
from serving.common.storage import create_s3_client, parse_s3_uri
from serving.common.stt import TranscriptSegment
from serving.model_service.encoders import read_object
from serving.spark.interval_decoder import (
    PipelineConfig,
    SeedStatusUpdate,
    SegmentFeaturePayload,
    SessionStreamState,
    StatefulStepOutput,
    TimelineFrameRecord,
)
from serving.spark.model_client import worker_model_service_client
from serving.spark.sinks import (
    SparkSinkWriter,
    load_resolved_seed_decision_from_engine,
    process_stateful_microbatch,
    worker_db_engine,
)

ROCKSDB_STATE_STORE_PROVIDER = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"


@dataclass(frozen=True)
class SparkRuntimeConfig:
    """Spark-only operational tuning, separate from stable shared Settings fields."""

    deployment_mode: str = "served_ai"
    max_offsets_per_trigger: int = 64
    starting_offsets: str = "earliest"
    model_timeout_sec: float = 30.0
    model_max_retries: int = 3
    completed_state_ttl_sec: int = 3600
    stalled_state_ttl_sec: int = 86400
    segment_join_timeout_sec: int = 30

    @classmethod
    def from_env(cls, settings: Settings | None = None) -> SparkRuntimeConfig:
        """Honor tuning overrides while retaining typed shared TTL defaults."""
        settings = settings or get_settings()
        runtime = cls(
            deployment_mode=os.getenv("DEPLOYMENT_MODE", "served_ai"),
            max_offsets_per_trigger=int(os.getenv("SPARK_MAX_OFFSETS_PER_TRIGGER", "64")),
            starting_offsets=os.getenv("SPARK_STARTING_OFFSETS", "earliest"),
            model_timeout_sec=float(os.getenv("MODEL_REQUEST_TIMEOUT_SEC", "30")),
            model_max_retries=int(os.getenv("MODEL_MAX_RETRIES", "3")),
            completed_state_ttl_sec=int(os.getenv("SPARK_COMPLETED_STATE_TTL_SEC",
                                                str(settings.spark_completed_state_ttl_sec))),
            stalled_state_ttl_sec=int(os.getenv(
                "SPARK_STALLED_STATE_TTL_SEC", str(settings.spark_stalled_state_ttl_sec),
            )),
            segment_join_timeout_sec=int(os.getenv("SEGMENT_JOIN_TIMEOUT_SEC", str(settings.segment_join_timeout_sec))),
        )
        if (runtime.deployment_mode not in {"served_ai", "embedded_ai"}
                or runtime.max_offsets_per_trigger <= 0 or runtime.model_timeout_sec <= 0
                or runtime.model_max_retries < 0 or runtime.completed_state_ttl_sec < 0
                or runtime.stalled_state_ttl_sec < 0 or runtime.segment_join_timeout_sec <= 0):
            raise ValueError("invalid Spark runtime configuration")
        return runtime


def build_spark_session(
    settings: Settings, runtime: SparkRuntimeConfig, *, master_override: str | None = None,
) -> Any:
    """Use the packaged offline connector and a checkpoint-consistent RocksDB store."""
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName("livestream-highlights-v2")
        .master(master_override or settings.spark_master_url)
        .config("spark.driver.memory", "512m")
        .config("spark.executor.memory", settings.spark_executor_memory)
        .config("spark.executor.cores", settings.spark_worker_cores)
        .config("spark.sql.shuffle.partitions", settings.spark_worker_cores)
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", runtime.max_offsets_per_trigger)
        .config("spark.sql.streaming.stateStore.providerClass", ROCKSDB_STATE_STORE_PROVIDER)
        .config("spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage", "true")
        .config("spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB", "128")
        .getOrCreate()
    )


def _load_segment_features(
    stt_event: FramesReadyEvent | None, encode_event: FramesReadyEvent | None, *, store: Any,
) -> SegmentFeaturePayload:
    transcripts = []
    vectors = {}
    audio_stats: dict[int, list[float]] = {}
    has_comment: dict[int, bool] = {}
    has_speech: dict[int, bool] = {}
    if stt_event is not None and stt_event.status == "OK":
        if stt_event.artifact_uri is not None:
            content = read_object(store, *parse_s3_uri(stt_event.artifact_uri))
            transcripts = [TranscriptSegment.model_validate_json(line) for line in content.splitlines() if line.strip()]
        if stt_event.speech_artifact_uri is not None:
            speech_table = pq.read_table(io.BytesIO(read_object(store, *parse_s3_uri(stt_event.speech_artifact_uri))))
            for row in speech_table.to_pylist():
                has_speech[int(row["frame_index"])] = bool(row.get("has_speech"))
    if encode_event is not None and encode_event.status == "OK" and encode_event.artifact_uri is not None:
        table = pq.read_table(io.BytesIO(read_object(store, *parse_s3_uri(encode_event.artifact_uri))))
        flags = dict(zip(encode_event.frame_indices, encode_event.has_image_flags or [], strict=True))
        cols = set(table.column_names)
        for row in table.to_pylist():
            index = row["frame_index"]
            if index not in flags:
                continue
            present = bool(flags[index] and row["has_image"])
            has_audio = bool(row["has_audio"]) if "has_audio" in cols else bool(row.get("audio_vector"))
            image_vec = [float(v) for v in row["image_vector"]] if present and row["image_vector"] is not None else None
            vectors[index] = (present, image_vec, has_audio)
            if "audio_stats" in cols and row.get("audio_stats") is not None:
                audio_stats[index] = [float(v) for v in row["audio_stats"]]
            if "has_comment" in cols:
                has_comment[index] = bool(row.get("has_comment"))
    return SegmentFeaturePayload(
        vectors,
        transcripts,
        audio_stats=audio_stats,
        has_comment=has_comment,
        has_speech=has_speech,
    )


def _encode_output(output: StatefulStepOutput) -> str:
    return json.dumps(asdict(output), default=lambda value: value.model_dump(mode="json"), allow_nan=False)


def _decode_output(payload: str) -> StatefulStepOutput:
    values = json.loads(payload)
    values["timeline_frames"] = [TimelineFrameRecord(**row) for row in values["timeline_frames"]]
    values["seed_updates"] = [SeedStatusUpdate(**row) for row in values["seed_updates"]]
    for name, model in (("seed_events", HighlightSeedEvent), ("highlights_ready_events", HighlightsReadyEvent),
                        ("dlq_events", PipelineDlqEvent)):
        values[name] = [model.model_validate(row) for row in values[name]]
    return StatefulStepOutput(**values)


def build_streaming_dataframe(
    spark: Any, settings: Settings, runtime: SparkRuntimeConfig, *, source_df: Any | None = None,
) -> Any:
    """Join both modalities by session and service processing-time join/TTL deadlines."""
    import pandas as pd
    from pyspark.sql import functions as sql
    from pyspark.sql.streaming.state import GroupStateTimeout

    source = source_df if source_df is not None else (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.kafka_topic_frames_ready)
        .option("startingOffsets", runtime.starting_offsets)
        .option("maxOffsetsPerTrigger", runtime.max_offsets_per_trigger)
        .load()
    )
    values = source.select(sql.col("value").cast("string").alias("value"))
    keyed = values.select(sql.get_json_object("value", "$.session_id").alias("session_id"), "value")
    config = replace(PipelineConfig.from_settings(settings), segment_join_timeout_sec=runtime.segment_join_timeout_sec)

    def update(key: tuple[str], batches: Iterator[pd.DataFrame], group: Any) -> Iterator[pd.DataFrame]:
        now_ms = group.getCurrentProcessingTimeMs()
        state = (SessionStreamState.from_json(group.get[0], config) if group.exists
                 else SessionStreamState(key[0], config))
        ttl_sec = runtime.completed_state_ttl_sec if state.is_finalized else runtime.stalled_state_ttl_sec
        if group.hasTimedOut and now_ms >= state.last_activity_ms + ttl_sec * 1000:
            group.remove()
            return
        events = [FramesReadyEvent.model_validate_json(value) for batch in batches for value in batch["value"]]
        store = create_s3_client(settings)
        try:
            model_client = worker_model_service_client(
                settings, deployment_mode=runtime.deployment_mode, timeout_sec=runtime.model_timeout_sec,
                max_retries=runtime.model_max_retries,
            )
            output = state.process_events(
                events, model_client=model_client,
                feature_loader=lambda speech, encoded: _load_segment_features(speech, encoded, store=store),
                now_ms=now_ms,
                resolved_seed_lookup=lambda seed_id: load_resolved_seed_decision_from_engine(
                    worker_db_engine(settings.postgres_dsn), key[0], seed_id,
                ),
            )
        finally:
            store.close()
        group.update((state.to_json(),))
        group.setTimeoutDuration(state.next_timeout_ms(
            now_ms, completed_ttl_sec=runtime.completed_state_ttl_sec, stalled_ttl_sec=runtime.stalled_state_ttl_sec,
        ))
        if output.timeline_frames or output.highlights_ready_events or output.dlq_events or output.trace_events:
            yield pd.DataFrame({"record": [_encode_output(output)]})

    return keyed.groupBy("session_id").applyInPandasWithState(
        update, outputStructType="record string", stateStructType="state_json string", outputMode="Append",
        timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
    )


def _flatten_partition_offsets(raw_offsets: Mapping[str, Any] | None) -> dict[str, int]:
    if not raw_offsets:
        return {}
    flattened: dict[str, int] = {}
    for key, val in raw_offsets.items():
        if isinstance(val, Mapping):
            for part_key, offset_val in val.items():
                if offset_val is not None:
                    flattened[str(part_key)] = int(offset_val)
        elif val is not None:
            flattened[str(key)] = int(val)
    return flattened


def compute_spark_batch_lag(
    latest_offsets: Mapping[str, Any] | None,
    committed_offsets: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Compute per-partition and total Spark batch lag from flat or topic-nested offset maps."""
    latest = _flatten_partition_offsets(latest_offsets)
    committed = _flatten_partition_offsets(committed_offsets)
    if not latest:
        return {"per_partition_lag": {}, "total_lag": None}
    per_partition_lag = {
        part: max(0, latest[part] - committed.get(part, 0))
        for part in sorted(latest)
    }
    return {
        "per_partition_lag": per_partition_lag,
        "total_lag": sum(per_partition_lag.values()),
    }


def _parse_offset_map(raw: Any) -> dict[str, int] | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return None
        try:
            raw = json.loads(stripped)
        except ValueError:
            return None
    if not isinstance(raw, Mapping):
        return None
    flattened = _flatten_partition_offsets(raw)
    return flattened if flattened else None


def extract_progress_offsets(
    progress: Mapping[str, Any] | None,
) -> tuple[dict[str, int] | None, dict[str, int] | None]:
    """Extract (committed_offsets, latest_offsets) from a Spark StreamingQuery lastProgress dict."""
    if not progress:
        return None, None
    sources = progress.get("sources")
    if not isinstance(sources, list) or not sources:
        return None, None
    first = sources[0]
    if not isinstance(first, Mapping):
        return None, None
    committed = _parse_offset_map(first.get("endOffset"))
    latest = _parse_offset_map(first.get("latestOffset"))
    return committed, latest


def persist_spark_checkpoint_lag(
    db_engine: Engine,
    *,
    source_topic: str,
    latest_batch_id: int | None,
    committed_offsets: Mapping[str, int],
    estimated_lag: int | None,
    per_partition_lag: Mapping[str, int] | None = None,
    last_batch_at: datetime | None = None,
) -> dict[str, Any]:
    """Persist Spark checkpoint lag attribution into system_settings."""
    ts = last_batch_at or datetime.now(UTC)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)
    payload: dict[str, Any] = {
        "source_topic": source_topic,
        "latest_batch_id": int(latest_batch_id) if latest_batch_id is not None else None,
        "committed_offsets": {str(k): int(v) for k, v in committed_offsets.items()},
        "estimated_lag": int(estimated_lag) if estimated_lag is not None else None,
        "per_partition_lag": {str(k): int(v) for k, v in (per_partition_lag or {}).items()},
        "last_batch_at": ts.isoformat(),
    }
    upsert_system_setting(db_engine, SPARK_CHECKPOINT_LAG_SETTING_KEY, payload)
    return payload


def run_streaming_job(settings: Settings | None = None) -> None:
    """Run Pipeline 1 + 2; the independent Tier 0B worker has its own module entrypoint."""
    settings = settings or get_settings()
    runtime = SparkRuntimeConfig.from_env(settings)
    spark = build_spark_session(settings, runtime)
    writer = SparkSinkWriter(settings, deployment_mode=runtime.deployment_mode)
    query_holder: list[Any] = [None]

    def write_batch(frame: Any, batch_id: int) -> None:
        started = monotonic()
        outputs = [_decode_output(row.record) for row in frame.toLocalIterator()]
        progress = getattr(query_holder[0], "lastProgress", None) if query_holder[0] is not None else None
        committed_offsets, latest_offsets = extract_progress_offsets(progress)
        lag_info = compute_spark_batch_lag(latest_offsets, committed_offsets)
        checkpoint_payload = None
        if committed_offsets is not None or lag_info["total_lag"] is not None:
            checkpoint_payload = {
                "source_topic": settings.kafka_topic_frames_ready,
                "latest_batch_id": int(batch_id),
                "committed_offsets": committed_offsets or {},
                "estimated_lag": lag_info["total_lag"],
                "per_partition_lag": lag_info["per_partition_lag"],
                "last_batch_at": datetime.now(UTC).isoformat(),
            }
        process_stateful_microbatch(
            outputs,
            sink=writer,
            batch_id=batch_id,
            duration_ms=max(0, int((monotonic() - started) * 1000)),
            kafka_lag=lag_info["total_lag"],
            checkpoint_lag_payload=checkpoint_payload,
        )

    try:
        query = (
            build_streaming_dataframe(spark, settings, runtime).writeStream.foreachBatch(write_batch)
            .option("checkpointLocation", settings.spark_checkpoint_dir)
            .trigger(processingTime=settings.spark_trigger_interval).start()
        )
        query_holder[0] = query
        query.awaitTermination()
    finally:
        spark.stop()
        writer.producer.flush(15)
        writer.engine.dispose()
        writer.s3_client.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_streaming_job()
