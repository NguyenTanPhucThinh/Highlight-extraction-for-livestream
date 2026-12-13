"""Spark driver for the checkpointed chunk-to-highlights stream."""

import json
import logging
import os
from collections.abc import Iterator, Mapping
from dataclasses import asdict, dataclass, replace
from math import isfinite
from typing import TYPE_CHECKING, Any, Literal

from serving.common.config import Settings, get_settings
from serving.common.inference import HighlightPredictor, PredictRequest, PredictResponse
from serving.spark.interval_decoder import CHUNK_OVERLAP_ERROR_CODE, ChunkGeometryError, DecoderConfig, JobStreamState
from serving.spark.model_client import worker_model_client
from serving.spark.sinks import SparkSinkWriter
from serving.spark.stt_udf import make_stt_pandas_udf
from serving.spark.transcript_merger import ChunkTranscript, GlobalTranscriptSegment

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class SparkRuntimeConfig:
    deployment_mode: Literal["served_ai", "embedded_ai"] = "served_ai"
    max_offsets_per_trigger: int = 12
    stt_concurrency: int = 4
    starting_offsets: str = "earliest"
    model_timeout_sec: float = 30.0
    model_max_retries: int = 3
    completed_state_ttl_sec: int = 3600
    stalled_state_ttl_sec: int = 86400

    def __post_init__(self) -> None:
        if min(self.max_offsets_per_trigger, self.stt_concurrency) < 1:
            raise ValueError("Spark offsets per trigger and STT concurrency must be positive")
        if not isfinite(self.model_timeout_sec) or self.model_timeout_sec <= 0 or self.model_max_retries < 0:
            raise ValueError("model timeout must be finite and positive and retries non-negative")
        if not self.starting_offsets:
            raise ValueError("Spark starting offsets cannot be empty")
        if min(self.completed_state_ttl_sec, self.stalled_state_ttl_sec) < 1:
            raise ValueError("Spark state TTLs must be positive")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "SparkRuntimeConfig":
        values = os.environ if env is None else env
        mode = values.get("DEPLOYMENT_MODE", "served_ai")
        if mode not in ("served_ai", "embedded_ai"):
            raise ValueError("DEPLOYMENT_MODE must be served_ai or embedded_ai")
        return cls(
            deployment_mode=mode,
            max_offsets_per_trigger=int(values.get("SPARK_MAX_OFFSETS_PER_TRIGGER", "12")),
            stt_concurrency=int(values.get("SPARK_STT_CONCURRENCY", "4")),
            starting_offsets=values.get("SPARK_STARTING_OFFSETS", "earliest"),
            model_timeout_sec=float(values.get("MODEL_REQUEST_TIMEOUT_SEC", "30")),
            model_max_retries=int(values.get("MODEL_MAX_RETRIES", "3")),
            completed_state_ttl_sec=int(values.get("SPARK_COMPLETED_STATE_TTL_SEC", "3600")),
            stalled_state_ttl_sec=int(values.get("SPARK_STALLED_STATE_TTL_SEC", "86400")),
        )


def build_spark_session(
    settings: Settings, runtime: SparkRuntimeConfig, *, master_override: str | None = None,
) -> "SparkSession":
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName("livestream-highlights")
        .master(master_override or settings.spark_master_url)
        .config("spark.driver.memory", "512m")
        .config("spark.executor.memory", settings.spark_executor_memory)
        .config("spark.executor.cores", settings.spark_worker_cores)
        .config("spark.sql.shuffle.partitions", settings.spark_worker_cores)
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", runtime.max_offsets_per_trigger)
        .getOrCreate()
    )


@dataclass(frozen=True)
class _LazyPredictor:
    model_version: str
    settings_json: str
    runtime: SparkRuntimeConfig

    def predict_window(self, request: PredictRequest) -> PredictResponse:
        return worker_model_client(
            self.settings_json, self.runtime.deployment_mode, self.runtime.model_timeout_sec,
            self.runtime.model_max_retries,
        ).predict_window(request)


def _decode_chunk(value: str) -> ChunkTranscript:
    data = json.loads(value)
    segments = tuple(GlobalTranscriptSegment(**segment) for segment in data.pop("segments"))
    return ChunkTranscript(**data, segments=segments)


def build_streaming_dataframe(
    spark: "SparkSession", source_df: "DataFrame", settings: Settings, runtime: SparkRuntimeConfig,
) -> "DataFrame":
    import pandas as pd
    from pyspark.sql import functions as sql
    from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

    config = DecoderConfig(
        settings.model_window_segments, settings.model_window_stride, settings.model_confidence_threshold,
        settings.clip_merge_gap_sec, settings.clip_min_duration_sec, settings.chunk_overlap_sec,
    )
    predictor: HighlightPredictor = _LazyPredictor(settings.model_version, settings.model_dump_json(), runtime)
    transcribe = make_stt_pandas_udf(settings.model_dump(), runtime.stt_concurrency)
    values = source_df.select(sql.col("value").cast("string").alias("value"))
    transcripts = values.select(
        sql.lower(sql.get_json_object("value", "$.job_id")).alias("job_id"),
        transcribe(sql.col("value")).alias("transcript"),
    )

    def update(_key: tuple[str | None], frames: Iterator[pd.DataFrame], group: GroupState) -> Iterator[pd.DataFrame]:
        if group.hasTimedOut:
            group.remove()
            return
        state = JobStreamState.from_json(group.get[0]) if group.exists else None
        now_ms = group.getCurrentProcessingTimeMs()
        if state is not None and 0 < state.expires_at_ms <= now_ms:
            group.remove()
            state = None
        fresh: dict[int, ChunkTranscript] = {}
        for frame in frames:
            for value in frame["transcript"].dropna():
                chunk = _decode_chunk(value)
                if state is None:
                    state = JobStreamState(job_id=chunk.job_id)
                if (
                    not state.complete and chunk.chunk_index >= state.next_chunk
                    and chunk.chunk_index not in state.chunks
                ):
                    fresh.setdefault(chunk.chunk_index, chunk)
        if state is None:
            return
        if not fresh:
            if state.expires_at_ms:
                group.setTimeoutDuration(state.expires_at_ms - now_ms)
            return
        while True:
            try:
                batches = state.ingest_chunks(tuple(fresh.values()), predictor, config)
                break
            except ChunkGeometryError as error:
                fresh[error.chunk.chunk_index] = replace(
                    error.chunk, segments=(), failed=True,
                    error_code=CHUNK_OVERLAP_ERROR_CODE, error_message=str(error),
                )
        output = [{"kind": "chunk", "payload": asdict(chunk)} for chunk in fresh.values()]
        output.extend({"kind": "decoded", "payload": asdict(batch)} for batch in batches)
        ttl_sec = runtime.completed_state_ttl_sec if state.complete else runtime.stalled_state_ttl_sec
        state.expires_at_ms = now_ms + ttl_sec * 1000
        group.update((state.to_json(),))
        group.setTimeoutDuration(ttl_sec * 1000)
        yield pd.DataFrame({"record": [json.dumps(entry, ensure_ascii=False) for entry in output]})

    return transcripts.groupBy("job_id").applyInPandasWithState(
        update, outputStructType="record string", stateStructType="state_json string",
        outputMode="Append", timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
    )


def _offset_lag(progress: Mapping[str, Any]) -> int | None:
    counts = []
    for source in progress["sources"]:
        latest, end = source.get("latestOffset"), source.get("endOffset")
        if isinstance(latest, dict) and isinstance(end, dict):
            counts.extend(
                max(0, positions[partition] - offset)
                for topic, offsets in end.items() if (positions := latest.get(topic)) is not None
                for partition, offset in offsets.items() if partition in positions
            )
    return sum(counts) if counts else None


def _progress_listener(writer: SparkSinkWriter) -> Any:
    from pyspark.sql.streaming import StreamingQueryListener

    class MicrobatchListener(StreamingQueryListener):
        def onQueryStarted(self, event: Any) -> None:
            LOGGER.info("Spark query started: %s", event.id)

        def onQueryProgress(self, event: Any) -> None:
            progress = json.loads(event.progress.json)
            if progress["numInputRows"] == 0:
                return
            try:
                writer.write_microbatch_metric(
                    duration_ms=progress["durationMs"].get("triggerExecution", 0),
                    items_processed=progress["numInputRows"], kafka_lag=_offset_lag(progress),
                    batch_id=progress["batchId"],
                )
            except Exception as error:
                LOGGER.error("Spark microbatch telemetry write failed: %s", type(error).__name__)

        def onQueryIdle(self, event: Any) -> None:
            pass

        def onQueryTerminated(self, event: Any) -> None:
            LOGGER.info("Spark query terminated: %s", event.id)

    return MicrobatchListener()


def run_streaming_job(settings: Settings | None = None, runtime: SparkRuntimeConfig | None = None) -> None:
    settings = settings or get_settings()
    runtime = runtime or SparkRuntimeConfig.from_env()
    spark = build_spark_session(settings, runtime)
    writer = SparkSinkWriter(settings, deployment_mode=runtime.deployment_mode)
    listener = _progress_listener(writer)
    spark.streams.addListener(listener)

    def write_batch(frame: "DataFrame", batch_id: int) -> None:
        writer.write_batch(batch_id, [json.loads(row.record) for row in frame.collect()])

    try:
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
            .option("subscribe", settings.kafka_topic_audio_chunks)
            .option("startingOffsets", runtime.starting_offsets)
            .option("maxOffsetsPerTrigger", runtime.max_offsets_per_trigger)
            .load()
        )
        query = (
            build_streaming_dataframe(spark, source, settings, runtime).writeStream
            .foreachBatch(write_batch)
            .option("checkpointLocation", settings.spark_checkpoint_dir)
            .trigger(processingTime=settings.spark_trigger_interval)
            .start()
        )
        query.awaitTermination()
    finally:
        spark.streams.removeListener(listener)
        spark.stop()
        writer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_streaming_job()
