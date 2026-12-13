"""Run explicitly with pytest tests/spark_runtime_check.py (Docker Compose and FFmpeg required)."""

import json
import os
import subprocess
from collections.abc import Callable
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition
from sqlalchemy import text

from serving.common.config import Settings
from serving.common.db import create_db_engine
from serving.common.events import AudioChunkEvent, HighlightsReadyEvent, PipelineDlqEvent, make_highlight_id
from serving.common.kafka import create_producer
from serving.common.storage import create_s3_client, transcript_jsonl_key, transcript_parquet_key

ROOT = Path(__file__).resolve().parents[1]
LOCAL_COMPOSE = """\
services:
  postgres:
    ports: !override ['127.0.0.1::5432']
  minio:
    ports: !override ['127.0.0.1::9000']
  model-service:
    environment:
      MODEL_INFERENCE_MODE: mock
  spark-streaming:
    mem_limit: 2g
    depends_on: !override
      postgres:
        condition: service_healthy
      minio-init:
        condition: service_completed_successfully
      kafka-init:
        condition: service_completed_successfully
      model-service:
        condition: service_healthy
    environment:
      SPARK_MASTER_URL: local[2]
      SPARK_TRIGGER_INTERVAL: '2 seconds'
      SPARK_MAX_OFFSETS_PER_TRIGGER: '12'
      CHUNK_OVERLAP_SEC: '5'
      STT_PROVIDER: mock
      MODEL_INFERENCE_MODE: http
      MODEL_SERVICE_URL: http://model-service:8001
      DEPLOYMENT_MODE: served_ai
      MODEL_CONFIDENCE_THRESHOLD: '0'
      MODEL_WINDOW_SEGMENTS: '1'
      MODEL_WINDOW_STRIDE: '1'
      CLIP_MIN_DURATION_SEC: '0.1'
      CLIP_MERGE_GAP_SEC: '0.2'
"""

TIMEOUT_PROBE = """\
import json
import sys
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from serving.common.config import Settings
from serving.spark.streaming_job import SparkRuntimeConfig, build_spark_session, build_streaming_dataframe

completed, stalled = map(json.loads, sys.argv[1:])
settings = Settings()
runtime = replace(SparkRuntimeConfig.from_env(), completed_state_ttl_sec=10, stalled_state_ttl_sec=10)
spark = build_spark_session(settings, runtime, master_override='local[2]')

def await_result(predicate, description, seconds=120):
    deadline = monotonic() + seconds
    while monotonic() < deadline:
        if predicate():
            return
        sleep(0.5)
    raise AssertionError(f'{description}: {query.recentProgress}')

def final_jobs():
    payloads = (json.loads(row.record)['payload'] for row in spark.table('state_timeout_probe').collect())
    return [payload['job_id'] for payload in payloads if payload.get('is_final_batch')]

def add_batch(name, events):
    staged = root / name
    staged.write_text(''.join(json.dumps({'value': json.dumps(event)}) + '\\n' for event in events))
    staged.rename(source / name)

try:
    with TemporaryDirectory() as directory:
        root = Path(directory)
        source = root / 'source'
        source.mkdir()
        add_batch('initial.json', [completed, stalled])
        incoming = spark.readStream.schema('value string').json(str(source))
        output = build_streaming_dataframe(spark, incoming, settings, runtime)
        query = (
            output.writeStream.format('memory').queryName('state_timeout_probe')
            .trigger(processingTime='2 seconds').start()
        )
        try:
            await_result(lambda: any(
                progress['numInputRows'] == 2 and progress['stateOperators'][0]['numRowsTotal'] == 2
                for progress in query.recentProgress if progress['stateOperators']
            ), 'completed and stalled state groups were not both retained initially')
            assert final_jobs() == [completed['job_id']]
            await_result(lambda: any(
                progress['numInputRows'] == 0 and progress['stateOperators'][0]['numRowsRemoved'] == 2
                and progress['stateOperators'][0]['numRowsTotal'] == 0
                for progress in query.recentProgress if progress['stateOperators']
            ), 'no-data microbatch did not remove completed and stalled state')
            add_batch('replay.json', [completed])
            await_result(
                lambda: final_jobs() == [completed['job_id']] * 2, 'completed input did not replay after expiry',
            )
            print('PASS: no-data microbatch removed 2 state groups; completed input replayed after expiry')
        finally:
            query.stop()
finally:
    spark.stop()
"""


def wait_until(predicate: Callable, description: str, *, seconds: float = 150):
    deadline = monotonic() + seconds
    while monotonic() < deadline:
        value = predicate()
        if value:
            return value
        sleep(0.5)
    raise AssertionError(f"Timed out waiting for {description}")


def test_live_spark_local_checkpoint_recovery_and_sink_replay(tmp_path, request):
    dockerfile = ROOT / "serving/spark/Dockerfile"
    assert dockerfile.is_file(), "Task 04 Spark image is absent; live Structured Streaming entrypoint cannot start"
    project = f"spark-task04-{uuid4().hex[:12]}"
    local_override = tmp_path / "local.yml"
    local_override.write_text(LOCAL_COMPOSE)
    module_override = tmp_path / "module.yml"
    module_compose = "services:\n  spark-streaming:\n    command: [python3.11, -m, serving.spark.streaming_job]\n"
    module_override.write_text(module_compose)
    compose = [
        "docker", "compose", "--project-name", project, "--env-file", ".env.example", "--profile", "app",
        "-f", "serving/docker-compose.yml", "-f", str(local_override),
    ]
    environment = dict(os.environ, SPARK_MASTER_URL="local[2]")

    def docker(*args, module=False, timeout=180, check=True, **options):
        override = ["-f", str(module_override)] if module else []
        return subprocess.run(
            [*compose, *override, *args], cwd=ROOT, env=environment, check=check, timeout=timeout, **options,
        )

    docker("config", "--quiet")
    request.addfinalizer(lambda: docker("down", "--volumes", "--remove-orphans"))
    docker("up", "-d", "--build", "spark-streaming", timeout=900)

    def host_port(service, port):
        binding = docker("port", service, str(port), capture_output=True, text=True).stdout.strip()
        return int(binding.rsplit(":", 1)[1])

    settings = Settings(
        _env_file=ROOT / ".env.example", postgres_host="127.0.0.1", postgres_port=host_port("postgres", 5432),
        minio_endpoint=f"http://127.0.0.1:{host_port('minio', 9000)}",
        kafka_bootstrap_servers="127.0.0.1:29092",
    )
    engine = create_db_engine(settings)
    request.addfinalizer(engine.dispose)
    s3 = create_s3_client(settings)
    request.addfinalizer(s3.close)
    producer = create_producer(settings)
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers, "group.id": project,
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
    })
    request.addfinalizer(consumer.close)
    audio_path = tmp_path / "synthetic.flac"
    subprocess.run(
        ["ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono", "-t", "30",
         str(audio_path)], check=True, timeout=20,
    )

    def rows(query, **params):
        with engine.connect() as connection:
            return [tuple(row) for row in connection.execute(text(query), params)]

    def seed(job_id, total, status="STREAMING"):
        with engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO jobs (id, source_filename, video_minio_uri, file_size_bytes, status, total_chunks)
                VALUES (:job_id, 'synthetic.mp4', :uri, 1, :status, :total)
            """), {"job_id": job_id, "uri": f"s3://{settings.minio_bucket}/uploads/{job_id}/video.mp4",
                  "status": status, "total": total})

    def event(job_id, index, total):
        return AudioChunkEvent(
            job_id=job_id, chunk_index=index, total_chunks=total, is_last_chunk=index + 1 == total,
            chunk_start_sec=25 * index, chunk_end_sec=25 * index + 30, overlap_sec=5 if index else 0,
            audio_minio_uri=f"s3://{settings.minio_bucket}/chunks/{job_id}/chunk-{index:06d}.flac",
        )

    def key(message):
        return message.audio_minio_uri.split("/", 3)[3]

    def upload(message):
        s3.upload_file(str(audio_path), settings.minio_bucket, key(message))

    def publish(*messages):
        delivered = []
        for message in messages:
            producer.produce(
                settings.kafka_topic_audio_chunks, key=message.job_id, value=message.model_dump_json(), partition=0,
                on_delivery=lambda error, _: delivered.append(error),
            )
        assert producer.flush(15) == 0 and delivered == [None] * len(messages)

    def get_object(object_key):
        with s3.get_object(Bucket=settings.minio_bucket, Key=object_key)["Body"] as body:
            return body.read()

    def snapshot(job_id):
        return (
            rows("""SELECT status, highlights_finalized, expected_clips, processed_chunks
                    FROM jobs WHERE id = :job""", job=job_id),
            rows("SELECT chunk_index, status FROM video_chunks WHERE job_id = :job ORDER BY chunk_index", job=job_id),
            rows("""SELECT segment_index, start_sec, end_sec, text FROM transcript_segments
                    WHERE job_id = :job ORDER BY segment_index""", job=job_id),
            rows("SELECT id, start_sec, end_sec FROM highlights WHERE job_id = :job ORDER BY start_sec", job=job_id),
        )

    def read_event():
        message = consumer.poll(1)
        if message is None:
            return None
        assert message.error() is None, str(message.error())
        assert len(message.value()) <= 64 * 1024
        if message.topic() == settings.kafka_topic_dlq:
            return PipelineDlqEvent.model_validate_json(message.value())
        return HighlightsReadyEvent.model_validate_json(message.value())

    def received_finals(expected_jobs, expected_dlq=()):
        finals = {}
        dead_letters = []

        def poll():
            batch = read_event()
            if isinstance(batch, PipelineDlqEvent):
                dead_letters.append(batch)
            elif isinstance(batch, HighlightsReadyEvent) and batch.is_final_batch:
                jobs, _, segments, highlights = snapshot(batch.job_id)
                assert jobs[0][1] and jobs[0][2] == batch.total_highlights_emitted == len(highlights)
                transcript_lines = get_object(transcript_jsonl_key(batch.job_id)).splitlines()
                assert [json.loads(line) for line in transcript_lines] == [
                    {"start": start, "end": end, "text": words} for _, start, end, words in segments
                ]
                parquet = get_object(transcript_parquet_key(batch.job_id))
                assert parquet[:4] == parquet[-4:] == b"PAR1"
                finals[batch.job_id] = batch
            if expected_jobs <= finals.keys() and set(expected_dlq) <= {
                (event.job_id, event.chunk_index) for event in dead_letters
            }:
                return finals, dead_letters
            return None

        return wait_until(poll, f"final Kafka events for {sorted(expected_jobs)}")

    try:
        consumer.subscribe([settings.kafka_topic_highlights_ready, settings.kafka_topic_dlq])
        job, sentinel, ready, barrier = (str(uuid4()) for _ in range(4))
        seed(job, 3)
        seed(sentinel, 1, "UPLOADED")
        seed(ready, 1, "READY")
        seed(barrier, 1, "CHUNKING")
        first, poison, last = (event(job, index, 3) for index in range(3))
        for message in (first, last):
            upload(message)
        publish(first)

        def receive_early():
            batch = read_event()
            if isinstance(batch, HighlightsReadyEvent) and batch.job_id == job:
                assert not batch.is_final_batch and batch.highlights
                return batch
            return None

        early = wait_until(receive_early, "non-empty Kafka highlight batch while the tail is withheld")
        early_job, early_chunks, _, early_highlights = snapshot(job)
        assert early_job == [("STREAMING", False, None, 1)]
        assert [index for index, _ in early_chunks] == [first.chunk_index]
        assert {(item.highlight_id, item.start_sec, item.end_sec) for item in early.highlights} <= {
            (str(identifier), start, end) for identifier, start, end in early_highlights
        }
        assert not s3.list_objects_v2(Bucket=settings.minio_bucket, Prefix=f"transcripts/{job}/")["KeyCount"]

        wait_until(
            lambda: rows("SELECT 1 FROM video_chunks WHERE job_id = :job AND chunk_index = 0", job=job),
            "first persisted chunk before stopping the original driver",
        )
        wait_until(
            lambda: rows("SELECT id FROM pipeline_metrics WHERE stage = 'spark_microbatch' AND items_processed > 0"),
            "first completed Spark microbatch before simulating restart",
        )
        docker("stop", "spark-streaming")
        s3.delete_object(Bucket=settings.minio_bucket, Key=key(first))
        invalid_job, healthy_job = str(uuid4()), str(uuid4())
        seed(invalid_job, 2)
        seed(healthy_job, 1)
        geometry_prefix = event(invalid_job, 0, 2)
        invalid_successor = AudioChunkEvent(
            job_id=invalid_job, chunk_index=1, total_chunks=2, is_last_chunk=True,
            chunk_start_sec=20, chunk_end_sec=50, overlap_sec=10,
            audio_minio_uri=event(invalid_job, 1, 2).audio_minio_uri,
        )
        healthy = event(healthy_job, 0, 1)
        for message in (geometry_prefix, invalid_successor, healthy):
            upload(message)
        # Queue all five records on one partition before starting the recovered query.
        publish(last, poison, geometry_prefix, invalid_successor, healthy)
        docker("up", "-d", "--no-deps", "--force-recreate", "spark-streaming", module=True)
        finals, dead_letters = received_finals(
            {job, invalid_job, healthy_job}, expected_dlq=[(job, 1), (invalid_job, 1)],
        )
        original_final = finals[job]
        wait_until(
            lambda: rows("SELECT 1 FROM pipeline_metrics WHERE stage = 'spark_microbatch' AND items_processed = 5"),
            "all recovery records committed in a single Spark microbatch",
        )
        assert snapshot(invalid_job)[1] == [(0, "CLASSIFIED"), (1, "FAILED")]
        invalid_claim_check = {"audio_minio_uri": invalid_successor.audio_minio_uri}
        assert [
            (failed.chunk_index, failed.stage, failed.error_code, failed.original_payload)
            for failed in dead_letters if failed.job_id == invalid_job
        ] == [(1, "stateful_decode", "CHUNK_OVERLAP_EXCEEDS_CONFIG", invalid_claim_check)]
        assert not [failed for failed in dead_letters if failed.job_id == healthy_job]
        healthy_state, healthy_chunks, _, healthy_highlights = snapshot(healthy_job)
        assert healthy_state == [("CUTTING", True, len(healthy_highlights), 1)]
        assert healthy_chunks == [(0, "CLASSIFIED")]
        assert finals[healthy_job].total_highlights_emitted > 0

        persisted = snapshot(job)
        job_rows, chunks, segments, highlights = persisted
        assert job_rows == [("CUTTING", True, len(highlights), 3)]
        assert chunks == [(0, "CLASSIFIED"), (1, "FAILED"), (2, "CLASSIFIED")]
        assert [index for index, *_ in segments] == list(range(len(segments)))
        assert segments and highlights
        assert [(str(identifier), start, end) for identifier, start, end in highlights] == [
            (make_highlight_id(job, start, end), start, end) for _, start, end in highlights
        ]
        assert [(failed.chunk_index, failed.original_payload) for failed in dead_letters if failed.job_id == job] == [
            (1, {"audio_minio_uri": poison.audio_minio_uri}),
        ]
        assert finals[job].total_highlights_emitted == len(highlights)
        chunks_parquet = get_object(transcript_parquet_key(job))
        assert chunks_parquet[:4] == chunks_parquet[-4:] == b"PAR1"

        upload(first)
        ready_event, barrier_event = event(ready, 0, 1), event(barrier, 0, 1)
        for message in (ready_event, barrier_event):
            upload(message)
        publish(first, poison, last, first, poison, last, event(sentinel, 0, 1), ready_event, barrier_event)
        finals, _ = received_finals({sentinel, ready, barrier})
        assert finals[sentinel].highlights == [] and finals[sentinel].total_highlights_emitted == 0
        assert snapshot(job) == persisted
        assert snapshot(sentinel)[0] == [("CUTTING", True, 0, 1)]
        assert snapshot(ready)[0][0][0] == "READY"
        assert snapshot(barrier)[0][0][0] == "CUTTING"

        metrics = wait_until(
            lambda: rows("""SELECT duration_ms, items_processed FROM pipeline_metrics
                            WHERE stage = 'spark_microbatch' AND deployment_mode = 'served_ai'
                            AND items_processed > 0"""),
            "positive Spark microbatch telemetry sample",
        )
        assert all(duration >= 0 and count > 0 for duration, count in metrics)
        analytics = s3.list_objects_v2(Bucket=settings.minio_bucket, Prefix="analytics/metrics/date=")
        metric_objects = [item["Key"] for item in analytics.get("Contents", []) if item["Key"].endswith(".parquet")]
        assert metric_objects
        assert all(get_object(object_key)[:4] == b"PAR1" for object_key in metric_objects)

        docker("stop", "spark-streaming")
        # Distinguish new sink output from anything queued before the fresh-checkpoint replay.
        output_partitions = consumer.assignment()
        assert {partition.topic for partition in output_partitions} == {
            settings.kafka_topic_highlights_ready, settings.kafka_topic_dlq,
        }
        consumer.assign([
            TopicPartition(
                partition.topic, partition.partition, consumer.get_watermark_offsets(partition, timeout=10)[1],
            )
            for partition in output_partitions
        ])
        module_override.write_text(
            f"{module_compose}    environment:\n      SPARK_CHECKPOINT_DIR: /tmp/spark-checkpoints/replay\n"
            "      SPARK_MAX_OFFSETS_PER_TRIGGER: '1'\n"
        )
        docker("up", "-d", "--no-deps", "--force-recreate", "spark-streaming", module=True)
        replayed, _ = received_finals({job}, expected_dlq=[(job, 1)])
        assert replayed[job].highlights == original_final.highlights
        assert replayed[job].total_highlights_emitted == original_final.total_highlights_emitted
        assert snapshot(job) == persisted

        docker("stop", "spark-streaming")
        docker(
            "run", "--rm", "--no-deps", "-T", "spark-streaming", "python3.11", "-",
            ready_event.model_dump_json(), last.model_dump_json(), input=TIMEOUT_PROBE, text=True, timeout=240,
        )
    except Exception:
        docker("logs", "--tail", "70", "spark-streaming", check=False)
        raise
