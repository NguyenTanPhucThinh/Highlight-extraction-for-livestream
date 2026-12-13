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
      STT_PROVIDER: mock
      MODEL_INFERENCE_MODE: http
      MODEL_SERVICE_URL: http://model-service:8001
      DEPLOYMENT_MODE: served_ai
      MODEL_CONFIDENCE_THRESHOLD: '0'
      CLIP_MIN_DURATION_SEC: '0.1'
      CLIP_MERGE_GAP_SEC: '60'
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

    def docker(*args, module=False, timeout=180, check=True):
        override = ["-f", str(module_override)] if module else []
        return subprocess.run(
            [*compose, *override, *args], cwd=ROOT, env=environment, check=check, timeout=timeout,
        )

    docker("config", "--quiet")
    request.addfinalizer(lambda: docker("down", "--volumes", "--remove-orphans"))

    settings = Settings(
        _env_file=ROOT / ".env.example", postgres_host="127.0.0.1", minio_endpoint="http://127.0.0.1:9000",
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

    def received_finals(expected_jobs, expected_dlq=()):
        finals = {}
        dead_letters = []

        def poll():
            message = consumer.poll(1)
            if message is None:
                return None
            assert message.error() is None, str(message.error())
            assert len(message.value()) <= 64 * 1024
            if message.topic() == settings.kafka_topic_dlq:
                dead_letters.append(PipelineDlqEvent.model_validate_json(message.value()))
            else:
                batch = HighlightsReadyEvent.model_validate_json(message.value())
                if batch.is_final_batch:
                    jobs, _, segments, highlights = snapshot(batch.job_id)
                    assert jobs[0][1] and jobs[0][2] == batch.total_highlights_emitted == len(highlights)
                    transcript_lines = get_object(transcript_jsonl_key(batch.job_id)).splitlines()
                    assert [json.loads(line) for line in transcript_lines] == [
                        {"start": start, "end": end, "text": words} for _, start, end, words in segments
                    ]
                    finals[batch.job_id] = batch
            if expected_jobs <= finals.keys() and set(expected_dlq) <= {
                (event.job_id, event.chunk_index) for event in dead_letters
            }:
                return finals, dead_letters
            return None

        return wait_until(poll, f"final Kafka events for {sorted(expected_jobs)}")

    try:
        docker("up", "-d", "--build", "spark-streaming", timeout=900)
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
        docker("up", "-d", "--no-deps", "--force-recreate", "spark-streaming", module=True)
        publish(last, poison)
        finals, dead_letters = received_finals({job}, expected_dlq=[(job, 1)])
        original_final = finals[job]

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
        )
        docker("up", "-d", "--no-deps", "--force-recreate", "spark-streaming", module=True)
        replayed, _ = received_finals({job}, expected_dlq=[(job, 1)])
        assert replayed[job].highlights == original_final.highlights
        assert replayed[job].total_highlights_emitted == original_final.total_highlights_emitted
        assert snapshot(job) == persisted
    except Exception:
        docker("logs", "--tail", "70", "spark-streaming", check=False)
        raise
