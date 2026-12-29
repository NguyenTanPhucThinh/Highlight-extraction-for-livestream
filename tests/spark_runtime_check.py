"""Explicit Docker integration check: pytest tests/spark_runtime_check.py -q -s."""

import io
import json
import socket
import subprocess
import tarfile
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import httpx
import pyarrow as pa
import pyarrow.parquet as parquet
from botocore.exceptions import ClientError
from confluent_kafka import Consumer
from PIL import Image
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from serving.common.config import Settings
from serving.common.db import create_db_engine
from serving.common.events import (
    Frame5sSummary,
    FramesReadyEvent,
    HighlightSeedEvent,
    HighlightsReadyEvent,
    MediaSegmentEvent,
    PipelineDlqEvent,
    frames_ready_key,
    media_segment_key,
)
from serving.common.kafka import create_producer, ensure_topics, publish_event
from serving.common.storage import (
    build_s3_uri,
    create_s3_client,
    features_frames_parquet_key,
    features_prefix,
    features_segments_jsonl_key,
    frame_entry_name,
    session_audio_flac_key,
    session_events_jsonl_key,
    session_frames_tar_key,
    session_segment_ts_key,
    session_transcript_jsonl_key,
)
from serving.common.stt import TranscriptSegment
from serving.model_service.expansion import default_sample_expansion_head

ROOT = Path(__file__).resolve().parents[1]

TIMEOUT_PROBE = """
import json
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from serving.common.config import Settings
from serving.common.events import FramesReadyEvent
from serving.spark.streaming_job import (
    ROCKSDB_STATE_STORE_PROVIDER, SparkRuntimeConfig, build_spark_session, build_streaming_dataframe,
)

settings = Settings()
runtime = replace(SparkRuntimeConfig.from_env(settings), completed_state_ttl_sec=2,
                  stalled_state_ttl_sec=12, segment_join_timeout_sec=2)
spark = build_spark_session(settings, runtime, master_override='local[1]')
assert spark.conf.get('spark.sql.streaming.stateStore.providerClass') == ROCKSDB_STATE_STORE_PROVIDER
with TemporaryDirectory() as directory:
    root = Path(directory)
    incoming = root / 'incoming'
    incoming.mkdir()
    source = spark.readStream.text(str(incoming))
    stream = build_streaming_dataframe(spark, settings, runtime, source_df=source)
    query = (stream.writeStream.format('memory').queryName('phase4_timeouts')
             .option('checkpointLocation', str(root / 'checkpoint')).trigger(processingTime='1 second').start())
    try:
        payloads = json.loads(__import__('sys').argv[1])
        events = [FramesReadyEvent.model_validate(payload) for payload in payloads]
        (incoming / 'events.jsonl').write_text(''.join(event.model_dump_json() + '\\n' for event in events))
        deadline = monotonic() + 90
        observed = set()
        while monotonic() < deadline:
            for row in spark.sql('SELECT record FROM phase4_timeouts').collect():
                observed.add(json.loads(row.record)['session_id'])
            progress = query.lastProgress or {}
            operators = progress.get('stateOperators', [])
            if len(observed) == 2 and operators and operators[0]['numRowsTotal'] == 0:
                print('TIMEOUT_PROBE_OK: completed and stalled state removed; missing modality advanced')
                break
            if query.exception() is not None:
                raise RuntimeError(str(query.exception()))
            sleep(0.5)
        else:
            raise AssertionError(
                f'processing-time join and completed/stalled TTLs did not all fire: '
                f'observed={sorted(observed)} operators={operators} batch={progress.get("batchId")}'
            )
    finally:
        query.stop()
spark.stop()
"""

CRASH_PROBE = """
import sys
from pathlib import Path
from time import monotonic, sleep
from sqlalchemy import text
from serving.common.config import Settings
from serving.spark.sinks import SparkSinkWriter, process_stateful_microbatch
from serving.spark.streaming_job import (
    SparkRuntimeConfig, _decode_output, build_spark_session, build_streaming_dataframe,
)

mode = sys.argv[1]
session_id = sys.argv[2]
root = Path('/tmp/crash-probe')
incoming = root / 'incoming'
checkpoint = root / 'checkpoint'
incoming.mkdir(parents=True, exist_ok=True)

settings = Settings()
runtime = SparkRuntimeConfig.from_env(settings)
spark = build_spark_session(settings, runtime, master_override='local[1]')
writer = SparkSinkWriter(settings, deployment_mode=runtime.deployment_mode)
injected = False

def write_batch(frame, batch_id):
    global injected
    started = monotonic()
    outputs = [_decode_output(row.record) for row in frame.toLocalIterator()]
    process_stateful_microbatch(
        outputs, sink=writer, batch_id=batch_id, duration_ms=max(0, int((monotonic() - started) * 1000)),
    )
    if mode == 'phase1' and any(output.highlights_ready_events for output in outputs):
        injected = True
        raise RuntimeError('injected crash after sink commit/publish before batch checkpoint')

stream = build_streaming_dataframe(spark, settings, runtime, source_df=spark.readStream.text(str(incoming)))
query = (stream.writeStream.foreachBatch(write_batch)
         .option('checkpointLocation', str(checkpoint)).trigger(processingTime='1 second').start())
try:
    if mode == 'phase1':
        deadline = monotonic() + 90
        while monotonic() < deadline:
            with writer.engine.connect() as conn:
                status = conn.execute(
                    text('SELECT status FROM highlight_seeds WHERE session_id = :id'), {'id': session_id},
                ).scalar_one_or_none()
            if status == 'PENDING':
                break
            sleep(0.5)
        else:
            raise AssertionError('phase1 batch0 seed did not commit')
        (incoming / 'batch1.jsonl').write_text((root / 'batch1_staged.jsonl').read_text())
        deadline = monotonic() + 90
        while monotonic() < deadline:
            if query.exception() is not None:
                break
            sleep(0.5)
        else:
            raise AssertionError('phase1 did not observe injected crash')
        assert injected and 'injected crash' in str(query.exception()), str(query.exception())
        print('CRASH_PHASE1_OK')
    else:
        deadline = monotonic() + 90
        while monotonic() < deadline:
            with writer.engine.connect() as conn:
                finalized = conn.execute(
                    text('SELECT highlights_finalized FROM sessions WHERE id = :id'), {'id': session_id},
                ).scalar_one_or_none()
            progress = query.lastProgress or {}
            if finalized and progress.get('batchId', -1) >= 1:
                break
            if query.exception() is not None:
                raise RuntimeError(str(query.exception()))
            sleep(0.5)
        else:
            raise AssertionError('phase2 replay did not finalize and commit checkpoint')
        print('CRASH_PHASE2_OK')
finally:
    query.stop()
    writer.producer.flush(15)
    writer.engine.dispose()
    writer.s3_client.close()
spark.stop()
"""


def wait_until(predicate, description, *, seconds=180):
    """Fail with a bounded, descriptive timeout instead of accepting empty evidence."""
    deadline = monotonic() + seconds
    while monotonic() < deadline:
        if predicate():
            return
        sleep(0.5)
    raise AssertionError(f"timed out waiting for {description}")


def healthy(url):
    """Treat connection startup races as not-ready, not as skipped verification."""
    try:
        return httpx.get(url, timeout=2).is_success
    except httpx.HTTPError:
        return False


def test_v2_fanout_rocksdb_checkpoint_sinks_and_processing_time_timeouts(tmp_path, request):
    """Run real Kafka, PostgreSQL, MinIO, model HTTP, fan-out, and Spark processes."""
    project = f"spark-phase4-{uuid4().hex[:10]}"
    defaults = Settings(_env_file=None)
    fixed_head = tmp_path / "fixed-head.json"
    fixed_head.write_text(default_sample_expansion_head().model_copy(update={"mode": "fixed"}).model_dump_json())
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        broker_port = reservation.getsockname()[1]
    environment = {name.upper(): str(value) for name, value in defaults.model_dump(mode="json").items()}
    environment.update({
        "POSTGRES_HOST": "postgres", "MINIO_ENDPOINT": "http://minio:9000",
        "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092", "MODEL_SERVICE_URL": "http://model:8001",
        "SPARK_MASTER_URL": "local[2]", "SPARK_TRIGGER_INTERVAL": "1 second", "SPARK_WORKER_CORES": "1",
        "SPARK_EXECUTOR_MEMORY": "512m", "SEGMENT_JOIN_TIMEOUT_SEC": "2",
        "SPARK_COMPLETED_STATE_TTL_SEC": "3600", "SPARK_STALLED_STATE_TTL_SEC": "86400",
        "STT_PROVIDER": "mock", "ENCODER_MODE": "mock", "MODEL2_MODE": "mock",
        "HIGHLIGHT_SEED_THRESHOLD": "0", "DEPLOYMENT_MODE": "served_ai", "PYTHONPATH": "/app",
        "EXPANSION_HEAD_PATH": "/tmp/fixed-head.json",
    })
    app = {"image": f"{project}:test", "environment": environment, "init": True, "mem_limit": "2g",
           "volumes": [f"{fixed_head}:/tmp/fixed-head.json:ro"]}
    configuration = {"services": {
        "postgres": {
            "image": "postgres:16-alpine", "environment": {
                name: environment[name] for name in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD")
            }, "ports": ["127.0.0.1::5432"], "volumes": [
                f"{ROOT / 'serving/db/schema.sql'}:/docker-entrypoint-initdb.d/schema.sql:ro",
            ],
        },
        "minio": {
            "image": "bitnamilegacy/minio@sha256:451fe6858cb770cc9d0e77ba811ce287420f781c7c1b806a386f6896471a349c",
            "entrypoint": ["minio"], "command": ["server", "/tmp/minio"],
            "environment": {name: environment[name] for name in ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD")},
            "ports": ["127.0.0.1::9000"],
        },
        "kafka": {
            "image": "apache/kafka:3.9.2", "ports": [f"127.0.0.1:{broker_port}:29092"], "environment": {
                "KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
                "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093,HOST://:29092",
                "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://kafka:9092,HOST://127.0.0.1:{broker_port}",
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,HOST:PLAINTEXT",
                "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
                "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@kafka:9093", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
                "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
                "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
                "KAFKA_HEAP_OPTS": "-Xms256m -Xmx384m",
            },
        },
        "model": {**app, "command": [
            "python3.11", "-m", "uvicorn", "serving.model_service.app:app", "--host", "0.0.0.0", "--port", "8001",
        ], "ports": ["127.0.0.1::8001"]},
        "spark": {**app, "build": {"context": str(ROOT), "dockerfile": "serving/spark/Dockerfile"},
                  "command": ["python3.11", "-m", "serving.spark.streaming_job"],
                  "volumes": ["checkpoints:/tmp/spark-checkpoints"]},
        "fanout": {**app, "command": ["python3.11", "-m", "serving.spark.feature_fanout"]},
    }, "volumes": {"checkpoints": {}}}
    compose_path = tmp_path / "compose.json"
    compose_path.write_text(json.dumps(configuration))
    command = ["docker", "compose", "--project-name", project, "-f", str(compose_path)]

    def docker(*arguments, timeout=240, check=True, **kwargs):
        return subprocess.run([*command, *arguments], cwd=ROOT, timeout=timeout, check=check, **kwargs)

    def teardown():
        with (tmp_path / "docker.log").open("w") as log:
            docker("logs", "--no-color", check=False, stdout=log, stderr=subprocess.STDOUT)
        docker("down", "--volumes", "--remove-orphans", check=False)

    request.addfinalizer(teardown)
    docker("build", "spark", timeout=900)
    docker("up", "-d", "postgres", "minio", "kafka")

    def port(service, internal):
        binding = docker("port", service, str(internal), capture_output=True, text=True).stdout.strip()
        return int(binding.rsplit(":", 1)[1])

    settings = defaults.model_copy(update={
        "postgres_host": "127.0.0.1", "postgres_port": port("postgres", 5432),
        "minio_endpoint": f"http://127.0.0.1:{port('minio', 9000)}",
        "kafka_bootstrap_servers": f"127.0.0.1:{broker_port}",
    })
    engine = create_db_engine(settings)
    request.addfinalizer(engine.dispose)
    store = create_s3_client(settings)
    request.addfinalizer(store.close)
    wait_until(lambda: healthy(f"{settings.minio_endpoint}/minio/health/ready"), "MinIO health")

    def initialize_bucket():
        try:
            store.create_bucket(Bucket=settings.minio_bucket)
            return True
        except ClientError as error:
            if error.response["Error"]["Code"] == "XMinioServerNotInitialized":
                return False
            raise

    wait_until(initialize_bucket, "MinIO object API initialization")
    docker("up", "-d", "model")

    def ready():
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1 FROM sessions LIMIT 1"))
            return httpx.get(f"http://127.0.0.1:{port('model', 8001)}/health", timeout=2).is_success
        except (OSError, httpx.HTTPError, SQLAlchemyError):
            return False

    wait_until(ready, "database and model health")
    ensure_topics(settings, timeout_sec=30)
    producer = create_producer(settings)
    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap_servers, "group.id": project,
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    request.addfinalizer(consumer.close)
    consumer.subscribe([settings.kafka_topic_frames_ready, settings.kafka_topic_highlights_seeds,
                        settings.kafka_topic_highlights_ready, settings.kafka_topic_dlq])
    docker("up", "-d", "spark", "fanout")

    def query(statement, **parameters):
        with engine.connect() as conn:
            return list(conn.execute(text(statement), parameters))

    def seed_session():
        session = str(uuid4())
        with engine.begin() as conn:
            conn.execute(text("INSERT INTO sessions (id, source_mode, status) VALUES (:id, 'replay', 'STREAMING')"),
                         {"id": session})
        return session

    audio_path = tmp_path / "silent.flac"
    subprocess.run(["ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono",
                    "-t", "12", str(audio_path)], check=True, timeout=20)
    jpeg = io.BytesIO()
    Image.new("RGB", (16, 16), "blue").save(jpeg, format="JPEG")

    def event(session, index, *, final=False):
        start = index * 10
        frames = [Frame5sSummary(frame_index=index * 2 + offset, frame_entry=frame_entry_name(index * 2 + offset))
                  for offset in range(2)]
        return MediaSegmentEvent(
            session_id=session, source_mode="replay", ws_status="REPLAY", segment_index=index,
            is_final_segment=final, actual_start_sec=start, actual_end_sec=start + 10,
            audio_start_sec=max(0, start - 2), audio_end_sec=start + 10, audio_overlap_sec=2 if index else 0,
            video_ts_uri=build_s3_uri(settings.minio_bucket, session_segment_ts_key(session, index)),
            audio_flac_uri=build_s3_uri(settings.minio_bucket, session_audio_flac_key(session, index)),
            frames_tar_uri=build_s3_uri(settings.minio_bucket, session_frames_tar_key(session, index)),
            events_jsonl_uri=build_s3_uri(settings.minio_bucket, session_events_jsonl_key(session, index)),
            frames_5s=frames,
        )

    def upload(item):
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w") as bundle:
            for frame in item.frames_5s:
                member = tarfile.TarInfo(frame.frame_entry)
                member.size = len(jpeg.getvalue())
                bundle.addfile(member, io.BytesIO(jpeg.getvalue()))
        for key, body in ((session_audio_flac_key(item.session_id, item.segment_index), audio_path.read_bytes()),
                          (session_frames_tar_key(item.session_id, item.segment_index), archive.getvalue())):
            store.put_object(Bucket=settings.minio_bucket, Key=key, Body=body)

    session = seed_session()
    messages = [event(session, index, final=index == 2) for index in range(3)]
    for item in messages:
        upload(item)
    for item in (messages[2], messages[0], messages[1]):
        publish_event(producer, settings.kafka_topic_media_segments,
                      media_segment_key(session, item.segment_index), item, flush=True)
    wait_until(lambda: query("SELECT highlights_finalized FROM sessions WHERE id = :id", id=session)[0][0],
               "out-of-order finalization through both worker entrypoints")
    assert query("SELECT COUNT(*) FROM timeline_frames_5s WHERE session_id = :id", id=session)[0][0] == 6
    assert query("SELECT COUNT(*) FROM highlight_seeds WHERE session_id = :id", id=session)[0][0] == 1
    assert query("SELECT COUNT(*) FROM highlights WHERE session_id = :id", id=session)[0][0] == 1
    assert query("SELECT status, expected_clips FROM sessions WHERE id = :id", id=session)[0] == ("FINALIZING", 1)

    def transcript_available():
        try:
            store.head_object(Bucket=settings.minio_bucket, Key=session_transcript_jsonl_key(session))
            return True
        except ClientError as error:
            if error.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
                return False
            raise

    wait_until(transcript_available, "consolidated transcript publication after database finalization")
    transcript = store.get_object(Bucket=settings.minio_bucket, Key=session_transcript_jsonl_key(session))["Body"]
    with transcript:
        segments = [TranscriptSegment.model_validate_json(line) for line in transcript.read().splitlines()]
    assert segments
    assert all(0 <= segment.start_sec < segment.end_sec <= 30 for segment in segments)
    assert [segment.start_sec for segment in segments] == sorted(segment.start_sec for segment in segments)
    database_metrics = query(
        "SELECT stage, duration_ms, items_processed FROM pipeline_metrics WHERE session_id = :id", id=session,
    )
    expected_stages = {"stt_api", "feature_encode", "model2_predict", "expand_clip"}
    assert expected_stages <= {row.stage for row in database_metrics}
    assert all(row.duration_ms >= 0 and row.items_processed >= 0 for row in database_metrics)
    archived_metrics = []
    for page in store.get_paginator("list_objects_v2").paginate(
        Bucket=settings.minio_bucket, Prefix="analytics/metrics/",
    ):
        for artifact in page.get("Contents", []):
            response = store.get_object(Bucket=settings.minio_bucket, Key=artifact["Key"])
            with response["Body"] as body:
                archived_metrics.extend(parquet.read_table(io.BytesIO(body.read())).to_pylist())
    session_metrics = [record for record in archived_metrics if record["session_id"] == session]
    assert expected_stages <= {record["stage"] for record in session_metrics}
    assert all(record["duration_ms"] >= 0 and record["items_processed"] >= 0 for record in session_metrics)
    highlight_metadata = query("SELECT metadata FROM highlights WHERE session_id = :id", id=session)[0][0]
    assert highlight_metadata["seed_sec"] == 25
    assert highlight_metadata["run_start_sec"] == 0
    assert highlight_metadata["expansion_mode"] == "fixed"
    assert isinstance(highlight_metadata["head_version"], str)
    seen = []

    def consume_final():
        message = consumer.poll(0.5)
        if message is not None and not message.error():
            model = {settings.kafka_topic_frames_ready: FramesReadyEvent,
                     settings.kafka_topic_highlights_seeds: HighlightSeedEvent,
                     settings.kafka_topic_highlights_ready: HighlightsReadyEvent,
                     settings.kafka_topic_dlq: PipelineDlqEvent}[message.topic()]
            parsed = model.model_validate_json(message.value())
            seen.append(parsed)
        return (any(isinstance(item, HighlightsReadyEvent) and item.session_id == session and item.is_final_batch
                    for item in seen)
                and any(isinstance(item, HighlightSeedEvent) for item in seen)
                and {item.modality for item in seen if isinstance(item, FramesReadyEvent)} == {"stt", "encode"})

    wait_until(consume_final, "validated v2 seed and final Kafka publications")
    assert any(isinstance(item, HighlightSeedEvent) for item in seen)
    completions = [item for item in seen if isinstance(item, FramesReadyEvent)]
    assert {item.modality for item in completions} == {"stt", "encode"}
    failed_session = seed_session()
    failed_frames = event(failed_session, 0, final=True)
    upload(failed_frames)
    store.delete_object(Bucket=settings.minio_bucket, Key=session_frames_tar_key(failed_session, 0))
    publish_event(producer, settings.kafka_topic_media_segments,
                  media_segment_key(failed_session, 0), failed_frames, flush=True)
    wait_until(lambda: query(
        "SELECT highlights_finalized FROM sessions WHERE id = :id", id=failed_session,
    )[0][0], "isolated missing-frame-archive failure finalization")

    def consume_failed_modality():
        consume_final()
        failed_records = [item for item in seen if item.session_id == failed_session]
        return (any(isinstance(item, PipelineDlqEvent) for item in failed_records)
                and {item.modality for item in failed_records if isinstance(item, FramesReadyEvent)}
                == {"stt", "encode"}
                and any(isinstance(item, HighlightsReadyEvent) and item.is_final_batch
                        for item in failed_records))

    wait_until(consume_failed_modality, "degraded encoder, successful STT, DLQ, and final Kafka sentinel")
    failed_records = [item for item in seen if item.session_id == failed_session]
    failed_completions = {item.modality: item for item in failed_records if isinstance(item, FramesReadyEvent)}
    assert failed_completions["encode"].status == "DEGRADED"
    assert failed_completions["encode"].artifact_uri is None
    assert failed_completions["encode"].has_image_flags == [False, False]
    assert failed_completions["stt"].status == "OK"
    dead_letters = [item for item in failed_records if isinstance(item, PipelineDlqEvent)]
    assert len(dead_letters) == 1
    assert dead_letters[0].stage == "feature_encode" and dead_letters[0].segment_index == 0
    failed_final = [item for item in failed_records if isinstance(item, HighlightsReadyEvent) and item.is_final_batch]
    assert len(failed_final) == 1
    assert failed_final[0].highlights == [] and failed_final[0].total_highlights_emitted == 0
    assert query("SELECT expected_clips FROM sessions WHERE id = :id", id=failed_session)[0][0] == 0
    docker("restart", "spark")
    for item in messages:
        publish_event(producer, settings.kafka_topic_media_segments,
                      media_segment_key(session, item.segment_index), item, flush=True)
    later = seed_session()
    terminal = event(later, 0, final=True)
    upload(terminal)
    publish_event(producer, settings.kafka_topic_media_segments, media_segment_key(later, 0), terminal, flush=True)
    wait_until(lambda: query("SELECT highlights_finalized FROM sessions WHERE id = :id", id=later)[0][0],
               "checkpoint restart and subsequent session")
    assert query("SELECT COUNT(*) FROM timeline_frames_5s WHERE session_id = :id", id=session)[0][0] == 6
    assert query("SELECT COUNT(*) FROM highlights WHERE session_id = :id", id=session)[0][0] == 1
    assert query("SELECT expected_clips FROM sessions WHERE id = :id", id=later)[0][0] == 0
    missing = seed_session()
    template = event(missing, 0, final=True)
    from serving.spark.feature_fanout import build_segment_metadata

    publish_event(producer, settings.kafka_topic_frames_ready, frames_ready_key(missing), FramesReadyEvent(
        session_id=missing, segment_index=0, is_final_segment=True, modality="encode", status="DEGRADED",
        frame_indices=[0, 1], has_image_flags=[False, False], features_uri=f"s3://{settings.minio_bucket}/features/{missing}/",
        artifact_uri=None, latency_ms=0, segment_metadata=build_segment_metadata(template),
    ), flush=True)
    wait_until(lambda: query("SELECT highlights_finalized FROM sessions WHERE id = :id", id=missing)[0][0],
               "processing-time join timeout without any new Kafka input")
    checkpoint_probe = docker("exec", "-T", "spark", "sh", "-c",
                              "find /tmp/spark-checkpoints -path '*SST*' -o -name '*.zip'",
                              capture_output=True, text=True)
    assert checkpoint_probe.stdout.strip(), "RocksDB checkpoint files were not produced"
    final_pair = [FramesReadyEvent(
        session_id=missing, segment_index=0, is_final_segment=True, modality=modality, status="DEGRADED",
        frame_indices=[0, 1], features_uri=f"s3://{settings.minio_bucket}/features/{missing}/", latency_ms=0,
        segment_metadata=build_segment_metadata(template), has_text=False if modality == "stt" else None,
        has_image_flags=[False, False] if modality == "encode" else None,
    ) for modality in ("stt", "encode")]
    stalled = final_pair[1].model_copy(update={"session_id": str(uuid4()), "is_final_segment": False})
    timeout_result = docker("run", "--rm", "--no-deps", "-T", "spark", "python3.11", "-c", TIMEOUT_PROBE,
                            json.dumps([item.model_dump(mode="json") for item in [*final_pair, stalled]]),
                            capture_output=True, text=True, check=False)
    assert timeout_result.returncode == 0 and "TIMEOUT_PROBE_OK" in timeout_result.stdout, (
        f"timeout probe rc={timeout_result.returncode}\n"
        f"STDOUT:\n{timeout_result.stdout}\nSTDERR:\n{timeout_result.stderr}"
    )

    # F1 crash-window failure-injection probe: crash after fixed-fallback commit/publish,
    # flip model expansion head from fixed -> learned, replay from Batch 0 checkpoint,
    # and assert 1 DB highlight row, matching state totals, and zero second clip identity.
    crash_session = seed_session()
    crash_dir = tmp_path / "crash-probe"
    crash_incoming = crash_dir / "incoming"
    crash_checkpoint = crash_dir / "checkpoint"
    crash_incoming.mkdir(parents=True)
    crash_checkpoint.mkdir(parents=True)
    for path in (crash_dir, crash_incoming, crash_checkpoint):
        path.chmod(0o777)
    batch0_lines: list[str] = []
    batch1_lines: list[str] = []
    for seg_idx in range(20):
        seg_event = event(crash_session, seg_idx, final=seg_idx == 19)
        f_indices = [seg_idx * 2, seg_idx * 2 + 1]
        vecs = [[0.1 + 0.01 * (frame_idx % 5)] * 768 for frame_idx in f_indices]
        table = pa.table({
            "frame_index": pa.array(f_indices, type=pa.int64()),
            "has_image": pa.array([True, True], type=pa.bool_()),
            "image_vector": pa.array(vecs, type=pa.list_(pa.float32())),
            "audio_vector": pa.array([vec[:16] for vec in vecs], type=pa.list_(pa.float32())),
        })
        parquet_buf = io.BytesIO()
        parquet.write_table(table, parquet_buf)
        pq_key = features_frames_parquet_key(crash_session, f_indices[0], f_indices[1])
        store.put_object(Bucket=settings.minio_bucket, Key=pq_key, Body=parquet_buf.getvalue())

        phrase = "chot don giam gia flash sale" if seg_idx < 2 else "xin chao moi nguoi"
        segs = [
            TranscriptSegment(start_sec=seg_idx * 10 + 0.5, end_sec=seg_idx * 10 + 4.5, text=phrase),
            TranscriptSegment(start_sec=seg_idx * 10 + 5.5, end_sec=seg_idx * 10 + 9.5, text=phrase),
        ]
        stt_key = features_segments_jsonl_key(crash_session, seg_idx)
        store.put_object(Bucket=settings.minio_bucket, Key=stt_key,
                         Body=("\n".join(s.model_dump_json() for s in segs) + "\n").encode("utf-8"))
        seg_meta = build_segment_metadata(seg_event)
        pair = [
            FramesReadyEvent(
                session_id=crash_session, segment_index=seg_idx, is_final_segment=seg_idx == 19,
                modality="stt", status="OK", frame_indices=f_indices, has_text=True,
                features_uri=build_s3_uri(settings.minio_bucket, features_prefix(crash_session)),
                artifact_uri=build_s3_uri(settings.minio_bucket, stt_key), latency_ms=1,
                segment_metadata=seg_meta,
            ),
            FramesReadyEvent(
                session_id=crash_session, segment_index=seg_idx, is_final_segment=seg_idx == 19,
                modality="encode", status="OK", frame_indices=f_indices, has_image_flags=[True, True],
                features_uri=build_s3_uri(settings.minio_bucket, features_prefix(crash_session)),
                artifact_uri=build_s3_uri(settings.minio_bucket, pq_key), latency_ms=1,
                segment_metadata=seg_meta,
            ),
        ]
        target = batch0_lines if seg_idx < 10 else batch1_lines
        target.extend(item.model_dump_json() for item in pair)
    (crash_incoming / "batch0.jsonl").write_text("\n".join(batch0_lines) + "\n")
    (crash_dir / "batch1_staged.jsonl").write_text("\n".join(batch1_lines) + "\n")

    phase1 = docker(
        "run", "--rm", "--no-deps", "-T", "-e", "HIGHLIGHT_SEED_THRESHOLD=0.5",
        "-v", f"{crash_dir}:/tmp/crash-probe", "spark",
        "python3.11", "-c", CRASH_PROBE, "phase1", crash_session,
        capture_output=True, text=True, check=False,
    )
    assert phase1.returncode == 0 and "CRASH_PHASE1_OK" in phase1.stdout, (
        f"phase1 rc={phase1.returncode}\nSTDOUT:\n{phase1.stdout}\nSTDERR:\n{phase1.stderr}"
    )

    # Flip model service expansion availability from fixed -> learned before replay.
    with fixed_head.open("r+") as head_file:
        head_file.seek(0)
        head_file.write(default_sample_expansion_head().model_copy(update={"mode": "learned"}).model_dump_json())
        head_file.truncate()
    docker("restart", "model")
    wait_until(
        lambda: healthy(f"http://127.0.0.1:{port('model', 8001)}/health")
        and httpx.get(f"http://127.0.0.1:{port('model', 8001)}/health", timeout=2).json()["models"]["expansion"][
            "mode"
        ] == "learned",
        "model service restart with learned expansion head",
    )

    phase2 = docker(
        "run", "--rm", "--no-deps", "-T", "-e", "HIGHLIGHT_SEED_THRESHOLD=0.5",
        "-v", f"{crash_dir}:/tmp/crash-probe", "spark",
        "python3.11", "-c", CRASH_PROBE, "phase2", crash_session,
        capture_output=True, text=True, check=False,
    )
    assert phase2.returncode == 0 and "CRASH_PHASE2_OK" in phase2.stdout, (
        f"phase2 rc={phase2.returncode}\nSTDOUT:\n{phase2.stdout}\nSTDERR:\n{phase2.stderr}"
    )

    assert query("SELECT COUNT(*) FROM highlights WHERE session_id = :id", id=crash_session)[0][0] == 1
    db_highlight = query(
        "SELECT id, start_sec, end_sec, expansion_mode FROM highlights WHERE session_id = :id", id=crash_session,
    )[0]
    assert (db_highlight.start_sec, db_highlight.end_sec, db_highlight.expansion_mode) == (0.0, 135.0, "fixed")
    assert query("SELECT status FROM highlight_seeds WHERE session_id = :id", id=crash_session) == [("EXPANDED",)]
    assert query(
        "SELECT status, expected_clips, highlights_finalized FROM sessions WHERE id = :id", id=crash_session,
    )[0] == ("FINALIZING", 1, True)

    def consume_crash_events():
        consume_final()
        crash_ready = [
            item for item in seen
            if isinstance(item, HighlightsReadyEvent) and item.session_id == crash_session
        ]
        return any(item.is_final_batch for item in crash_ready) and sum(
            len(item.highlights) for item in crash_ready
        ) >= 2

    wait_until(consume_crash_events, "first-writer crash-replay Kafka highlights_ready publications")
    crash_ready_events = [
        item for item in seen
        if isinstance(item, HighlightsReadyEvent) and item.session_id == crash_session
    ]
    emitted_ids = {str(h.highlight_id) for item in crash_ready_events for h in item.highlights}
    assert emitted_ids == {str(db_highlight.id)}
    crash_final = [item for item in crash_ready_events if item.is_final_batch]
    assert len(crash_final) >= 1 and all(
        item.total_highlights_emitted == 1 and item.highlights == [] for item in crash_final
    )

    print(f"Verified {project}: 6 ordered frames, 1 seed, 1 highlight, 1 isolated encoder DLQ, "
          f"{len(database_metrics)} database metrics, {len(session_metrics)} archived metrics; "
          "restart replay, zero-highlight sentinel, join timeout, completed/stalled TTLs, RocksDB recovery, "
          "and F1 crash-window first-writer stability")
