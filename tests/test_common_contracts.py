"""Verify shared serving contracts without requiring live services."""

import json
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import MagicMock, Mock
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest
import yaml
from botocore.exceptions import ClientError
from confluent_kafka import KafkaError, KafkaException
from pglast import ast, parse_sql
from pglast.stream import RawStream
from pydantic import ValidationError
from sqlalchemy import Connection, Engine
from sqlalchemy.dialects.postgresql import dialect
from sqlalchemy.engine import make_url

import serving
from serving.common import Settings, db, events, get_settings, inference, kafka, storage, stt

ROOT = Path(__file__).resolve().parents[1]
JOB = "9f11a4f4-31be-450b-8c7e-1234567890ab"
VIDEO = f"s3://highlight-lake/uploads/{JOB}/video.mp4"
AUDIO = f"s3://highlight-lake/chunks/{JOB}/chunk_00000.flac"
HIGHLIGHT = "0802bf82-dd36-5982-9581-076eb2199ba0"
CLIP = "a1b2c3d4-0000-4000-8000-000000000001"


@pytest.fixture
def settings(monkeypatch):
    env = ROOT / ".env.example"
    for name in Settings.model_fields:
        monkeypatch.delenv(name.upper(), raising=False)
        monkeypatch.delenv(name, raising=False)
    return Settings(_env_file=env)


def test_settings_cover_env_and_convert_types(settings):
    env = (ROOT / ".env.example").read_text(encoding="utf-8")
    expected = {line.split("=", 1)[0].lower() for line in env.splitlines() if line and not line.startswith("#")}
    assert set(Settings.model_fields) == expected
    assert settings.model_dump() == Settings().model_dump()
    assert settings.stt_provider == settings.model_inference_mode == "mock"
    assert settings.minio_secure is False
    assert settings.upload_max_size_bytes == 5 * 1024**3
    assert settings.spark_worker_cores == 2
    assert settings.model_confidence_threshold == 0.5
    assert settings.cors_origin_list == ["http://localhost:5173"]
    assert get_settings() is get_settings()
    get_settings.cache_clear()


def test_settings_overrides_and_constraints(settings):
    overrides = {**settings.model_dump(), "postgres_password": "sample@:/?#%", "cors_origins": " a, ,b, "}
    parsed = Settings(**overrides)
    assert make_url(parsed.postgres_dsn).password == overrides["postgres_password"]
    assert make_url(parsed.postgres_dsn).drivername == "postgresql+psycopg"
    assert parsed.cors_origin_list == ["a", "b"]
    assert overrides["postgres_password"] not in repr(parsed)
    for invalid in ({"chunk_overlap_sec": 30}, {"model_window_stride": 65}, {"postgres_port": 0}):
        with pytest.raises(ValidationError):
            Settings(**(settings.model_dump() | invalid))


def test_sample_rate_env_accepts_only_16khz(settings, monkeypatch):
    assert settings.audio_sample_rate_hz == 16000
    monkeypatch.setenv("AUDIO_SAMPLE_RATE_HZ", "16000")
    assert Settings(_env_file=None).audio_sample_rate_hz == 16000
    monkeypatch.setenv("AUDIO_SAMPLE_RATE_HZ", "8000")
    with pytest.raises(ValidationError, match="audio_sample_rate_hz"):
        Settings(_env_file=None)


def test_serving_is_a_regular_package_with_common_import():
    assert Path(serving.__file__).resolve() == ROOT / "serving" / "__init__.py"
    assert serving.common.Settings is Settings


EVENT_CASES = [
    (events.VideoUploadedEvent, {"source_filename": "sample.mp4", "video_minio_uri": VIDEO, "file_size_bytes": 200}),
    (events.AudioChunkEvent, {
        "chunk_index": 0, "total_chunks": 2, "is_last_chunk": False, "chunk_start_sec": 0,
        "chunk_end_sec": 30, "overlap_sec": 5, "audio_minio_uri": AUDIO,
    }),
    (events.HighlightsReadyEvent, {
        "batch_seq": 0, "is_final_batch": False, "finalized_until_sec": 30, "total_highlights_emitted": 1,
        "video_minio_uri": VIDEO, "model_version": "v1-mock",
        "highlights": [{"highlight_id": HIGHLIGHT, "start_sec": 0, "end_sec": 10, "confidence": 0.8}],
    }),
    (events.ClipsReadyEvent, {
        "batch_seq": 0, "is_final_batch": False, "status": "STREAMING", "new_clip_ids": [CLIP], "clip_count": 1,
    }),
    (events.PipelineDlqEvent, {
        "stage": "stt_transcribe", "chunk_index": 0, "error_code": "STT_PROVIDER_TIMEOUT",
        "error_message": "Provider timed out", "original_payload": {"audio_minio_uri": AUDIO},
    }),
]


@pytest.mark.parametrize(("event_type", "payload"), EVENT_CASES)
def test_event_envelopes_strictly_validate_and_roundtrip(event_type, payload):
    event = event_type(job_id=JOB, **payload)
    assert event.schema_version == "1.0"
    assert UUID(event.event_id).version == 4
    assert event.emitted_at.tzinfo == UTC
    wire = event.model_dump_json()
    assert event.model_dump(mode="json")["emitted_at"].endswith("Z")
    assert event_type.model_validate_json(wire) == event
    for invalid in (
        {"schema_version": "2.0"}, {"job_id": "not-a-uuid"}, {"event_id": HIGHLIGHT},
        {"emitted_at": datetime(2026, 12, 6)}, {"emitted_at": "2026-12-06T19:00:00+07:00"},
        {"emitted_at": 0}, {"emitted_at": "0"}, {"unexpected_field": True},
        {"video_bytes": b"media"}, {"audio_bytes": b"media"}, {"raw_pcm": "media"},
        {"base64_video": "media"}, {"base64_audio": "media"},
    ):
        with pytest.raises(ValidationError):
            event_type.model_validate({"job_id": JOB, **payload, **invalid})


def test_event_payload_constraints_and_final_empty_batches():
    video, chunk, highlights, clips, dlq = (payload for _, payload in EVENT_CASES)
    assert events.VideoUploadedEvent(job_id=JOB, **video).duration_sec is None
    assert events.AudioChunkEvent(job_id=JOB, **chunk).sample_rate_hz == 16000
    final_batch = {**highlights, "highlights": [], "total_highlights_emitted": 0, "is_final_batch": True}
    assert events.HighlightsReadyEvent(job_id=JOB, **final_batch).highlights == []
    final_clips = {**clips, "new_clip_ids": [], "clip_count": 0, "is_final_batch": True, "status": "READY"}
    assert events.ClipsReadyEvent(job_id=JOB, **final_clips).status == "READY"
    for event_type, payload, invalid in (
        (events.VideoUploadedEvent, video, {"video_minio_uri": "https://example.com/video.mp4"}),
        (events.AudioChunkEvent, chunk, {"is_last_chunk": True}),
        (events.AudioChunkEvent, chunk, {"chunk_end_sec": 0}),
        (events.AudioChunkEvent, chunk, {"sample_rate_hz": 8000}),
        (events.HighlightsReadyEvent, highlights, {"total_highlights_emitted": 0}),
        (events.HighlightsReadyEvent, highlights, {"highlights": [highlights["highlights"][0] | {"rank": 1}]}),
        (events.ClipsReadyEvent, clips, {"status": "READY"}),
        (events.PipelineDlqEvent, dlq, {"original_payload": {"nested": [{"base64_audio": "media"}]}}),
        (events.PipelineDlqEvent, dlq, {"original_payload": {"unstructured": b"media"}}),
    ):
        with pytest.raises(ValidationError):
            event_type.model_validate({"job_id": JOB, **payload, **invalid})


def test_highlights_ready_rejects_uuidv4():
    payload = EVENT_CASES[2][1]
    highlight = {**payload["highlights"][0], "highlight_id": CLIP}
    with pytest.raises(ValidationError, match="canonical UUIDv5"):
        events.HighlightsReadyEvent(job_id=JOB, **(payload | {"highlights": [highlight]}))


def test_highlights_ready_rejects_uuidv5_for_a_different_interval():
    payload = EVENT_CASES[2][1]
    wrong_id = events.make_highlight_id(JOB, 0, 11)
    assert UUID(wrong_id).version == 5
    highlight = {**payload["highlights"][0], "highlight_id": wrong_id}
    with pytest.raises(ValidationError, match="canonical UUIDv5"):
        events.HighlightsReadyEvent(job_id=JOB, **(payload | {"highlights": [highlight]}))


def test_highlights_ready_wire_rejects_timestamp_that_overflows_milliseconds():
    event = events.HighlightsReadyEvent(job_id=JOB, **EVENT_CASES[2][1])
    payload = event.model_dump(mode="json")
    payload["highlights"][0]["end_sec"] = 1e308
    with pytest.raises(ValidationError, match="timestamp cannot be represented in milliseconds"):
        events.HighlightsReadyEvent.model_validate_json(json.dumps(payload))


def test_dlq_replay_accepts_empty_and_rejects_unrecognized_field():
    payload = {"job_id": JOB, **EVENT_CASES[4][1]}
    assert events.PipelineDlqEvent.model_validate(payload | {"original_payload": {}}).original_payload == {}
    references = {"video_minio_uri": VIDEO, "audio_minio_uri": AUDIO}
    event = events.PipelineDlqEvent.model_validate(payload | {"original_payload": references})
    assert event.original_payload == references
    invalid = {**references, "diagnostic_value": "c2FtcGxl"}
    with pytest.raises(ValidationError) as captured:
        events.PipelineDlqEvent.model_validate(payload | {"original_payload": invalid})
    error, = captured.value.errors()
    assert error["loc"] == ("original_payload", "diagnostic_value")
    assert error["type"] == "extra_forbidden"


def test_highlight_identity_and_partition_keys():
    expected = str(uuid5(NAMESPACE_URL, f"highlight:{JOB}:124:2012"))
    assert events.make_highlight_id(UUID(JOB), 0.1237, 2.0118) == expected
    assert events.make_highlight_id(JOB, 0.124, 2.012) == expected
    assert events.make_highlight_id(JOB, 0.124, 2.013) != expected
    for key in (events.video_uploaded_key, events.highlights_ready_key, events.clips_ready_key, events.dlq_key):
        assert key(UUID(JOB)) == JOB
    assert events.audio_chunk_key(JOB) == JOB
    assert events.audio_chunk_key(JOB, bucket=0) == f"{JOB}:0"
    with pytest.raises(ValueError, match="non-negative"):
        events.audio_chunk_key(JOB, bucket=-1)


def test_storage_layout_and_uri_validation():
    assert storage.validate_uuid_str(UUID(JOB)) == JOB
    assert storage.upload_video_key(JOB) == f"uploads/{JOB}/video.mp4"
    assert storage.audio_chunk_object_key(JOB, 12) == f"chunks/{JOB}/chunk_00012.flac"
    assert storage.transcript_jsonl_key(JOB) == f"transcripts/{JOB}/transcript.jsonl"
    assert storage.transcript_parquet_key(JOB) == f"transcripts/{JOB}/chunks.parquet"
    metrics_key = "analytics/metrics/date=2026-12-06/part.parquet"
    for metric_date in (date(2026, 12, 6), "2026-12-06"):
        assert storage.analytics_metrics_key(metric_date, "part.parquet") == metrics_key
    assert storage.clip_object_key(JOB, HIGHLIGHT) == f"clips/{JOB}/{HIGHLIGHT}.mp4"
    assert storage.model_active_key("model.onnx") == "models/active/model.onnx"
    assert storage.model_version_key("v1", "config.json") == "models/versions/v1/config.json"
    assert storage.build_s3_uri("highlight-lake", storage.upload_video_key(JOB)) == VIDEO
    assert storage.parse_s3_uri(VIDEO) == ("highlight-lake", storage.upload_video_key(JOB))
    for value in (JOB.upper(), JOB.replace("-", ""), "not-a-uuid"):
        with pytest.raises(ValueError, match="lowercase UUID"):
            storage.upload_video_key(value)
    for uri in ("https://bucket/key", "s3:///key", "s3://bucket", "s3://bucket/", "s3://bucket/key?query"):
        with pytest.raises(ValueError, match="S3 URI"):
            storage.parse_s3_uri(uri)
    with pytest.raises(ValueError, match="non-negative"):
        storage.audio_chunk_object_key(JOB, -1)
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        storage.analytics_metrics_key("20261206", "part.parquet")
    with pytest.raises(ValueError, match="component"):
        storage.model_version_key("../v1", "config.json")


def test_storage_factory_and_bucket_bootstrap(settings, monkeypatch):
    factory = Mock()
    monkeypatch.setattr(storage.boto3, "client", factory)
    for public, endpoint in ((False, "http://minio:9000"), (True, "http://localhost:9000")):
        assert storage.create_s3_client(settings, public=public) is factory.return_value
        assert factory.call_args.kwargs["endpoint_url"] == endpoint
        assert factory.call_args.kwargs["config"].s3 == {"addressing_style": "path"}
        assert factory.call_args.kwargs["config"].signature_version == "s3v4"
    client = factory.return_value
    client.head_bucket.side_effect = [ClientError({"Error": {"Code": "404"}}, "HeadBucket"), None]
    client.get_bucket_lifecycle_configuration.return_value = {"Rules": []}
    storage.ensure_bucket_and_cors(settings)
    storage.ensure_bucket_and_cors(settings, client)
    client.create_bucket.assert_called_once_with(Bucket=settings.minio_bucket)
    assert client.put_bucket_cors.call_count == 2
    rule, = client.put_bucket_cors.call_args.kwargs["CORSConfiguration"]["CORSRules"]
    assert rule["AllowedOrigins"] == settings.cors_origin_list
    assert "PUT" in rule["AllowedMethods"]
    client.head_bucket.side_effect = None
    client.put_bucket_cors.side_effect = ClientError({"Error": {"Code": "NotImplemented"}}, "PutBucketCors")
    storage.ensure_bucket_and_cors(settings, client)
    client.put_bucket_cors.side_effect = ClientError({"Error": {"Code": "AccessDenied"}}, "PutBucketCors")
    with pytest.raises(ClientError, match="AccessDenied"):
        storage.ensure_bucket_and_cors(settings, client)


def test_upload_lifecycle_bootstrap_is_idempotent_and_preserves_other_rules(settings):
    client = Mock()
    missing = ClientError({"Error": {"Code": "NoSuchLifecycleConfiguration"}}, "GetBucketLifecycleConfiguration")
    other = {"ID": "keep-me", "Status": "Enabled", "Filter": {"Prefix": "clips/"}, "Expiration": {"Days": 30}}
    policy = {
        "ID": "expire-unconfirmed-uploads",
        "Status": "Enabled",
        "Filter": {"And": {"Prefix": "uploads/", "Tags": [{"Key": "upload_state", "Value": "unconfirmed"}]}},
        "Expiration": {"Days": 1},
    }
    drifted = policy | {"Expiration": {"Days": 3}}
    client.get_bucket_lifecycle_configuration.side_effect = [
        missing, {"Rules": [other, drifted]}, {"Rules": [other, policy]},
    ]
    no_cors = Settings(**(settings.model_dump() | {"cors_origins": ""}))
    storage.ensure_bucket_and_cors(no_cors, client)
    client.put_bucket_lifecycle_configuration.assert_called_once_with(
        Bucket=settings.minio_bucket, LifecycleConfiguration={"Rules": [policy]},
    )
    client.put_bucket_lifecycle_configuration.reset_mock()
    storage.ensure_bucket_and_cors(no_cors, client)
    storage.ensure_bucket_and_cors(no_cors, client)
    client.put_bucket_lifecycle_configuration.assert_called_once_with(
        Bucket=settings.minio_bucket, LifecycleConfiguration={"Rules": [other, policy]},
    )
    client.put_bucket_cors.assert_not_called()


def test_mark_upload_confirmed_removes_only_the_expiration_tag(settings):
    tag = {"Key": storage.UNCONFIRMED_UPLOAD_TAG_KEY, "Value": storage.UNCONFIRMED_UPLOAD_TAG_VALUE}
    assert storage.unconfirmed_upload_tagging() == "upload_state=unconfirmed"
    client = Mock()
    retained = {"Key": "fixture", "Value": "sample"}
    object_ref = {"Bucket": settings.minio_bucket, "Key": storage.upload_video_key(JOB)}
    client.get_object_tagging.side_effect = [{"TagSet": [tag, retained]}, {"TagSet": [retained]}, {"TagSet": [tag]}]
    storage.mark_upload_confirmed(client, settings.minio_bucket, JOB)
    storage.mark_upload_confirmed(client, settings.minio_bucket, JOB)
    client.put_object_tagging.assert_called_once_with(**object_ref, Tagging={"TagSet": [retained]})
    client.delete_object_tagging.assert_not_called()
    storage.mark_upload_confirmed(client, settings.minio_bucket, JOB)
    client.delete_object_tagging.assert_called_once_with(**object_ref)


def test_ddl_parses_and_matches_canonical_contract():
    doc = (ROOT / "docs/contracts/database-schema-contract.md").read_text(encoding="utf-8")
    canonical_ddl = doc.split("```sql\n", 1)[1].split("```", 1)[0]
    actual = [raw.stmt for raw in parse_sql(db.load_schema_sql())]
    canonical = [raw.stmt for raw in parse_sql(canonical_ddl)]
    assert isinstance(actual[0], ast.CreateExtensionStmt) and actual[0].extname == "pgcrypto"
    assert actual[0].if_not_exists
    assert sum(isinstance(stmt, ast.CreateStmt) for stmt in actual) == 6
    assert sum(isinstance(stmt, ast.IndexStmt) for stmt in actual) == 6
    for stmt in actual[1:]:
        assert stmt.if_not_exists
        stmt.if_not_exists = False
    assert [RawStream()(stmt) for stmt in actual] == [RawStream()(stmt) for stmt in canonical]


def test_engine_session_and_schema_bootstrap(settings):
    engine = db.create_db_engine(settings, echo=False)
    try:
        assert engine.url == make_url(settings.postgres_dsn)
        with db.create_session_factory(engine)() as session:
            assert session.get_bind() is engine
            assert session.expire_on_commit is False
    finally:
        engine.dispose()
    engine_double = MagicMock(spec=Engine)
    connection = engine_double.begin.return_value.__enter__.return_value
    db.bootstrap_schema(engine_double)
    db.bootstrap_schema(engine_double)
    assert engine_double.begin.call_count == 2
    assert connection.exec_driver_sql.call_count == 2
    connection.exec_driver_sql.assert_called_with(db.load_schema_sql(), execution_options={"no_parameters": True})


@pytest.mark.parametrize(("helper", "table", "conflict", "defaults"), [
    (db.upsert_video_chunk, "video_chunks", "job_id, chunk_index", {"stt_latency_ms": None, "error_message": None}),
    (db.upsert_transcript_segment, "transcript_segments", "job_id, segment_index", {"confidence": None}),
    (db.upsert_highlight, "highlights", "id", {"batch_seq": 0, "label": "highlight", "metadata": {}}),
    (db.upsert_clip, "clips", "highlight_id", {"id": None}),
    (db.insert_pipeline_metric, "pipeline_metrics", None, {"deployment_mode": "served_ai", "items_processed": 1}),
])
def test_db_writes_use_parameterized_postgres_sql(helper, table, conflict, defaults):
    connection = Mock(spec=Connection)
    payload = {"job_id": JOB}
    helper(connection, payload)
    statement, params = connection.execute.call_args.args
    compiled = statement.compile(dialect=dialect())
    assert f"INSERT INTO {table} " in compiled.string
    assert JOB not in compiled.string and "%(job_id)s" in compiled.string
    assert params["job_id"] == JOB and payload == {"job_id": JOB}
    assert {name: params[name] for name in defaults} == defaults
    if conflict:
        assert f"ON CONFLICT ({conflict}) DO UPDATE" in compiled.string
    else:
        assert "ON CONFLICT" not in compiled.string
    if table == "clips":
        assert "id =" not in compiled.string.split("DO UPDATE SET", 1)[1]


def test_kafka_factories_and_topic_bootstrap(settings, monkeypatch):
    specs = kafka.default_topic_specs(settings)
    assert [spec.name for spec in specs] == [
        "livestream.video.uploaded", "livestream.audio.chunks", "livestream.highlights.ready",
        "livestream.clips.ready", "livestream.pipeline.dlq",
    ]
    assert [spec.num_partitions for spec in specs] == [3, 6, 3, 3, 3]
    assert all(spec.replication_factor == 1 for spec in specs)
    overrides = Settings(**(settings.model_dump() | {"kafka_chunk_partitions": 24, "kafka_topic_dlq": "test.dlq"}))
    assert kafka.default_topic_specs(overrides)[1].num_partitions == 24
    assert kafka.default_topic_specs(overrides)[-1].name == "test.dlq"
    producer, consumer = Mock(), Mock()
    monkeypatch.setattr(kafka, "Producer", producer)
    monkeypatch.setattr(kafka, "Consumer", consumer)
    assert kafka.create_producer(settings, **{"linger.ms": 10}) is producer.return_value
    assert producer.call_args.args == ({
        "bootstrap.servers": "kafka:9092", "enable.idempotence": True, "linger.ms": 10,
    },)
    assert kafka.create_consumer(settings, "worker", (specs[0].name,)) is consumer.return_value
    assert consumer.call_args.args == ({
        "bootstrap.servers": "kafka:9092", "group.id": "worker", "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    },)
    consumer.return_value.subscribe.assert_called_once_with([specs[0].name])
    admin = Mock()
    futures = {spec.name: Mock() for spec in specs}
    admin.create_topics.return_value = futures
    futures[specs[0].name].result.side_effect = KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS))
    assert kafka.ensure_topics(settings, admin) == list(futures)
    assert kafka.ensure_topics(settings, admin) == list(futures)
    topic_requests, = admin.create_topics.call_args.args
    assert [(topic.topic, topic.num_partitions) for topic in topic_requests] == [
        (spec.name, spec.num_partitions) for spec in specs
    ]
    futures[specs[0].name].result.side_effect = KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))
    with pytest.raises(KafkaException):
        kafka.ensure_topics(settings, admin)


def test_publish_serializes_and_checks_delivery():
    producer = Mock()
    event = events.VideoUploadedEvent(job_id=JOB, **EVENT_CASES[0][1])
    topic = "livestream.video.uploaded"
    encoded = kafka.publish_event(producer, topic, JOB, event)
    producer.produce.assert_called_once_with(topic, key=JOB.encode(), value=encoded)
    producer.poll.assert_called_once_with(0)
    assert events.VideoUploadedEvent.model_validate_json(encoded) == event
    producer.flush.return_value = 1
    with pytest.raises(TimeoutError):
        kafka.publish_event(producer, topic, JOB, event, flush=True)

    def simulate_delivery(_timeout):
        callback = producer.produce.call_args.kwargs["on_delivery"]
        callback(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE), Mock())
        return 0

    producer.flush.side_effect = simulate_delivery
    with pytest.raises(KafkaException):
        kafka.publish_event(producer, topic, JOB, event, flush=True)


@pytest.mark.parametrize("overflow", [0, 1], ids=["exactly-64-kib", "one-byte-over"])
def test_publish_enforces_the_utf8_wire_size_limit(overflow):
    producer = Mock()
    topic = "livestream.video.uploaded"
    event = events.VideoUploadedEvent(job_id=JOB, **(EVENT_CASES[0][1] | {"source_filename": "x"}))
    overhead = len(event.model_dump_json().encode("utf-8")) - 1
    pairs, remainder = divmod(64 * 1024 + overflow - overhead, 2)
    event.source_filename = "\u00e9" * pairs + "x" * remainder
    if overflow:
        with pytest.raises(ValueError, match="64 KiB"):
            kafka.publish_event(producer, topic, JOB, event)
        producer.produce.assert_not_called()
    else:
        encoded = kafka.publish_event(producer, topic, JOB, event)
        assert len(encoded) == 64 * 1024
        assert events.VideoUploadedEvent.model_validate_json(encoded) == event
        producer.produce.assert_called_once_with(topic, key=JOB.encode(), value=encoded)


def test_stt_types_and_adapter_protocol():
    word = stt.TranscriptWord(start_sec=0.1, end_sec=0.5, text="sample")
    segment = stt.TranscriptSegment(start_sec=0, end_sec=1, text="sample", words=[word])
    request = stt.STTRequest(job_id=JOB, chunk_index=0, audio_bytes=b"fixture")
    assert (request.mime_type, request.language) == ("audio/flac", "vi")
    response = stt.STTResponse(provider="mock", language="vi", latency_ms=0, segments=[segment])
    assert response.segments[0].words == [word]
    assert stt.STTProvider.__annotations__ == {"name": str}
    assert stt.STTProvider.transcribe.__annotations__ == {"request": stt.STTRequest, "return": stt.STTResponse}
    assert stt.TranscriptSegment(start_sec=0, end_sec=1, text="sample").words == []


@pytest.mark.parametrize(("model", "payload", "field"), [
    (stt.TranscriptWord, {"start_sec": 0, "end_sec": 1, "text": "sample"}, "start_sec"),
    (stt.TranscriptWord, {"start_sec": 0, "end_sec": 1, "text": "sample"}, "end_sec"),
    (stt.TranscriptSegment, {"start_sec": 0, "end_sec": 1, "text": "sample"}, "start_sec"),
    (stt.TranscriptSegment, {"start_sec": 0, "end_sec": 1, "text": "sample"}, "end_sec"),
    (stt.STTRequest, {"job_id": JOB, "chunk_index": 0, "audio_bytes": b"fixture"}, "chunk_index"),
    (stt.STTResponse, {"provider": "mock", "language": "vi", "latency_ms": 0, "segments": []}, "latency_ms"),
])
def test_stt_rejects_negative_contract_fields(model, payload, field):
    model.model_validate(payload)
    with pytest.raises(ValidationError) as exc_info:
        model.model_validate(payload | {field: -1})
    assert [error["loc"] for error in exc_info.value.errors()] == [(field,)]


def test_inference_types_and_predictor_protocol():
    segment = inference.PredictSegmentInput(segment_index=0, start_sec=0, end_sec=1, text="sample")
    request = inference.PredictRequest(job_id=JOB, window_index=1, segments=[segment])
    assert request.context == inference.PredictContext(candidate_products=[])
    score = inference.SegmentScore(segment_index=0, score=0.5, label="highlight", metadata={"product_score": 0.75})
    reply = inference.PredictResponse(job_id=JOB, model_version="v1", inference_latency_ms=0, segment_scores=[score])
    assert inference.PredictResponse.model_validate_json(reply.model_dump_json()) == reply
    health = inference.ModelHealthResponse(model_version="v1", mode="onnx", artifact_uri="s3://bucket/model.onnx")
    assert health.status == "ok"
    assert inference.HighlightPredictor.__annotations__ == {"model_version": str}
    assert inference.HighlightPredictor.predict_window.__annotations__ == {
        "request": inference.PredictRequest, "return": inference.PredictResponse,
    }
    with pytest.raises(ValidationError):
        inference.SegmentScore(segment_index=0, score=1.1, label="highlight")
    with pytest.raises(ValidationError):
        inference.PredictRequest(job_id=JOB, window_index=1, segments=[])
    with pytest.raises(ValidationError):
        inference.ModelHealthResponse(model_version="v1", mode="http", artifact_uri="s3://bucket/model.onnx")


def test_compose_profiles_memory_healthchecks_and_wiring():
    services = yaml.safe_load((ROOT / "serving/docker-compose.yml").read_text(encoding="utf-8"))["services"]
    expected_limits = {
        "postgres": "512m", "minio": "512m", "kafka": "768m", "spark-master": "512m", "spark-worker": "2200m",
        "model-service": "1536m", "api": "512m", "ingest": "512m", "cutter": "512m", "spark-streaming": "1024m",
        "web": "256m",
    }
    assert {name: services[name]["mem_limit"] for name in expected_limits} == expected_limits
    core = {"postgres", "minio", "minio-init", "kafka", "kafka-init", "spark-master", "spark-worker"}
    assert {name for name, svc in services.items() if "profiles" not in svc} == core
    assert all(services[name]["healthcheck"]["test"] for name in core)
    assert sum(int(services[name]["mem_limit"].removesuffix("m")) for name in core) < 5 * 1024
    assert sum(int(svc["mem_limit"].removesuffix("m")) for svc in services.values()) < 10 * 1024
    assert "./db/schema.sql:/docker-entrypoint-initdb.d/01-schema.sql:ro" in services["postgres"]["volumes"]
    assert services["kafka"]["environment"]["KAFKA_PROCESS_ROLES"] == "broker,controller"
    assert "--if-not-exists" in services["kafka-init"]["command"][0]
    assert "--ignore-existing" in services["minio-init"]["command"][0]
    assert "MINIO_API_CORS_ALLOW_ORIGIN" in services["minio"]["environment"]
    for name in services.keys() - core:
        svc = services[name]
        directory = {"spark-streaming": "spark", "model-service": "model_service"}.get(name, name)
        assert svc["profiles"] == (["web"] if name == "web" else ["app"])
        build = {"context": "..", "dockerfile": f"serving/{directory}/Dockerfile"}
        if name == "web":
            build["args"] = {"VITE_API_BASE_URL": svc["environment"]["VITE_API_BASE_URL"]}
            assert svc["healthcheck"]["test"][-1] == "http://127.0.0.1:5173/health"
        assert svc["build"] == build
    assert services["ingest"]["depends_on"]["kafka-init"]["condition"] == "service_completed_successfully"
    bindings = {
        "postgres": ["127.0.0.1:${POSTGRES_HOST_PORT:-5432}:5432"],
        "minio": ["127.0.0.1:${MINIO_HOST_PORT:-9000}:9000", "127.0.0.1:${MINIO_CONSOLE_HOST_PORT:-9001}:9001"],
        "kafka": ["127.0.0.1:${KAFKA_HOST_PORT:-29092}:29092"],
        "spark-master": ["127.0.0.1:${SPARK_UI_HOST_PORT:-8080}:8080"],
        "model-service": ["127.0.0.1:${MODEL_SERVICE_HOST_PORT:-8001}:8001"],
        "api": ["127.0.0.1:${API_HOST_PORT:-8000}:${API_PORT:-8000}"],
        "web": ["127.0.0.1:${WEB_HOST_PORT:-5173}:5173"],
    }
    for name, ports in bindings.items():
        assert services[name]["ports"] == ports
    assert services["kafka"]["environment"]["KAFKA_ADVERTISED_LISTENERS"].endswith(
        "HOST://127.0.0.1:${KAFKA_HOST_PORT:-29092}"
    )
    assert services["api"]["environment"] == {
        "MINIO_PUBLIC_ENDPOINT": "${MINIO_PUBLIC_ENDPOINT:-http://localhost:9000}",
        "CORS_ORIGINS": "${CORS_ORIGINS:-http://localhost:5173}",
        "MODEL_SERVICE_URL": "${MODEL_SERVICE_URL:-http://model-service:8001}",
    }
    assert services["spark-streaming"]["environment"]["STT_PROVIDER"] == "${STT_PROVIDER:-mock}"
    assert services["spark-streaming"]["environment"]["MODEL_INFERENCE_MODE"] == "${MODEL_INFERENCE_MODE:-mock}"
    assert services["spark-streaming"]["environment"]["MODEL_SERVICE_URL"] == (
        "${MODEL_SERVICE_URL:-http://model-service:8001}"
    )
    assert "environment" not in services["model-service"]
    assert services["spark-worker"]["volumes"] == services["spark-streaming"]["volumes"]
