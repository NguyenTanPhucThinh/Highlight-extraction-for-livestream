"""Canonical v2 object paths, S3-compatible client setup, and session cleanup."""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path
from typing import Annotated, Any
from uuid import UUID

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from pydantic import AfterValidator

from .config import Settings

logger = logging.getLogger(__name__)

MODEL_ACTIVE_COMPONENTS = ("encoder", "model2", "expansion", "text_encoder")
UPLOAD_FILE_ROLES = ("video", "events", "transcript", "metadata")
_STREAM_CHUNK_BYTES = 64 * 1024


def validate_uuid_str(value: str | UUID, field_name: str = "id") -> str:
    """Return a UUID as canonical lowercase, hyphenated text."""
    if isinstance(value, UUID):
        return str(value)
    try:
        canonical = str(UUID(value))
    except (TypeError, ValueError, AttributeError) as exc:
        raise ValueError(f"{field_name} must be a lowercase UUID") from exc
    if value != canonical:
        raise ValueError(f"{field_name} must be a lowercase UUID")
    return canonical


def normalize_uuid_str(value: str | UUID, field_name: str = "id") -> str:
    """Normalize any valid UUID string or UUID object to canonical lowercase text."""
    try:
        return str(UUID(str(value)))
    except (TypeError, ValueError, AttributeError) as exc:
        raise ValueError(f"{field_name} must be a valid UUID") from exc


def _non_negative_index(value: int, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"{field_name} must be a non-negative integer")
    return value


def session_segment_ts_key(session_id: str | UUID, segment_index: int) -> str:
    """Return the rolling MPEG-TS segment key for a session."""
    session_key = validate_uuid_str(session_id, "session_id")
    index = _non_negative_index(segment_index, "segment_index")
    return f"sessions/{session_key}/segments/seg_{index:05d}.ts"


def session_audio_flac_key(session_id: str | UUID, segment_index: int) -> str:
    """Return the overlapped 16 kHz mono FLAC key for a session segment."""
    session_key = validate_uuid_str(session_id, "session_id")
    index = _non_negative_index(segment_index, "segment_index")
    return f"sessions/{session_key}/audio/seg_{index:05d}.flac"


def session_frames_tar_key(session_id: str | UUID, segment_index: int) -> str:
    """Return the 5-second JPEG frame bundle key for a session segment."""
    session_key = validate_uuid_str(session_id, "session_id")
    index = _non_negative_index(segment_index, "segment_index")
    return f"sessions/{session_key}/frames/seg_{index:05d}_frames.tar"


def session_events_jsonl_key(session_id: str | UUID, segment_index: int) -> str:
    """Return the synchronized Webcast events key for a session segment."""
    session_key = validate_uuid_str(session_id, "session_id")
    index = _non_negative_index(segment_index, "segment_index")
    return f"sessions/{session_key}/events/seg_{index:05d}.jsonl"


def session_transcript_jsonl_key(session_id: str | UUID) -> str:
    """Return the consolidated deduplicated transcript key for a session."""
    session_key = validate_uuid_str(session_id, "session_id")
    return f"sessions/{session_key}/transcript.jsonl"


def frame_entry_name(frame_index: int) -> str:
    """Return the canonical zero-padded JPEG entry name for a 5-second frame."""
    index = _non_negative_index(frame_index, "frame_index")
    return f"frame_{index:06d}.jpg"


def frame_sample_entry_name(frame_index: int, image_number: int = 0, images_per_frame: int = 1) -> str:
    """Return the JPEG entry name for a 5-second frame sample."""
    index = _non_negative_index(frame_index, "frame_index")
    if isinstance(images_per_frame, bool) or not isinstance(images_per_frame, int) or images_per_frame < 1:
        raise ValueError("images_per_frame must be a positive integer")
    sample = _non_negative_index(image_number, "image_number")
    if sample >= images_per_frame:
        raise ValueError("image_number must be smaller than images_per_frame")
    if images_per_frame == 1:
        return f"frame_{index:06d}.jpg"
    return f"frame_{index:06d}_{sample}.jpg"


def features_prefix(session_id: str | UUID) -> str:
    """Return the immutable Feature Store prefix for a session."""
    return f"features/{validate_uuid_str(session_id, 'session_id')}/"


def features_frames_parquet_key(session_id: str | UUID, from_frame: int, to_frame: int) -> str:
    """Return the append-only frame-embedding Parquet key for an inclusive frame range."""
    session_key = validate_uuid_str(session_id, "session_id")
    start = _non_negative_index(from_frame, "from_frame")
    end = _non_negative_index(to_frame, "to_frame")
    if end < start:
        raise ValueError("to_frame must not be smaller than from_frame")
    return f"features/{session_key}/frames_{start:06d}_{end:06d}.parquet"


def features_speech_parquet_key(session_id: str | UUID, from_frame: int, to_frame: int) -> str:
    """Return the append-only speech-embedding Parquet key for an inclusive frame range."""
    session_key = validate_uuid_str(session_id, "session_id")
    start = _non_negative_index(from_frame, "from_frame")
    end = _non_negative_index(to_frame, "to_frame")
    if end < start:
        raise ValueError("to_frame must not be smaller than from_frame")
    return f"features/{session_key}/speech_{start:06d}_{end:06d}.parquet"


def features_segments_jsonl_key(session_id: str | UUID, segment_index: int) -> str:
    """Return the filtered STT segments JSONL key for a session segment."""
    session_key = validate_uuid_str(session_id, "session_id")
    index = _non_negative_index(segment_index, "segment_index")
    return f"features/{session_key}/segments_{index:05d}.jsonl"


def clip_video_key(session_id: str | UUID, highlight_id: str | UUID) -> str:
    """Return the zero-edit MP4 clip key for a finalized highlight."""
    session_key = validate_uuid_str(session_id, "session_id")
    highlight_key = validate_uuid_str(highlight_id, "highlight_id")
    return f"clips/{session_key}/{highlight_key}.mp4"


def clip_product_image_key(session_id: str | UUID, highlight_id: str | UUID) -> str:
    """Return the VLM product thumbnail key for a finalized highlight."""
    session_key = validate_uuid_str(session_id, "session_id")
    highlight_key = validate_uuid_str(highlight_id, "highlight_id")
    return f"clips/{session_key}/{highlight_key}_product.jpg"


def upload_prefix(upload_id: str | UUID) -> str:
    """Return the MinIO staging prefix for a resumable chunked upload."""
    return f"uploads/{validate_uuid_str(upload_id, 'upload_id')}/"


def upload_parts_prefix(upload_id: str | UUID, file_role: str | None = None) -> str:
    """Return the MinIO staged parts prefix for an upload session or role."""
    upload_key = validate_uuid_str(upload_id, "upload_id")
    if file_role is None:
        return f"uploads/{upload_key}/parts/"
    if file_role not in UPLOAD_FILE_ROLES:
        raise ValueError(f"file_role must be one of {UPLOAD_FILE_ROLES}")
    return f"uploads/{upload_key}/parts/{file_role}/"


def upload_part_key(upload_id: str | UUID, file_role: str, part_number: int) -> str:
    """Return the MinIO key for one staged upload chunk."""
    if isinstance(part_number, bool) or not isinstance(part_number, int) or part_number < 1:
        raise ValueError("part_number must be a positive integer")
    return f"{upload_parts_prefix(upload_id, file_role)}{part_number:05d}"


def upload_video_key(upload_id: str | UUID) -> str:
    """Return the assembled video object key for a completed upload."""
    return f"{upload_prefix(upload_id)}video.mp4"


def upload_events_key(upload_id: str | UUID) -> str:
    """Return the assembled events sidecar key for a completed upload."""
    return f"{upload_prefix(upload_id)}events.jsonl"


def upload_transcript_key(upload_id: str | UUID) -> str:
    """Return the assembled transcript sidecar key for a completed upload."""
    return f"{upload_prefix(upload_id)}transcript.jsonl"


def upload_metadata_key(upload_id: str | UUID) -> str:
    """Return the assembled metadata sidecar key for a completed upload."""
    return f"{upload_prefix(upload_id)}session.json"


def export_zip_key(job_id: str | UUID) -> str:
    """Return the MinIO object key for an async zip export archive."""
    return f"exports/{validate_uuid_str(job_id, 'job_id')}.zip"


def _path_part(value: str) -> str:
    if not value or value in {".", ".."} or any(char in value for char in "/\\?#"):
        raise ValueError("expected a single non-empty object path component")
    return value


def analytics_metrics_key(metric_date: date | str, filename: str) -> str:
    """Return a Parquet metrics key partitioned by calendar date."""
    date_text = metric_date.isoformat() if isinstance(metric_date, date) else metric_date
    if not isinstance(date_text, str):
        raise ValueError("metric_date must be a date or YYYY-MM-DD string")
    try:
        parsed_date = date.fromisoformat(date_text)
    except ValueError as exc:
        raise ValueError("metric_date must be in YYYY-MM-DD format") from exc
    if parsed_date.isoformat() != date_text:
        raise ValueError("metric_date must be in YYYY-MM-DD format")
    if not filename.endswith(".parquet"):
        raise ValueError("metrics filenames must end in .parquet")
    return f"analytics/metrics/date={date_text}/{_path_part(filename)}"


def model_active_key(component: str, filename: str) -> str:
    """Return the key for an active model artifact or configuration."""
    if component not in MODEL_ACTIVE_COMPONENTS:
        raise ValueError("component must be one of encoder, model2, expansion, text_encoder")
    return f"models/active/{component}/{_path_part(filename)}"


def expansion_head_key() -> str:
    """Return the canonical active expansion head manifest key."""
    return model_active_key("expansion", "expansion_head.json")


def build_s3_uri(bucket: str, key: str) -> str:
    """Build a claim-check URI referencing a bucket and object key."""
    uri = f"s3://{_path_part(bucket)}/{key}"
    parse_s3_uri(uri)
    return uri


def parse_s3_uri(uri: str) -> tuple[str, str]:
    """Split an S3 URI into its bucket and unmodified object key."""
    if not isinstance(uri, str):
        raise ValueError("expected an S3 URI with a bucket and object key")
    scheme, separator, path = uri.partition("://")
    bucket, _, key = path.partition("/")
    if (
        scheme != "s3" or not separator or not bucket or not key
        or any(char in bucket for char in ":@")
        or any(char in path for char in "?#\\")
        or any(char.isspace() for char in bucket)
        or any(ord(char) < 32 for char in path)
    ):
        raise ValueError("expected an S3 URI with a bucket and object key")
    return bucket, key


def _s3_reference(value: str) -> str:
    parse_s3_uri(value)
    return value


UuidText = Annotated[str, AfterValidator(validate_uuid_str)]
S3Reference = Annotated[str, AfterValidator(_s3_reference)]


def create_s3_client(settings: Settings, *, public: bool = False) -> Any:
    """Use the internal endpoint for I/O or the browser endpoint for presigning."""
    endpoint = settings.minio_public_endpoint if public else settings.minio_endpoint
    if "://" not in endpoint:
        endpoint = f"{'https' if settings.minio_secure else 'http'}://{endpoint}"
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=settings.minio_root_user,
        aws_secret_access_key=settings.minio_root_password,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
            connect_timeout=5,
            read_timeout=30,
        ),
    )


def ensure_bucket_and_cors(settings: Settings, s3_client: Any | None = None) -> None:
    """Ensure the canonical bucket exists and browser CORS is configured where supported."""
    client = create_s3_client(settings) if s3_client is None else s3_client
    bucket = settings.minio_bucket
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in {"404", "NoSuchBucket", "NotFound"}:
            raise
        try:
            client.create_bucket(Bucket=bucket)
        except ClientError as create_error:
            if create_error.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
                raise

    origins = settings.cors_origin_list
    if not origins:
        return
    try:
        client.put_bucket_cors(
            Bucket=bucket,
            CORSConfiguration={"CORSRules": [{
                "AllowedOrigins": origins,
                "AllowedMethods": ["GET", "HEAD", "PUT"],
                "AllowedHeaders": ["*"],
                "ExposeHeaders": ["ETag"],
                "MaxAgeSeconds": 3600,
            }]},
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "NotImplemented":
            raise
        logger.info("Bucket CORS is unsupported; configure MinIO via MINIO_API_CORS_ALLOW_ORIGIN")


def delete_prefix_objects(s3_client: Any, bucket: str, prefix: str) -> int:
    """Delete every object under a prefix, failing on any partial S3 error."""
    paginator = s3_client.get_paginator("list_objects_v2")
    deleted = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects = [{"Key": entry["Key"]} for entry in page.get("Contents", [])]
        if objects:
            result = s3_client.delete_objects(Bucket=bucket, Delete={"Objects": objects, "Quiet": True})
            if result.get("Errors"):
                raise OSError(f"Object deletion under prefix {prefix!r} was incomplete")
            deleted += len(objects)
    return deleted


def delete_session_objects(s3_client: Any, bucket: str, session_id: str | UUID) -> int:
    """Delete every object owned by a session, failing on any partial S3 error."""
    session_key = validate_uuid_str(session_id, "session_id")
    deleted = 0
    for prefix in (
        f"sessions/{session_key}/",
        f"features/{session_key}/",
        f"clips/{session_key}/",
    ):
        deleted += delete_prefix_objects(s3_client, bucket, prefix)
    return deleted


def upload_file_object(
    s3_client: Any,
    bucket: str,
    key: str,
    file_path: Path | str,
    *,
    content_type: str | None = None,
) -> int:
    """Upload a local file to S3/MinIO without loading the full payload into memory."""
    path = Path(file_path)
    size = path.stat().st_size
    if callable(getattr(s3_client, "upload_file", None)):
        extra_args = {"ContentType": content_type} if content_type else None
        if extra_args is not None:
            s3_client.upload_file(str(path), bucket, key, ExtraArgs=extra_args)
        else:
            s3_client.upload_file(str(path), bucket, key)
        return size

    with path.open("rb") as handle:
        kwargs: dict[str, Any] = {"Bucket": bucket, "Key": key, "Body": handle}
        if content_type is not None:
            kwargs["ContentType"] = content_type
        s3_client.put_object(**kwargs)
    return size


def download_object_to_file(
    s3_client: Any,
    bucket: str,
    key: str,
    dest_path: Path | str,
    *,
    chunk_size: int = _STREAM_CHUNK_BYTES,
) -> int:
    """Stream an S3/MinIO object to a local file in bounded chunks (<= 64 KiB)."""
    if chunk_size <= 0 or chunk_size > _STREAM_CHUNK_BYTES:
        raise ValueError(f"chunk_size must be between 1 and {_STREAM_CHUNK_BYTES}")
    response = s3_client.get_object(Bucket=bucket, Key=key)
    body = response["Body"]
    total = 0
    try:
        with Path(dest_path).open("wb") as handle:
            while chunk := body.read(chunk_size):
                handle.write(chunk)
                total += len(chunk)
    finally:
        if hasattr(body, "close"):
            body.close()
    return total
