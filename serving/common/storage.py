"""Canonical object paths and S3-compatible client setup."""

import json
import logging
from datetime import date
from pathlib import Path
from typing import Annotated, Any
from urllib.parse import urlencode
from uuid import UUID

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from pydantic import AfterValidator

from .config import Settings

logger = logging.getLogger(__name__)
_UNCONFIRMED_UPLOAD_RULE = json.loads(
    Path(__file__).with_name("unconfirmed-upload-lifecycle.json").read_text(encoding="utf-8")
)
_UNCONFIRMED_UPLOAD_TAG, = _UNCONFIRMED_UPLOAD_RULE["Filter"]["And"]["Tags"]
UNCONFIRMED_UPLOAD_TAG_KEY: str = _UNCONFIRMED_UPLOAD_TAG["Key"]
UNCONFIRMED_UPLOAD_TAG_VALUE: str = _UNCONFIRMED_UPLOAD_TAG["Value"]


def validate_uuid_str(value: str | UUID, field_name: str = "id") -> str:
    """Return a UUID as canonical lowercase, hyphenated text."""
    if isinstance(value, UUID):
        return str(value)
    try:
        canonical = str(UUID(value))
    except ValueError as exc:
        raise ValueError(f"{field_name} must be a lowercase UUID") from exc
    if value != canonical:
        raise ValueError(f"{field_name} must be a lowercase UUID")
    return canonical


def upload_video_key(job_id: str | UUID) -> str:
    """Return the key for the original recorded video."""
    return f"uploads/{validate_uuid_str(job_id, 'job_id')}/video.mp4"


def audio_chunk_object_key(job_id: str | UUID, chunk_index: int) -> str:
    """Return the zero-padded key for a FLAC chunk."""
    if chunk_index < 0:
        raise ValueError("chunk_index must be non-negative")
    return f"chunks/{validate_uuid_str(job_id, 'job_id')}/chunk_{chunk_index:05d}.flac"


def transcript_jsonl_key(job_id: str | UUID) -> str:
    """Return the consolidated transcript key."""
    return f"transcripts/{validate_uuid_str(job_id, 'job_id')}/transcript.jsonl"


def transcript_parquet_key(job_id: str | UUID) -> str:
    """Return the per-chunk transcript snapshot key."""
    return f"transcripts/{validate_uuid_str(job_id, 'job_id')}/chunks.parquet"


def _path_part(value: str) -> str:
    if not value or value in {".", ".."} or any(char in value for char in "/\\?#"):
        raise ValueError("expected a single non-empty object path component")
    return value


def analytics_metrics_key(metric_date: date | str, filename: str) -> str:
    """Return a Parquet metrics key partitioned by calendar date."""
    date_text = metric_date if isinstance(metric_date, str) else metric_date.isoformat()
    if date.fromisoformat(date_text).isoformat() != date_text:
        raise ValueError("metric_date must be in YYYY-MM-DD format")
    if not filename.endswith(".parquet"):
        raise ValueError("metrics filenames must end in .parquet")
    return f"analytics/metrics/date={date_text}/{_path_part(filename)}"


def clip_object_key(job_id: str | UUID, highlight_id: str | UUID) -> str:
    """Return a clip key based on its stable highlight ID, not display rank."""
    return f"clips/{validate_uuid_str(job_id, 'job_id')}/{validate_uuid_str(highlight_id, 'highlight_id')}.mp4"


def model_active_key(filename: str) -> str:
    """Return the key for an active model artifact or configuration."""
    return f"models/active/{_path_part(filename)}"


def model_version_key(tag: str, filename: str) -> str:
    """Return the key for a versioned model artifact or configuration."""
    return f"models/versions/{_path_part(tag)}/{_path_part(filename)}"


def build_s3_uri(bucket: str, key: str) -> str:
    """Build a claim-check URI referencing a bucket and object key."""
    uri = f"s3://{_path_part(bucket)}/{key}"
    parse_s3_uri(uri)
    return uri


def parse_s3_uri(uri: str) -> tuple[str, str]:
    """Split an S3 URI into its bucket and unmodified object key."""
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
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def unconfirmed_upload_tagging() -> str:
    """Return the value to sign as PutObject Tagging and send as x-amz-tagging."""
    return urlencode({UNCONFIRMED_UPLOAD_TAG_KEY: UNCONFIRMED_UPLOAD_TAG_VALUE})

def delete_job_objects(s3_client: Any, bucket: str, job_id: str | UUID) -> int:
    """Delete all objects belonging to a job, failing on any partial S3 error."""
    job_key = validate_uuid_str(job_id)
    paginator = s3_client.get_paginator("list_objects_v2")
    deleted = 0
    for namespace in ("uploads", "chunks", "transcripts", "clips"):
        for page in paginator.paginate(Bucket=bucket, Prefix=f"{namespace}/{job_key}/"):
            objects = [{"Key": entry["Key"]} for entry in page.get("Contents", [])]
            if objects:
                result = s3_client.delete_objects(Bucket=bucket, Delete={"Objects": objects, "Quiet": True})
                if result.get("Errors"):
                    raise OSError("Job object deletion was incomplete")
                deleted += len(objects)
    return deleted


def mark_upload_confirmed(s3_client: Any, bucket: str, job_id: str | UUID) -> None:
    """Remove the expiry marker from a verified upload, preserving its other tags."""
    object_ref = {"Bucket": bucket, "Key": upload_video_key(job_id)}
    tags = s3_client.get_object_tagging(**object_ref)["TagSet"]
    retained_tags = [tag for tag in tags if tag != _UNCONFIRMED_UPLOAD_TAG]
    if retained_tags == tags:
        return
    if retained_tags:
        s3_client.put_object_tagging(**object_ref, Tagging={"TagSet": retained_tags})
    else:
        s3_client.delete_object_tagging(**object_ref)


def _ensure_upload_lifecycle(client: Any, bucket: str) -> None:
    try:
        rules = client.get_bucket_lifecycle_configuration(Bucket=bucket)["Rules"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "NoSuchLifecycleConfiguration":
            raise
        rules = []

    managed_id = _UNCONFIRMED_UPLOAD_RULE["ID"]
    managed_rules = [rule for rule in rules if rule.get("ID") == managed_id]
    if managed_rules != [_UNCONFIRMED_UPLOAD_RULE]:
        other_rules = [rule for rule in rules if rule.get("ID") != managed_id]
        client.put_bucket_lifecycle_configuration(
            Bucket=bucket, LifecycleConfiguration={"Rules": [*other_rules, _UNCONFIRMED_UPLOAD_RULE]}
        )


def ensure_bucket_and_cors(settings: Settings, s3_client: Any | None = None) -> None:
    """Ensure bucket creation, upload expiry, and browser CORS where supported."""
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

    _ensure_upload_lifecycle(client, bucket)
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
