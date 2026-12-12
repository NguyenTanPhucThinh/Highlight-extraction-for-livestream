"""Presign and confirm direct MP4 uploads without proxying media."""

from uuid import uuid4

from botocore.exceptions import BotoCoreError, ClientError
from confluent_kafka import KafkaException
from fastapi import APIRouter
from sqlalchemy import text

from serving.api.deps import Resources
from serving.api.errors import ApiError
from serving.api.schemas import (
    UploadCompleteRequest,
    UploadCompleteResponse,
    UploadInitRequest,
    UploadInitResponse,
)
from serving.common.events import VideoUploadedEvent, video_uploaded_key
from serving.common.kafka import publish_event
from serving.common.storage import (
    build_s3_uri,
    mark_upload_confirmed,
    unconfirmed_upload_tagging,
    upload_video_key,
    validate_uuid_str,
)

router = APIRouter(prefix="/api/v1/uploads", tags=["uploads"])

_INSERT_JOB = text("""
    INSERT INTO jobs (id, source_filename, video_minio_uri, file_size_bytes, status)
    VALUES (:job_id, :source_filename, :video_minio_uri, :file_size_bytes, 'UPLOADED')
    ON CONFLICT (id) DO NOTHING
    RETURNING id AS job_id, source_filename, status, file_size_bytes, created_at
""")
_DELETE_UNPUBLISHED_JOB = text("DELETE FROM jobs WHERE id = :job_id AND status = 'UPLOADED'")
_SELECT_JOB = text("""
    SELECT id AS job_id, source_filename, status, file_size_bytes, created_at
    FROM jobs WHERE id = :job_id
""")


def _check_size_limit(file_size_bytes: int, upload_max_size_bytes: int) -> None:
    if file_size_bytes > upload_max_size_bytes:
        raise ApiError(413, "UPLOAD_TOO_LARGE", "The upload exceeds the configured size limit.")


@router.post("/init")
def init_upload(request: UploadInitRequest, resources: Resources) -> UploadInitResponse:
    """Sign a conditional PUT and return every header required by the signature."""
    settings = resources.settings
    _check_size_limit(request.file_size_bytes, settings.upload_max_size_bytes)
    job_id = uuid4()
    object_key = upload_video_key(job_id)
    tagging = unconfirmed_upload_tagging()
    try:
        upload_url = resources.public_s3_client.generate_presigned_url(
            "put_object",
            Params={
                "Bucket": settings.minio_bucket,
                "Key": object_key,
                "ContentType": request.content_type,
                "Tagging": tagging,
                "IfNoneMatch": "*",
            },
            ExpiresIn=settings.upload_presigned_expiry_sec,
            HttpMethod="PUT",
        )
    except (BotoCoreError, ClientError) as exc:
        raise ApiError(503, "UPLOAD_STORAGE_UNAVAILABLE", "The upload URL could not be issued.") from exc
    return UploadInitResponse(
        job_id=job_id,
        object_key=object_key,
        upload_url=upload_url,
        required_headers={"Content-Type": request.content_type, "x-amz-tagging": tagging, "If-None-Match": "*"},
        expires_in_sec=settings.upload_presigned_expiry_sec,
    )


@router.post("/{job_id}/complete", status_code=202)
def complete_upload(job_id: str, request: UploadCompleteRequest, resources: Resources) -> UploadCompleteResponse:
    """Verify storage and publish only when inserting a new job."""
    try:
        job_id = validate_uuid_str(job_id, "job_id")
    except ValueError as exc:
        raise ApiError(400, "INVALID_JOB_ID", "The job ID must be a canonical UUID.") from exc

    bucket = resources.settings.minio_bucket
    object_key = upload_video_key(job_id)
    try:
        result = resources.s3_client.head_object(Bucket=bucket, Key=object_key)
        file_size = int(result["ContentLength"])
        if file_size <= 0:
            raise ApiError(400, "EMPTY_UPLOAD", "The uploaded object is empty.")
        _check_size_limit(file_size, resources.settings.upload_max_size_bytes)
        mark_upload_confirmed(resources.s3_client, bucket, job_id)
    except ClientError as exc:
        if exc.response["Error"]["Code"] in {"404", "NotFound", "NoSuchKey"}:
            raise ApiError(404, "UPLOAD_OBJECT_NOT_FOUND", "The uploaded object was not found.") from exc
        raise ApiError(503, "UPLOAD_STORAGE_UNAVAILABLE", "The upload could not be verified.") from exc
    except BotoCoreError as exc:
        raise ApiError(503, "UPLOAD_STORAGE_UNAVAILABLE", "The upload could not be verified.") from exc

    event = VideoUploadedEvent(
        job_id=job_id,
        source_filename=request.source_filename,
        video_minio_uri=build_s3_uri(bucket, object_key),
        file_size_bytes=file_size,
    )
    with resources.db_engine.begin() as connection:
        row = connection.execute(
            _INSERT_JOB, event.model_dump(include={"job_id", "source_filename", "video_minio_uri", "file_size_bytes"})
        ).mappings().one_or_none()
        if row is None:
            row = connection.execute(_SELECT_JOB, {"job_id": job_id}).mappings().one()
            return UploadCompleteResponse.model_validate(row)
        response = UploadCompleteResponse.model_validate(row)

    try:
        publish_event(
            resources.kafka_producer, resources.settings.kafka_topic_video_uploaded,
            video_uploaded_key(job_id), event, flush=True,
        )
    except TimeoutError as exc:
        raise ApiError(
            503, "UPLOAD_PUBLISH_TIMEOUT", "The upload is registered, but queue delivery is unconfirmed."
        ) from exc
    except (KafkaException, BufferError) as exc:
        with resources.db_engine.begin() as connection:
            connection.execute(_DELETE_UNPUBLISHED_JOB, {"job_id": job_id})
        raise ApiError(503, "UPLOAD_PUBLISH_FAILED", "The upload could not be queued. Retry completion.") from exc
    return response
