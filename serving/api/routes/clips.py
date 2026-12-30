"""Serve object-backed MP4 clips and VLM product thumbnails without buffering."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Annotated, Any
from uuid import UUID

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Header
from sqlalchemy import Connection, text
from starlette.responses import Response, StreamingResponse
from starlette.types import Receive, Scope, Send

from serving.api.deps import ApiResources, Resources
from serving.api.errors import ApiError
from serving.api.schemas import ClipRetryVlmResponse, ClipReviewRequest, ClipReviewResponse
from serving.common.db import REVIEW_STATUSES
from serving.common.events import ClipCutEvent, clip_cut_key
from serving.common.kafka import publish_event
from serving.common.storage import build_s3_uri, features_prefix, parse_s3_uri
from serving.common.tracing import record_trace_event

router = APIRouter(prefix="/api/v1/clips", tags=["clips"])
_CHUNK_SIZE = 64 * 1024
_RANGE = re.compile(r"bytes=([0-9]*)-([0-9]*)", re.IGNORECASE)


class ObjectStreamResponse(StreamingResponse):
    """Stream an S3 object body in bounded chunks and close it deterministically."""

    def __init__(self, body: Any, status: int, headers: dict[str, str], media_type: str = "video/mp4") -> None:
        self.body_stream = body
        super().__init__(self.iter_chunks(), status_code=status, headers=headers, media_type=media_type)

    def iter_chunks(self) -> Iterator[bytes]:
        while chunk := self.body_stream.read(_CHUNK_SIZE):
            yield chunk

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            self.body_stream.close()


def _byte_range(value: str, size: int) -> tuple[int, int] | None:
    match = _RANGE.fullmatch(value.strip())
    if not match or not size:
        return None
    first, last = match.groups()
    if not (first or last):
        return None
    ceiling = size + 1

    def bounded_int(digits: str) -> int:
        digits = digits.lstrip("0")
        return ceiling if len(digits) > len(str(ceiling)) else min(int(digits or "0"), ceiling)

    if not first:
        suffix = bounded_int(last)
        return (max(size - suffix, 0), size - 1) if suffix else None
    start = bounded_int(first)
    end = min(bounded_int(last), size - 1) if last else size - 1
    return (start, end) if start <= end else None


def _serve_clip(
    resources: Resources,
    clip_id: UUID,
    range_header: str | None = None,
    *,
    download: bool = False,
) -> Response:
    with resources.db_engine.connect() as connection:
        row = connection.execute(
            text("SELECT cut_status, clip_minio_uri FROM clips WHERE id = :clip_id"),
            {"clip_id": str(clip_id)},
        ).mappings().one_or_none()
    if row is None:
        raise ApiError(404, "CLIP_NOT_FOUND", "The clip does not exist.")
    if row["cut_status"] == "FAILED" or row["clip_minio_uri"] is None:
        raise ApiError(409, "CLIP_CUT_FAILED", "Clip cutting failed for this highlight.")
    uri = row["clip_minio_uri"]
    try:
        bucket, key = parse_s3_uri(uri)
        if bucket != resources.settings.minio_bucket:
            raise ValueError("Clip is outside the configured storage bucket")
        reference = {"Bucket": bucket, "Key": key}
        size = resources.s3_client.head_object(**reference)["ContentLength"]
        headers = {"Accept-Ranges": "bytes", "Content-Length": str(size)}
        status = 200
        if range_header is not None:
            selected = _byte_range(range_header, size)
            if selected is None:
                return ApiError(416, "RANGE_NOT_SATISFIABLE", "The requested byte range is not available.").response(
                    {"Content-Range": f"bytes */{size}", "Accept-Ranges": "bytes"},
                )
            start, end = selected
            reference["Range"] = f"bytes={start}-{end}"
            headers.update({"Content-Length": str(end - start + 1), "Content-Range": f"bytes {start}-{end}/{size}"})
            status = 206
        if download:
            headers["Content-Disposition"] = f'attachment; filename="highlight-{clip_id}.mp4"'
        body = resources.s3_client.get_object(**reference)["Body"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
            raise ApiError(404, "CLIP_NOT_FOUND", "The clip object does not exist.") from exc
        raise ApiError(503, "STORAGE_UNAVAILABLE", "The clip storage is unavailable.") from exc
    except (BotoCoreError, OSError, ValueError) as exc:
        raise ApiError(503, "STORAGE_UNAVAILABLE", "The clip storage is unavailable.") from exc
    return ObjectStreamResponse(body, status, headers, media_type="video/mp4")


@router.get("/{clip_id}/stream")
def stream_clip(clip_id: UUID, resources: Resources, range_header: Annotated[str | None, Header(alias="Range")] = None):
    """Stream a playable MP4 clip with HTTP 206 byte-range support."""
    return _serve_clip(resources, clip_id, range_header)


@router.get("/{clip_id}/download")
def download_clip(clip_id: UUID, resources: Resources):
    """Download a playable MP4 clip with attachment headers."""
    return _serve_clip(resources, clip_id, download=True)


@router.get("/{clip_id}/product-image")
def product_image(clip_id: UUID, resources: Resources) -> Response:
    """Stream the VLM-selected JPEG product thumbnail for an enriched clip."""
    with resources.db_engine.connect() as connection:
        row = connection.execute(
            text("SELECT vlm_status, product_image_uri FROM clips WHERE id = :clip_id"),
            {"clip_id": str(clip_id)},
        ).mappings().one_or_none()
    if row is None or row["vlm_status"] != "READY" or not row["product_image_uri"]:
        raise ApiError(404, "PRODUCT_IMAGE_NOT_FOUND", "The product thumbnail is not available.")
    try:
        bucket, key = parse_s3_uri(row["product_image_uri"])
        if bucket != resources.settings.minio_bucket:
            raise ValueError("Product image is outside the configured storage bucket")
        reference = {"Bucket": bucket, "Key": key}
        size = resources.s3_client.head_object(**reference)["ContentLength"]
        body = resources.s3_client.get_object(**reference)["Body"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
            raise ApiError(404, "PRODUCT_IMAGE_NOT_FOUND", "The product thumbnail object does not exist.") from exc
        raise ApiError(503, "STORAGE_UNAVAILABLE", "The clip storage is unavailable.") from exc
    except (BotoCoreError, OSError, ValueError) as exc:
        raise ApiError(503, "STORAGE_UNAVAILABLE", "The clip storage is unavailable.") from exc
    return ObjectStreamResponse(body, 200, {"Content-Length": str(size)}, media_type="image/jpeg")


@router.patch("/{clip_id}/review")
def review_clip(clip_id: UUID, payload: ClipReviewRequest, resources: Resources) -> ClipReviewResponse:
    """Update curator moderation status and optional note on an extracted clip."""
    if payload.review_status not in REVIEW_STATUSES:
        raise ApiError(
            422,
            "INVALID_REVIEW_STATUS",
            "review_status must be one of UNREVIEWED, APPROVED, or REJECTED.",
        )
    now = datetime.now(UTC)
    with resources.db_engine.begin() as connection:
        existing = connection.execute(
            text("SELECT id FROM clips WHERE id = :clip_id"),
            {"clip_id": str(clip_id)},
        ).first()
        if existing is None:
            raise ApiError(404, "CLIP_NOT_FOUND", "The clip does not exist.")
        now_param: Any = now.isoformat() if connection.dialect.name == "sqlite" else now
        connection.execute(
            text("""
                UPDATE clips
                SET review_status = :review_status,
                    review_note = :review_note,
                    reviewed_at = :now,
                    updated_at = :now
                WHERE id = :clip_id
            """),
            {
                "clip_id": str(clip_id),
                "review_status": payload.review_status,
                "review_note": payload.review_note,
                "now": now_param,
            },
        )
    return ClipReviewResponse(
        clip_id=clip_id,
        review_status=payload.review_status,  # type: ignore[arg-type]
        review_note=payload.review_note,
        reviewed_at=now,
    )


def _parse_uuid_str(value: str) -> str | None:
    try:
        return str(UUID(value))
    except (ValueError, TypeError, AttributeError):
        return None


def requeue_clip_vlm(
    connection: Connection,
    resources: ApiResources,
    producer: Any,
    clip_id: str,
    *,
    session_id: UUID | None = None,
    cut_failed_error_code: str = "CLIP_CUT_FAILED",
    cut_failed_detail: str = "Clip cutting failed for this highlight.",
    kafka_error_detail: str = "Could not queue VLM enrichment retry.",
    record_trace: bool = False,
) -> None:
    """Validate a ready clip, reset VLM state, optionally trace, and publish ``ClipCutEvent``."""
    parsed_clip_id = _parse_uuid_str(clip_id)
    if parsed_clip_id is None:
        raise ApiError(404, "CLIP_NOT_FOUND", "The clip does not exist.")

    sql = """
        SELECT cl.id AS clip_id, cl.session_id, cl.highlight_id, cl.cut_status, cl.clip_minio_uri,
               h.batch_seq, h.start_sec, h.end_sec,
               s.highlights_finalized,
               hs.seed_sec
        FROM clips cl
        JOIN highlights h ON h.id = cl.highlight_id
        JOIN sessions s ON s.id = cl.session_id
        LEFT JOIN highlight_seeds hs ON hs.id = h.source_seed_id
        WHERE cl.id = :clip_id
    """
    params: dict[str, Any] = {"clip_id": parsed_clip_id}
    if session_id is not None:
        sql += " AND cl.session_id = :sid"
        params["sid"] = str(session_id)

    row = connection.execute(text(sql), params).mappings().one_or_none()
    if row is None:
        raise ApiError(404, "CLIP_NOT_FOUND", "The clip does not exist.")
    if row["cut_status"] == "FAILED" or not row["clip_minio_uri"]:
        raise ApiError(409, cut_failed_error_code, cut_failed_detail)

    has_producer = producer is not None and callable(getattr(producer, "produce", None))
    if not has_producer:
        raise ApiError(503, "KAFKA_UNAVAILABLE", "Kafka producer is unavailable.")

    session_id_str = str(row["session_id"])
    seg_rows = connection.execute(
        text("""
            SELECT frames_tar_uri, events_jsonl_uri
            FROM media_segments
            WHERE session_id = :session_id
              AND actual_end_sec > :start_sec
              AND actual_start_sec < :end_sec
            ORDER BY segment_index ASC
        """),
        {
            "session_id": session_id_str,
            "start_sec": float(row["start_sec"]),
            "end_sec": float(row["end_sec"]),
        },
    ).mappings().all()

    now = datetime.now(UTC)
    now_param: Any = now.isoformat() if connection.dialect.name == "sqlite" else now
    connection.execute(
        text("""
            UPDATE clips
            SET vlm_status = 'PENDING',
                vlm_error = NULL,
                updated_at = :now
            WHERE id = :clip_id
        """),
        {"clip_id": str(row["clip_id"]), "now": now_param},
    )
    if record_trace:
        record_trace_event(
            connection,
            session_id=session_id_str,
            entity_type="clip",
            entity_id=str(row["clip_id"]),
            stage="vlm_enrich",
            service_name="api",
            status="RETRYING",
            queued_at=now,
            started_at=now,
            finished_at=now,
            metadata_json={"target_type": "clip_vlm", "highlight_id": str(row["highlight_id"])},
        )
    event = ClipCutEvent(
        session_id=session_id_str,
        clip_id=str(row["clip_id"]),
        highlight_id=str(row["highlight_id"]),
        batch_seq=int(row["batch_seq"] or 0),
        is_final_batch=bool(row["highlights_finalized"]),
        start_sec=float(row["start_sec"]),
        end_sec=float(row["end_sec"]),
        seed_sec=(
            float(row["seed_sec"])
            if row["seed_sec"] is not None
            else (float(row["start_sec"]) + float(row["end_sec"])) / 2.0
        ),
        clip_minio_uri=str(row["clip_minio_uri"]),
        features_uri=build_s3_uri(resources.settings.minio_bucket, features_prefix(session_id_str)),
        frames_tar_uris=[str(seg["frames_tar_uri"]) for seg in seg_rows],
        events_jsonl_uris=[str(seg["events_jsonl_uri"]) for seg in seg_rows],
    )
    try:
        publish_event(
            producer,
            resources.settings.kafka_topic_clips_cut,
            clip_cut_key(str(row["clip_id"])),
            event,
            flush=True,
        )
    except Exception as exc:
        raise ApiError(503, "KAFKA_UNAVAILABLE", kafka_error_detail) from exc


@router.post("/{clip_id}/retry-vlm", status_code=202)
def retry_clip_vlm(clip_id: UUID, resources: Resources) -> ClipRetryVlmResponse:
    """Reset failed/pending VLM status and republish a claim-check ``ClipCutEvent``."""
    with resources.db_engine.begin() as connection:
        requeue_clip_vlm(
            connection,
            resources,
            resources.kafka_producer,
            str(clip_id),
        )
    return ClipRetryVlmResponse(clip_id=clip_id, vlm_status="PENDING", queued=True)
