"""Async multi-clip zip export builder, manifest generator, and retention manager."""

from __future__ import annotations

import csv
import io
import json
import logging
import re
import shutil
import tempfile
import zipfile
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Lock
from typing import Any, cast, get_args
from uuid import UUID, uuid4

from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy import Engine, text

from serving.api.errors import ApiError
from serving.api.schemas import (
    ExportCreateRequest,
    ExportDeleteResponse,
    ExportFilter,
    ExportJobSummary,
    ExportStatus,
)
from serving.common.config import Settings
from serving.common.storage import (
    build_s3_uri,
    download_object_to_file,
    export_zip_key,
    parse_s3_uri,
    upload_file_object,
)

logger = logging.getLogger(__name__)
_STREAM_CHUNK_BYTES = 64 * 1024
_SLUG_UNSAFE_RE = re.compile(r"[^A-Za-z0-9._-]+")
EXPORT_STATUSES: tuple[ExportStatus, ...] = get_args(ExportStatus)


def _parse_utc(value: Any) -> datetime:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _db_ts(dialect_name: str, dt: datetime) -> Any:
    return dt.isoformat() if dialect_name == "sqlite" else dt


def _sanitize_slug(raw: str | None, fallback: str = "unassigned") -> str:
    if not raw:
        return fallback
    cleaned = _SLUG_UNSAFE_RE.sub("_", raw.strip()).replace("..", "_").strip("._")
    return cleaned[:64] or fallback


def _format_hhmmss(seconds: float) -> str:
    total = max(0, int(round(seconds)))
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    return f"{hours:02d}{minutes:02d}{secs:02d}"


def _parse_explanation(raw: Any) -> dict[str, Any] | None:
    if raw is None:
        return None
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            loaded = json.loads(raw)
            return loaded if isinstance(loaded, dict) else None
        except ValueError:
            return None
    return None


@dataclass(frozen=True)
class _EligibleClip:
    clip_id: str
    highlight_id: str
    session_id: str
    channel_slug: str
    session_folder: str
    rank: int
    start_sec: float
    end_sec: float
    duration_sec: float
    confidence: float
    expansion_mode: str
    review_status: str
    vlm_status: str
    clip_minio_uri: str
    product_image_uri: str | None
    product_name: str | None
    price_text: str | None
    promo_text: str | None
    explanation: dict[str, Any] | None


class ExportManager:
    """Coordinate background zip archive creation in MinIO ``exports/<job_id>.zip``."""

    def __init__(
        self,
        settings: Settings,
        db_engine: Engine,
        s3_client: Any,
        *,
        max_workers: int = 2,
    ) -> None:
        self.settings = settings
        self.db_engine = db_engine
        self.s3_client = s3_client
        self._executor = ThreadPoolExecutor(max_workers=max(1, max_workers), thread_name_prefix="api-export")
        self._lock = Lock()
        self._futures: dict[str, Future[None]] = {}
        self._closed = False

    def _query_eligible_clips(self, request: ExportCreateRequest) -> list[_EligibleClip]:
        dialect = self.db_engine.dialect.name
        clauses: list[str] = ["cl.cut_status = 'READY'", "cl.vlm_status = 'READY'", "cl.clip_minio_uri IS NOT NULL"]
        params: dict[str, Any] = {}

        if request.scope == "selected":
            placeholders: list[str] = []
            for idx, cid in enumerate(request.clip_ids):
                key = f"cid_{idx}"
                placeholders.append(f":{key}")
                params[key] = str(cid)
            clauses.append(f"cl.id IN ({', '.join(placeholders)})")
        elif request.scope == "session":
            clauses.append("cl.session_id = :scope_session_id")
            params["scope_session_id"] = str(request.session_id)
        elif request.scope == "channel":
            if request.channel_id == "unassigned":
                clauses.append("s.channel_id IS NULL")
            else:
                clauses.append("s.channel_id = :scope_channel_id")
                params["scope_channel_id"] = str(request.channel_id)

        if not request.include_rejected:
            clauses.append("cl.review_status != 'REJECTED'")

        flt: ExportFilter | None = request.filter
        if flt is not None:
            if flt.review_status:
                rev_placeholders = []
                for idx, status in enumerate(flt.review_status):
                    key = f"rev_{idx}"
                    rev_placeholders.append(f":{key}")
                    params[key] = status
                clauses.append(f"cl.review_status IN ({', '.join(rev_placeholders)})")
            if flt.vlm_status:
                vlm_placeholders = []
                for idx, status in enumerate(flt.vlm_status):
                    key = f"vlm_{idx}"
                    vlm_placeholders.append(f":{key}")
                    params[key] = status
                clauses.append(f"cl.vlm_status IN ({', '.join(vlm_placeholders)})")
            if flt.highlight_type is not None:
                params["highlight_type"] = flt.highlight_type
                if dialect == "postgresql":
                    clauses.append("cl.explanation_json->>'highlight_type' = :highlight_type")
                else:
                    clauses.append("json_extract(cl.explanation_json, '$.highlight_type') = :highlight_type")
            if flt.min_confidence is not None:
                params["min_confidence"] = float(flt.min_confidence)
                clauses.append("rh.confidence >= :min_confidence")
            if flt.date_from is not None:
                dt_from = flt.date_from.astimezone(UTC) if flt.date_from.tzinfo else flt.date_from.replace(tzinfo=UTC)
                if dialect == "postgresql":
                    params["date_from"] = dt_from
                    clauses.append("cl.created_at >= :date_from")
                else:
                    params["date_from"] = dt_from.isoformat()
                    clauses.append("julianday(cl.created_at) >= julianday(:date_from)")
            if flt.date_to is not None:
                dt_to = flt.date_to.astimezone(UTC) if flt.date_to.tzinfo else flt.date_to.replace(tzinfo=UTC)
                if dialect == "postgresql":
                    params["date_to"] = dt_to
                    clauses.append("cl.created_at <= :date_to")
                else:
                    params["date_to"] = dt_to.isoformat()
                    clauses.append("julianday(cl.created_at) <= julianday(:date_to)")

        where_sql = " AND ".join(clauses)
        sql = text(f"""
            WITH ranked_highlights AS (
                SELECT h.id AS highlight_id,
                       h.session_id,
                       h.start_sec,
                       h.end_sec,
                       h.confidence,
                       h.expansion_mode,
                       ROW_NUMBER() OVER (
                           PARTITION BY h.session_id
                           ORDER BY h.confidence DESC, h.start_sec ASC, h.id ASC
                       ) AS rank
                FROM highlights h
                JOIN clips cl_rank ON cl_rank.highlight_id = h.id
                WHERE cl_rank.cut_status = 'READY'
                  AND cl_rank.vlm_status = 'READY'
                  AND cl_rank.clip_minio_uri IS NOT NULL
            )
            SELECT cl.id AS clip_id,
                   cl.highlight_id,
                   cl.session_id,
                   c.unique_id,
                   s.started_at AS session_started_at,
                   rh.rank,
                   COALESCE(cl.actual_start_sec, rh.start_sec) AS start_sec,
                   COALESCE(cl.actual_end_sec, rh.end_sec) AS end_sec,
                   COALESCE(cl.duration_sec, rh.end_sec - rh.start_sec) AS duration_sec,
                   rh.confidence,
                   rh.expansion_mode,
                   cl.review_status,
                   cl.vlm_status,
                   cl.clip_minio_uri,
                   cl.product_image_uri,
                   cl.product_name,
                   cl.price_text,
                   cl.promo_text,
                   cl.explanation_json
            FROM clips cl
            JOIN ranked_highlights rh ON rh.highlight_id = cl.highlight_id
            JOIN sessions s ON s.id = cl.session_id
            LEFT JOIN channels c ON c.id = s.channel_id
            WHERE {where_sql}
            ORDER BY s.started_at DESC, rh.rank ASC, cl.id ASC
        """)

        with self.db_engine.connect() as connection:
            rows = connection.execute(sql, params).mappings().all()

        clips: list[_EligibleClip] = []
        for row in rows:
            sid = str(row["session_id"])
            started_dt = _parse_utc(row["session_started_at"])
            channel_slug = _sanitize_slug(row["unique_id"], fallback="unassigned")
            session_folder = f"{started_dt:%Y-%m-%d_%H%M}_{sid[:8]}"
            clips.append(
                _EligibleClip(
                    clip_id=str(row["clip_id"]),
                    highlight_id=str(row["highlight_id"]),
                    session_id=sid,
                    channel_slug=channel_slug,
                    session_folder=session_folder,
                    rank=int(row["rank"]),
                    start_sec=float(row["start_sec"]),
                    end_sec=float(row["end_sec"]),
                    duration_sec=float(row["duration_sec"]),
                    confidence=float(row["confidence"]),
                    expansion_mode=str(row["expansion_mode"]),
                    review_status=str(row["review_status"] or "UNREVIEWED"),
                    vlm_status=str(row["vlm_status"]),
                    clip_minio_uri=str(row["clip_minio_uri"]),
                    product_image_uri=str(row["product_image_uri"]) if row["product_image_uri"] else None,
                    product_name=row["product_name"],
                    price_text=row["price_text"],
                    promo_text=row["promo_text"],
                    explanation=_parse_explanation(row["explanation_json"]),
                )
            )
        return clips

    def _row_to_summary(self, row: Any) -> ExportJobSummary:
        now = datetime.now(UTC)
        job_id = UUID(str(row["id"]))
        raw_status = str(row["status"])
        if raw_status not in EXPORT_STATUSES:
            raise ValueError(f"Unsupported export job status {raw_status!r}")
        status = cast(ExportStatus, raw_status)
        expires_at = _parse_utc(row["expires_at"]) if row["expires_at"] is not None else None
        if status == "READY" and expires_at is not None and expires_at <= now:
            status = "EXPIRED"
        download_url = f"/api/v1/exports/{job_id}/download" if status == "READY" else None
        return ExportJobSummary(
            job_id=job_id,
            scope=row["scope"],
            status=status,
            total_clips=int(row["total_clips"]),
            processed_clips=int(row["processed_clips"]),
            file_size_bytes=int(row["file_size_bytes"]) if row["file_size_bytes"] is not None else None,
            include_thumbnails=bool(row["include_thumbnails"]),
            include_rejected=bool(row["include_rejected"]),
            download_url=download_url,
            error_message=row["error_message"],
            expires_at=expires_at,
            created_at=_parse_utc(row["created_at"]),
        )

    def create_export(self, request: ExportCreateRequest) -> ExportJobSummary:
        """Resolve eligible clips, persist ``export_jobs`` row, and launch async zipping."""
        clips = self._query_eligible_clips(request)
        if not clips:
            raise ApiError(
                422,
                "EXPORT_EMPTY_SELECTION",
                "No eligible ready clips matched the selected export scope and filters.",
            )

        job_id = uuid4()
        job_id_str = str(job_id)
        now = datetime.now(UTC)
        filter_payload = {
            "session_id": str(request.session_id) if request.session_id else None,
            "channel_id": (
                "unassigned"
                if request.channel_id == "unassigned"
                else (str(request.channel_id) if request.channel_id else None)
            ),
            "clip_ids": [str(cid) for cid in request.clip_ids],
            "filter": request.filter.model_dump(mode="json") if request.filter else None,
        }
        encoded_filter = json.dumps(filter_payload)

        with self.db_engine.begin() as connection:
            dialect = connection.dialect.name
            filter_clause = "CAST(:filter_json AS jsonb)" if dialect == "postgresql" else ":filter_json"
            connection.execute(
                text(f"""
                    INSERT INTO export_jobs (
                        id, scope, filter_json, status, total_clips, processed_clips,
                        include_thumbnails, include_rejected, created_at, updated_at
                    ) VALUES (
                        :id, :scope, {filter_clause}, 'PENDING', :total_clips, 0,
                        :include_thumbnails, :include_rejected, :now, :now
                    )
                """),
                {
                    "id": job_id_str,
                    "scope": request.scope,
                    "filter_json": encoded_filter,
                    "total_clips": len(clips),
                    "include_thumbnails": request.include_thumbnails,
                    "include_rejected": request.include_rejected,
                    "now": _db_ts(dialect, now),
                },
            )
            row = connection.execute(
                text("SELECT * FROM export_jobs WHERE id = :id"),
                {"id": job_id_str},
            ).mappings().one()

        with self._lock:
            if self._closed:
                raise RuntimeError("ExportManager is closed")
            future = self._executor.submit(
                self._build_export_zip,
                job_id_str,
                clips,
                include_thumbnails=request.include_thumbnails,
            )
            self._futures[job_id_str] = future

        return self._row_to_summary(row)

    def _build_export_zip(
        self,
        job_id: str,
        clips: list[_EligibleClip],
        *,
        include_thumbnails: bool,
    ) -> None:
        tmp_dir = Path(tempfile.mkdtemp(prefix=f"export-{job_id[:8]}-"))
        try:
            start_now = datetime.now(UTC)
            with self.db_engine.begin() as connection:
                connection.execute(
                    text("UPDATE export_jobs SET status = 'BUILDING', updated_at = :now WHERE id = :id"),
                    {"id": job_id, "now": _db_ts(connection.dialect.name, start_now)},
                )

            zip_path = tmp_dir / f"{job_id}.zip"
            used_paths: set[str] = set()
            manifest_entries: list[dict[str, Any]] = []

            with zipfile.ZipFile(zip_path, mode="w", allowZip64=True) as zf:
                for idx, clip in enumerate(clips, start=1):
                    stem_name = (
                        f"highlight-{clip.rank:02d}_"
                        f"{_format_hhmmss(clip.start_sec)}-{_format_hhmmss(clip.end_sec)}"
                    )
                    base_dir = f"{clip.channel_slug}/{clip.session_folder}"
                    mp4_arcname = f"{base_dir}/{stem_name}.mp4"
                    if mp4_arcname in used_paths:
                        mp4_arcname = f"{base_dir}/{stem_name}_{clip.clip_id[:8]}.mp4"
                    used_paths.add(mp4_arcname)
                    stem_arcname = mp4_arcname.removesuffix(".mp4")

                    clip_bucket, clip_key = parse_s3_uri(clip.clip_minio_uri)
                    local_mp4 = tmp_dir / f"clip_{idx}.mp4"
                    download_object_to_file(
                        self.s3_client,
                        clip_bucket,
                        clip_key,
                        local_mp4,
                        chunk_size=_STREAM_CHUNK_BYTES,
                    )
                    zf.write(local_mp4, arcname=mp4_arcname, compress_type=zipfile.ZIP_STORED)
                    local_mp4.unlink(missing_ok=True)

                    if include_thumbnails and clip.vlm_status == "READY" and clip.product_image_uri:
                        img_bucket, img_key = parse_s3_uri(clip.product_image_uri)
                        local_jpg = tmp_dir / f"thumb_{idx}.jpg"
                        try:
                            download_object_to_file(
                                self.s3_client,
                                img_bucket,
                                img_key,
                                local_jpg,
                                chunk_size=_STREAM_CHUNK_BYTES,
                            )
                            zf.write(
                                local_jpg,
                                arcname=f"{stem_arcname}_product.jpg",
                                compress_type=zipfile.ZIP_STORED,
                            )
                        except ClientError as exc:
                            if exc.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
                                raise
                        finally:
                            local_jpg.unlink(missing_ok=True)

                    manifest_entries.append(
                        {
                            "clip_id": clip.clip_id,
                            "highlight_id": clip.highlight_id,
                            "session_id": clip.session_id,
                            "channel": clip.channel_slug,
                            "rank": clip.rank,
                            "archive_path": mp4_arcname,
                            "start_sec": clip.start_sec,
                            "end_sec": clip.end_sec,
                            "duration_sec": clip.duration_sec,
                            "confidence": clip.confidence,
                            "expansion_mode": clip.expansion_mode,
                            "review_status": clip.review_status,
                            "product_name": clip.product_name,
                            "price_text": clip.price_text,
                            "promo_text": clip.promo_text,
                            "explanation": clip.explanation,
                        }
                    )

                    prog_now = datetime.now(UTC)
                    with self.db_engine.begin() as connection:
                        connection.execute(
                            text("""
                                UPDATE export_jobs
                                SET processed_clips = :processed, updated_at = :now
                                WHERE id = :id
                            """),
                            {
                                "id": job_id,
                                "processed": idx,
                                "now": _db_ts(connection.dialect.name, prog_now),
                            },
                        )

                manifest_json_bytes = json.dumps(manifest_entries, ensure_ascii=False, indent=2).encode("utf-8")
                zf.writestr("manifest.json", manifest_json_bytes, compress_type=zipfile.ZIP_DEFLATED)

                csv_buf = io.StringIO()
                fieldnames = [
                    "clip_id",
                    "highlight_id",
                    "session_id",
                    "channel",
                    "rank",
                    "archive_path",
                    "start_sec",
                    "end_sec",
                    "duration_sec",
                    "confidence",
                    "expansion_mode",
                    "review_status",
                    "product_name",
                    "price_text",
                    "promo_text",
                    "highlight_type",
                    "explanation_summary",
                ]
                writer = csv.DictWriter(csv_buf, fieldnames=fieldnames)
                writer.writeheader()
                for entry in manifest_entries:
                    expl = entry["explanation"] or {}
                    writer.writerow(
                        {
                            "clip_id": entry["clip_id"],
                            "highlight_id": entry["highlight_id"],
                            "session_id": entry["session_id"],
                            "channel": entry["channel"],
                            "rank": entry["rank"],
                            "archive_path": entry["archive_path"],
                            "start_sec": entry["start_sec"],
                            "end_sec": entry["end_sec"],
                            "duration_sec": entry["duration_sec"],
                            "confidence": entry["confidence"],
                            "expansion_mode": entry["expansion_mode"],
                            "review_status": entry["review_status"],
                            "product_name": entry["product_name"] or "",
                            "price_text": entry["price_text"] or "",
                            "promo_text": entry["promo_text"] or "",
                            "highlight_type": expl.get("highlight_type", ""),
                            "explanation_summary": expl.get("summary", ""),
                        }
                    )
                zf.writestr("manifest.csv", csv_buf.getvalue().encode("utf-8"), compress_type=zipfile.ZIP_DEFLATED)

            zip_key = export_zip_key(job_id)
            file_size = upload_file_object(
                self.s3_client,
                self.settings.minio_bucket,
                zip_key,
                zip_path,
                content_type="application/zip",
            )
            ready_now = datetime.now(UTC)
            expires_at = ready_now + timedelta(hours=self.settings.export_zip_ttl_hours)
            zip_uri = build_s3_uri(self.settings.minio_bucket, zip_key)

            with self.db_engine.begin() as connection:
                dialect = connection.dialect.name
                connection.execute(
                    text("""
                        UPDATE export_jobs
                        SET status = 'READY',
                            processed_clips = :total,
                            file_size_bytes = :file_size,
                            zip_minio_uri = :zip_uri,
                            expires_at = :expires_at,
                            updated_at = :now
                        WHERE id = :id
                    """),
                    {
                        "id": job_id,
                        "total": len(clips),
                        "file_size": file_size,
                        "zip_uri": zip_uri,
                        "expires_at": _db_ts(dialect, expires_at),
                        "now": _db_ts(dialect, ready_now),
                    },
                )
        except Exception as exc:
            logger.warning("Async zip export failed for %s: %s", job_id, type(exc).__name__)
            fail_now = datetime.now(UTC)
            try:
                with self.db_engine.begin() as connection:
                    connection.execute(
                        text("""
                            UPDATE export_jobs
                            SET status = 'FAILED', error_message = :err, updated_at = :now
                            WHERE id = :id
                        """),
                        {
                            "id": job_id,
                            "err": f"{type(exc).__name__}: {exc}"[:500],
                            "now": _db_ts(connection.dialect.name, fail_now),
                        },
                    )
            except Exception:
                logger.warning("Could not mark failed export job %s", job_id)
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            with self._lock:
                self._futures.pop(job_id, None)

    def list_exports(self, *, status: str | None = None, limit: int = 50) -> list[ExportJobSummary]:
        """List export jobs ordered newest first, with optional status and limit filters."""
        where = "WHERE status = :status" if status is not None else ""
        sql = text(f"SELECT * FROM export_jobs {where} ORDER BY created_at DESC, id DESC LIMIT :limit")
        with self.db_engine.connect() as connection:
            rows = connection.execute(sql, {"status": status, "limit": limit}).mappings().all()
        return [self._row_to_summary(row) for row in rows]

    def get_export(self, job_id: UUID) -> ExportJobSummary:
        """Return status and download metadata for one export job."""
        with self.db_engine.connect() as connection:
            row = connection.execute(
                text("SELECT * FROM export_jobs WHERE id = :id"),
                {"id": str(job_id)},
            ).mappings().one_or_none()
        if row is None:
            raise ApiError(404, "EXPORT_NOT_FOUND", "The export job does not exist.")
        return self._row_to_summary(row)

    def get_download_target(self, job_id: UUID) -> tuple[str, str, int]:
        """Validate readiness and TTL expiry, returning ``(bucket, key, size)``."""
        now = datetime.now(UTC)
        is_expired = False
        with self.db_engine.begin() as connection:
            row = connection.execute(
                text("SELECT * FROM export_jobs WHERE id = :id"),
                {"id": str(job_id)},
            ).mappings().one_or_none()
            if row is None:
                raise ApiError(404, "EXPORT_NOT_FOUND", "The export job does not exist.")
            expires_at = _parse_utc(row["expires_at"]) if row["expires_at"] is not None else None
            if row["status"] == "EXPIRED" or (expires_at is not None and expires_at <= now):
                if row["status"] != "EXPIRED":
                    connection.execute(
                        text("UPDATE export_jobs SET status = 'EXPIRED', updated_at = :now WHERE id = :id"),
                        {"id": str(job_id), "now": _db_ts(connection.dialect.name, now)},
                    )
                is_expired = True
        if is_expired:
            raise ApiError(410, "EXPORT_EXPIRED", "The export archive has expired.")
        if row["status"] != "READY" or not row["zip_minio_uri"]:
            raise ApiError(409, "EXPORT_NOT_READY", "The export archive is not ready for download.")

        bucket, key = parse_s3_uri(str(row["zip_minio_uri"]))
        if bucket != self.settings.minio_bucket:
            raise ApiError(503, "STORAGE_UNAVAILABLE", "Export archive is outside the configured storage bucket.")
        try:
            head = self.s3_client.head_object(Bucket=bucket, Key=key)
            size = int(head.get("ContentLength") or row["file_size_bytes"] or 0)
        except ClientError as exc:
            if exc.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
                raise ApiError(404, "EXPORT_NOT_FOUND", "The export archive object does not exist.") from exc
            raise ApiError(503, "STORAGE_UNAVAILABLE", "Could not inspect export archive in storage.") from exc
        except (BotoCoreError, OSError) as exc:
            raise ApiError(503, "STORAGE_UNAVAILABLE", "Could not inspect export archive in storage.") from exc
        return bucket, key, size

    def delete_export(self, job_id: UUID) -> ExportDeleteResponse:
        """Delete the export job row and remove its MinIO archive."""
        with self.db_engine.begin() as connection:
            row = connection.execute(
                text("SELECT id, zip_minio_uri FROM export_jobs WHERE id = :id"),
                {"id": str(job_id)},
            ).mappings().one_or_none()
            if row is None:
                raise ApiError(404, "EXPORT_NOT_FOUND", "The export job does not exist.")

            key = export_zip_key(job_id)
            bucket = self.settings.minio_bucket
            if row["zip_minio_uri"]:
                try:
                    bucket, key = parse_s3_uri(str(row["zip_minio_uri"]))
                except ValueError:
                    pass
            try:
                self.s3_client.delete_objects(
                    Bucket=bucket,
                    Delete={"Objects": [{"Key": key}], "Quiet": True},
                )
            except (BotoCoreError, ClientError, OSError) as exc:
                raise ApiError(503, "STORAGE_UNAVAILABLE", "Could not delete export archive from storage.") from exc

            connection.execute(text("DELETE FROM export_jobs WHERE id = :id"), {"id": str(job_id)})

        return ExportDeleteResponse(job_id=job_id, deleted=True)

    def wait_for_job(self, job_id: UUID, timeout: float = 30.0) -> None:
        """Wait for an in-flight background export future (used in tests/shutdown)."""
        with self._lock:
            future = self._futures.get(str(job_id))
        if future is not None:
            future.result(timeout=timeout)

    def close(self) -> None:
        """Stop accepting new export jobs and wait for in-flight workers."""
        with self._lock:
            self._closed = True
        self._executor.shutdown(wait=True, cancel_futures=False)
