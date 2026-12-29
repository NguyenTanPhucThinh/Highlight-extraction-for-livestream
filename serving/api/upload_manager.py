"""Resumable chunked upload lifecycle, bounded MinIO assembly, and retention cleanup."""

from __future__ import annotations

import hashlib
import json
import math
import re
import tempfile
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from pathlib import Path, PurePosixPath
from threading import Lock
from typing import Any
from uuid import UUID, uuid4

from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy import Engine, text

from serving.api.errors import ApiError
from serving.api.replay_manager import ReplayLauncher
from serving.api.schemas import (
    UploadAbortResponse,
    UploadCompleteResponse,
    UploadFileRole,
    UploadInitRequest,
    UploadInitResponse,
    UploadPartResponse,
    UploadStatusResponse,
)
from serving.common.config import Settings
from serving.common.storage import (
    UPLOAD_FILE_ROLES,
    delete_prefix_objects,
    download_object_to_file,
    upload_events_key,
    upload_file_object,
    upload_metadata_key,
    upload_part_key,
    upload_parts_prefix,
    upload_prefix,
    upload_transcript_key,
    upload_video_key,
)

_PART_READ_CHUNK_BYTES = 64 * 1024
_UNSAFE_TITLE_CHARS = re.compile(r"[^A-Za-z0-9._ -]+")


def _parse_utc(value: Any) -> datetime:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _db_ts(dialect_name: str, dt: datetime) -> Any:
    return dt.isoformat() if dialect_name == "sqlite" else dt


def _parse_files_json(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return dict(raw)
    if isinstance(raw, str):
        try:
            loaded = json.loads(raw)
            if isinstance(loaded, dict):
                return loaded
        except ValueError:
            pass
    return {}


def _sanitize_room_title(video_filename: str) -> str:
    leaf = PurePosixPath(video_filename.replace("\\", "/")).name
    stem = PurePosixPath(leaf).stem or leaf
    cleaned = _UNSAFE_TITLE_CHARS.sub("_", stem).replace("..", "_").strip(" ._")
    return cleaned[:120] or "Uploaded Livestream"


class UploadManager:
    """Manage chunked browser uploads staged in MinIO under ``uploads/<upload_id>/``."""

    def __init__(self, settings: Settings, db_engine: Engine, s3_client: Any) -> None:
        self.settings = settings
        self.db_engine = db_engine
        self.s3_client = s3_client
        self._lock = Lock()

    def init_upload(self, request: UploadInitRequest) -> UploadInitResponse:
        """Validate limits and create a new resumable ``upload_sessions`` record."""
        if request.total_bytes > self.settings.max_upload_bytes:
            raise ApiError(
                413,
                "UPLOAD_TOO_LARGE",
                f"total_bytes exceeds maximum upload size ({self.settings.max_upload_bytes} bytes).",
            )
        if request.chunk_size_bytes > self.settings.upload_chunk_size_bytes:
            raise ApiError(
                422,
                "VALIDATION_ERROR",
                f"chunk_size_bytes must not exceed {self.settings.upload_chunk_size_bytes} bytes.",
            )

        upload_id = uuid4()
        upload_id_str = str(upload_id)
        prefix = upload_prefix(upload_id_str)
        total_parts = math.ceil(request.total_bytes / request.chunk_size_bytes)
        now = datetime.now(UTC)
        expires_at = now + timedelta(hours=self.settings.upload_retention_hours)
        files_meta = {
            "video_filename": request.files.video_filename,
            "events_filename": request.files.events_filename,
            "transcript_filename": request.files.transcript_filename,
            "metadata_filename": request.files.metadata_filename,
            "chunk_size_bytes": request.chunk_size_bytes,
            "total_parts": total_parts,
            "parts": {role: {} for role in UPLOAD_FILE_ROLES},
        }
        encoded_files = json.dumps(files_meta)
        channel_id_str = str(request.channel_id) if request.channel_id is not None else None

        with self.db_engine.begin() as connection:
            if channel_id_str is not None:
                exists = connection.execute(
                    text("SELECT id FROM channels WHERE id = :channel_id"),
                    {"channel_id": channel_id_str},
                ).first()
                if exists is None:
                    raise ApiError(404, "CHANNEL_NOT_FOUND", "The referenced channel does not exist.")
            dialect = connection.dialect.name
            files_clause = "CAST(:files_json AS jsonb)" if dialect == "postgresql" else ":files_json"
            connection.execute(
                text(f"""
                    INSERT INTO upload_sessions (
                        id, channel_id, status, files_json, bytes_received, total_bytes,
                        minio_prefix, expires_at, created_at, updated_at
                    ) VALUES (
                        :id, :channel_id, 'INITIATED', {files_clause}, 0, :total_bytes,
                        :minio_prefix, :expires_at, :now, :now
                    )
                """),
                {
                    "id": upload_id_str,
                    "channel_id": channel_id_str,
                    "files_json": encoded_files,
                    "total_bytes": request.total_bytes,
                    "minio_prefix": prefix,
                    "expires_at": _db_ts(dialect, expires_at),
                    "now": _db_ts(dialect, now),
                },
            )

        return UploadInitResponse(
            upload_id=upload_id,
            channel_id=request.channel_id,
            status="INITIATED",
            chunk_size_bytes=request.chunk_size_bytes,
            total_parts=total_parts,
            total_bytes=request.total_bytes,
            bytes_received=0,
            minio_prefix=prefix,
            expires_at=expires_at,
        )

    def _load_active_for_write(self, upload_id: UUID) -> dict[str, Any]:
        now = datetime.now(UTC)
        expired_to_mark = False
        with self.db_engine.begin() as connection:
            row = connection.execute(
                text("SELECT * FROM upload_sessions WHERE id = :id"),
                {"id": str(upload_id)},
            ).mappings().one_or_none()
            if row is None:
                raise ApiError(404, "UPLOAD_NOT_FOUND", "The upload session does not exist.")
            expires_at = _parse_utc(row["expires_at"])
            if row["status"] == "EXPIRED" or expires_at <= now:
                if row["status"] != "EXPIRED":
                    connection.execute(
                        text("UPDATE upload_sessions SET status = 'EXPIRED', updated_at = :now WHERE id = :id"),
                        {"id": str(upload_id), "now": _db_ts(connection.dialect.name, now)},
                    )
                expired_to_mark = True
        if expired_to_mark:
            raise ApiError(410, "UPLOAD_EXPIRED", "The upload session has expired.")
        if row["status"] not in {"INITIATED", "UPLOADING"}:
            raise ApiError(
                409,
                "UPLOAD_CONFLICT",
                f"Upload session cannot accept changes in status {row['status']}.",
            )
        return dict(row)

    def upload_part(
        self,
        upload_id: UUID,
        part_number: int,
        file_role: UploadFileRole,
        body_iter: Iterable[bytes],
    ) -> UploadPartResponse:
        """Stage one binary chunk in MinIO and record idempotent byte progress."""
        if file_role not in UPLOAD_FILE_ROLES:
            raise ApiError(422, "VALIDATION_ERROR", f"Unsupported file_role {file_role!r}.")

        row = self._load_active_for_write(upload_id)
        files_meta = _parse_files_json(row["files_json"])
        chunk_size_bytes = int(files_meta.get("chunk_size_bytes") or self.settings.upload_chunk_size_bytes)
        total_parts = int(files_meta.get("total_parts") or 1)
        total_bytes = int(row["total_bytes"])

        if file_role == "video":
            if part_number < 1 or part_number > total_parts:
                raise ApiError(
                    400,
                    "INVALID_UPLOAD_PART",
                    f"Video part_number must be between 1 and {total_parts}.",
                )
            max_part_bytes = chunk_size_bytes
        else:
            if part_number != 1:
                raise ApiError(400, "INVALID_UPLOAD_PART", "Sidecar files must use part_number=1.")
            max_part_bytes = self.settings.max_upload_bytes

        hasher = hashlib.md5()
        part_bytes = 0
        with tempfile.NamedTemporaryFile(prefix="upload-part-", delete=True) as tmp_file:
            for chunk in body_iter:
                if not chunk:
                    continue
                part_bytes += len(chunk)
                if part_bytes > self.settings.max_upload_bytes:
                    raise ApiError(413, "UPLOAD_TOO_LARGE", "Upload part exceeds maximum allowed size.")
                if file_role == "video" and part_bytes > max_part_bytes:
                    raise ApiError(
                        400,
                        "INVALID_UPLOAD_PART",
                        f"Video part exceeds declared chunk_size_bytes ({max_part_bytes}).",
                    )
                hasher.update(chunk)
                tmp_file.write(chunk)

            if part_bytes == 0:
                raise ApiError(400, "INVALID_UPLOAD_PART", "Upload part body must not be empty.")
            tmp_file.flush()

            object_key = upload_part_key(upload_id, file_role, part_number)
            try:
                upload_file_object(
                    self.s3_client,
                    self.settings.minio_bucket,
                    object_key,
                    tmp_file.name,
                    content_type="application/octet-stream",
                )
            except (BotoCoreError, ClientError, OSError) as exc:
                raise ApiError(503, "STORAGE_UNAVAILABLE", "Could not stage upload part in storage.") from exc

        etag = hasher.hexdigest()
        now = datetime.now(UTC)

        with self._lock:
            expired_during_write = False
            with self.db_engine.begin() as connection:
                lock = " FOR UPDATE" if connection.dialect.name == "postgresql" else ""
                latest = connection.execute(
                    text(
                        "SELECT status, total_bytes, expires_at, files_json "
                        f"FROM upload_sessions WHERE id = :id{lock}"
                    ),
                    {"id": str(upload_id)},
                ).mappings().one_or_none()
                if latest is None:
                    raise ApiError(404, "UPLOAD_NOT_FOUND", "The upload session does not exist.")
                if latest["status"] == "EXPIRED" or _parse_utc(latest["expires_at"]) <= now:
                    if latest["status"] != "EXPIRED":
                        connection.execute(
                            text("UPDATE upload_sessions SET status = 'EXPIRED', updated_at = :now WHERE id = :id"),
                            {"id": str(upload_id), "now": _db_ts(connection.dialect.name, now)},
                        )
                    expired_during_write = True
                elif latest["status"] in {"INITIATED", "UPLOADING"}:
                    latest_meta = _parse_files_json(latest["files_json"])
                    parts = latest_meta.setdefault("parts", {role: {} for role in UPLOAD_FILE_ROLES})
                    for role in UPLOAD_FILE_ROLES:
                        parts.setdefault(role, {})
                    parts[file_role][str(part_number)] = part_bytes

                    bytes_received = sum(int(size) for size in parts["video"].values())
                    if bytes_received > int(latest["total_bytes"]):
                        raise ApiError(
                            413,
                            "UPLOAD_TOO_LARGE",
                            "Cumulative uploaded video bytes exceed declared total_bytes.",
                        )

                    dialect = connection.dialect.name
                    files_clause = "CAST(:files_json AS jsonb)" if dialect == "postgresql" else ":files_json"
                    connection.execute(
                        text(f"""
                            UPDATE upload_sessions
                            SET status = 'UPLOADING',
                                bytes_received = :bytes_received,
                                files_json = {files_clause},
                                updated_at = :now
                            WHERE id = :id
                        """),
                        {
                            "id": str(upload_id),
                            "bytes_received": bytes_received,
                            "files_json": json.dumps(latest_meta),
                            "now": _db_ts(dialect, now),
                        },
                    )
            if expired_during_write:
                raise ApiError(410, "UPLOAD_EXPIRED", "The upload session has expired.")
            if latest["status"] not in {"INITIATED", "UPLOADING"}:
                raise ApiError(
                    409,
                    "UPLOAD_CONFLICT",
                    f"Upload session cannot accept parts in status {latest['status']}.",
                )

        return UploadPartResponse(
            upload_id=upload_id,
            file_role=file_role,
            part_number=part_number,
            part_bytes=part_bytes,
            etag=etag,
            bytes_received=bytes_received,
            total_bytes=total_bytes,
            status="UPLOADING",
        )

    def get_upload(self, upload_id: UUID) -> UploadStatusResponse:
        """Return current upload progress, received part numbers, and sidecars."""
        with self.db_engine.connect() as connection:
            row = connection.execute(
                text("SELECT * FROM upload_sessions WHERE id = :id"),
                {"id": str(upload_id)},
            ).mappings().one_or_none()
        if row is None:
            raise ApiError(404, "UPLOAD_NOT_FOUND", "The upload session does not exist.")
        files_meta = _parse_files_json(row["files_json"])
        parts = files_meta.get("parts") if isinstance(files_meta.get("parts"), dict) else {}
        video_parts = parts.get("video") if isinstance(parts.get("video"), dict) else {}
        received_parts = sorted(int(k) for k in video_parts)
        sidecars_received: list[UploadFileRole] = [
            role
            for role in ("events", "transcript", "metadata")
            if isinstance(parts.get(role), dict) and parts[role]
        ]
        return UploadStatusResponse(
            upload_id=UUID(str(row["id"])),
            channel_id=UUID(str(row["channel_id"])) if row["channel_id"] is not None else None,
            status=row["status"],
            bytes_received=int(row["bytes_received"]),
            total_bytes=int(row["total_bytes"]),
            received_parts=received_parts,
            sidecars_received=sidecars_received,
            session_id=UUID(str(row["session_id"])) if row["session_id"] is not None else None,
            error_message=row["error_message"],
            expires_at=_parse_utc(row["expires_at"]),
            created_at=_parse_utc(row["created_at"]),
            updated_at=_parse_utc(row["updated_at"]),
        )

    def _assemble_minio_objects(
        self,
        upload_id: UUID,
        total_parts: int,
        parts: dict[str, Any],
    ) -> dict[str, bool]:
        bucket = self.settings.minio_bucket
        sidecar_targets: tuple[tuple[UploadFileRole, str, str], ...] = (
            ("events", upload_events_key(upload_id), "application/x-ndjson"),
            ("transcript", upload_transcript_key(upload_id), "application/x-ndjson"),
            ("metadata", upload_metadata_key(upload_id), "application/json"),
        )
        present_sidecars = {
            role: isinstance(parts.get(role), dict) and "1" in parts[role]
            for role, _key, _ctype in sidecar_targets
        }

        with tempfile.TemporaryDirectory(prefix="upload-assemble-") as tmp_root:
            root = Path(tmp_root)
            assembled_video = root / "video.mp4"
            with assembled_video.open("wb") as out_handle:
                for part_number in range(1, total_parts + 1):
                    response = self.s3_client.get_object(
                        Bucket=bucket,
                        Key=upload_part_key(upload_id, "video", part_number),
                    )
                    body = response["Body"]
                    try:
                        while chunk := body.read(_PART_READ_CHUNK_BYTES):
                            out_handle.write(chunk)
                    finally:
                        if hasattr(body, "close"):
                            body.close()

            upload_file_object(
                self.s3_client,
                bucket,
                upload_video_key(upload_id),
                assembled_video,
                content_type="video/mp4",
            )

            for role, dest_key, content_type in sidecar_targets:
                if not present_sidecars[role]:
                    continue
                local_sidecar = root / f"{role}.part"
                download_object_to_file(
                    self.s3_client,
                    bucket,
                    upload_part_key(upload_id, role, 1),
                    local_sidecar,
                    chunk_size=_PART_READ_CHUNK_BYTES,
                )
                upload_file_object(self.s3_client, bucket, dest_key, local_sidecar, content_type=content_type)

        delete_prefix_objects(self.s3_client, bucket, upload_parts_prefix(upload_id))
        return present_sidecars

    def complete_upload(self, upload_id: UUID, replay_launcher: ReplayLauncher) -> UploadCompleteResponse:
        """Assemble staged chunks in MinIO, create the replay session, and start ingestion."""
        row = self._load_active_for_write(upload_id)
        files_meta = _parse_files_json(row["files_json"])
        total_parts = int(files_meta.get("total_parts") or 1)
        parts = files_meta.get("parts") if isinstance(files_meta.get("parts"), dict) else {}
        video_parts = parts.get("video") if isinstance(parts.get("video"), dict) else {}
        received_set = {int(k) for k in video_parts}
        expected_set = set(range(1, total_parts + 1))
        if received_set != expected_set:
            missing = sorted(expected_set - received_set)
            raise ApiError(409, "UPLOAD_INCOMPLETE", f"Upload is missing video parts: {missing}.")
        if sum(int(size) for size in video_parts.values()) != int(row["total_bytes"]):
            raise ApiError(409, "UPLOAD_INCOMPLETE", "Uploaded byte total does not match declared total_bytes.")

        now = datetime.now(UTC)
        with self.db_engine.begin() as connection:
            connection.execute(
                text("UPDATE upload_sessions SET status = 'VALIDATING', updated_at = :now WHERE id = :id"),
                {"id": str(upload_id), "now": _db_ts(connection.dialect.name, now)},
            )

        try:
            present_sidecars = self._assemble_minio_objects(upload_id, total_parts, parts)
        except (BotoCoreError, ClientError, OSError) as exc:
            err_now = datetime.now(UTC)
            with self.db_engine.begin() as connection:
                connection.execute(
                    text("""
                        UPDATE upload_sessions
                        SET status = 'FAILED', error_message = :err, updated_at = :now
                        WHERE id = :id
                    """),
                    {
                        "id": str(upload_id),
                        "err": type(exc).__name__,
                        "now": _db_ts(connection.dialect.name, err_now),
                    },
                )
            raise ApiError(503, "STORAGE_UNAVAILABLE", "Could not assemble uploaded objects in storage.") from exc

        session_id = uuid4()
        session_id_str = str(session_id)
        channel_id_str = str(row["channel_id"]) if row["channel_id"] is not None else None
        prefix = upload_prefix(upload_id)
        replay_source_ref = f"s3://{self.settings.minio_bucket}/{prefix}"
        room_title = _sanitize_room_title(str(files_meta.get("video_filename") or "Uploaded Livestream"))
        completed_at = datetime.now(UTC)

        with self.db_engine.begin() as connection:
            dialect = connection.dialect.name
            ts_val = _db_ts(dialect, completed_at)
            connection.execute(
                text("""
                    INSERT INTO sessions (
                        id, channel_id, source_mode, room_title, replay_source_ref, replay_speed,
                        status, ws_status, started_at, updated_at
                    ) VALUES (
                        :session_id, :channel_id, 'replay', :room_title, :replay_source_ref, :replay_speed,
                        'RECORDING', 'REPLAY', :now, :now
                    )
                """),
                {
                    "session_id": session_id_str,
                    "channel_id": channel_id_str,
                    "room_title": room_title,
                    "replay_source_ref": replay_source_ref,
                    "replay_speed": self.settings.replay_default_speed,
                    "now": ts_val,
                },
            )
            connection.execute(
                text("""
                    UPDATE upload_sessions
                    SET status = 'COMPLETED', session_id = :session_id, updated_at = :now
                    WHERE id = :id
                """),
                {"id": str(upload_id), "session_id": session_id_str, "now": ts_val},
            )

        try:
            replay_launcher.start_minio_replay(
                session_id=session_id_str,
                upload_id=str(upload_id),
                minio_prefix=prefix,
                channel_id=channel_id_str,
                has_events=present_sidecars["events"],
                has_transcript=present_sidecars["transcript"],
                has_metadata=present_sidecars["metadata"],
                speed=self.settings.replay_default_speed,
                replay_source_ref=replay_source_ref,
            )
        except Exception as exc:
            err_now = datetime.now(UTC)
            with self.db_engine.begin() as connection:
                ts_err = _db_ts(connection.dialect.name, err_now)
                connection.execute(
                    text("""
                        UPDATE sessions
                        SET status = 'FAILED', error_message = :err,
                            ended_at = :now, updated_at = :now
                        WHERE id = :session_id
                    """),
                    {"session_id": session_id_str, "err": type(exc).__name__, "now": ts_err},
                )
            raise ApiError(503, "REPLAY_UNAVAILABLE", "Could not start the MinIO replay runner.") from exc

        return UploadCompleteResponse(
            upload_id=upload_id,
            status="COMPLETED",
            session_id=session_id,
        )

    def abort_upload(self, upload_id: UUID) -> UploadAbortResponse:
        """Abort a non-completed upload and delete its staged MinIO objects."""
        with self.db_engine.connect() as connection:
            row = connection.execute(
                text("SELECT id, status, minio_prefix FROM upload_sessions WHERE id = :id"),
                {"id": str(upload_id)},
            ).mappings().one_or_none()
        if row is None:
            raise ApiError(404, "UPLOAD_NOT_FOUND", "The upload session does not exist.")
        if row["status"] == "COMPLETED":
            raise ApiError(409, "UPLOAD_CONFLICT", "Cannot abort a completed upload.")

        try:
            deleted = delete_prefix_objects(
                self.s3_client,
                self.settings.minio_bucket,
                str(row["minio_prefix"]),
            )
        except (BotoCoreError, ClientError, OSError) as exc:
            raise ApiError(503, "STORAGE_UNAVAILABLE", "Could not delete upload objects.") from exc

        now = datetime.now(UTC)
        with self.db_engine.begin() as connection:
            connection.execute(
                text("UPDATE upload_sessions SET status = 'ABORTED', updated_at = :now WHERE id = :id"),
                {"id": str(upload_id), "now": _db_ts(connection.dialect.name, now)},
            )
        return UploadAbortResponse(upload_id=upload_id, status="ABORTED", deleted_objects=deleted)

    def cleanup_expired_uploads(self) -> int:
        """Mark expired upload sessions ``EXPIRED`` and delete their MinIO objects."""
        now = datetime.now(UTC)
        with self.db_engine.connect() as connection:
            rows = connection.execute(
                text("""
                    SELECT id, minio_prefix, expires_at
                    FROM upload_sessions
                    WHERE status IN ('INITIATED', 'UPLOADING', 'VALIDATING')
                """),
            ).mappings().all()

        cleaned = 0
        for row in rows:
            if _parse_utc(row["expires_at"]) > now:
                continue
            delete_prefix_objects(self.s3_client, self.settings.minio_bucket, str(row["minio_prefix"]))
            with self.db_engine.begin() as connection:
                connection.execute(
                    text("UPDATE upload_sessions SET status = 'EXPIRED', updated_at = :now WHERE id = :id"),
                    {"id": str(row["id"]), "now": _db_ts(connection.dialect.name, now)},
                )
            cleaned += 1
        return cleaned

    def close(self) -> None:
        """Release manager resources (stateless wrapper)."""
        return None
