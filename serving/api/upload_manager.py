"""Resumable chunked upload lifecycle, bounded MinIO assembly, and retention cleanup."""

from __future__ import annotations

import hashlib
import json
import math
import re
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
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


@dataclass(frozen=True)
class PreparedUploadPart:
    """Pre-validated upload part constraints computed before reading request streams."""

    upload_id: UUID
    file_role: UploadFileRole
    part_number: int
    total_bytes: int
    chunk_size_bytes: int
    max_part_bytes: int
    remaining_video_bytes: int | None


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

    def _delete_object_best_effort(self, key: str) -> None:
        try:
            self.s3_client.delete_objects(
                Bucket=self.settings.minio_bucket,
                Delete={"Objects": [{"Key": key}], "Quiet": True},
            )
        except (BotoCoreError, ClientError, OSError):
            pass

    def prepare_part_upload(
        self,
        upload_id: UUID,
        part_number: int,
        file_role: UploadFileRole,
    ) -> PreparedUploadPart:
        """Pre-validate upload existence, active status, expiry, role, part bounds, and remaining budget."""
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
            parts = files_meta.get("parts") if isinstance(files_meta.get("parts"), dict) else {}
            video_parts = parts.get("video") if isinstance(parts.get("video"), dict) else {}
            other_video_bytes = sum(int(size) for key, size in video_parts.items() if key != str(part_number))
            remaining_video_bytes: int | None = max(0, total_bytes - other_video_bytes)
            max_part_bytes = min(chunk_size_bytes, self.settings.max_upload_bytes, remaining_video_bytes)
        else:
            if part_number != 1:
                raise ApiError(400, "INVALID_UPLOAD_PART", "Sidecar files must use part_number=1.")
            remaining_video_bytes = None
            max_part_bytes = self.settings.max_upload_bytes

        return PreparedUploadPart(
            upload_id=upload_id,
            file_role=file_role,
            part_number=part_number,
            total_bytes=total_bytes,
            chunk_size_bytes=chunk_size_bytes,
            max_part_bytes=max_part_bytes,
            remaining_video_bytes=remaining_video_bytes,
        )

    def validate_part_size(self, prepared: PreparedUploadPart, part_bytes: int) -> None:
        """Enforce max upload size, declared chunk size, and remaining cumulative byte budget."""
        if part_bytes > self.settings.max_upload_bytes:
            raise ApiError(413, "UPLOAD_TOO_LARGE", "Upload part exceeds maximum allowed size.")
        if prepared.file_role == "video":
            if part_bytes > prepared.chunk_size_bytes:
                raise ApiError(
                    400,
                    "INVALID_UPLOAD_PART",
                    f"Video part exceeds declared chunk_size_bytes ({prepared.chunk_size_bytes}).",
                )
            if prepared.remaining_video_bytes is not None and part_bytes > prepared.remaining_video_bytes:
                raise ApiError(
                    413,
                    "UPLOAD_TOO_LARGE",
                    "Cumulative uploaded video bytes exceed declared total_bytes.",
                )

    def commit_staged_part_file(
        self,
        prepared: PreparedUploadPart,
        file_path: Path | str,
        part_bytes: int,
        etag: str,
    ) -> UploadPartResponse:
        """Stage a pre-streamed temp file in MinIO and commit idempotent progress atomically."""
        if part_bytes <= 0:
            raise ApiError(400, "INVALID_UPLOAD_PART", "Upload part body must not be empty.")
        self.validate_part_size(prepared, part_bytes)

        upload_id = prepared.upload_id
        file_role = prepared.file_role
        part_number = prepared.part_number
        object_key = upload_part_key(upload_id, file_role, part_number)
        now_pre = datetime.now(UTC)

        with self._lock:
            expired_pre = False
            with self.db_engine.begin() as connection:
                pre_row = connection.execute(
                    text("SELECT status, total_bytes, expires_at, files_json FROM upload_sessions WHERE id = :id"),
                    {"id": str(upload_id)},
                ).mappings().one_or_none()
                if pre_row is None:
                    raise ApiError(404, "UPLOAD_NOT_FOUND", "The upload session does not exist.")
                if pre_row["status"] == "EXPIRED" or _parse_utc(pre_row["expires_at"]) <= now_pre:
                    if pre_row["status"] != "EXPIRED":
                        connection.execute(
                            text("""
                                UPDATE upload_sessions
                                SET status = 'EXPIRED', updated_at = :now
                                WHERE id = :id AND status IN ('INITIATED', 'UPLOADING')
                            """),
                            {"id": str(upload_id), "now": _db_ts(connection.dialect.name, now_pre)},
                        )
                    expired_pre = True
                elif pre_row["status"] not in {"INITIATED", "UPLOADING"}:
                    raise ApiError(
                        409,
                        "UPLOAD_CONFLICT",
                        f"Upload session cannot accept parts in status {pre_row['status']}.",
                    )
                else:
                    pre_meta = _parse_files_json(pre_row["files_json"])
                    pre_parts = pre_meta.get("parts") if isinstance(pre_meta.get("parts"), dict) else {}
                    pre_role_parts = pre_parts.get(file_role) if isinstance(pre_parts.get(file_role), dict) else {}
                    had_existing_part = str(part_number) in pre_role_parts
                    if file_role == "video":
                        video_parts = pre_parts.get("video") if isinstance(pre_parts.get("video"), dict) else {}
                        other_bytes = sum(int(sz) for key, sz in video_parts.items() if key != str(part_number))
                        if other_bytes + part_bytes > int(pre_row["total_bytes"]):
                            raise ApiError(
                                413,
                                "UPLOAD_TOO_LARGE",
                                "Cumulative uploaded video bytes exceed declared total_bytes.",
                            )
            if expired_pre:
                raise ApiError(410, "UPLOAD_EXPIRED", "The upload session has expired.")

        try:
            upload_file_object(
                self.s3_client,
                self.settings.minio_bucket,
                object_key,
                file_path,
                content_type="application/octet-stream",
            )
        except (BotoCoreError, ClientError, OSError) as exc:
            raise ApiError(503, "STORAGE_UNAVAILABLE", "Could not stage upload part in storage.") from exc

        now = datetime.now(UTC)
        with self._lock:
            not_found = False
            expired_during_write = False
            cleanup_new_object = False
            conflict_status: str | None = None
            overflow_error = False
            bytes_received = 0
            total_bytes = prepared.total_bytes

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
                    not_found = True
                    cleanup_new_object = not had_existing_part
                else:
                    total_bytes = int(latest["total_bytes"])
                    if latest["status"] == "EXPIRED" or _parse_utc(latest["expires_at"]) <= now:
                        if latest["status"] != "EXPIRED":
                            connection.execute(
                                text("""
                                    UPDATE upload_sessions
                                    SET status = 'EXPIRED', updated_at = :now
                                    WHERE id = :id AND status IN ('INITIATED', 'UPLOADING')
                                """),
                                {"id": str(upload_id), "now": _db_ts(connection.dialect.name, now)},
                            )
                        expired_during_write = True
                        cleanup_new_object = True
                    elif latest["status"] not in {"INITIATED", "UPLOADING"}:
                        conflict_status = str(latest["status"])
                        if not had_existing_part and conflict_status != "VALIDATING":
                            cleanup_new_object = True
                    else:
                        latest_meta = _parse_files_json(latest["files_json"])
                        parts = latest_meta.setdefault("parts", {role: {} for role in UPLOAD_FILE_ROLES})
                        for role in UPLOAD_FILE_ROLES:
                            parts.setdefault(role, {})
                        parts[file_role][str(part_number)] = part_bytes

                        bytes_received = sum(int(size) for size in parts["video"].values())
                        if bytes_received > total_bytes:
                            overflow_error = True
                            if not had_existing_part:
                                cleanup_new_object = True
                        else:
                            dialect = connection.dialect.name
                            files_clause = "CAST(:files_json AS jsonb)" if dialect == "postgresql" else ":files_json"
                            result = connection.execute(
                                text(f"""
                                    UPDATE upload_sessions
                                    SET status = 'UPLOADING',
                                        bytes_received = :bytes_received,
                                        files_json = {files_clause},
                                        updated_at = :now
                                    WHERE id = :id AND status IN ('INITIATED', 'UPLOADING')
                                """),
                                {
                                    "id": str(upload_id),
                                    "bytes_received": bytes_received,
                                    "files_json": json.dumps(latest_meta),
                                    "now": _db_ts(dialect, now),
                                },
                            )
                            if result.rowcount != 1:
                                conflict_status = "UNKNOWN"
                                if not had_existing_part:
                                    cleanup_new_object = True

            if cleanup_new_object:
                self._delete_object_best_effort(object_key)
            if not_found:
                raise ApiError(404, "UPLOAD_NOT_FOUND", "The upload session does not exist.")
            if expired_during_write:
                raise ApiError(410, "UPLOAD_EXPIRED", "The upload session has expired.")
            if overflow_error:
                raise ApiError(
                    413,
                    "UPLOAD_TOO_LARGE",
                    "Cumulative uploaded video bytes exceed declared total_bytes.",
                )
            if conflict_status is not None:
                raise ApiError(
                    409,
                    "UPLOAD_CONFLICT",
                    f"Upload session cannot accept parts in status {conflict_status}.",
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

    def upload_part(
        self,
        upload_id: UUID,
        part_number: int,
        file_role: UploadFileRole,
        body_iter: Iterable[bytes],
    ) -> UploadPartResponse:
        """Stage one binary chunk in MinIO and record idempotent byte progress."""
        prepared = self.prepare_part_upload(upload_id, part_number, file_role)
        hasher = hashlib.md5()
        part_bytes = 0
        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(prefix="upload-part-", delete=False) as tmp_file:
                tmp_path = Path(tmp_file.name)
                for chunk in body_iter:
                    if not chunk:
                        continue
                    view = memoryview(chunk)
                    for offset in range(0, len(view), _PART_READ_CHUNK_BYTES):
                        piece = view[offset : offset + _PART_READ_CHUNK_BYTES]
                        part_bytes += len(piece)
                        self.validate_part_size(prepared, part_bytes)
                        hasher.update(piece)
                        tmp_file.write(piece)
                if part_bytes == 0:
                    raise ApiError(400, "INVALID_UPLOAD_PART", "Upload part body must not be empty.")
                tmp_file.flush()

            return self.commit_staged_part_file(prepared, tmp_path, part_bytes, hasher.hexdigest())
        finally:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)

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

    def _mark_upload_failed(self, upload_id: UUID, err_name: str) -> None:
        err_now = datetime.now(UTC)
        with self._lock:
            with self.db_engine.begin() as connection:
                connection.execute(
                    text("""
                        UPDATE upload_sessions
                        SET status = 'FAILED', error_message = :err, updated_at = :now
                        WHERE id = :id AND status = 'VALIDATING'
                    """),
                    {
                        "id": str(upload_id),
                        "err": err_name,
                        "now": _db_ts(connection.dialect.name, err_now),
                    },
                )

    def complete_upload(self, upload_id: UUID, replay_launcher: ReplayLauncher) -> UploadCompleteResponse:
        """Assemble staged chunks in MinIO, create the replay session, and start ingestion."""
        now = datetime.now(UTC)
        expired_to_mark = False
        already_completed_session_id: UUID | None = None
        row_data: dict[str, Any] = {}
        files_meta: dict[str, Any] = {}
        total_parts = 1
        parts: dict[str, Any] = {}

        with self._lock:
            with self.db_engine.begin() as connection:
                lock = " FOR UPDATE" if connection.dialect.name == "postgresql" else ""
                row = connection.execute(
                    text(f"SELECT * FROM upload_sessions WHERE id = :id{lock}"),
                    {"id": str(upload_id)},
                ).mappings().one_or_none()
                if row is None:
                    raise ApiError(404, "UPLOAD_NOT_FOUND", "The upload session does not exist.")

                status = str(row["status"])
                expires_at = _parse_utc(row["expires_at"])
                if status == "COMPLETED":
                    if row["session_id"] is None:
                        raise ApiError(409, "UPLOAD_CONFLICT", "Completed upload is missing session_id.")
                    already_completed_session_id = UUID(str(row["session_id"]))
                elif status == "EXPIRED" or (status in {"INITIATED", "UPLOADING"} and expires_at <= now):
                    if status != "EXPIRED":
                        connection.execute(
                            text("""
                                UPDATE upload_sessions
                                SET status = 'EXPIRED', updated_at = :now
                                WHERE id = :id AND status IN ('INITIATED', 'UPLOADING')
                            """),
                            {"id": str(upload_id), "now": _db_ts(connection.dialect.name, now)},
                        )
                    expired_to_mark = True
                elif status not in {"INITIATED", "UPLOADING"}:
                    raise ApiError(
                        409,
                        "UPLOAD_CONFLICT",
                        f"Upload session cannot be completed in status {status}.",
                    )
                else:
                    row_data = dict(row)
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
                        raise ApiError(
                            409,
                            "UPLOAD_INCOMPLETE",
                            "Uploaded byte total does not match declared total_bytes.",
                        )

                    claim = connection.execute(
                        text("""
                            UPDATE upload_sessions
                            SET status = 'VALIDATING', updated_at = :now
                            WHERE id = :id AND status IN ('INITIATED', 'UPLOADING')
                        """),
                        {"id": str(upload_id), "now": _db_ts(connection.dialect.name, now)},
                    )
                    if claim.rowcount != 1:
                        raise ApiError(409, "UPLOAD_CONFLICT", "Upload session state changed concurrently.")

        if already_completed_session_id is not None:
            return UploadCompleteResponse(
                upload_id=upload_id,
                status="COMPLETED",
                session_id=already_completed_session_id,
            )
        if expired_to_mark:
            raise ApiError(410, "UPLOAD_EXPIRED", "The upload session has expired.")

        try:
            present_sidecars = self._assemble_minio_objects(upload_id, total_parts, parts)
        except (BotoCoreError, ClientError, OSError) as exc:
            self._mark_upload_failed(upload_id, type(exc).__name__)
            raise ApiError(503, "STORAGE_UNAVAILABLE", "Could not assemble uploaded objects in storage.") from exc
        except Exception as exc:
            self._mark_upload_failed(upload_id, type(exc).__name__)
            raise

        session_id = uuid4()
        session_id_str = str(session_id)
        channel_id_str = str(row_data["channel_id"]) if row_data["channel_id"] is not None else None
        prefix = upload_prefix(upload_id)
        replay_source_ref = f"s3://{self.settings.minio_bucket}/{prefix}"
        room_title = _sanitize_room_title(str(files_meta.get("video_filename") or "Uploaded Livestream"))
        completed_at = datetime.now(UTC)

        with self._lock:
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
                done = connection.execute(
                    text("""
                        UPDATE upload_sessions
                        SET status = 'COMPLETED', session_id = :session_id, updated_at = :now
                        WHERE id = :id AND status = 'VALIDATING'
                    """),
                    {"id": str(upload_id), "session_id": session_id_str, "now": ts_val},
                )
                if done.rowcount != 1:
                    raise ApiError(409, "UPLOAD_CONFLICT", "Upload session state changed concurrently.")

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
        now = datetime.now(UTC)
        with self._lock:
            with self.db_engine.begin() as connection:
                lock = " FOR UPDATE" if connection.dialect.name == "postgresql" else ""
                row = connection.execute(
                    text(f"SELECT id, status, minio_prefix FROM upload_sessions WHERE id = :id{lock}"),
                    {"id": str(upload_id)},
                ).mappings().one_or_none()
                if row is None:
                    raise ApiError(404, "UPLOAD_NOT_FOUND", "The upload session does not exist.")
                status = str(row["status"])
                if status == "COMPLETED":
                    raise ApiError(409, "UPLOAD_CONFLICT", "Cannot abort a completed upload.")
                if status not in {"INITIATED", "UPLOADING", "FAILED"}:
                    raise ApiError(409, "UPLOAD_CONFLICT", f"Cannot abort upload in status {status}.")

                result = connection.execute(
                    text("""
                        UPDATE upload_sessions
                        SET status = 'ABORTED', updated_at = :now
                        WHERE id = :id AND status IN ('INITIATED', 'UPLOADING', 'FAILED')
                    """),
                    {"id": str(upload_id), "now": _db_ts(connection.dialect.name, now)},
                )
                if result.rowcount != 1:
                    raise ApiError(409, "UPLOAD_CONFLICT", "Upload session state changed concurrently.")
                minio_prefix = str(row["minio_prefix"])

        try:
            deleted = delete_prefix_objects(
                self.s3_client,
                self.settings.minio_bucket,
                minio_prefix,
            )
        except (BotoCoreError, ClientError, OSError) as exc:
            raise ApiError(503, "STORAGE_UNAVAILABLE", "Could not delete upload objects.") from exc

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
            transitioned = False
            with self._lock:
                with self.db_engine.begin() as connection:
                    result = connection.execute(
                        text("""
                            UPDATE upload_sessions
                            SET status = 'EXPIRED', updated_at = :now
                            WHERE id = :id AND status IN ('INITIATED', 'UPLOADING', 'VALIDATING')
                        """),
                        {"id": str(row["id"]), "now": _db_ts(connection.dialect.name, now)},
                    )
                    transitioned = result.rowcount == 1
            if not transitioned:
                continue
            delete_prefix_objects(self.s3_client, self.settings.minio_bucket, str(row["minio_prefix"]))
            cleaned += 1
        return cleaned

    def close(self) -> None:
        """Release manager resources (stateless wrapper)."""
        return None
