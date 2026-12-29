"""Path-safe deterministic Live Replay background runner and stop coordinator."""

from __future__ import annotations

import logging
import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from threading import Event, Lock
from typing import Any, Protocol

from sqlalchemy import Engine, text

from serving.api.errors import ApiError
from serving.collector.replay import LiveReplayRunner, parse_replay_speed
from serving.common.config import Settings
from serving.common.storage import download_object_to_file

logger = logging.getLogger(__name__)


class ReplayLauncher(Protocol):
    """Injectable seam for starting and stopping deterministic Live Replays."""

    def start_replay(
        self,
        *,
        session_id: str,
        source_path: str,
        events_path: str | None,
        session_json_path: str | None,
        speed: str | float,
        channel_id: str | None,
        recording_started_at: datetime | None = None,
        replay_source_ref: str | None = None,
    ) -> None: ...

    def start_minio_replay(
        self,
        *,
        session_id: str,
        upload_id: str,
        minio_prefix: str,
        channel_id: str | None,
        has_events: bool = False,
        has_transcript: bool = False,
        has_metadata: bool = False,
        speed: str | float = "max",
        replay_source_ref: str | None = None,
    ) -> None: ...

    def stop_replay(self, session_id: str) -> bool: ...

    def close(self) -> None: ...


@dataclass(frozen=True)
class ResolvedReplayInputs:
    """Validated filesystem paths and speed inside ``REPLAY_DATA_DIR``."""

    video_path: Path
    events_path: Path | None
    session_json_path: Path | None
    replay_source_ref: str
    parsed_speed: float | None


def _resolve_inside_root(raw_path: str, root: Path) -> Path:
    candidate = Path(raw_path)
    try:
        resolved = candidate.resolve() if candidate.is_absolute() else (root / candidate).resolve()
    except OSError as exc:
        raise ApiError(400, "INVALID_REPLAY_PATH", "Replay path is invalid.") from exc
    if not resolved.is_relative_to(root):
        raise ApiError(400, "INVALID_REPLAY_PATH", "Replay path must stay inside REPLAY_DATA_DIR.")
    return resolved


def resolve_replay_inputs(
    settings: Settings,
    *,
    source_path: str,
    events_path: str | None = None,
    session_json_path: str | None = None,
    speed: str | float = "max",
) -> ResolvedReplayInputs:
    """Validate replay paths inside ``REPLAY_DATA_DIR`` and parse replay speed."""
    try:
        parsed_speed = parse_replay_speed(speed)
    except ValueError as exc:
        raise ApiError(422, "VALIDATION_ERROR", str(exc)) from exc

    root = Path(settings.replay_data_dir).resolve()
    resolved_source = _resolve_inside_root(source_path, root)

    discovered_events: Path | None = None
    discovered_session_json: Path | None = None
    if resolved_source.is_dir():
        video_path = resolved_source / "video.mp4"
        if not video_path.is_file():
            raise ApiError(404, "REPLAY_SOURCE_NOT_FOUND", "Replay directory does not contain video.mp4.")
        if events_path is None and (resolved_source / "events.jsonl").is_file():
            discovered_events = resolved_source / "events.jsonl"
        if session_json_path is None and (resolved_source / "session.json").is_file():
            discovered_session_json = resolved_source / "session.json"
    elif resolved_source.is_file():
        video_path = resolved_source
    else:
        raise ApiError(404, "REPLAY_SOURCE_NOT_FOUND", "Replay video source was not found.")

    resolved_events = discovered_events
    if events_path is not None:
        resolved_events = _resolve_inside_root(events_path, root)
        if not resolved_events.is_file():
            raise ApiError(404, "REPLAY_SOURCE_NOT_FOUND", "Replay events.jsonl file was not found.")

    resolved_session_json = discovered_session_json
    if session_json_path is not None:
        resolved_session_json = _resolve_inside_root(session_json_path, root)
        if not resolved_session_json.is_file():
            raise ApiError(404, "REPLAY_SOURCE_NOT_FOUND", "Replay session.json file was not found.")

    replay_source_ref = video_path.relative_to(root).as_posix()
    return ResolvedReplayInputs(
        video_path=video_path,
        events_path=resolved_events,
        session_json_path=resolved_session_json,
        replay_source_ref=replay_source_ref,
        parsed_speed=parsed_speed,
    )


class ReplayManager:
    """Manage background ``LiveReplayRunner`` executions and per-session stop events."""

    def __init__(
        self,
        *,
        settings: Settings,
        db_engine: Engine,
        s3_client: Any,
        kafka_producer: Any,
        max_workers: int = 2,
    ) -> None:
        self.settings = settings
        self.db_engine = db_engine
        self.s3_client = s3_client
        self.kafka_producer = kafka_producer
        self._executor = ThreadPoolExecutor(max_workers=max(1, max_workers), thread_name_prefix="api-replay")
        self._lock = Lock()
        self._stop_events: dict[str, Event] = {}
        self._closed = False

    def start_replay(
        self,
        *,
        session_id: str,
        source_path: str,
        events_path: str | None,
        session_json_path: str | None,
        speed: str | float,
        channel_id: str | None,
        recording_started_at: datetime | None = None,
        replay_source_ref: str | None = None,
    ) -> None:
        """Schedule a deterministic Live Replay in the background executor."""
        stop_event = Event()
        with self._lock:
            if self._closed:
                raise RuntimeError("ReplayManager is closed")
            self._stop_events[session_id] = stop_event
        self._executor.submit(
            self._run_replay,
            session_id=session_id,
            source_path=source_path,
            events_path=events_path,
            session_json_path=session_json_path,
            speed=speed,
            channel_id=channel_id,
            recording_started_at=recording_started_at,
            replay_source_ref=replay_source_ref,
            stop_event=stop_event,
        )

    def _run_replay(
        self,
        *,
        session_id: str,
        source_path: str,
        events_path: str | None,
        session_json_path: str | None,
        speed: str | float,
        channel_id: str | None,
        recording_started_at: datetime | None,
        replay_source_ref: str | None,
        stop_event: Event,
    ) -> None:
        runner = LiveReplayRunner(
            settings=self.settings,
            s3_client=self.s3_client,
            kafka_producer=self.kafka_producer,
            db_engine=self.db_engine,
        )
        try:
            runner.run(
                Path(source_path),
                events_path=Path(events_path) if events_path is not None else None,
                session_json_path=Path(session_json_path) if session_json_path is not None else None,
                recording_started_at=recording_started_at,
                speed=speed,
                session_id=session_id,
                channel_id=channel_id,
                stop_event=stop_event,
                replay_source_ref=replay_source_ref,
            )
        except Exception as exc:
            logger.warning("Background Live Replay failed for %s: %s", session_id, type(exc).__name__)
            try:
                with self.db_engine.begin() as connection:
                    connection.execute(
                        text(
                            "UPDATE sessions SET status = 'FAILED', "
                            "error_message = COALESCE(error_message, :error_message), "
                            "ended_at = COALESCE(ended_at, CURRENT_TIMESTAMP), updated_at = CURRENT_TIMESTAMP "
                            "WHERE id = :session_id AND status IN ('RECORDING', 'STREAMING', 'FINALIZING')"
                        ),
                        {"session_id": session_id, "error_message": type(exc).__name__},
                    )
            except Exception:
                logger.warning("Could not mark failed replay session %s", session_id)
        finally:
            with self._lock:
                self._stop_events.pop(session_id, None)

    def start_minio_replay(
        self,
        *,
        session_id: str,
        upload_id: str,
        minio_prefix: str,
        channel_id: str | None,
        has_events: bool = False,
        has_transcript: bool = False,
        has_metadata: bool = False,
        speed: str | float = "max",
        replay_source_ref: str | None = None,
    ) -> None:
        """Schedule a MinIO-backed Live Replay from an assembled upload prefix."""
        stop_event = Event()
        with self._lock:
            if self._closed:
                raise RuntimeError("ReplayManager is closed")
            self._stop_events[session_id] = stop_event
        self._executor.submit(
            self._run_minio_replay,
            session_id=session_id,
            upload_id=upload_id,
            minio_prefix=minio_prefix,
            channel_id=channel_id,
            has_events=has_events,
            has_transcript=has_transcript,
            has_metadata=has_metadata,
            speed=speed,
            replay_source_ref=replay_source_ref,
            stop_event=stop_event,
        )

    def _run_minio_replay(
        self,
        *,
        session_id: str,
        upload_id: str,
        minio_prefix: str,
        channel_id: str | None,
        has_events: bool,
        has_transcript: bool,
        has_metadata: bool,
        speed: str | float,
        replay_source_ref: str | None,
        stop_event: Event,
    ) -> None:
        tmp_dir = Path(tempfile.mkdtemp(prefix=f"minio-replay-{upload_id[:8]}-"))
        prefix = minio_prefix.rstrip("/")
        bucket = self.settings.minio_bucket
        try:
            video_path = tmp_dir / "video.mp4"
            download_object_to_file(self.s3_client, bucket, f"{prefix}/video.mp4", video_path)

            events_path: Path | None = None
            if has_events:
                events_path = tmp_dir / "events.jsonl"
                download_object_to_file(self.s3_client, bucket, f"{prefix}/events.jsonl", events_path)

            session_json_path: Path | None = None
            if has_metadata:
                session_json_path = tmp_dir / "session.json"
                download_object_to_file(self.s3_client, bucket, f"{prefix}/session.json", session_json_path)

            if has_transcript:
                download_object_to_file(
                    self.s3_client,
                    bucket,
                    f"{prefix}/transcript.jsonl",
                    tmp_dir / "transcript.jsonl",
                )

            runner = LiveReplayRunner(
                settings=self.settings,
                s3_client=self.s3_client,
                kafka_producer=self.kafka_producer,
                db_engine=self.db_engine,
            )
            runner.run(
                video_path,
                events_path=events_path,
                session_json_path=session_json_path,
                speed=speed,
                session_id=session_id,
                channel_id=channel_id,
                stop_event=stop_event,
                replay_source_ref=replay_source_ref,
            )
        except Exception as exc:
            logger.warning("Background MinIO Replay failed for %s: %s", session_id, type(exc).__name__)
            try:
                with self.db_engine.begin() as connection:
                    connection.execute(
                        text(
                            "UPDATE sessions SET status = 'FAILED', "
                            "error_message = COALESCE(error_message, :error_message), "
                            "ended_at = COALESCE(ended_at, CURRENT_TIMESTAMP), updated_at = CURRENT_TIMESTAMP "
                            "WHERE id = :session_id AND status IN ('RECORDING', 'STREAMING', 'FINALIZING')"
                        ),
                        {"session_id": session_id, "error_message": type(exc).__name__},
                    )
            except Exception:
                logger.warning("Could not mark failed MinIO replay session %s", session_id)
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            with self._lock:
                self._stop_events.pop(session_id, None)

    def stop_replay(self, session_id: str) -> bool:
        """Signal an active in-process replay to finalize on the next segment boundary."""
        with self._lock:
            stop_event = self._stop_events.get(session_id)
            if stop_event is None:
                return False
            stop_event.set()
            return True

    def close(self) -> None:
        """Signal all in-flight replays to stop and wait for executor shutdown."""
        with self._lock:
            self._closed = True
            for event in self._stop_events.values():
                event.set()
        self._executor.shutdown(wait=True, cancel_futures=True)
