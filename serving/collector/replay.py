"""Deterministic Live Replay runner producing the same rolling segments as live capture."""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from threading import Event
from typing import Any, Literal
from uuid import uuid4

from sqlalchemy import text

from serving.common.config import Settings, get_settings
from serving.common.db import create_db_engine
from serving.common.events import MediaSegmentEvent, WsStatusLiteral
from serving.common.kafka import create_producer, ensure_topics
from serving.common.storage import (
    create_s3_client,
    ensure_bucket_and_cors,
    validate_uuid_str,
)

from .recorder import (
    DEFAULT_MEDIA_POLICY,
    MediaError,
    MediaSubprocessPolicy,
    MediaTimeoutError,
    RollingSegmentRecorder,
    build_rolling_segment_cmd,
    finish_session,
    probe_media,
)
from .sync import TimedEvent, normalize_event, parse_iso_utc, segment_event_horizon


def parse_replay_speed(speed: str | float) -> float | None:
    """Parse ``max`` or a positive numeric replay multiplier (``1x``, ``4x``, ``2.5``)."""
    if isinstance(speed, bool):
        raise ValueError("speed must be 'max' or a positive finite number")
    if isinstance(speed, (int, float)):
        value = float(speed)
        if not math.isfinite(value) or value <= 0:
            raise ValueError("speed must be a positive finite number")
        return value
    if isinstance(speed, str):
        text = speed.strip().lower()
        if not text:
            raise ValueError("speed must be 'max' or a positive finite number")
        if text == "max":
            return None
        if text.endswith("x"):
            text = text[:-1].strip()
        try:
            value = float(text)
        except ValueError as exc:
            raise ValueError("speed must be 'max' or a positive finite number") from exc
        if not math.isfinite(value) or value <= 0:
            raise ValueError("speed must be a positive finite number")
        return value
    raise ValueError("speed must be 'max' or a positive finite number")


@dataclass(frozen=True)
class ReplayResult:
    """Summary of one completed deterministic replay."""

    session_id: str
    source_mode: Literal["replay"]
    total_segments: int
    total_frames: int
    duration_sec: float
    ws_status: WsStatusLiteral
    events_emitted: list[MediaSegmentEvent]


def _load_events(events_path: Path) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    with events_path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                parsed = json.loads(stripped)
            except ValueError as exc:
                raise ValueError(f"invalid JSON on events line {line_number}") from exc
            if isinstance(parsed, Mapping):
                events.append(dict(parsed))
    return events


def _resolve_recording_started_at(
    recording_started_at: str | datetime | None,
    session_json_path: Path | None,
    *,
    has_events: bool,
) -> datetime:
    if recording_started_at is not None:
        return parse_iso_utc(recording_started_at)
    if session_json_path is not None:
        if not session_json_path.is_file():
            raise FileNotFoundError(f"session JSON not found: {session_json_path}")
        try:
            payload = json.loads(session_json_path.read_text(encoding="utf-8"))
        except ValueError as exc:
            raise ValueError("session JSON is not valid JSON") from exc
        if isinstance(payload, Mapping):
            recording = payload.get("recording")
            value = None
            if isinstance(recording, Mapping):
                value = recording.get("started_at") or recording.get("startedAt")
            if value is None:
                value = payload.get("recording_started_at") or payload.get("started_at")
            if value is not None:
                return parse_iso_utc(value)
    if has_events:
        raise ValueError("Replay with events requires recording.started_at in session.json or --started-at.")
    return datetime.now(UTC)


class ReplayEventCursor:
    """Normalize and sort once, then advance only over newly eligible events."""

    def __init__(self, events: Sequence[Mapping[str, Any]], started_at: datetime) -> None:
        self._timed: list[tuple[float, Mapping[str, Any]]] = []
        self._untimed: list[TimedEvent] = []
        self._position = 0
        for event in events:
            offset, normalized = normalize_event(event, started_at)
            if offset is None:
                self._untimed.append((None, normalized))
            else:
                self._timed.append((offset, normalized))
        self._timed.sort(key=lambda item: item[0])

    def take_before(self, horizon: float) -> list[TimedEvent]:
        """Consume timestamps strictly before the exclusive deadline."""
        start = self._position
        while self._position < len(self._timed) and self._timed[self._position][0] < horizon:
            self._position += 1
        batch: list[TimedEvent] = [*self._timed[start:self._position], *self._untimed]
        self._untimed.clear()
        return batch


class LiveReplayRunner:
    """Segment and publish a recorded video deterministically at 1x, 4x, or max speed."""

    def __init__(
        self,
        *,
        settings: Settings,
        s3_client: Any,
        kafka_producer: Any,
        db_engine: Any | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        policy: MediaSubprocessPolicy = DEFAULT_MEDIA_POLICY,
    ) -> None:
        if not callable(sleep_fn):
            raise ValueError("sleep_fn must be callable")
        self.settings = settings
        self.s3_client = s3_client
        self.kafka_producer = kafka_producer
        self.db_engine = db_engine
        self.sleep_fn = sleep_fn
        self.policy = policy

    def run(
        self,
        video_path: Path,
        *,
        events_path: Path | None = None,
        session_json_path: Path | None = None,
        recording_started_at: str | datetime | None = None,
        speed: str | float = "max",
        session_id: str | None = None,
        channel_id: str | None = None,
        work_dir: Path | None = None,
        stop_event: Event | None = None,
        replay_source_ref: str | None = None,
    ) -> ReplayResult:
        """Run one deterministic replay and return its emitted segment summary."""
        video = Path(video_path)
        if not video.is_file():
            raise FileNotFoundError(f"replay video not found: {video}")
        parsed_speed = parse_replay_speed(speed)

        events: list[dict[str, Any]] = []
        if events_path is not None:
            events_file = Path(events_path)
            if not events_file.is_file():
                raise FileNotFoundError(f"events file not found: {events_file}")
            events = _load_events(events_file)

        resolved_session_json = Path(session_json_path) if session_json_path is not None else None
        if resolved_session_json is None and events_path is not None:
            sibling = Path(events_path).with_name("session.json")
            if sibling.is_file():
                resolved_session_json = sibling
        started_at = _resolve_recording_started_at(
            recording_started_at, resolved_session_json, has_events=events_path is not None,
        )

        if session_id is None:
            resolved_session_id = str(uuid4())
        else:
            resolved_session_id = validate_uuid_str(session_id, "session_id")
        resolved_channel_id = validate_uuid_str(channel_id, "channel_id") if channel_id is not None else None
        directory = tempfile.TemporaryDirectory(prefix="replay-") if work_dir is None else nullcontext(work_dir)
        with directory as replay_root:
            return self._run_segments(
                video,
                Path(replay_root),
                events,
                events_path is not None,
                started_at,
                parsed_speed,
                resolved_session_id,
                resolved_channel_id,
                stop_event=stop_event,
                replay_source_ref=replay_source_ref,
            )

    def _run_segments(
        self,
        video: Path,
        replay_root: Path,
        events: list[dict[str, Any]],
        has_events: bool,
        started_at: datetime,
        parsed_speed: float | None,
        resolved_session_id: str,
        channel_id: str | None,
        *,
        stop_event: Event | None = None,
        replay_source_ref: str | None = None,
    ) -> ReplayResult:
        segments_dir = replay_root / "segments"
        segments_dir.mkdir(parents=True, exist_ok=True)
        for stale in segments_dir.glob("seg_*.ts"):
            stale.unlink()

        pattern = segments_dir / "seg_%05d.ts"
        command = build_rolling_segment_cmd(
            video,
            pattern,
            seg_duration_sec=self.settings.seg_duration_sec,
        )
        for attempt in range(self.policy.max_retries + 1):
            try:
                completed = subprocess.run(
                    command,
                    capture_output=True,
                    check=False,
                    timeout=self.policy.ffmpeg_timeout_sec * 3,
                )
                break
            except subprocess.TimeoutExpired as exc:
                if attempt == self.policy.max_retries:
                    raise MediaTimeoutError("FFmpeg replay segmenting timed out.") from exc
                for partial in segments_dir.glob("seg_*.ts"):
                    partial.unlink()
                time.sleep(self.policy.retry_backoff_sec)
            except OSError as exc:
                raise MediaError("FFmpeg replay segmenting could not be started.") from exc
        else:
            raise AssertionError("unreachable media retry loop")
        if completed.returncode != 0:
            detail = completed.stderr.decode("utf-8", errors="ignore").strip()[:200]
            raise MediaError(f"FFmpeg replay segmenting failed: {detail or 'unknown error'}")
        ts_files = sorted(segments_dir.glob("seg_*.ts"))
        if not ts_files:
            raise MediaError("FFmpeg replay produced no MPEG-TS segments.")

        if self.db_engine is not None:
            with self.db_engine.begin() as connection:
                connection.execute(
                    text(
                        "INSERT INTO sessions "
                        "(id, channel_id, source_mode, replay_source_ref, replay_speed, "
                        "started_at, status, ws_status) "
                        "VALUES (:session_id, :channel_id, 'replay', :replay_source_ref, "
                        ":speed, :started_at, 'RECORDING', 'REPLAY') "
                        "ON CONFLICT (id) DO NOTHING"
                    ),
                    {
                        "session_id": resolved_session_id,
                        "channel_id": channel_id,
                        "replay_source_ref": replay_source_ref if replay_source_ref is not None else str(video),
                        "speed": parsed_speed,
                        "started_at": started_at,
                    },
                )

        recorder = RollingSegmentRecorder(
            session_id=resolved_session_id,
            source_mode="replay",
            settings=self.settings,
            recording_started_at=started_at,
            s3_client=self.s3_client,
            kafka_producer=self.kafka_producer,
            db_engine=self.db_engine,
            ws_status="REPLAY",
            has_chat_enabled=has_events,
            work_dir=replay_root / "work",
            policy=self.policy,
        )

        event_cursor = ReplayEventCursor(events, started_at)
        artifacts = []
        start = 0.0
        for index, ts_file in enumerate(ts_files):
            stop_requested = stop_event is not None and stop_event.is_set()
            is_final = (index == len(ts_files) - 1) or stop_requested
            try:
                probed = probe_media(ts_file, policy=self.policy)
            except MediaError as exc:
                recorder.record_failure(index, exc)
                raise
            end = round(start + probed.duration_sec, 3)
            horizon = segment_event_horizon(start, end, self.settings.frame_sec, final=is_final)
            artifact = recorder.process_closed_segment(
                index,
                ts_file,
                is_final_segment=is_final,
                timed_events=event_cursor.take_before(horizon),
                probed=probed,
            )
            artifacts.append(artifact)
            start = end
            if is_final:
                break
            if parsed_speed is not None:
                duration = artifact.actual_end_sec - artifact.actual_start_sec
                delay = duration / parsed_speed
                if stop_event is not None and self.sleep_fn is time.sleep:
                    stop_event.wait(delay)
                else:
                    self.sleep_fn(delay)

        finish_session(self.db_engine, resolved_session_id)

        total_frames = sum(len(artifact.event.frames_5s) for artifact in artifacts)
        return ReplayResult(
            session_id=resolved_session_id,
            source_mode="replay",
            total_segments=len(artifacts),
            total_frames=total_frames,
            duration_sec=artifacts[-1].actual_end_sec if artifacts else 0.0,
            ws_status="REPLAY",
            events_emitted=[artifact.event for artifact in artifacts],
        )


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for deterministic live replay."""
    parser = argparse.ArgumentParser(
        prog="python -m serving.collector.replay",
        description="Replay a recorded broadcast into 10s rolling segments and Kafka events.",
    )
    parser.add_argument("video", type=Path, help="Recorded video.mp4 to replay")
    parser.add_argument("--events", type=Path, default=None, help="Optional events.jsonl file")
    parser.add_argument(
        "--session-json",
        type=Path,
        default=None,
        help="Optional session.json containing recording.started_at",
    )
    parser.add_argument("--started-at", default=None, help="Override recording.started_at ISO timestamp")
    parser.add_argument("--speed", default="max", help="Replay speed: 1x, 4x, or max")
    parser.add_argument("--session-id", default=None, help="Optional canonical session UUID")
    parser.add_argument("--channel-id", default=None, help="Optional channel UUID")
    parser.add_argument("--work-dir", type=Path, default=None, help="Optional replay work directory")
    args = parser.parse_args(argv)

    settings = get_settings()
    ensure_topics(settings)
    s3_client = create_s3_client(settings)
    ensure_bucket_and_cors(settings, s3_client)
    producer = create_producer(settings)
    db_engine = create_db_engine(settings)
    runner = LiveReplayRunner(
        settings=settings,
        s3_client=s3_client,
        kafka_producer=producer,
        db_engine=db_engine,
    )
    try:
        result = runner.run(
            args.video,
            events_path=args.events,
            session_json_path=args.session_json,
            recording_started_at=args.started_at,
            speed=args.speed,
            session_id=args.session_id,
            channel_id=args.channel_id,
            work_dir=args.work_dir,
        )
        if producer.flush(15):
            raise TimeoutError("Replay Kafka producer did not drain.")
    finally:
        db_engine.dispose()
    print(
        json.dumps(
            {
                "session_id": result.session_id,
                "source_mode": result.source_mode,
                "total_segments": result.total_segments,
                "total_frames": result.total_frames,
                "duration_sec": result.duration_sec,
                "ws_status": result.ws_status,
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
