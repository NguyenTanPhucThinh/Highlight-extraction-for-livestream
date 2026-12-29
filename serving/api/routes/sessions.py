"""Live and replay session listing, detail, replay launch, stop, delete, and SSE stream."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated, Any
from uuid import UUID, uuid4

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Header, Query, Request
from pydantic import ValidationError
from sqlalchemy import text
from starlette.responses import StreamingResponse

from serving.api.deps import Resources
from serving.api.errors import ApiError
from serving.api.replay_manager import resolve_replay_inputs
from serving.api.schemas import (
    ClipConfidenceBreakdown,
    ClipProductInfo,
    ClipSummary,
    DeleteSessionResponse,
    HighlightSeedItem,
    HighlightWithClip,
    ReplayLaunchResponse,
    ReplayRequest,
    SessionDetail,
    SessionStatus,
    SessionSummary,
    StopSessionResponse,
    TimelineFrame5sItem,
)
from serving.api.sse import stream_sessions
from serving.common.storage import delete_session_objects
from serving.common.stt import HighlightExplanation

router = APIRouter(prefix="/api/v1/sessions", tags=["sessions"])

_SESSION_SUMMARY = """
    SELECT s.id AS session_id, s.channel_id, c.unique_id, s.source_mode,
           s.room_id, s.room_title, s.replay_source_ref, s.replay_speed,
           s.status, s.ws_status, s.total_segments, s.processed_segments,
           s.processed_minutes, s.duration_sec, s.highlights_finalized,
           s.expected_clips, s.error_message, s.started_at, s.ended_at,
           s.updated_at, s.completed_at,
           (SELECT COUNT(*) FROM clips WHERE clips.session_id = s.id) AS clip_count,
           (SELECT COUNT(*) FROM highlight_seeds WHERE highlight_seeds.session_id = s.id) AS seed_count
    FROM sessions s
    LEFT JOIN channels c ON c.id = s.channel_id
"""
_SESSION_DETAIL = text(_SESSION_SUMMARY + "WHERE s.id = :session_id")
_FRAMES_5S = text("""
    SELECT frame_index, segment_index, start_sec, end_sec, has_image, has_chat,
           comments_count, sales_keywords_count, likes_count, gift_diamonds,
           shares_count, follows_count, joins_count, viewer_count,
           shopping_events_count, model2_score, is_positive
    FROM timeline_frames_5s
    WHERE session_id = :session_id
    ORDER BY frame_index ASC
""")
_SEEDS = text("""
    SELECT id AS seed_id, run_start_frame, run_end_frame, seed_frame, seed_sec,
           run_frame_count, confidence, model_version, status, created_at
    FROM highlight_seeds
    WHERE session_id = :session_id
    ORDER BY seed_frame ASC, created_at ASC, id ASC
""")
_HIGHLIGHTS = text("""
    SELECT h.id AS highlight_id, h.source_seed_id, h.start_sec, h.end_sec,
           h.confidence, h.expansion_mode, h.head_version, h.batch_seq,
           ROW_NUMBER() OVER (PARTITION BY h.session_id ORDER BY h.confidence DESC, h.start_sec ASC, h.id) AS rank,
           hs.confidence AS seed_confidence,
           cl.id AS clip_id, cl.cut_status, cl.cut_error, cl.cut_mode,
           cl.actual_start_sec, cl.actual_end_sec, cl.duration_sec,
           cl.file_size_bytes, cl.cut_latency_ms,
           cl.vlm_status, cl.product_name, cl.price_text, cl.promo_text,
           cl.product_confidence, cl.product_image_uri, cl.best_frame_index,
           cl.vlm_model, cl.vlm_latency_ms, cl.vlm_error,
           cl.explanation_json, cl.review_status, cl.review_note, cl.reviewed_at
    FROM highlights h
    LEFT JOIN highlight_seeds hs ON hs.id = h.source_seed_id
    LEFT JOIN clips cl ON cl.highlight_id = h.id
    WHERE h.session_id = :session_id
    ORDER BY rank
""")


def _parse_explanation_json(raw: Any) -> HighlightExplanation | None:
    if raw is None:
        return None
    try:
        if isinstance(raw, str):
            return HighlightExplanation.model_validate_json(raw)
        if isinstance(raw, dict):
            return HighlightExplanation.model_validate(raw)
    except (ValidationError, ValueError, TypeError):
        return None
    return None


def _session_not_found() -> ApiError:
    return ApiError(404, "SESSION_NOT_FOUND", "The session does not exist.")


@router.get("")
def list_sessions(
    resources: Resources,
    status: SessionStatus | None = None,
    limit: Annotated[int | None, Query(ge=1, le=1000)] = None,
) -> list[SessionSummary]:
    """List live and replay sessions ordered newest first."""
    where = "WHERE s.status = :status" if status else ""
    limit_clause = "LIMIT :limit" if limit is not None else ""
    statement = text(f"{_SESSION_SUMMARY} {where} ORDER BY s.started_at DESC, s.id DESC {limit_clause}")
    with resources.db_engine.connect() as connection:
        rows = connection.execute(statement, {"status": status, "limit": limit}).mappings()
        return [SessionSummary.model_validate(row) for row in rows]


@router.get("/stream")
async def session_stream(
    request: Request,
    resources: Resources,
    last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
) -> StreamingResponse:
    """Stream channel status, session progress, seeds, and 2-phase clips over SSE."""
    return StreamingResponse(
        stream_sessions(resources, request.app.state.kafka_relay, last_event_id=last_event_id),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.post("/replay", status_code=202)
def launch_replay(payload: ReplayRequest, resources: Resources) -> ReplayLaunchResponse:
    """Validate replay paths inside ``REPLAY_DATA_DIR`` and start a deterministic replay."""
    resolved = resolve_replay_inputs(
        resources.settings,
        source_path=payload.source_path,
        events_path=payload.events_path,
        session_json_path=payload.session_json_path,
        speed=payload.speed,
    )
    session_id = str(uuid4())
    started_at = payload.recording_started_at or datetime.now(UTC)
    channel_id_str = str(payload.channel_id) if payload.channel_id is not None else None

    with resources.db_engine.begin() as connection:
        if channel_id_str is not None:
            channel_exists = connection.execute(
                text("SELECT id FROM channels WHERE id = :channel_id"),
                {"channel_id": channel_id_str},
            ).first()
            if channel_exists is None:
                raise ApiError(404, "CHANNEL_NOT_FOUND", "The referenced channel does not exist.")
        connection.execute(
            text("""
                INSERT INTO sessions (
                    id, channel_id, source_mode, replay_source_ref, replay_speed,
                    status, ws_status, started_at
                )
                VALUES (
                    :session_id, :channel_id, 'replay', :replay_source_ref, :replay_speed,
                    'RECORDING', 'REPLAY', :started_at
                )
            """),
            {
                "session_id": session_id,
                "channel_id": channel_id_str,
                "replay_source_ref": resolved.replay_source_ref,
                "replay_speed": resolved.parsed_speed,
                "started_at": started_at,
            },
        )

    try:
        resources.replay_launcher.start_replay(
            session_id=session_id,
            source_path=str(resolved.video_path),
            events_path=str(resolved.events_path) if resolved.events_path is not None else None,
            session_json_path=str(resolved.session_json_path) if resolved.session_json_path is not None else None,
            speed=payload.speed,
            channel_id=channel_id_str,
            recording_started_at=payload.recording_started_at,
            replay_source_ref=resolved.replay_source_ref,
        )
    except Exception as exc:
        with resources.db_engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE sessions SET status = 'FAILED', error_message = :error_message, "
                    "ended_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP WHERE id = :session_id"
                ),
                {"session_id": session_id, "error_message": type(exc).__name__},
            )
        raise ApiError(503, "REPLAY_UNAVAILABLE", "Could not start the replay runner.") from exc

    return ReplayLaunchResponse(
        session_id=UUID(session_id),
        channel_id=payload.channel_id,
        replay_source_ref=resolved.replay_source_ref,
        replay_speed=resolved.parsed_speed,
        started_at=started_at,
    )


@router.get("/{session_id}")
def session_detail(session_id: UUID, resources: Resources) -> SessionDetail:
    """Return full 5s timeline frames, Pipeline 1 seeds, and ranked 2-phase highlights/clips."""
    params = {"session_id": str(session_id)}
    with resources.db_engine.connect() as connection:
        summary = connection.execute(_SESSION_DETAIL, params).mappings().one_or_none()
        if summary is None:
            raise _session_not_found()
        frames_5s = [
            TimelineFrame5sItem.model_validate(row)
            for row in connection.execute(_FRAMES_5S, params).mappings()
        ]
        seeds = [HighlightSeedItem.model_validate(row) for row in connection.execute(_SEEDS, params).mappings()]
        highlights: list[HighlightWithClip] = []
        for row in connection.execute(_HIGHLIGHTS, params).mappings():
            clip = None
            if row["clip_id"] is not None:
                clip_id_str = str(row["clip_id"])
                cut_status = row["cut_status"]
                vlm_status = row["vlm_status"]
                stream_url = None if cut_status == "FAILED" else f"/api/v1/clips/{clip_id_str}/stream"
                download_url = None if cut_status == "FAILED" else f"/api/v1/clips/{clip_id_str}/download"
                product = None
                if vlm_status == "READY":
                    image_url = f"/api/v1/clips/{clip_id_str}/product-image" if row["product_image_uri"] else None
                    product = ClipProductInfo(
                        product_name=row["product_name"],
                        price_text=row["price_text"],
                        promo_text=row["promo_text"],
                        product_confidence=row["product_confidence"],
                        best_frame_index=row["best_frame_index"],
                        image_url=image_url,
                    )
                rank = int(row["rank"])
                seed_peak_score = float(row["seed_confidence"]) if row["seed_confidence"] is not None else None
                product_conf = float(row["product_confidence"]) if row["product_confidence"] is not None else None
                expansion_mode = str(row["expansion_mode"])
                confidence_breakdown = ClipConfidenceBreakdown(
                    seed_peak_score=seed_peak_score,
                    seed_threshold=float(resources.settings.highlight_seed_threshold),
                    expansion_mode=expansion_mode,
                    product_confidence=product_conf,
                    rank=rank,
                    rank_reason=(
                        f"Ranked #{rank} by highlight confidence ({float(row['confidence']):.2f}) "
                        f"with {expansion_mode} boundary expansion"
                    ),
                )
                clip = ClipSummary.model_validate(
                    {
                        **row,
                        "review_status": row["review_status"] or "UNREVIEWED",
                        "stream_url": stream_url,
                        "download_url": download_url,
                        "product": product,
                        "explanation": _parse_explanation_json(row["explanation_json"]),
                        "confidence_breakdown": confidence_breakdown,
                    },
                )
            highlights.append(HighlightWithClip.model_validate({**row, "clip": clip}))
    return SessionDetail.model_validate({
        **summary,
        "frames_5s": frames_5s,
        "seeds": seeds,
        "highlights": highlights,
    })


@router.post("/{session_id}/stop")
def stop_session(session_id: UUID, resources: Resources) -> StopSessionResponse:
    """Signal an active live capture or replay session to stop gracefully."""
    params = {"session_id": str(session_id)}
    with resources.db_engine.begin() as connection:
        lock = " FOR UPDATE" if connection.dialect.name == "postgresql" else ""
        row = connection.execute(text(f"SELECT id, status FROM sessions WHERE id = :session_id{lock}"), params).first()
        if row is None:
            raise _session_not_found()
        if row.status not in {"RECORDING", "STREAMING"}:
            raise ApiError(
                409,
                "SESSION_NOT_ACTIVE",
                "Only active RECORDING or STREAMING sessions can be stopped.",
            )
        connection.execute(
            text("UPDATE sessions SET status = 'FINALIZING', updated_at = CURRENT_TIMESTAMP WHERE id = :session_id"),
            params,
        )
    resources.replay_launcher.stop_replay(str(session_id))
    return StopSessionResponse(session_id=session_id, status="FINALIZING")


@router.delete("/{session_id}")
def delete_session(session_id: UUID, resources: Resources) -> DeleteSessionResponse:
    """Delete a terminal session and remove its MinIO objects."""
    params = {"session_id": str(session_id)}
    with resources.db_engine.begin() as connection:
        lock = " FOR UPDATE" if connection.dialect.name == "postgresql" else ""
        row = connection.execute(text(f"SELECT id, status FROM sessions WHERE id = :session_id{lock}"), params).first()
        if row is None:
            raise _session_not_found()
        if row.status not in {"READY", "PARTIAL", "FAILED"}:
            raise ApiError(
                409,
                "SESSION_ACTIVE_CONFLICT",
                "Stop the active session before deleting it.",
            )
        try:
            deleted = delete_session_objects(resources.s3_client, resources.settings.minio_bucket, session_id)
        except (BotoCoreError, ClientError, OSError) as exc:
            raise ApiError(503, "STORAGE_UNAVAILABLE", "The session objects could not be removed.") from exc
        connection.execute(text("DELETE FROM sessions WHERE id = :session_id"), params)
    return DeleteSessionResponse(session_id=session_id, deleted_objects=deleted)
