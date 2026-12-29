"""Watched TikTok channel watchlist CRUD routes."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from fastapi import APIRouter
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from serving.api.deps import Resources
from serving.api.errors import ApiError
from serving.api.schemas import (
    ChannelCreateRequest,
    ChannelSummary,
    ChannelUpdateRequest,
    DeleteChannelResponse,
)

router = APIRouter(prefix="/api/v1/channels", tags=["channels"])

_CHANNEL_COLUMNS = """
    id AS channel_id, unique_id, display_name, enabled, live_status,
    poll_interval_sec, active_session_id, lease_owner, lease_expires_at,
    last_checked_at, last_live_at, last_error, created_at, updated_at
"""
_LIST_CHANNELS = text(f"SELECT {_CHANNEL_COLUMNS} FROM channels ORDER BY created_at DESC, id DESC")
_GET_CHANNEL = text(f"SELECT {_CHANNEL_COLUMNS} FROM channels WHERE id = :channel_id")


def _channel_not_found() -> ApiError:
    return ApiError(404, "CHANNEL_NOT_FOUND", "The channel does not exist.")


@router.get("")
def list_channels(resources: Resources) -> list[ChannelSummary]:
    """List watched TikTok channels ordered newest first."""
    with resources.db_engine.connect() as connection:
        rows = connection.execute(_LIST_CHANNELS).mappings()
        return [ChannelSummary.model_validate(row) for row in rows]


@router.post("", status_code=201)
def create_channel(payload: ChannelCreateRequest, resources: Resources) -> ChannelSummary:
    """Add a normalized TikTok channel to the watchlist."""
    channel_id = str(uuid4())
    now = datetime.now(UTC)
    params = {
        "channel_id": channel_id,
        "unique_id": payload.unique_id,
        "display_name": payload.display_name,
        "enabled": payload.enabled,
        "poll_interval_sec": payload.poll_interval_sec,
        "now": now,
    }
    try:
        with resources.db_engine.begin() as connection:
            existing = connection.execute(
                text("SELECT id FROM channels WHERE unique_id = :unique_id"),
                {"unique_id": payload.unique_id},
            ).first()
            if existing is not None:
                raise ApiError(409, "CHANNEL_ALREADY_EXISTS", f"Channel @{payload.unique_id} is already watched.")
            connection.execute(
                text("""
                    INSERT INTO channels (
                        id, unique_id, display_name, enabled, poll_interval_sec, created_at, updated_at
                    )
                    VALUES (:channel_id, :unique_id, :display_name, :enabled, :poll_interval_sec, :now, :now)
                """),
                params,
            )
            row = connection.execute(_GET_CHANNEL, {"channel_id": channel_id}).mappings().one()
    except IntegrityError as exc:
        raise ApiError(409, "CHANNEL_ALREADY_EXISTS", f"Channel @{payload.unique_id} is already watched.") from exc
    return ChannelSummary.model_validate(row)


@router.patch("/{channel_id}")
def update_channel(channel_id: UUID, payload: ChannelUpdateRequest, resources: Resources) -> ChannelSummary:
    """Update ``enabled``, ``display_name``, or ``poll_interval_sec`` on a watched channel."""
    params: dict[str, object] = {"channel_id": str(channel_id)}
    assignments: list[str] = []
    if "enabled" in payload.model_fields_set and payload.enabled is not None:
        assignments.append("enabled = :enabled")
        params["enabled"] = payload.enabled
    if "display_name" in payload.model_fields_set:
        assignments.append("display_name = :display_name")
        params["display_name"] = payload.display_name
    if "poll_interval_sec" in payload.model_fields_set and payload.poll_interval_sec is not None:
        assignments.append("poll_interval_sec = :poll_interval_sec")
        params["poll_interval_sec"] = payload.poll_interval_sec

    with resources.db_engine.begin() as connection:
        existing = connection.execute(_GET_CHANNEL, {"channel_id": str(channel_id)}).mappings().one_or_none()
        if existing is None:
            raise _channel_not_found()
        if assignments:
            params["now"] = datetime.now(UTC)
            set_clause = ", ".join([*assignments, "updated_at = :now"])
            connection.execute(text(f"UPDATE channels SET {set_clause} WHERE id = :channel_id"), params)
            existing = connection.execute(_GET_CHANNEL, {"channel_id": str(channel_id)}).mappings().one()
    return ChannelSummary.model_validate(existing)


@router.delete("/{channel_id}")
def delete_channel(channel_id: UUID, resources: Resources) -> DeleteChannelResponse:
    """Remove a channel from the watchlist."""
    with resources.db_engine.begin() as connection:
        deleted = connection.execute(
            text("DELETE FROM channels WHERE id = :channel_id"),
            {"channel_id": str(channel_id)},
        )
        if deleted.rowcount == 0:
            raise _channel_not_found()
    return DeleteChannelResponse(channel_id=channel_id)
