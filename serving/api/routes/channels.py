"""Watched TikTok channel watchlist CRUD and bulk management routes."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from fastapi import APIRouter
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from serving.api.deps import Resources
from serving.api.errors import ApiError
from serving.api.schemas import (
    BulkChannelResult,
    BulkChannelsRequest,
    BulkChannelsResponse,
    ChannelCreateRequest,
    ChannelSummary,
    ChannelUpdateRequest,
    DeleteChannelResponse,
    normalize_tiktok_unique_id,
)
from serving.common.db import CHANNEL_PRIORITIES

router = APIRouter(prefix="/api/v1/channels", tags=["channels"])

_CHANNEL_COLUMNS = """
    id AS channel_id, unique_id, display_name, enabled, priority, group_name, skip_reason,
    live_status, poll_interval_sec, active_session_id, lease_owner, lease_expires_at,
    last_checked_at, last_live_at, last_error, created_at, updated_at
"""
_LIST_CHANNELS = text(f"SELECT {_CHANNEL_COLUMNS} FROM channels ORDER BY created_at DESC, id DESC")
_GET_CHANNEL = text(f"SELECT {_CHANNEL_COLUMNS} FROM channels WHERE id = :channel_id")
_GET_CHANNEL_BY_UID = text(f"SELECT {_CHANNEL_COLUMNS} FROM channels WHERE unique_id = :unique_id")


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
        "priority": payload.priority,
        "group_name": payload.group_name,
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
                        id, unique_id, display_name, priority, group_name,
                        enabled, poll_interval_sec, created_at, updated_at
                    )
                    VALUES (
                        :channel_id, :unique_id, :display_name, :priority, :group_name,
                        :enabled, :poll_interval_sec, :now, :now
                    )
                """),
                params,
            )
            row = connection.execute(_GET_CHANNEL, {"channel_id": channel_id}).mappings().one()
    except IntegrityError as exc:
        raise ApiError(409, "CHANNEL_ALREADY_EXISTS", f"Channel @{payload.unique_id} is already watched.") from exc
    return ChannelSummary.model_validate(row)


@router.post("/bulk")
def bulk_channels(payload: BulkChannelsRequest, resources: Resources) -> BulkChannelsResponse:
    """Create or update up to 100 watched TikTok channels with per-item validation."""
    now = datetime.now(UTC)
    results: list[BulkChannelResult] = []
    created_count = 0
    updated_count = 0
    skipped_count = 0
    invalid_count = 0

    with resources.db_engine.begin() as connection:
        for item in payload.items:
            raw_input = item.unique_id
            try:
                uid = normalize_tiktok_unique_id(raw_input)
            except ValueError as exc:
                invalid_count += 1
                results.append(
                    BulkChannelResult(input=raw_input, unique_id=None, status="invalid", error=str(exc))
                )
                continue

            item_priority = item.priority if item.priority is not None else payload.priority
            if item_priority not in CHANNEL_PRIORITIES:
                invalid_count += 1
                results.append(
                    BulkChannelResult(
                        input=raw_input,
                        unique_id=uid,
                        status="invalid",
                        error=f"Invalid priority {item_priority!r}.",
                    )
                )
                continue

            raw_group = item.group_name if item.group_name is not None else payload.group_name
            item_group: str | None = None
            if raw_group is not None:
                cleaned_group = raw_group.strip()
                if len(cleaned_group) > 80:
                    invalid_count += 1
                    results.append(
                        BulkChannelResult(
                            input=raw_input,
                            unique_id=uid,
                            status="invalid",
                            error="group_name must be at most 80 characters.",
                        )
                    )
                    continue
                item_group = cleaned_group or None

            item_poll = item.poll_interval_sec if item.poll_interval_sec is not None else payload.poll_interval_sec
            if isinstance(item_poll, bool) or not isinstance(item_poll, int) or not (5 <= item_poll <= 86400):
                invalid_count += 1
                results.append(
                    BulkChannelResult(
                        input=raw_input,
                        unique_id=uid,
                        status="invalid",
                        error="poll_interval_sec must be between 5 and 86400.",
                    )
                )
                continue

            item_enabled = item.enabled if item.enabled is not None else payload.enabled
            item_display: str | None = None
            if item.display_name is not None:
                cleaned_disp = item.display_name.strip()
                if len(cleaned_disp) > 120:
                    invalid_count += 1
                    results.append(
                        BulkChannelResult(
                            input=raw_input,
                            unique_id=uid,
                            status="invalid",
                            error="display_name must be at most 120 characters.",
                        )
                    )
                    continue
                item_display = cleaned_disp or None

            existing = connection.execute(_GET_CHANNEL_BY_UID, {"unique_id": uid}).mappings().one_or_none()
            if existing is not None:
                if payload.on_conflict == "skip":
                    skipped_count += 1
                    results.append(
                        BulkChannelResult(
                            input=raw_input,
                            unique_id=uid,
                            status="skipped",
                            channel=None,
                            error=f"Channel @{uid} is already watched.",
                        )
                    )
                    continue

                resolved_display = (
                    item_display if "display_name" in item.model_fields_set else existing["display_name"]
                )
                connection.execute(
                    text("""
                        UPDATE channels
                        SET display_name = :display_name,
                            priority = :priority,
                            group_name = :group_name,
                            poll_interval_sec = :poll_interval_sec,
                            enabled = :enabled,
                            updated_at = :now
                        WHERE id = :channel_id
                    """),
                    {
                        "channel_id": str(existing["channel_id"]),
                        "display_name": resolved_display,
                        "priority": item_priority,
                        "group_name": item_group,
                        "poll_interval_sec": item_poll,
                        "enabled": item_enabled,
                        "now": now,
                    },
                )
                updated_row = connection.execute(
                    _GET_CHANNEL, {"channel_id": str(existing["channel_id"])}
                ).mappings().one()
                updated_count += 1
                results.append(
                    BulkChannelResult(
                        input=raw_input,
                        unique_id=uid,
                        status="updated",
                        channel=ChannelSummary.model_validate(updated_row),
                        error=None,
                    )
                )
                continue

            new_id = str(uuid4())
            connection.execute(
                text("""
                    INSERT INTO channels (
                        id, unique_id, display_name, priority, group_name,
                        enabled, poll_interval_sec, created_at, updated_at
                    )
                    VALUES (
                        :channel_id, :unique_id, :display_name, :priority, :group_name,
                        :enabled, :poll_interval_sec, :now, :now
                    )
                """),
                {
                    "channel_id": new_id,
                    "unique_id": uid,
                    "display_name": item_display,
                    "priority": item_priority,
                    "group_name": item_group,
                    "enabled": item_enabled,
                    "poll_interval_sec": item_poll,
                    "now": now,
                },
            )
            created_row = connection.execute(_GET_CHANNEL, {"channel_id": new_id}).mappings().one()
            created_count += 1
            results.append(
                BulkChannelResult(
                    input=raw_input,
                    unique_id=uid,
                    status="created",
                    channel=ChannelSummary.model_validate(created_row),
                    error=None,
                )
            )

    return BulkChannelsResponse(
        created_count=created_count,
        updated_count=updated_count,
        skipped_count=skipped_count,
        invalid_count=invalid_count,
        results=results,
    )


@router.patch("/{channel_id}")
def update_channel(channel_id: UUID, payload: ChannelUpdateRequest, resources: Resources) -> ChannelSummary:
    """Update ``enabled``, ``display_name``, ``priority``, ``group_name``, or ``poll_interval_sec``."""
    params: dict[str, object] = {"channel_id": str(channel_id)}
    assignments: list[str] = []
    if "enabled" in payload.model_fields_set and payload.enabled is not None:
        assignments.append("enabled = :enabled")
        params["enabled"] = payload.enabled
    if "display_name" in payload.model_fields_set:
        assignments.append("display_name = :display_name")
        params["display_name"] = payload.display_name
    if "priority" in payload.model_fields_set and payload.priority is not None:
        assignments.append("priority = :priority")
        params["priority"] = payload.priority
    if "group_name" in payload.model_fields_set:
        assignments.append("group_name = :group_name")
        params["group_name"] = payload.group_name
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
