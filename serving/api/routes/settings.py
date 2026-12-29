"""Runtime collector configuration routes backed by ``system_settings``."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter
from sqlalchemy import text

from serving.api.deps import Resources
from serving.api.errors import ApiError
from serving.api.schemas import CollectorSettingsResponse, CollectorSettingsUpdateRequest

router = APIRouter(prefix="/api/v1/settings", tags=["settings"])

_COLLECTOR_SETTING_KEY = "collector.max_concurrent_recordings"


def _parse_cap(raw: Any) -> int | None:
    parsed = raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except ValueError:
            return None
    if isinstance(parsed, dict):
        parsed = parsed.get("max_concurrent_recordings")
    if isinstance(parsed, bool) or not isinstance(parsed, int) or not (1 <= parsed <= 64):
        return None
    return parsed


@router.get("/collector")
def get_collector_settings(resources: Resources) -> CollectorSettingsResponse:
    """Return effective collector concurrency cap from ``system_settings`` or env default."""
    with resources.db_engine.connect() as connection:
        row = connection.execute(
            text("SELECT value_json, updated_at FROM system_settings WHERE key = :key"),
            {"key": _COLLECTOR_SETTING_KEY},
        ).mappings().one_or_none()
    if row is not None:
        parsed = _parse_cap(row["value_json"])
        if parsed is not None:
            return CollectorSettingsResponse(
                max_concurrent_recordings=parsed,
                source="database",
                updated_at=row["updated_at"],
            )
    return CollectorSettingsResponse(
        max_concurrent_recordings=resources.settings.collector_max_concurrent_channels,
        source="env_default",
        updated_at=None,
    )


@router.patch("/collector")
def update_collector_settings(
    payload: CollectorSettingsUpdateRequest,
    resources: Resources,
) -> CollectorSettingsResponse:
    """Persist runtime ``collector.max_concurrent_recordings`` override (1..64)."""
    value = payload.max_concurrent_recordings
    if isinstance(value, bool) or not isinstance(value, int) or not (1 <= value <= 64):
        raise ApiError(
            422,
            "INVALID_SETTING_VALUE",
            "max_concurrent_recordings must be an integer between 1 and 64.",
        )

    now = datetime.now(UTC)
    encoded = json.dumps(value)
    with resources.db_engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.execute(
                text("""
                    INSERT INTO system_settings (key, value_json, updated_at)
                    VALUES (:key, CAST(:val AS jsonb), :now)
                    ON CONFLICT (key) DO UPDATE
                    SET value_json = EXCLUDED.value_json,
                        updated_at = EXCLUDED.updated_at
                """),
                {"key": _COLLECTOR_SETTING_KEY, "val": encoded, "now": now},
            )
        else:
            connection.execute(
                text("""
                    INSERT INTO system_settings (key, value_json, updated_at)
                    VALUES (:key, :val, :now)
                    ON CONFLICT (key) DO UPDATE
                    SET value_json = EXCLUDED.value_json,
                        updated_at = EXCLUDED.updated_at
                """),
                {"key": _COLLECTOR_SETTING_KEY, "val": encoded, "now": now.isoformat()},
            )

    return CollectorSettingsResponse(
        max_concurrent_recordings=value,
        source="database",
        updated_at=now,
    )
