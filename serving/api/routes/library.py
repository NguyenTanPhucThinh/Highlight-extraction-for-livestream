"""3-level Shorts Library routes: Channels -> Sessions -> Clips search & filters."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Query
from sqlalchemy import text

from serving.api.deps import Resources
from serving.api.errors import ApiError
from serving.api.routes.sessions import parse_explanation_json
from serving.api.schemas import (
    ClipProductInfo,
    ClipReviewStatus,
    ClipVlmStatus,
    LibraryChannelSummary,
    LibraryClipItem,
    LibraryClipsPage,
    LibrarySessionSummary,
    LibrarySortOrder,
)

router = APIRouter(prefix="/api/v1/library", tags=["library"])


def _parse_utc_optional(value: Any) -> datetime | None:
    if value is None:
        return None
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _escape_like(term: str) -> str:
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


@router.get("/channels")
def list_library_channels(resources: Resources) -> list[LibraryChannelSummary]:
    """Return Level 1 channel folder summaries plus virtual ``unassigned`` bucket when present."""
    with resources.db_engine.connect() as connection:
        channel_rows = connection.execute(
            text("""
                SELECT c.id AS channel_id,
                       c.unique_id,
                       c.display_name,
                       c.priority,
                       c.group_name,
                       c.live_status,
                       (
                           SELECT COUNT(DISTINCT s.id)
                           FROM sessions s
                           JOIN clips cl ON cl.session_id = s.id
                           WHERE s.channel_id = c.id
                             AND cl.cut_status = 'READY'
                             AND cl.vlm_status = 'READY'
                       ) AS session_count,
                       (
                           SELECT COUNT(*)
                           FROM clips cl
                           JOIN sessions s ON s.id = cl.session_id
                           WHERE s.channel_id = c.id
                             AND cl.cut_status = 'READY'
                             AND cl.vlm_status = 'READY'
                       ) AS clip_count,
                       (
                           SELECT COUNT(*)
                           FROM clips cl
                           JOIN sessions s ON s.id = cl.session_id
                           WHERE s.channel_id = c.id
                             AND cl.cut_status = 'READY'
                             AND cl.vlm_status = 'READY'
                             AND cl.review_status = 'APPROVED'
                       ) AS approved_count,
                       (
                           SELECT s.id
                           FROM sessions s
                           WHERE s.channel_id = c.id
                             AND EXISTS (
                                 SELECT 1
                                 FROM clips cl
                                 WHERE cl.session_id = s.id
                                   AND cl.cut_status = 'READY'
                                   AND cl.vlm_status = 'READY'
                             )
                           ORDER BY s.started_at DESC, s.id DESC
                           LIMIT 1
                       ) AS latest_session_id,
                       (
                           SELECT s.started_at
                           FROM sessions s
                           WHERE s.channel_id = c.id
                             AND EXISTS (
                                 SELECT 1
                                 FROM clips cl
                                 WHERE cl.session_id = s.id
                                   AND cl.cut_status = 'READY'
                                   AND cl.vlm_status = 'READY'
                             )
                           ORDER BY s.started_at DESC, s.id DESC
                           LIMIT 1
                       ) AS latest_session_at
                FROM channels c
                WHERE EXISTS (
                    SELECT 1
                    FROM clips cl
                    JOIN sessions s ON s.id = cl.session_id
                    WHERE s.channel_id = c.id
                      AND cl.cut_status = 'READY'
                      AND cl.vlm_status = 'READY'
                )
            """),
        ).mappings().all()

        unassigned_row = connection.execute(
            text("""
                SELECT COUNT(*) AS session_count,
                       (
                           SELECT COUNT(*)
                           FROM clips cl
                           JOIN sessions s ON s.id = cl.session_id
                           WHERE s.channel_id IS NULL
                             AND cl.cut_status = 'READY'
                             AND cl.vlm_status = 'READY'
                       ) AS clip_count,
                       (
                           SELECT COUNT(*)
                           FROM clips cl
                           JOIN sessions s ON s.id = cl.session_id
                           WHERE s.channel_id IS NULL
                             AND cl.cut_status = 'READY'
                             AND cl.vlm_status = 'READY'
                             AND cl.review_status = 'APPROVED'
                       ) AS approved_count,
                       (
                           SELECT s.id
                           FROM sessions s
                           WHERE s.channel_id IS NULL
                             AND EXISTS (
                                 SELECT 1
                                 FROM clips cl
                                 WHERE cl.session_id = s.id
                                   AND cl.cut_status = 'READY'
                                   AND cl.vlm_status = 'READY'
                             )
                           ORDER BY s.started_at DESC, s.id DESC
                           LIMIT 1
                       ) AS latest_session_id,
                       (
                           SELECT s.started_at
                           FROM sessions s
                           WHERE s.channel_id IS NULL
                             AND EXISTS (
                                 SELECT 1
                                 FROM clips cl
                                 WHERE cl.session_id = s.id
                                   AND cl.cut_status = 'READY'
                                   AND cl.vlm_status = 'READY'
                             )
                           ORDER BY s.started_at DESC, s.id DESC
                           LIMIT 1
                       ) AS latest_session_at
                FROM sessions s
                WHERE s.channel_id IS NULL
                  AND EXISTS (
                      SELECT 1
                      FROM clips cl
                      WHERE cl.session_id = s.id
                        AND cl.cut_status = 'READY'
                        AND cl.vlm_status = 'READY'
                  )
            """),
        ).mappings().one()

    summaries: list[LibraryChannelSummary] = []
    for row in channel_rows:
        summaries.append(
            LibraryChannelSummary(
                channel_id=UUID(str(row["channel_id"])),
                unique_id=str(row["unique_id"]),
                display_name=row["display_name"],
                priority=row["priority"] or "normal",
                group_name=row["group_name"],
                live_status=row["live_status"] or "OFFLINE",
                session_count=int(row["session_count"] or 0),
                clip_count=int(row["clip_count"] or 0),
                approved_count=int(row["approved_count"] or 0),
                latest_session_id=UUID(str(row["latest_session_id"])) if row["latest_session_id"] else None,
                latest_session_at=_parse_utc_optional(row["latest_session_at"]),
            )
        )

    if int(unassigned_row["session_count"] or 0) > 0:
        summaries.append(
            LibraryChannelSummary(
                channel_id="unassigned",
                unique_id="unassigned",
                display_name="Uploaded & Unassigned",
                priority="normal",
                group_name=None,
                live_status="OFFLINE",
                session_count=int(unassigned_row["session_count"]),
                clip_count=int(unassigned_row["clip_count"] or 0),
                approved_count=int(unassigned_row["approved_count"] or 0),
                latest_session_id=(
                    UUID(str(unassigned_row["latest_session_id"]))
                    if unassigned_row["latest_session_id"]
                    else None
                ),
                latest_session_at=_parse_utc_optional(unassigned_row["latest_session_at"]),
            )
        )

    epoch = datetime.min.replace(tzinfo=UTC)
    summaries.sort(
        key=lambda item: (item.latest_session_at is not None, item.latest_session_at or epoch),
        reverse=True,
    )
    return summaries


@router.get("/channels/{channel_id}/sessions")
def list_channel_sessions(
    channel_id: str,
    resources: Resources,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[LibrarySessionSummary]:
    """Return Level 2 session summaries for a watched channel or ``unassigned``."""
    is_unassigned = channel_id == "unassigned"
    parsed_channel_id: str | None = None
    if not is_unassigned:
        try:
            parsed_channel_id = str(UUID(channel_id))
        except ValueError as exc:
            raise ApiError(
                422,
                "VALIDATION_ERROR",
                "channel_id must be a valid UUID or 'unassigned'.",
            ) from exc

    with resources.db_engine.connect() as connection:
        if not is_unassigned:
            exists = connection.execute(
                text("SELECT id FROM channels WHERE id = :channel_id"),
                {"channel_id": parsed_channel_id},
            ).first()
            if exists is None:
                raise ApiError(404, "CHANNEL_NOT_FOUND", "The channel does not exist.")

        where_clause = "s.channel_id IS NULL" if is_unassigned else "s.channel_id = :channel_id"
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if parsed_channel_id is not None:
            params["channel_id"] = parsed_channel_id

        rows = connection.execute(
            text(f"""
                WITH ranked_clips AS (
                    SELECT cl.id AS clip_id,
                           cl.session_id,
                           cl.cut_status,
                           cl.vlm_status,
                           cl.product_image_uri,
                           cl.product_name,
                           ROW_NUMBER() OVER (
                               PARTITION BY h.session_id
                               ORDER BY h.confidence DESC, h.start_sec ASC, h.id ASC
                           ) AS rank
                    FROM clips cl
                    JOIN highlights h ON h.id = cl.highlight_id
                )
                SELECT s.id AS session_id,
                       s.channel_id,
                       s.source_mode,
                       s.room_title,
                       s.status,
                       s.started_at,
                       s.duration_sec,
                       (
                           SELECT COUNT(*)
                           FROM clips cl
                           WHERE cl.session_id = s.id
                             AND cl.cut_status = 'READY'
                             AND cl.vlm_status = 'READY'
                       ) AS clip_count,
                       (
                           SELECT COUNT(*)
                           FROM clips cl
                           WHERE cl.session_id = s.id
                             AND cl.cut_status = 'READY'
                             AND cl.vlm_status = 'READY'
                             AND cl.review_status = 'APPROVED'
                       ) AS approved_count,
                       (
                           SELECT rc.clip_id
                           FROM ranked_clips rc
                           WHERE rc.session_id = s.id
                             AND rc.cut_status = 'READY'
                             AND rc.vlm_status = 'READY'
                             AND rc.product_image_uri IS NOT NULL
                           ORDER BY rc.rank ASC
                           LIMIT 1
                       ) AS cover_clip_id,
                       (
                           SELECT rc.product_name
                           FROM ranked_clips rc
                           WHERE rc.session_id = s.id
                             AND rc.cut_status = 'READY'
                             AND rc.vlm_status = 'READY'
                             AND rc.product_name IS NOT NULL
                           ORDER BY rc.rank ASC
                           LIMIT 1
                       ) AS top_product_name
                FROM sessions s
                WHERE {where_clause}
                  AND EXISTS (
                      SELECT 1
                      FROM clips cl
                      WHERE cl.session_id = s.id
                        AND cl.cut_status = 'READY'
                        AND cl.vlm_status = 'READY'
                  )
                ORDER BY s.started_at DESC, s.id DESC
                LIMIT :limit OFFSET :offset
            """),
            params,
        ).mappings().all()

    return [
        LibrarySessionSummary(
            session_id=UUID(str(row["session_id"])),
            channel_id=UUID(str(row["channel_id"])) if row["channel_id"] is not None else None,
            source_mode=row["source_mode"],
            room_title=row["room_title"],
            status=row["status"],
            started_at=_parse_utc_optional(row["started_at"]) or datetime.now(UTC),
            duration_sec=float(row["duration_sec"]) if row["duration_sec"] is not None else None,
            clip_count=int(row["clip_count"] or 0),
            approved_count=int(row["approved_count"] or 0),
            cover_thumbnail_url=(
                f"/api/v1/clips/{row['cover_clip_id']}/product-image"
                if row["cover_clip_id"] is not None
                else None
            ),
            top_product_name=row["top_product_name"],
        )
        for row in rows
    ]


@router.get("/clips")
def list_library_clips(
    resources: Resources,
    channel_id: str | None = None,
    session_id: UUID | None = None,
    q: str | None = None,
    review_status: ClipReviewStatus | None = None,
    vlm_status: ClipVlmStatus | None = None,
    highlight_type: str | None = None,
    min_confidence: Annotated[float | None, Query(ge=0.0, le=1.0)] = None,
    date_from: datetime | None = None,
    date_to: datetime | None = None,
    sort: LibrarySortOrder = "newest",
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> LibraryClipsPage:
    """Search, filter, sort, and paginate clips across all channels and sessions."""
    dialect = resources.db_engine.dialect.name
    clauses: list[str] = ["cl.cut_status = 'READY'", "cl.vlm_status = 'READY'"]
    params: dict[str, Any] = {"limit": limit, "offset": offset}

    if channel_id is not None:
        if channel_id == "unassigned":
            clauses.append("s.channel_id IS NULL")
        else:
            try:
                params["channel_id"] = str(UUID(channel_id))
            except ValueError as exc:
                raise ApiError(
                    422,
                    "VALIDATION_ERROR",
                    "channel_id must be a valid UUID or 'unassigned'.",
                ) from exc
            clauses.append("s.channel_id = :channel_id")

    if session_id is not None:
        params["session_id"] = str(session_id)
        clauses.append("cl.session_id = :session_id")

    if review_status is not None:
        params["review_status"] = review_status
        clauses.append("cl.review_status = :review_status")

    if vlm_status is not None:
        params["vlm_status"] = vlm_status
        clauses.append("cl.vlm_status = :vlm_status")

    if highlight_type is not None and highlight_type.strip():
        params["highlight_type"] = highlight_type.strip()
        if dialect == "postgresql":
            clauses.append("cl.explanation_json->>'highlight_type' = :highlight_type")
        else:
            clauses.append("json_extract(cl.explanation_json, '$.highlight_type') = :highlight_type")

    if min_confidence is not None:
        params["min_confidence"] = float(min_confidence)
        clauses.append("rh.confidence >= :min_confidence")

    if date_from is not None:
        dt_from = date_from.astimezone(UTC) if date_from.tzinfo else date_from.replace(tzinfo=UTC)
        if dialect == "postgresql":
            params["date_from"] = dt_from
            clauses.append("cl.created_at >= :date_from")
        else:
            params["date_from"] = dt_from.isoformat()
            clauses.append("julianday(cl.created_at) >= julianday(:date_from)")

    if date_to is not None:
        dt_to = date_to.astimezone(UTC) if date_to.tzinfo else date_to.replace(tzinfo=UTC)
        if dialect == "postgresql":
            params["date_to"] = dt_to
            clauses.append("cl.created_at <= :date_to")
        else:
            params["date_to"] = dt_to.isoformat()
            clauses.append("julianday(cl.created_at) <= julianday(:date_to)")

    if q is not None and q.strip():
        escaped = _escape_like(q.strip())
        if dialect == "postgresql":
            params["q_like"] = f"%{escaped}%"
            clauses.append(
                "("
                "COALESCE(cl.product_name, '') ILIKE :q_like ESCAPE '\\' OR "
                "COALESCE(cl.promo_text, '') ILIKE :q_like ESCAPE '\\' OR "
                "COALESCE(cl.explanation_json->>'summary', '') ILIKE :q_like ESCAPE '\\' OR "
                "COALESCE(cl.explanation_json->>'special_reason', '') ILIKE :q_like ESCAPE '\\' OR "
                "COALESCE(c.unique_id, '') ILIKE :q_like ESCAPE '\\'"
                ")"
            )
        else:
            params["q_like"] = f"%{escaped.lower()}%"
            clauses.append(
                "("
                "LOWER(COALESCE(cl.product_name, '')) LIKE :q_like ESCAPE '\\' OR "
                "LOWER(COALESCE(cl.promo_text, '')) LIKE :q_like ESCAPE '\\' OR "
                "LOWER(COALESCE(json_extract(cl.explanation_json, '$.summary'), '')) "
                "LIKE :q_like ESCAPE '\\' OR "
                "LOWER(COALESCE(json_extract(cl.explanation_json, '$.special_reason'), '')) "
                "LIKE :q_like ESCAPE '\\' OR "
                "LOWER(COALESCE(c.unique_id, '')) LIKE :q_like ESCAPE '\\'"
                ")"
            )

    where_sql = " AND ".join(clauses)
    if sort == "confidence":
        order_sql = "rh.confidence DESC, cl.created_at DESC, cl.id DESC"
    elif sort == "duration":
        order_sql = "COALESCE(cl.duration_sec, rh.end_sec - rh.start_sec) DESC, cl.id DESC"
    elif sort == "rank":
        order_sql = "rh.rank ASC, cl.created_at DESC, cl.id DESC"
    else:
        order_sql = (
            "julianday(cl.created_at) DESC, cl.created_at DESC, cl.id DESC"
            if dialect == "sqlite"
            else "cl.created_at DESC, cl.id DESC"
        )

    cte = """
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
        )
    """

    count_sql = text(f"""
        {cte}
        SELECT COUNT(*)
        FROM clips cl
        JOIN ranked_highlights rh ON rh.highlight_id = cl.highlight_id
        JOIN sessions s ON s.id = cl.session_id
        LEFT JOIN channels c ON c.id = s.channel_id
        WHERE {where_sql}
    """)

    items_sql = text(f"""
        {cte}
        SELECT cl.id AS clip_id,
               cl.highlight_id,
               cl.session_id,
               s.channel_id,
               c.unique_id,
               rh.rank,
               COALESCE(cl.actual_start_sec, rh.start_sec) AS start_sec,
               COALESCE(cl.actual_end_sec, rh.end_sec) AS end_sec,
               COALESCE(cl.duration_sec, rh.end_sec - rh.start_sec) AS duration_sec,
               rh.confidence,
               rh.expansion_mode,
               cl.cut_status,
               cl.vlm_status,
               cl.review_status,
               cl.review_note,
               cl.reviewed_at,
               cl.product_name,
               cl.price_text,
               cl.promo_text,
               cl.product_confidence,
               cl.best_frame_index,
               cl.product_image_uri,
               cl.explanation_json,
               cl.created_at
        FROM clips cl
        JOIN ranked_highlights rh ON rh.highlight_id = cl.highlight_id
        JOIN sessions s ON s.id = cl.session_id
        LEFT JOIN channels c ON c.id = s.channel_id
        WHERE {where_sql}
        ORDER BY {order_sql}
        LIMIT :limit OFFSET :offset
    """)

    with resources.db_engine.connect() as connection:
        total = int(connection.execute(count_sql, params).scalar_one())
        rows = connection.execute(items_sql, params).mappings().all()

    items: list[LibraryClipItem] = []
    for row in rows:
        clip_id_str = str(row["clip_id"])
        cut_status = str(row["cut_status"])
        vlm_status = str(row["vlm_status"])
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
        items.append(
            LibraryClipItem(
                clip_id=UUID(clip_id_str),
                highlight_id=UUID(str(row["highlight_id"])),
                session_id=UUID(str(row["session_id"])),
                channel_id=UUID(str(row["channel_id"])) if row["channel_id"] is not None else None,
                unique_id=row["unique_id"],
                rank=int(row["rank"]),
                start_sec=float(row["start_sec"]),
                end_sec=float(row["end_sec"]),
                duration_sec=float(row["duration_sec"]) if row["duration_sec"] is not None else None,
                confidence=float(row["confidence"]),
                expansion_mode=row["expansion_mode"],
                cut_status=row["cut_status"],
                vlm_status=row["vlm_status"],
                review_status=row["review_status"] or "UNREVIEWED",
                review_note=row["review_note"],
                reviewed_at=_parse_utc_optional(row["reviewed_at"]),
                stream_url=stream_url,
                download_url=download_url,
                product=product,
                explanation=parse_explanation_json(row["explanation_json"]),
                created_at=_parse_utc_optional(row["created_at"]) or datetime.now(UTC),
            )
        )

    return LibraryClipsPage(items=items, total=total, limit=limit, offset=offset)
