"""Transcript and shopping snapshot context assembly for post-clip VLM enrichment."""

from __future__ import annotations

import json
import logging
import math
import re
from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from typing import Any

from botocore.exceptions import ClientError
from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import SQLAlchemyError

from serving.common.events import ActiveShoppingSnapshot
from serving.common.storage import parse_s3_uri

logger = logging.getLogger(__name__)

_SEGMENTS_JSONL_RE = re.compile(r"(?:^|/)segments_(\d+)\.jsonl$")


def _is_not_found(exc: ClientError) -> bool:
    code = exc.response.get("Error", {}).get("Code")
    status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in {"404", "NoSuchKey", "NotFound"} or status == 404


def _list_segment_jsonl_keys(s3_client: Any, bucket: str, prefix: str) -> list[str]:
    matched: list[tuple[int, str]] = []
    token: str | None = None
    while True:
        kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if token is not None:
            kwargs["ContinuationToken"] = token
        resp = s3_client.list_objects_v2(**kwargs)
        for item in resp.get("Contents", []):
            key = item.get("Key")
            if not isinstance(key, str):
                continue
            match = _SEGMENTS_JSONL_RE.search(key)
            if match is not None:
                matched.append((int(match.group(1)), key))
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
        if not token:
            break
    matched.sort(key=lambda pair: pair[0])
    return [key for _, key in matched]


def load_clip_transcript_segments(
    s3_client: Any,
    features_uri: str,
    start_sec: float,
    end_sec: float,
    *,
    session_id: str | None = None,
) -> list[dict[str, Any]]:
    """Load, deduplicate, and sort filtered STT segments overlapping ``[start_sec, end_sec)``."""
    del session_id
    if end_sec <= start_sec:
        return []
    bucket, raw_prefix = parse_s3_uri(features_uri)
    prefix = raw_prefix.rstrip("/") + "/"
    keys = _list_segment_jsonl_keys(s3_client, bucket, prefix)

    entries: list[tuple[float, float, int, str]] = []
    seen_keys: set[tuple[float, float, str]] = set()
    order = 0
    for key in keys:
        try:
            body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
        except ClientError as exc:
            if _is_not_found(exc):
                continue
            raise
        for line in body.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            try:
                record = json.loads(stripped)
            except ValueError:
                continue
            if not isinstance(record, Mapping):
                continue
            text_val = str(record.get("text") or "").strip()
            if not text_val:
                continue
            try:
                seg_start = float(record["start_sec"])
                seg_end = float(record["end_sec"])
            except (KeyError, TypeError, ValueError):
                continue
            if not (math.isfinite(seg_start) and math.isfinite(seg_end)):
                continue
            if seg_end <= start_sec or seg_start >= end_sec:
                continue
            dedup_key = (round(seg_start, 3), round(seg_end, 3), text_val)
            if dedup_key in seen_keys:
                continue
            seen_keys.add(dedup_key)
            entries.append((seg_start, seg_end, order, text_val))
            order += 1

    entries.sort(key=lambda item: (item[0], item[1], item[2]))
    return [
        {"start_sec": float(seg_start), "end_sec": float(seg_end), "text": text_val}
        for seg_start, seg_end, _order, text_val in entries
    ]


def load_clip_transcript(
    s3_client: Any,
    features_uri: str,
    start_sec: float,
    end_sec: float,
    *,
    session_id: str | None = None,
) -> str:
    """Load and join deduplicated STT transcript lines overlapping ``[start_sec, end_sec)``."""
    segments = load_clip_transcript_segments(
        s3_client,
        features_uri,
        start_sec,
        end_sec,
        session_id=session_id,
    )
    return " ".join(seg["text"] for seg in segments)


@contextmanager
def _db_connection(db: Engine | Connection):
    if isinstance(db, Connection):
        yield db
    else:
        with db.connect() as conn:
            yield conn


def load_clip_interaction_stats(
    db: Engine | Connection,
    *,
    session_id: str,
    start_sec: float,
    end_sec: float,
) -> dict[str, Any] | None:
    """Aggregate 5-second engagement metrics overlapping ``[start_sec, end_sec)``."""
    if end_sec <= start_sec:
        return None
    query = text("""
        SELECT frame_index, start_sec, end_sec,
               comments_count, sales_keywords_count, likes_count, gift_diamonds,
               shares_count, follows_count, joins_count, viewer_count,
               shopping_events_count, model2_score
        FROM timeline_frames_5s
        WHERE session_id = :session_id
          AND end_sec > :start_sec
          AND start_sec < :end_sec
        ORDER BY frame_index ASC
    """)
    try:
        with _db_connection(db) as conn:
            rows = conn.execute(
                query,
                {"session_id": session_id, "start_sec": float(start_sec), "end_sec": float(end_sec)},
            ).mappings().all()
    except SQLAlchemyError:
        return None
    if not rows:
        return None

    sum_fields = (
        "comments_count",
        "sales_keywords_count",
        "likes_count",
        "gift_diamonds",
        "shares_count",
        "follows_count",
        "joins_count",
        "shopping_events_count",
    )
    totals = {field: sum(int(row[field] or 0) for row in rows) for field in sum_fields}
    peak_viewer_count = max(int(row["viewer_count"] or 0) for row in rows)
    scored_rows = [row for row in rows if row["model2_score"] is not None]
    peak_model2_score = max((float(row["model2_score"]) for row in scored_rows), default=None)

    def _peak_rank(row: Mapping[str, Any]) -> tuple[float, int, int, int]:
        score = float(row["model2_score"]) if row["model2_score"] is not None else float("-inf")
        activity = int(row["comments_count"] or 0) + int(row["sales_keywords_count"] or 0)
        viewers = int(row["viewer_count"] or 0)
        return (score, activity, viewers, -int(row["frame_index"]))

    peak_row = max(rows, key=_peak_rank)
    peak_start = float(peak_row["start_sec"])
    peak_end = float(peak_row["end_sec"])
    return {
        "frame_count": len(rows),
        **totals,
        "peak_viewer_count": peak_viewer_count,
        "peak_model2_score": peak_model2_score,
        "peak_frame_index": int(peak_row["frame_index"]),
        "peak_timestamp_sec": (peak_start + peak_end) / 2.0,
    }


def load_clip_boundary_context(
    db: Engine | Connection,
    *,
    highlight_id: str,
) -> dict[str, Any] | None:
    """Load seed and expansion boundary metadata for ``highlight_id``."""
    query = text("""
        SELECT h.start_sec, h.end_sec, h.confidence, h.expansion_mode, h.head_version,
               hs.seed_frame, hs.seed_sec, hs.run_start_frame, hs.run_end_frame
        FROM highlights h
        LEFT JOIN highlight_seeds hs ON hs.id = h.source_seed_id
        WHERE h.id = :highlight_id
    """)
    try:
        with _db_connection(db) as conn:
            row = conn.execute(query, {"highlight_id": highlight_id}).mappings().one_or_none()
    except SQLAlchemyError:
        return None
    if row is None:
        return None
    return {
        "seed_frame": int(row["seed_frame"]) if row["seed_frame"] is not None else None,
        "seed_sec": float(row["seed_sec"]) if row["seed_sec"] is not None else None,
        "run_start_frame": int(row["run_start_frame"]) if row["run_start_frame"] is not None else None,
        "run_end_frame": int(row["run_end_frame"]) if row["run_end_frame"] is not None else None,
        "confidence": float(row["confidence"]),
        "expansion_mode": str(row["expansion_mode"]),
        "head_version": str(row["head_version"]),
        "start_sec": float(row["start_sec"]),
        "end_sec": float(row["end_sec"]),
    }


def _as_mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _first_text(*values: Any) -> str:
    for value in values:
        if value is None:
            continue
        text = str(value).strip()
        if text:
            return text
    return ""


def _is_shopping_event(event: Mapping[str, Any]) -> bool:
    raw_type = event.get("type") or event.get("event_type") or event.get("event")
    if isinstance(raw_type, str):
        normalized = raw_type.strip().lower().replace("-", "_").replace(" ", "_")
        if "shopping" in normalized or "oec" in normalized or "product" in normalized:
            return True
        if normalized in {"chat", "comment", "like", "gift", "share", "follow", "join", "viewer"}:
            return False
    data = _as_mapping(event.get("data"))
    raw = _as_mapping(event.get("raw"))
    return bool(
        "productSnapShot" in raw
        or "oecLiveShoppingMessageV2" in raw
        or "product_id" in data
        or "productId" in data
    )


def _extract_shopping_record(event: Mapping[str, Any], start_sec: float, end_sec: float) -> dict[str, object] | None:
    if not _is_shopping_event(event):
        return None
    raw_ts = event.get("synced_sec")
    if raw_ts is None:
        raw_ts = event.get("elapsed_sec")
    if raw_ts is None:
        raw_ts = event.get("pinned_at_sec")
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    try:
        ev_sec = float(raw_ts)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(ev_sec) or not (start_sec <= ev_sec < end_sec):
        return None

    data = _as_mapping(event.get("data"))
    raw = _as_mapping(event.get("raw")) or event
    product_snapshot = _as_mapping(
        raw.get("productSnapShot") or raw.get("product_snapshot") or raw.get("product_snap_shot")
    )
    price_info = _as_mapping(product_snapshot.get("priceInfo") or product_snapshot.get("price_info"))
    v2 = _as_mapping(raw.get("oecLiveShoppingMessageV2") or raw.get("oec_live_shopping_message_v2"))
    commerce = _as_mapping(v2.get("commerceInfo") or v2.get("commerce_info"))
    pop_card = _as_mapping(commerce.get("popCardInfo") or commerce.get("pop_card_info"))

    product_id = _first_text(
        data.get("product_id"),
        data.get("productId"),
        data.get("id"),
        product_snapshot.get("productId"),
        product_snapshot.get("product_id"),
        pop_card.get("popProductId"),
        pop_card.get("pop_product_id"),
        raw.get("product_id"),
        raw.get("productId"),
        event.get("product_id"),
        event.get("productId"),
    )
    if not product_id:
        return None

    title = _first_text(
        data.get("title"),
        product_snapshot.get("title"),
        pop_card.get("title"),
        raw.get("title"),
        event.get("title"),
    )
    price_text = _first_text(
        data.get("price_text"),
        data.get("priceText"),
        _as_mapping(data.get("price_info")).get("priceText"),
        _as_mapping(data.get("priceInfo")).get("priceText"),
        price_info.get("priceText"),
        price_info.get("price_text"),
        product_snapshot.get("priceText"),
        product_snapshot.get("price_text"),
        pop_card.get("priceText"),
        pop_card.get("price_text"),
        raw.get("price_text"),
        event.get("price_text"),
    )
    return {
        "product_id": product_id,
        "title": title,
        "price_text": price_text,
        "pinned_at_sec": max(0.0, ev_sec),
    }


def load_clip_shopping_snapshots(
    s3_client: Any,
    *,
    active_shopping_snapshot_at_start: ActiveShoppingSnapshot | None,
    events_jsonl_uris: Sequence[str],
    start_sec: float,
    end_sec: float,
) -> list[dict[str, object]]:
    """Merge pre-window ``active_shopping_snapshot_at_start`` with in-clip shopping events."""
    merged: list[dict[str, object]] = []
    seen: set[tuple[str, str, str]] = set()

    def _append(item: dict[str, object]) -> None:
        key = (str(item.get("product_id", "")), str(item.get("title", "")), str(item.get("price_text", "")))
        if key not in seen:
            seen.add(key)
            merged.append(item)

    if active_shopping_snapshot_at_start is not None:
        _append(active_shopping_snapshot_at_start.model_dump(mode="python"))

    for uri in events_jsonl_uris:
        bucket, key = parse_s3_uri(uri)
        try:
            body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
        except ClientError as exc:
            if _is_not_found(exc):
                logger.warning("Skipping missing events jsonl %s", uri)
                continue
            raise
        for line in body.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            try:
                record = json.loads(stripped)
            except ValueError:
                continue
            if not isinstance(record, Mapping):
                continue
            snap = _extract_shopping_record(record, start_sec, end_sec)
            if snap is not None:
                _append(snap)

    return merged
