"""Transcript and shopping snapshot context assembly for post-clip VLM enrichment."""

from __future__ import annotations

import json
import logging
import math
import re
from collections.abc import Mapping, Sequence
from typing import Any

from botocore.exceptions import ClientError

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


def load_clip_transcript(
    s3_client: Any,
    features_uri: str,
    start_sec: float,
    end_sec: float,
    *,
    session_id: str | None = None,
) -> str:
    """Load and deduplicate filtered STT transcript lines overlapping ``[start_sec, end_sec)``."""
    del session_id
    if end_sec <= start_sec:
        return ""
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
    return " ".join(item[3] for item in entries)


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
