"""Clock synchronization, event deduplication, shopping snapshots, and anonymous 5s counts."""

from __future__ import annotations

import math
import unicodedata
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from serving.common.events import ActiveShoppingSnapshot, Frame5sSummary, WsStatusLiteral
from serving.common.storage import frame_entry_name

SALES_KEYWORDS: tuple[str, ...] = (
    "chốt",
    "chot",
    "đơn",
    "don",
    "giá",
    "gia",
    "bao nhiêu",
    "freeship",
    "ship",
    "mua",
    "sale",
    "giảm",
    "mã",
    "order",
    "thanh toán",
)


def parse_iso_utc(value: str | datetime) -> datetime:
    """Parse an ISO-8601 timestamp or datetime into an aware UTC datetime."""
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("timestamp must be a non-empty ISO-8601 string")
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"invalid ISO-8601 timestamp: {value!r}") from exc
    else:
        raise ValueError("timestamp must be an ISO-8601 string or datetime")
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def compute_synced_sec(
    timestamp_iso: str | datetime,
    recording_started_at: str | datetime,
) -> float:
    """Return event time relative to the locked recording start, ignoring drifted elapsed_sec."""
    return (parse_iso_utc(timestamp_iso) - parse_iso_utc(recording_started_at)).total_seconds()


def count_sales_keywords(text: str) -> int:
    """Count sales-intent keyword occurrences in a normalized comment string."""
    if not isinstance(text, str) or not text:
        return 0
    normalized = unicodedata.normalize("NFC", text).lower()
    return sum(normalized.count(keyword) for keyword in SALES_KEYWORDS)


def _text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return str(value)


def _first_text(*values: Any) -> str:
    for value in values:
        if value is None:
            continue
        text = _text(value).strip()
        if text:
            return text
    return ""


def _as_mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _as_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return int(value)
    if isinstance(value, str):
        text = value.strip()
        if text:
            try:
                return int(float(text))
            except ValueError:
                return default
    return default


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y"}
    return False


def _event_kind(event: Mapping[str, Any]) -> str:
    """Normalize both compact replay names and TikTokLive class names into a kind."""
    raw_type = event.get("type") or event.get("event_type") or event.get("event")
    if isinstance(raw_type, str):
        normalized = raw_type.strip().lower().replace("-", "_").replace(" ", "_")
        if "shopping" in normalized or "oec" in normalized or "product" in normalized:
            return "shopping"
        if "comment" in normalized or "chat" in normalized:
            return "comment"
        if "like" in normalized:
            return "like"
        if "gift" in normalized:
            return "gift"
        if "share" in normalized:
            return "share"
        if "follow" in normalized:
            return "follow"
        if "join" in normalized or "member" in normalized:
            return "join"
        if "viewer" in normalized or "user_seq" in normalized or "room_user" in normalized:
            return "viewer"

    data = _as_mapping(event.get("data"))
    raw = _as_mapping(event.get("raw"))
    if "productSnapShot" in raw or "oecLiveShoppingMessageV2" in raw or "product_id" in data:
        return "shopping"
    if "comment" in data or "content" in data:
        return "comment"
    if "diamond_count" in data or "diamondCount" in data or "gift_id" in data:
        return "gift"
    if "viewer_count" in data or "total_viewers" in data or "totalViewers" in data:
        return "viewer"
    return ""


def extract_active_shopping_snapshot(
    event: Mapping[str, Any],
    synced_sec: float,
) -> ActiveShoppingSnapshot | None:
    """Extract the latest pinned product from snake_case or camelCase TikTok shapes."""
    if not isinstance(event, Mapping) or _event_kind(event) != "shopping":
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
    if isinstance(synced_sec, bool) or not isinstance(synced_sec, (int, float)) or not math.isfinite(synced_sec):
        return None
    return ActiveShoppingSnapshot(
        product_id=product_id,
        title=title,
        price_text=price_text,
        pinned_at_sec=max(0.0, float(synced_sec)),
    )


def compute_segment_frame_indices(
    actual_start_sec: float,
    actual_end_sec: float,
    *,
    frame_sec: int = 5,
    segment_index: int = 0,
    is_final_segment: bool = False,
) -> list[int]:
    """Return gapless frame indices whose midpoint falls inside the segment."""
    if not math.isfinite(actual_start_sec) or not math.isfinite(actual_end_sec):
        raise ValueError("segment bounds must be finite")
    if actual_end_sec <= actual_start_sec:
        raise ValueError("actual_end_sec must exceed actual_start_sec")
    if isinstance(frame_sec, bool) or not isinstance(frame_sec, int) or frame_sec <= 0:
        raise ValueError("frame_sec must be a positive integer")
    if isinstance(segment_index, bool) or not isinstance(segment_index, int) or segment_index < 0:
        raise ValueError("segment_index must be a non-negative integer")
    del is_final_segment

    first_candidate = max(0, math.floor(actual_start_sec / frame_sec) - 1)
    last_candidate = max(first_candidate, math.ceil(actual_end_sec / frame_sec) + 1)
    indices: list[int] = []
    for index in range(first_candidate, last_candidate + 1):
        midpoint = (index + 0.5) * frame_sec
        if actual_start_sec <= midpoint < actual_end_sec:
            indices.append(index)
    return indices


def _extract_msg_id(event: Mapping[str, Any]) -> str | None:
    value = _first_text(event.get("msg_id"), event.get("msgId"), event.get("message_id"), event.get("id"))
    return value or None


def _extract_comment_text(event: Mapping[str, Any]) -> str:
    data = _as_mapping(event.get("data"))
    return _first_text(
        data.get("comment"),
        data.get("content"),
        data.get("text"),
        event.get("comment"),
        event.get("content"),
    )


def _extract_like_count(event: Mapping[str, Any]) -> int:
    data = _as_mapping(event.get("data"))
    for source in (data, event):
        for key in ("count", "likes", "like_count", "likeCount"):
            if key in source and source[key] is not None:
                return max(0, _as_int(source[key], 0))
    return 1


def _extract_gift_diamonds(event: Mapping[str, Any]) -> int:
    data = _as_mapping(event.get("data"))
    diamond_count = 0
    repeat_count = 1
    for source in (data, event):
        for key in ("diamond_count", "diamondCount", "diamonds"):
            if key in source and source[key] is not None:
                diamond_count = max(0, _as_int(source[key], 0))
                break
        for key in ("repeat_count", "repeatCount"):
            if key in source and source[key] is not None:
                repeat_count = max(1, _as_int(source[key], 1))
                break
    return diamond_count * repeat_count


def _should_skip_gift(event: Mapping[str, Any]) -> bool:
    data = _as_mapping(event.get("data"))
    streakable = False
    streaking = False
    repeat_end = 0
    for source in (data, event):
        if "streakable" in source:
            streakable = _as_bool(source.get("streakable"))
        if "streaking" in source:
            streaking = _as_bool(source.get("streaking"))
        if "repeat_end" in source:
            repeat_end = _as_int(source.get("repeat_end"), 0)
        if "repeatEnd" in source:
            repeat_end = _as_int(source.get("repeatEnd"), 0)
    return streakable and streaking and not repeat_end


def _extract_viewer_count(event: Mapping[str, Any]) -> int | None:
    data = _as_mapping(event.get("data"))
    for source in (data, event):
        for key in ("viewer_count", "viewerCount", "total_viewers", "totalViewers", "total", "count"):
            if key in source and source[key] is not None:
                return max(0, _as_int(source[key], 0))
    return None


class EventSynchronizer:
    """Track clock-aligned events, deduplicate msg_ids, and aggregate anonymous 5s counts."""

    def __init__(
        self,
        recording_started_at: str | datetime,
        *,
        frame_sec: int = 5,
        max_seen_msg_ids: int = 50_000,
    ) -> None:
        if isinstance(frame_sec, bool) or not isinstance(frame_sec, int) or frame_sec <= 0:
            raise ValueError("frame_sec must be a positive integer")
        if isinstance(max_seen_msg_ids, bool) or not isinstance(max_seen_msg_ids, int) or max_seen_msg_ids < 1:
            raise ValueError("max_seen_msg_ids must be a positive integer")
        self._recording_started_at = parse_iso_utc(recording_started_at)
        self._frame_sec = frame_sec
        self._max_seen_msg_ids = max_seen_msg_ids
        self._seen_msg_ids: OrderedDict[str, None] = OrderedDict()
        self._active_shopping_snapshot: ActiveShoppingSnapshot | None = None
        self._last_viewer_count = 0

    @property
    def active_shopping_snapshot(self) -> ActiveShoppingSnapshot | None:
        return self._active_shopping_snapshot

    @property
    def last_viewer_count(self) -> int:
        return self._last_viewer_count

    def _remember_msg_id(self, msg_id: str) -> bool:
        if msg_id in self._seen_msg_ids:
            return False
        self._seen_msg_ids[msg_id] = None
        while len(self._seen_msg_ids) > self._max_seen_msg_ids:
            self._seen_msg_ids.popitem(last=False)
        return True

    def _event_synced_sec(self, event: Mapping[str, Any]) -> float | None:
        timestamp = event.get("timestamp_iso") or event.get("timestampIso")
        if timestamp is not None and timestamp != "":
            try:
                return compute_synced_sec(timestamp, self._recording_started_at)
            except (TypeError, ValueError):
                return None
        elapsed = event.get("elapsed_sec")
        if elapsed is not None and not isinstance(elapsed, bool):
            try:
                value = float(elapsed)
            except (TypeError, ValueError):
                return None
            return value if math.isfinite(value) else None
        return None

    def ingest_event(self, raw_event: Mapping[str, Any]) -> dict[str, Any] | None:
        """Deduplicate, clock-align, and update session-level state for one event."""
        if not isinstance(raw_event, Mapping):
            raise ValueError("raw_event must be a mapping")
        event = dict(raw_event)
        msg_id = _extract_msg_id(event)
        if msg_id is not None and not self._remember_msg_id(msg_id):
            return None
        synced_sec = self._event_synced_sec(event)
        event["synced_sec"] = synced_sec
        if synced_sec is not None:
            kind = _event_kind(event)
            if kind == "viewer":
                count = _extract_viewer_count(event)
                if count is not None:
                    self._last_viewer_count = count
            elif kind == "shopping":
                snapshot = extract_active_shopping_snapshot(event, synced_sec)
                if snapshot is not None and (
                    self._active_shopping_snapshot is None
                    or snapshot.pinned_at_sec >= self._active_shopping_snapshot.pinned_at_sec
                ):
                    self._active_shopping_snapshot = snapshot
        return event

    def build_segment_frames(
        self,
        segment_index: int,
        actual_start_sec: float,
        actual_end_sec: float,
        raw_events: Sequence[Mapping[str, Any]],
        *,
        ws_status: WsStatusLiteral,
        has_chat_enabled: bool = True,
        is_final_segment: bool = False,
    ) -> tuple[list[Frame5sSummary], ActiveShoppingSnapshot | None, list[dict[str, Any]]]:
        """Aggregate one segment's events into anonymous 5-second frame counters."""
        frame_indices = compute_segment_frame_indices(
            actual_start_sec,
            actual_end_sec,
            frame_sec=self._frame_sec,
            segment_index=segment_index,
            is_final_segment=is_final_segment,
        )
        chat_enabled = bool(has_chat_enabled) and ws_status != "DEGRADED"
        frames = [
            Frame5sSummary(
                frame_index=index,
                frame_entry=frame_entry_name(index),
                has_chat=chat_enabled,
            )
            for index in frame_indices
        ]
        by_index = {frame.frame_index: frame for frame in frames}

        ordered_events: list[tuple[bool, float, int, Mapping[str, Any]]] = []
        for position, raw_event in enumerate(raw_events):
            if not isinstance(raw_event, Mapping):
                continue
            synced_sec = self._event_synced_sec(raw_event)
            ordered_events.append(
                (synced_sec is None, synced_sec if synced_sec is not None else 0.0, position, raw_event)
            )
        ordered_events.sort(key=lambda item: (item[0], item[1], item[2]))

        base_viewer_count = self._last_viewer_count
        viewer_updates: list[tuple[float, int]] = []
        synced_events: list[dict[str, Any]] = []
        for _, _, _, raw_event in ordered_events:
            processed = self.ingest_event(raw_event)
            if processed is None:
                continue
            synced_events.append(processed)
            synced_sec = processed.get("synced_sec")
            if synced_sec is None:
                continue
            kind = _event_kind(processed)
            if kind == "viewer":
                count = _extract_viewer_count(processed)
                if count is not None and synced_sec < actual_end_sec:
                    viewer_updates.append((synced_sec, count))
            if synced_sec < 0 or synced_sec >= actual_end_sec:
                continue
            frame = by_index.get(int(math.floor(synced_sec / self._frame_sec)))
            if frame is None:
                continue
            if kind == "comment":
                frame.comments_count += 1
                frame.sales_keywords_count += count_sales_keywords(_extract_comment_text(processed))
            elif kind == "like":
                frame.likes_count += _extract_like_count(processed)
            elif kind == "gift":
                if not _should_skip_gift(processed):
                    frame.gift_diamonds += _extract_gift_diamonds(processed)
            elif kind == "share":
                frame.shares_count += 1
            elif kind == "follow":
                frame.follows_count += 1
            elif kind == "join":
                frame.joins_count += 1
            elif kind == "shopping":
                frame.shopping_events_count += 1

        for frame in frames:
            frame_end = (frame.frame_index + 1) * self._frame_sec
            latest = base_viewer_count
            for sec, count in viewer_updates:
                if sec < frame_end:
                    latest = count
            frame.viewer_count = latest

        return frames, self._active_shopping_snapshot, synced_events
