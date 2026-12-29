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


TimedEvent = tuple[float | None, Mapping[str, Any]]


def normalize_event(event: Mapping[str, Any], started_at: datetime) -> TimedEvent:
    """Read the authoritative timestamp once, retaining untimed rows for JSONL only."""
    timestamp = event.get("timestamp_iso") or event.get("timestampIso")
    try:
        offset = (parse_iso_utc(timestamp) - started_at).total_seconds()
    except (TypeError, ValueError):
        offset = None
    return offset, event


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


def segment_event_horizon(start: float, end: float, frame_sec: int, *, final: bool) -> float:
    """Return the exclusive event deadline for the TS and the last frame it owns."""
    indices = compute_segment_frame_indices(start, end, frame_sec=frame_sec)
    return max(end, (indices[-1] + 1) * frame_sec) if indices and not final else end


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
        self._viewer_state_sec = -math.inf
        self._logged_until = -math.inf
        self._next_frame = 0
        self._pending_logs: list[tuple[float, dict[str, Any]]] = []
        self._pending_frames: dict[int, Frame5sSummary] = {}
        self._viewer_updates: dict[int, tuple[float, int]] = {}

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

    def ingest_event(self, raw_event: Mapping[str, Any]) -> dict[str, Any] | None:
        """Deduplicate, clock-align, and update session-level state for one event."""
        if not isinstance(raw_event, Mapping):
            raise ValueError("raw_event must be a mapping")
        offset, event = normalize_event(raw_event, self._recording_started_at)
        processed = self._deduplicate(offset, event)
        if processed is not None and offset is not None:
            self._update_shopping(processed, offset)
            if _event_kind(processed) == "viewer":
                self._update_viewer(offset, _extract_viewer_count(processed))
        return processed

    def _deduplicate(self, offset: float | None, raw_event: Mapping[str, Any]) -> dict[str, Any] | None:
        event = dict(raw_event)
        msg_id = _extract_msg_id(event)
        if msg_id is not None and not self._remember_msg_id(msg_id):
            return None
        event["synced_sec"] = offset
        return event

    def _update_shopping(self, event: Mapping[str, Any], offset: float) -> None:
        snapshot = extract_active_shopping_snapshot(event, offset)
        if snapshot is not None and (
            self._active_shopping_snapshot is None
            or snapshot.pinned_at_sec >= self._active_shopping_snapshot.pinned_at_sec
        ):
            self._active_shopping_snapshot = snapshot

    def _update_viewer(self, offset: float, count: int | None) -> None:
        if count is not None and offset >= self._viewer_state_sec:
            self._last_viewer_count = count
            self._viewer_state_sec = offset

    def _count_event(self, offset: float, event: Mapping[str, Any]) -> None:
        kind = _event_kind(event)
        index = math.floor(offset / self._frame_sec)
        if kind == "viewer":
            count = _extract_viewer_count(event)
            if count is not None:
                if index < self._next_frame:
                    self._update_viewer(offset, count)
                elif index not in self._viewer_updates or offset >= self._viewer_updates[index][0]:
                    self._viewer_updates[index] = (offset, count)
        if index < self._next_frame or kind not in {"comment", "like", "gift", "share", "follow", "join", "shopping"}:
            return
        frame = self._pending_frames.get(index)
        if frame is None:
            frame = self._pending_frames[index] = Frame5sSummary(frame_index=index, frame_entry=frame_entry_name(index))
        if kind == "comment":
            frame.comments_count += 1
            frame.sales_keywords_count += count_sales_keywords(_extract_comment_text(event))
        elif kind == "like":
            frame.likes_count += _extract_like_count(event)
        elif kind == "gift" and not _should_skip_gift(event):
            frame.gift_diamonds += _extract_gift_diamonds(event)
        elif kind == "share":
            frame.shares_count += 1
        elif kind == "follow":
            frame.follows_count += 1
        elif kind == "join":
            frame.joins_count += 1
        elif kind == "shopping":
            frame.shopping_events_count += 1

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
        timed_events: Sequence[TimedEvent] | None = None,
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
        if timed_events is None:
            timed_events = sorted(
                (normalize_event(event, self._recording_started_at) for event in raw_events),
                key=lambda item: math.inf if item[0] is None else item[0],
            )
        for offset, raw_event in timed_events:
            if (processed := self._deduplicate(offset, raw_event)) is None:
                continue
            if offset is not None:
                self._count_event(offset, processed)
            self._pending_logs.append((self._logged_until if offset is None else offset, processed))

        synced_events: list[dict[str, Any]] = []
        future_logs: list[tuple[float, dict[str, Any]]] = []
        for offset, processed in self._pending_logs:
            if offset >= actual_end_sec:
                future_logs.append((offset, processed))
            elif offset >= self._logged_until:
                synced_events.append(processed)
                if processed["synced_sec"] is not None:
                    self._update_shopping(processed, offset)
        self._pending_logs = future_logs
        self._logged_until = actual_end_sec

        frames: list[Frame5sSummary] = []
        for index in frame_indices:
            counts = self._pending_frames.pop(index, None)
            frame = counts if chat_enabled and counts is not None else Frame5sSummary(
                frame_index=index, frame_entry=frame_entry_name(index),
            )
            if viewer_update := self._viewer_updates.pop(index, None):
                self._update_viewer(*viewer_update)
            frame.has_chat = chat_enabled
            frame.viewer_count = self._last_viewer_count if chat_enabled else 0
            self._next_frame = index + 1
            frames.append(frame)
        return frames, self._active_shopping_snapshot, synced_events
