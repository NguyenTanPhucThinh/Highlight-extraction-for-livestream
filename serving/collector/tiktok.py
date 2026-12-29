"""Self-contained TikTokLive v7+ resilience adapter for the live collector."""

from __future__ import annotations

import asyncio
import dataclasses
import importlib
import inspect
import json
import logging
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from serving.common.events import WsStatusLiteral

from .media_proxy import validate_live_url

logger = logging.getLogger(__name__)

StreamSource = Literal["live_core_sdk_data", "flv", "hls"]

_EVENT_CLASS_NAMES: dict[str, tuple[str, ...]] = {
    "comment": ("CommentEvent",),
    "like": ("LikeEvent",),
    "gift": ("GiftEvent",),
    "share": ("ShareEvent",),
    "follow": ("FollowEvent",),
    "join": ("JoinEvent",),
    "viewer": ("ViewerCountUpdateEvent", "RoomUserSeqEvent"),
    "shopping": ("LiveShoppingEvent", "OecLiveShoppingEvent"),
}


@dataclass(frozen=True)
class StreamCandidate:
    """One ordered, deduplicated stream URL candidate."""

    url: str
    source: StreamSource
    quality: str


class TikTokLiveError(RuntimeError):
    """Base error for TikTokLive adapter failures."""


class RateLimitBackoffError(TikTokLiveError):
    """The platform rate-limited this channel and asks for a backoff."""


class AgeRestrictedStreamError(TikTokLiveError):
    """The stream is age-restricted and cannot be captured."""


class DeviceBlockedError(TikTokLiveError):
    """The WebSocket rejected the device while media capture can continue."""


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _url_text(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    try:
        validate_live_url(text, allow_loopback=True)
    except ValueError:
        return None
    return text


def _walk_sdk_payload(node: Any, quality: str, found: list[tuple[str, str]]) -> None:
    if isinstance(node, Mapping):
        for key, value in node.items():
            key_text = str(key)
            if key_text in {"flv", "hls", "flv_pull_url", "hls_pull_url"} and isinstance(value, str):
                url = _url_text(value)
                if url:
                    found.append((quality or key_text, url))
                continue
            if key_text in {"stream_data", "streamData"} and isinstance(value, str):
                try:
                    decoded = json.loads(value)
                except (TypeError, ValueError):
                    continue
                _walk_sdk_payload(decoded, quality, found)
                continue
            if isinstance(value, (Mapping, list)):
                next_quality = quality
                if key_text not in {"data", "main", "pull_data", "pullData", "live_core_sdk_data"}:
                    next_quality = key_text
                _walk_sdk_payload(value, next_quality, found)
    elif isinstance(node, list):
        for item in node:
            _walk_sdk_payload(item, quality, found)


def _append_unique(
    candidates: list[StreamCandidate],
    seen: set[str],
    url: Any,
    source: StreamSource,
    quality: str,
) -> None:
    text = _url_text(url)
    if text is None or text in seen:
        return
    seen.add(text)
    candidates.append(StreamCandidate(url=text, source=source, quality=quality or "default"))


def extract_stream_candidates(room_info: Mapping[str, Any], *, allow_loopback: bool = False) -> list[StreamCandidate]:
    """Return deduplicated candidates ordered SDK -> FLV -> HLS."""
    if not isinstance(room_info, Mapping):
        return []
    stream_url = _mapping(room_info.get("stream_url") or room_info.get("streamUrl"))
    if not stream_url:
        return []

    candidates: list[StreamCandidate] = []
    seen: set[str] = set()

    sdk = _mapping(stream_url.get("live_core_sdk_data") or stream_url.get("liveCoreSdkData"))
    pull_data = _mapping(sdk.get("pull_data") or sdk.get("pullData"))
    stream_data = pull_data.get("stream_data") or pull_data.get("streamData") or sdk.get("stream_data")
    sdk_found: list[tuple[str, str]] = []
    if isinstance(stream_data, Mapping):
        _walk_sdk_payload(stream_data, "", sdk_found)
    elif isinstance(stream_data, str):
        try:
            decoded = json.loads(stream_data)
        except (TypeError, ValueError):
            decoded = None
        if decoded is not None:
            _walk_sdk_payload(decoded, "", sdk_found)
    for quality, url in sdk_found:
        _append_unique(candidates, seen, url, "live_core_sdk_data", quality)

    flv_map = stream_url.get("flv_pull_url") or stream_url.get("flvPullUrl") or stream_url.get("flv_pull_url_map")
    if isinstance(flv_map, Mapping):
        for quality, url in flv_map.items():
            _append_unique(candidates, seen, url, "flv", str(quality))
    else:
        _append_unique(candidates, seen, flv_map, "flv", "default")
    rtmp_map = stream_url.get("rtmp_pull_url_map") or stream_url.get("rtmpPullUrlMap")
    if isinstance(rtmp_map, Mapping):
        for quality, url in rtmp_map.items():
            _append_unique(candidates, seen, url, "flv", str(quality))
    rtmp_url = stream_url.get("rtmp_pull_url") or stream_url.get("rtmpPullUrl")
    _append_unique(candidates, seen, rtmp_url, "flv", "rtmp")

    hls_map = stream_url.get("hls_pull_url_map") or stream_url.get("hlsPullUrlMap")
    if isinstance(hls_map, Mapping):
        for quality, url in hls_map.items():
            _append_unique(candidates, seen, url, "hls", str(quality))
    hls_url = stream_url.get("hls_pull_url") or stream_url.get("hlsPullUrl")
    _append_unique(candidates, seen, hls_url, "hls", "default")

    accepted: list[StreamCandidate] = []
    for candidate in candidates:
        try:
            validate_live_url(candidate.url, allow_loopback=allow_loopback)
        except ValueError:
            continue
        accepted.append(candidate)
    return accepted


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


async def safe_teardown_client(client: Any) -> None:
    """Disconnect without closing the shared web client, then close web safely."""
    if client is None:
        return
    disconnect = getattr(client, "disconnect", None)
    if callable(disconnect):
        try:
            result = disconnect(close_client=False)
        except TypeError:
            try:
                result = disconnect()
            except Exception:
                result = None
        except Exception:
            result = None
        try:
            await _maybe_await(result)
        except Exception:
            pass
    web = getattr(client, "web", None)
    close = getattr(web, "close", None)
    if callable(close):
        try:
            await _maybe_await(close())
        except Exception:
            pass


def compute_backoff_sec(attempt: int, *, base_sec: float = 2.0, max_sec: float = 300.0) -> float:
    """Return bounded exponential backoff for a 1-based attempt count."""
    if isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 1:
        raise ValueError("attempt must be a positive integer")
    if not math.isfinite(base_sec) or base_sec <= 0:
        raise ValueError("base_sec must be finite and positive")
    if not math.isfinite(max_sec) or max_sec <= 0:
        raise ValueError("max_sec must be finite and positive")
    exponent = min(attempt - 1, 60)
    return float(min(max_sec, base_sec * (2**exponent)))


def _exception_signature(exc: BaseException) -> str:
    names = [type(exc).__name__, *(cls.__name__ for cls in type(exc).__mro__)]
    return " ".join([*names, str(exc)]).lower()


def is_rate_limit_error(exc: BaseException) -> bool:
    """Classify rate-limit exceptions by type name or message."""
    if isinstance(exc, RateLimitBackoffError):
        return True
    signature = _exception_signature(exc)
    compact = signature.replace("_", "").replace("-", "").replace(" ", "")
    return "ratelimit" in compact or "429" in signature or "too many requests" in signature


def is_age_restricted_error(exc: BaseException) -> bool:
    """Classify age-restricted stream exceptions by type name or message."""
    if isinstance(exc, AgeRestrictedStreamError):
        return True
    signature = _exception_signature(exc)
    compact = signature.replace("_", "").replace("-", "").replace(" ", "")
    return "agerestrict" in compact or "18+" in signature


def is_device_blocked_error(exc: BaseException) -> bool:
    """Classify DEVICE_BLOCKED WebSocket rejections by type name or message."""
    if isinstance(exc, DeviceBlockedError):
        return True
    signature = _exception_signature(exc)
    compact = signature.replace("_", "").replace("-", "").replace(" ", "")
    return "deviceblocked" in compact


def _to_plain_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    if hasattr(value, "model_dump"):
        dumped = value.model_dump()
        if isinstance(dumped, Mapping):
            return dict(dumped)
    if hasattr(value, "to_dict"):
        dumped = value.to_dict()
        if isinstance(dumped, Mapping):
            return dict(dumped)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return dataclasses.asdict(value)
    if hasattr(value, "__dict__"):
        return {key: item for key, item in vars(value).items() if not key.startswith("_")}
    return {"value": value}


def _event_kind_from_name(name: str) -> str:
    lowered = name.lower()
    if "shopping" in lowered or "oec" in lowered:
        return "shopping"
    if "comment" in lowered or "chat" in lowered:
        return "comment"
    if "like" in lowered:
        return "like"
    if "gift" in lowered:
        return "gift"
    if "share" in lowered:
        return "share"
    if "follow" in lowered:
        return "follow"
    if "join" in lowered or "member" in lowered:
        return "join"
    if "viewer" in lowered or "roomuserseq" in lowered or "userseq" in lowered:
        return "viewer"
    return ""


def _epoch_to_iso(value: Any) -> str | None:
    if isinstance(value, str) and value.isdecimal():
        value = int(value)
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)) and math.isfinite(value) and value > 0:
        if value > 10_000_000_000:
            value = value / 1000.0
        try:
            return datetime.fromtimestamp(value, UTC).isoformat().replace("+00:00", "Z")
        except (OverflowError, OSError, ValueError):
            return None
    return None


class TikTokLiveAdapter:
    """Connect to TikTokLive with v7+ listener, fallback, and teardown semantics."""

    def __init__(
        self,
        unique_id: str,
        *,
        sign_api_key: str = "",
        tiktok_sessionid: str = "",
        client_factory: Callable[..., Any] | None = None,
        event_classes: Mapping[str, type[Any]] | None = None,
    ) -> None:
        if not isinstance(unique_id, str) or not unique_id.strip():
            raise ValueError("unique_id must be a non-empty string")
        self.unique_id = unique_id.strip()
        self._sign_api_key = sign_api_key
        self._tiktok_sessionid = tiktok_sessionid
        self._client_factory = client_factory
        self._event_classes = dict(event_classes) if event_classes is not None else None

    def __repr__(self) -> str:
        return f"TikTokLiveAdapter(unique_id={self.unique_id!r})"

    def _redact(self, text: str) -> str:
        redacted = text
        for secret in (self._sign_api_key, self._tiktok_sessionid):
            if secret:
                redacted = redacted.replace(secret, "***")
        return redacted

    def _resolve_event_classes(self) -> dict[str, type[Any]]:
        if self._event_classes is not None:
            return dict(self._event_classes)
        resolved: dict[str, type[Any]] = {}
        try:
            events_module = importlib.import_module("TikTokLive.events")
        except ImportError:
            self._event_classes = resolved
            return resolved
        for kind, candidate_names in _EVENT_CLASS_NAMES.items():
            for candidate_name in candidate_names:
                event_cls = getattr(events_module, candidate_name, None)
                if isinstance(event_cls, type):
                    resolved[kind] = event_cls
                    break
        self._event_classes = resolved
        return resolved

    def _create_client(self) -> Any:
        if self._client_factory is not None:
            return self._client_factory(
                unique_id=self.unique_id,
                sign_api_key=self._sign_api_key,
                tiktok_sessionid=self._tiktok_sessionid,
            )
        from TikTokLive import TikTokLiveClient

        web_kwargs: dict[str, Any] = {}
        if self._sign_api_key:
            web_kwargs["signer_kwargs"] = {"sign_api_key": self._sign_api_key}
        client = TikTokLiveClient(unique_id=self.unique_id, web_kwargs=web_kwargs)
        if self._tiktok_sessionid:
            client.web.set_session(self._tiktok_sessionid, None)
        return client

    def register_listeners(
        self,
        client: Any,
        handlers: Mapping[str, Callable[..., Any]],
    ) -> list[str]:
        """Register handlers strictly through the v7 ``add_listener`` API."""
        event_classes = self._resolve_event_classes()
        registered: list[str] = []
        for kind, handler in handlers.items():
            event_cls = event_classes.get(kind)
            if event_cls is None:
                continue
            client.add_listener(event_cls, handler)
            registered.append(kind)
        return registered

    async def check_is_live(self) -> tuple[bool, str | None, dict[str, Any] | None]:
        """Check live status and return ``(is_live, room_id, room_info)``."""
        client = self._create_client()
        try:
            is_live_method = getattr(client, "is_live", None)
            try:
                is_live = await _maybe_await(is_live_method()) if callable(is_live_method) else bool(is_live_method)
                if not is_live:
                    return False, None, None
                room_info_raw = getattr(client, "room_info", None)
                if not room_info_raw:
                    fetch_room_info = getattr(getattr(client, "web", None), "fetch_room_info", None)
                    if callable(fetch_room_info):
                        room_info_raw = await _maybe_await(fetch_room_info(unique_id=self.unique_id.lstrip("@")))
                    else:
                        fetch_room_info = getattr(client, "fetch_room_info", None)
                        if callable(fetch_room_info):
                            room_info_raw = await _maybe_await(fetch_room_info())
            except Exception as exc:
                if is_rate_limit_error(exc):
                    raise RateLimitBackoffError(self._redact(str(exc) or "rate limited")) from exc
                if is_age_restricted_error(exc):
                    raise AgeRestrictedStreamError(self._redact(str(exc) or "age restricted")) from exc
                if is_device_blocked_error(exc):
                    raise DeviceBlockedError(self._redact(str(exc) or "DEVICE_BLOCKED")) from exc
                raise TikTokLiveError(self._redact(str(exc) or "TikTokLive is_live check failed")) from exc
            room_info = _to_plain_dict(room_info_raw) if room_info_raw is not None else None
            room_id = None
            if room_info is not None:
                room_id = room_info.get("id_str") or room_info.get("id") or room_info.get("room_id")
                room_id = room_id or room_info.get("roomId")
            if room_id is None:
                room_id = getattr(client, "room_id", None)
            return True, str(room_id) if room_id is not None else None, room_info
        finally:
            await safe_teardown_client(client)

    def _event_to_dict(self, event: Any, default_kind: str = "") -> dict[str, Any]:
        payload = _to_plain_dict(event)
        type_value = payload.get("type") or payload.get("event_type") or payload.get("event")
        if not isinstance(type_value, str) or not type_value.strip():
            kind = _event_kind_from_name(type(event).__name__) or default_kind
            if kind:
                payload["type"] = kind
        elif default_kind and not _event_kind_from_name(type_value):
            payload["type"] = default_kind
        common = _mapping(payload.get("common"))
        message_id = common.get("msgId") or common.get("msg_id")
        if message_id and not payload.get("msg_id"):
            payload["msg_id"] = str(message_id)
        if not payload.get("timestamp_iso"):
            for value in (
                common.get("createTime"),
                common.get("create_time"),
                payload.get("create_time"),
                payload.get("createTime"),
                payload.get("timestamp"),
            ):
                converted = _epoch_to_iso(value)
                if converted:
                    payload["timestamp_iso"] = converted
                    break
        if default_kind == "gift" and (gift := getattr(event, "gift", None)) is not None:
            payload["diamond_count"] = getattr(gift, "diamond_count", 0)
            payload["streakable"] = getattr(gift, "streakable", False)
            payload["streaking"] = getattr(event, "streaking", False)
        return payload

    async def run_ws_listener(
        self,
        *,
        room_id: str | None = None,
        on_event: Callable[[dict[str, Any]], Any],
        on_device_blocked: Callable[[str], Any] | None = None,
        on_disconnect: Callable[[], Any] | None = None,
    ) -> WsStatusLiteral:
        """Run the WebSocket listener, degrading cleanly on ``DEVICE_BLOCKED``."""
        client = self._create_client()
        try:
            handlers: dict[str, Callable[..., Any]] = {}
            for kind in _EVENT_CLASS_NAMES:

                async def _handler(event: Any, _kind: str = kind) -> None:
                    payload = self._event_to_dict(event, default_kind=_kind)
                    try:
                        result = on_event(payload)
                        await _maybe_await(result)
                    except Exception:
                        logger.warning("TikTokLive event handler failed for %s", _kind)

                handlers[kind] = _handler
            self.register_listeners(client, handlers)
            connect = getattr(client, "connect", None)
            start = getattr(client, "start", None)
            options = {"room_id": int(room_id)} if room_id and room_id.isdecimal() else {}
            try:
                if callable(start) and (self._client_factory is None or not callable(connect)):
                    task = await _maybe_await(start(**options))
                    if inspect.isawaitable(task):
                        await asyncio.shield(task)
                elif callable(connect):
                    await _maybe_await(connect(**options))
            except Exception as exc:
                if is_device_blocked_error(exc):
                    reason = self._redact(str(exc) or "DEVICE_BLOCKED")
                    logger.warning("TikTokLive WebSocket degraded: %s", reason)
                    if on_device_blocked is not None:
                        try:
                            await _maybe_await(on_device_blocked(reason))
                        except Exception:
                            pass
                    return "DEGRADED"
                if is_rate_limit_error(exc):
                    raise RateLimitBackoffError(self._redact(str(exc) or "rate limited")) from exc
                if is_age_restricted_error(exc):
                    raise AgeRestrictedStreamError(self._redact(str(exc) or "age restricted")) from exc
                logger.warning("TikTokLive WebSocket disconnected: %s", self._redact(str(exc)))
            if on_disconnect is not None:
                try:
                    await _maybe_await(on_disconnect())
                except Exception:
                    pass
            return "DISCONNECTED"
        finally:
            await safe_teardown_client(client)
