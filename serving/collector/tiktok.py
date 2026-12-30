"""Self-contained TikTokLive v7+ resilience adapter for the live collector."""

from __future__ import annotations

import asyncio
import dataclasses
import enum
import importlib
import inspect
import json
import logging
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from .media_proxy import validate_live_url

logger = logging.getLogger(__name__)

StreamSource = Literal["live_core_sdk_data", "flv", "hls"]
WsListenerResult = Literal["CONNECTED", "DEGRADED", "REPLAY", "DISCONNECTED", "LIVE_ENDED"]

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

_LIFECYCLE_EVENT_CLASS_NAMES: dict[str, tuple[str, ...]] = {
    "live_end": ("LiveEndEvent",),
    "control": ("ControlEvent",),
    "connect": ("ConnectEvent",),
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
    """Classify DEVICE_BLOCKED / WebcastBlockedError WebSocket rejections by type name or message."""
    if isinstance(exc, DeviceBlockedError):
        return True
    signature = _exception_signature(exc)
    compact = signature.replace("_", "").replace("-", "").replace(" ", "")
    return "deviceblocked" in compact or "webcastblocked" in compact


def _safe_plain_value(value: Any, *, _depth: int = 0) -> Any:
    if _depth > 5 or value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, bytes):
        return None
    if isinstance(value, enum.Enum):
        return value.name
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {str(k): _safe_plain_value(v, _depth=_depth + 1) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_safe_plain_value(item, _depth=_depth + 1) for item in value]
    if hasattr(value, "model_dump"):
        try:
            dumped = value.model_dump()
            if isinstance(dumped, Mapping):
                return {str(k): _safe_plain_value(v, _depth=_depth + 1) for k, v in dumped.items()}
        except Exception:
            pass
    if hasattr(value, "to_dict"):
        try:
            dumped = value.to_dict()
            if isinstance(dumped, Mapping):
                return {str(k): _safe_plain_value(v, _depth=_depth + 1) for k, v in dumped.items()}
        except Exception:
            pass
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        out: dict[str, Any] = {}
        for field in dataclasses.fields(value):
            if field.name.startswith("_"):
                continue
            try:
                out[field.name] = _safe_plain_value(getattr(value, field.name, None), _depth=_depth + 1)
            except Exception:
                continue
        return out
    if hasattr(value, "__dict__"):
        out = {}
        for key, item in vars(value).items():
            if key.startswith("_"):
                continue
            try:
                out[str(key)] = _safe_plain_value(item, _depth=_depth + 1)
            except Exception:
                continue
        return out
    return str(value)


def _to_plain_dict(value: Any) -> dict[str, Any]:
    converted = _safe_plain_value(value)
    if isinstance(converted, Mapping):
        return dict(converted)
    return {"value": converted}


def _is_live_end_control_event(event: Any) -> bool:
    """Return True when a TikTokLive ControlEvent indicates the stream ended."""
    action = getattr(event, "action", None)
    if action is None:
        action = getattr(event, "control_action", None)
    if action is None:
        return False
    if isinstance(action, enum.Enum):
        if action.value == 3:
            return True
        text = str(action.name).strip().upper()
    else:
        enum_value = getattr(action, "value", None)
        if isinstance(enum_value, int) and not isinstance(enum_value, bool) and enum_value == 3:
            return True
        enum_name = getattr(action, "name", None)
        if isinstance(enum_name, str) and enum_name.strip():
            text = enum_name.strip().upper()
        elif isinstance(action, int) and not isinstance(action, bool):
            return action == 3
        else:
            text = str(action).strip().upper()
            if text == "3":
                return True
    if "PAUSE" in text or "RESUME" in text or "SUSPEND" in text:
        return False
    return (
        "FINISH" in text
        or "STREAM_ENDED" in text
        or "LIVE_END" in text
        or text in {"END", "ENDED"}
        or text.endswith("_END")
        or text.endswith("_ENDED")
    )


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
        for kind, candidate_names in (*_EVENT_CLASS_NAMES.items(), *_LIFECYCLE_EVENT_CLASS_NAMES.items()):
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
            clean_uid = self.unique_id.lstrip("@")
            resolved_room_id: Any = None
            try:
                is_live = await _maybe_await(is_live_method()) if callable(is_live_method) else bool(is_live_method)
                if not is_live:
                    return False, None, None
                web = getattr(client, "web", None)
                resolved_room_id = getattr(client, "room_id", None)
                if not resolved_room_id and web is not None:
                    fetch_room_id_api = getattr(web, "fetch_room_id_from_api", None)
                    if callable(fetch_room_id_api):
                        try:
                            resolved_room_id = await _maybe_await(fetch_room_id_api(clean_uid))
                        except Exception:
                            resolved_room_id = None
                    if not resolved_room_id:
                        fetch_room_id_html = getattr(web, "fetch_room_id_from_html", None)
                        if callable(fetch_room_id_html):
                            try:
                                resolved_room_id = await _maybe_await(fetch_room_id_html(clean_uid))
                            except Exception:
                                resolved_room_id = None
                room_info_raw = getattr(client, "room_info", None)
                if not room_info_raw:
                    fetch_room_info = getattr(web, "fetch_room_info", None)
                    if callable(fetch_room_info):
                        if resolved_room_id is not None and str(resolved_room_id).isdecimal():
                            room_info_raw = await _maybe_await(fetch_room_info(room_id=int(str(resolved_room_id))))
                        else:
                            room_info_raw = await _maybe_await(fetch_room_info(unique_id=clean_uid))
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
                room_id = getattr(client, "room_id", None) or resolved_room_id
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

        def _safe_attr(obj: Any, name: str, default: Any = None) -> Any:
            try:
                val = getattr(obj, name, default)
                return default if val is None else val
            except Exception:
                return default

        common_obj = _safe_attr(event, "common")
        common = _mapping(payload.get("common"))
        message_id = (
            common.get("msgId")
            or common.get("msg_id")
            or _safe_attr(common_obj, "msg_id")
            or _safe_attr(common_obj, "msgId")
        )
        if message_id and not payload.get("msg_id"):
            payload["msg_id"] = str(message_id)
        if not payload.get("timestamp_iso"):
            for value in (
                common.get("createTime"),
                common.get("create_time"),
                _safe_attr(common_obj, "create_time"),
                _safe_attr(common_obj, "createTime"),
                payload.get("create_time"),
                payload.get("createTime"),
                payload.get("timestamp"),
            ):
                converted = _epoch_to_iso(value)
                if converted:
                    payload["timestamp_iso"] = converted
                    break
        if not payload.get("timestamp_iso"):
            payload["timestamp_iso"] = datetime.now(UTC).isoformat().replace("+00:00", "Z")

        if default_kind == "comment":
            comment_text = _safe_attr(event, "comment") or _safe_attr(event, "content")
            if comment_text is not None and not payload.get("comment"):
                payload["comment"] = str(comment_text)
        elif default_kind == "like":
            like_count = _safe_attr(event, "count")
            if like_count is None:
                like_count = _safe_attr(event, "like_count")
            if like_count is not None and not isinstance(like_count, bool):
                payload["count"] = int(like_count)
        elif default_kind == "viewer":
            viewer_count = _safe_attr(event, "m_total")
            if viewer_count is None:
                viewer_count = _safe_attr(event, "total")
            if viewer_count is None:
                viewer_count = _safe_attr(event, "viewer_count")
            if viewer_count is not None and not isinstance(viewer_count, bool):
                payload["viewer_count"] = int(viewer_count)
        elif default_kind == "gift":
            gift = _safe_attr(event, "gift")
            if gift is not None:
                payload["diamond_count"] = _safe_attr(gift, "diamond_count", 0)
                payload["streakable"] = bool(_safe_attr(gift, "streakable", False))
                payload["streaking"] = bool(_safe_attr(event, "streaking", False))
            repeat_count = _safe_attr(event, "repeat_count")
            if repeat_count is not None and not isinstance(repeat_count, bool):
                payload["repeat_count"] = int(repeat_count)
            repeat_end = _safe_attr(event, "repeat_end")
            if repeat_end is not None and not isinstance(repeat_end, bool):
                payload["repeat_end"] = int(repeat_end)
        return payload

    async def run_ws_listener(
        self,
        *,
        room_id: str | None = None,
        on_event: Callable[[dict[str, Any]], Any],
        on_device_blocked: Callable[[str], Any] | None = None,
        on_disconnect: Callable[[], Any] | None = None,
        on_live_end: Callable[[], Any] | None = None,
        on_connect: Callable[[], Any] | None = None,
    ) -> WsListenerResult:
        """Run the WebSocket listener, distinguishing host live-end from transient disconnects."""
        client = self._create_client()
        connected_notified = False
        live_ended = False
        live_end_notified = False
        disconnected = False
        ws_task: Any = None

        async def _notify_connect() -> None:
            nonlocal connected_notified
            if connected_notified or on_connect is None:
                return
            connected_notified = True
            try:
                await _maybe_await(on_connect())
            except Exception:
                pass

        async def _disconnect_client() -> None:
            nonlocal disconnected
            if disconnected:
                return
            disconnected = True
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

        async def _handle_live_end() -> None:
            nonlocal live_ended, live_end_notified
            live_ended = True
            if not live_end_notified:
                live_end_notified = True
                if on_live_end is not None:
                    try:
                        await _maybe_await(on_live_end())
                    except Exception:
                        pass
            if ws_task is not None:
                await _disconnect_client()

        try:
            handlers: dict[str, Callable[..., Any]] = {}
            for kind in _EVENT_CLASS_NAMES:

                async def _handler(event: Any, _kind: str = kind) -> None:
                    try:
                        await _notify_connect()
                        payload = self._event_to_dict(event, default_kind=_kind)
                        result = on_event(payload)
                        await _maybe_await(result)
                    except Exception:
                        logger.warning("TikTokLive event handler failed for %s", _kind)

                handlers[kind] = _handler

            async def _on_connect_event(_event: Any) -> None:
                await _notify_connect()

            async def _on_live_end_event(_event: Any) -> None:
                await _handle_live_end()

            async def _on_control_event(event: Any) -> None:
                if _is_live_end_control_event(event):
                    await _handle_live_end()

            handlers["connect"] = _on_connect_event
            handlers["live_end"] = _on_live_end_event
            handlers["control"] = _on_control_event
            self.register_listeners(client, handlers)
            connect = getattr(client, "connect", None)
            start = getattr(client, "start", None)
            options: dict[str, Any] = {"room_id": int(room_id)} if room_id and room_id.isdecimal() else {}
            try:
                if callable(start) and (self._client_factory is None or not callable(connect)):
                    start_options = dict(options)
                    if "room_id" in start_options:
                        try:
                            sig = inspect.signature(start)
                            accepts_var_kw = any(
                                p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                            )
                            if accepts_var_kw or "fetch_room_info" in sig.parameters:
                                start_options["fetch_room_info"] = False
                            if accepts_var_kw or "fetch_live_check" in sig.parameters:
                                start_options["fetch_live_check"] = False
                        except (TypeError, ValueError):
                            pass
                    task = await _maybe_await(start(**start_options))
                    if inspect.isawaitable(task):
                        ws_task = task
                        await _notify_connect()
                        try:
                            await asyncio.shield(task)
                        except asyncio.CancelledError:
                            current = asyncio.current_task()
                            if live_ended and (current is None or not current.cancelling()):
                                return "LIVE_ENDED"
                            raise
                elif callable(connect):
                    await _maybe_await(connect(**options))
            except Exception as exc:
                if live_ended:
                    return "LIVE_ENDED"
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
            if live_ended:
                return "LIVE_ENDED"
            if on_disconnect is not None:
                try:
                    await _maybe_await(on_disconnect())
                except Exception:
                    pass
            return "DISCONNECTED"
        finally:
            if disconnected:
                web = getattr(client, "web", None)
                close = getattr(web, "close", None)
                if callable(close):
                    try:
                        await _maybe_await(close())
                    except Exception:
                        pass
            else:
                await safe_teardown_client(client)
