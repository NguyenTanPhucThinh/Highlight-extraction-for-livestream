"""Timestamped speech contracts and errors shared by the adapters."""

from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from math import isfinite
from typing import Any

import httpx

from serving.common.stt import STTProvider, STTRequest, STTResponse, TranscriptSegment, TranscriptWord

__all__ = [
    "STTConfigurationError", "STTError", "STTProvider", "STTRequest", "STTResponse", "STTRetryableError",
    "TranscriptSegment", "TranscriptWord",
]


class STTError(Exception):
    """A permanent transcription failure unless marked retryable."""

    def __init__(self, message: str, *, provider: str | None = None, status_code: int | None = None) -> None:
        super().__init__(message)
        self.provider = provider
        self.status_code = status_code


class STTRetryableError(STTError):
    """A transient failure with an optional provider-supplied delay."""

    def __init__(
        self, message: str, *, provider: str | None = None, status_code: int | None = None,
        retry_after_sec: float | None = None,
    ) -> None:
        super().__init__(message, provider=provider, status_code=status_code)
        self.retry_after_sec = retry_after_sec


class STTConfigurationError(STTError):
    """The configured provider is missing required credentials or settings."""


def _retry_after(header: str | None) -> float | None:
    if header is None:
        return None
    try:
        seconds = float(header)
    except ValueError:
        try:
            date = parsedate_to_datetime(header)
            seconds = (date - datetime.now(UTC)).total_seconds()
        except (ValueError, TypeError, OverflowError):
            return None
    return max(0.0, seconds) if isfinite(seconds) else None


def post_json(client: httpx.Client, url: str, provider: str, **kwargs: Any) -> dict[str, Any]:
    """Translate HTTP failures without exposing request headers or response bodies."""
    try:
        response = client.post(url, **kwargs)
    except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError):
        raise STTRetryableError(f"{provider} connection failed", provider=provider) from None
    except httpx.RequestError:
        raise STTError(f"{provider} request failed", provider=provider) from None
    if response.status_code in {429, 502, 503, 504}:
        raise STTRetryableError(
            f"{provider} temporarily unavailable", provider=provider, status_code=response.status_code,
            retry_after_sec=_retry_after(response.headers.get("retry-after")),
        )
    if not response.is_success:
        raise STTError(f"{provider} rejected transcription", provider=provider, status_code=response.status_code)
    try:
        payload = response.json()
    except ValueError:
        raise STTError(f"{provider} returned invalid JSON", provider=provider) from None
    if not isinstance(payload, dict):
        raise STTError(f"{provider} returned an invalid response", provider=provider)
    return payload
