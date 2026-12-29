"""Google Cloud Speech-to-Text REST adapter with optional Google authentication."""

from base64 import b64encode
from collections.abc import Callable
from threading import Lock
from time import perf_counter

import httpx

from ..contracts import (
    STTConfigurationError,
    STTError,
    STTRequest,
    STTResponse,
    STTRetryableError,
    TranscriptWord,
    post_json,
)
from ..grouping import group_words_into_segments, require_chunk_duration


def _token_provider(credentials_path: str) -> Callable[[], str]:
    try:
        from google.auth import load_credentials_from_file
        from google.auth.exceptions import GoogleAuthError, TransportError
        from google.auth.transport.requests import Request

        credentials, _ = load_credentials_from_file(credentials_path, scopes=[
            "https://www.googleapis.com/auth/cloud-platform",
        ])
    except ImportError:
        raise STTConfigurationError("Google STT requires google-auth[requests]", provider="google") from None
    except (GoogleAuthError, OSError, ValueError):
        raise STTConfigurationError("Google STT credentials could not be loaded", provider="google") from None

    lock = Lock()

    def get_token() -> str:
        with lock:
            try:
                if not credentials.valid:
                    credentials.refresh(Request())
            except TransportError:
                raise STTRetryableError("Google STT credential refresh timed out", provider="google") from None
            except GoogleAuthError:
                raise STTConfigurationError(
                    "Google STT credentials could not be refreshed", provider="google",
                ) from None
            if not credentials.token:
                raise STTConfigurationError("Google STT credentials did not provide a token", provider="google")
            return credentials.token

    return get_token


class GoogleSTTProvider:
    """Transcribe Vietnamese short audio with word time offsets via Google Cloud STT."""

    name = "google"

    def __init__(
        self, credentials_path: str, *, timeout_sec: float = 60.0, client: httpx.Client | None = None,
        transport: httpx.BaseTransport | None = None, token_provider: Callable[[], str] | None = None,
    ) -> None:
        if not credentials_path.strip():
            raise STTConfigurationError("GOOGLE_APPLICATION_CREDENTIALS is required", provider=self.name)
        self._token_provider = token_provider or _token_provider(credentials_path)
        self._timeout_sec = timeout_sec
        self._client = client or httpx.Client(transport=transport)

    def transcribe(self, request: STTRequest) -> STTResponse:
        """Convert Google duration strings to chunk-local seconds."""
        started = perf_counter()
        duration = require_chunk_duration(request.audio_bytes, self.name)
        payload = post_json(
            self._client, "https://speech.googleapis.com/v1/speech:recognize", self.name, timeout=self._timeout_sec,
            headers={"Authorization": f"Bearer {self._token_provider()}"},
            json={"config": {"languageCode": "vi-VN" if request.language == "vi" else request.language,
                             "enableWordTimeOffsets": True,
                             "enableAutomaticPunctuation": True, "enableWordConfidence": True},
                  "audio": {"content": b64encode(request.audio_bytes).decode("ascii")}},
        )
        try:
            words = []
            for result in payload.get("results", []):
                alternatives = result.get("alternatives", [])
                if alternatives:
                    words.extend(TranscriptWord(
                        start_sec=float(word["startTime"].removesuffix("s")),
                        end_sec=float(word["endTime"].removesuffix("s")),
                        text=word["word"], confidence=word.get("confidence"),
                    ) for word in alternatives[0].get("words", []))
            segments = group_words_into_segments(words, duration=duration)
        except (KeyError, TypeError, ValueError, AttributeError):
            raise STTError("google returned invalid timestamps", provider=self.name) from None
        return STTResponse(provider=self.name, language="vi-VN" if request.language == "vi" else request.language,
                           latency_ms=int((perf_counter() - started) * 1000),
                           segments=segments)
