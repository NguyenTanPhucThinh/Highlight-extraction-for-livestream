"""Deepgram prerecorded audio adapter."""

from time import perf_counter
from typing import Any

import httpx

from ..contracts import (
    STTConfigurationError,
    STTError,
    STTRequest,
    STTResponse,
    TranscriptSegment,
    TranscriptWord,
    post_json,
)
from ..grouping import group_words_into_segments, normalize_segments, require_chunk_duration


def _words(items: list[dict[str, Any]]) -> list[TranscriptWord]:
    return [TranscriptWord(
        start_sec=item["start"], end_sec=item["end"], text=item.get("punctuated_word") or item["word"],
        confidence=item.get("confidence"),
    ) for item in items]


class DeepgramSTTProvider:
    """Transcribe Vietnamese audio using Deepgram."""

    name = "deepgram"

    def __init__(
        self, api_key: str, *, model: str = "nova-3", timeout_sec: float = 60.0,
        client: httpx.Client | None = None, transport: httpx.BaseTransport | None = None,
    ) -> None:
        if not api_key.strip():
            raise STTConfigurationError("DEEPGRAM_API_KEY is required", provider=self.name)
        self._api_key = api_key
        self._model = model.strip() or "nova-3"
        self._timeout_sec = timeout_sec
        self._client = client or httpx.Client(transport=transport)

    def transcribe(self, request: STTRequest) -> STTResponse:
        """Prefer utterance timings, falling back to sentence-grouped word timings."""
        started = perf_counter()
        duration = require_chunk_duration(request.audio_bytes, self.name)
        payload = post_json(
            self._client, "https://api.deepgram.com/v1/listen", self.name, timeout=self._timeout_sec,
            params={"model": self._model, "language": request.language, "punctuate": "true", "utterances": "true",
                    "smart_format": "true"},
            headers={"Authorization": f"Token {self._api_key}", "Content-Type": request.mime_type},
            content=request.audio_bytes,
        )
        try:
            results = payload["results"]
            utterances = results.get("utterances")
            if utterances:
                segments = normalize_segments([TranscriptSegment(
                    start_sec=item["start"], end_sec=item["end"], text=item["transcript"],
                    confidence=item.get("confidence"), words=_words(item.get("words", [])),
                ) for item in utterances], duration=duration)
            else:
                channels = results.get("channels") or []
                alternatives = (channels[0].get("alternatives") or []) if channels else []
                words = _words(alternatives[0].get("words", [])) if alternatives else []
                segments = group_words_into_segments(words, duration=duration)
        except (KeyError, TypeError, ValueError, AttributeError):
            raise STTError("deepgram returned invalid timestamps", provider=self.name) from None
        return STTResponse(provider=self.name, language=request.language,
                           latency_ms=int((perf_counter() - started) * 1000),
                           segments=segments)
