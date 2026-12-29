"""Azure AI Speech fast transcription adapter."""

import json
import re
from time import perf_counter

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
from ..grouping import normalize_segments, require_chunk_duration


class AzureSTTProvider:
    """Transcribe Vietnamese audio with detailed phrase and word timestamps."""

    name = "azure"

    def __init__(
        self, speech_key: str, region: str, *, timeout_sec: float = 60.0, client: httpx.Client | None = None,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        if not speech_key.strip() or not re.fullmatch(r"[a-z0-9-]+", region):
            raise STTConfigurationError("AZURE_SPEECH_KEY and a valid AZURE_SPEECH_REGION are required",
                                        provider=self.name)
        self._speech_key = speech_key
        self._url = f"https://{region}.api.cognitive.microsoft.com/speechtotext/transcriptions:transcribe"
        self._timeout_sec = timeout_sec
        self._client = client or httpx.Client(transport=transport)

    def transcribe(self, request: STTRequest) -> STTResponse:
        """Upload one chunk and translate millisecond offsets to seconds."""
        started = perf_counter()
        duration = require_chunk_duration(request.audio_bytes, self.name)
        extension = "wav" if request.mime_type in {"audio/wav", "audio/x-wav"} else "flac"
        language = "vi-VN" if request.language == "vi" else request.language
        payload = post_json(
            self._client, self._url, self.name, timeout=self._timeout_sec,
            params={"api-version": "2025-10-15"}, headers={"Ocp-Apim-Subscription-Key": self._speech_key},
            files={"audio": (f"chunk.{extension}", request.audio_bytes, request.mime_type),
                   "definition": (None, json.dumps({"locales": [language]}), "application/json")},
        )
        try:
            segments = []
            for phrase in payload["phrases"]:
                offset = phrase["offsetMilliseconds"]
                segments.append(TranscriptSegment(
                    start_sec=offset / 1000, end_sec=(offset + phrase["durationMilliseconds"]) / 1000,
                    text=phrase["text"], confidence=phrase.get("confidence"), words=[
                        TranscriptWord(start_sec=word["offsetMilliseconds"] / 1000,
                                       end_sec=(word["offsetMilliseconds"] + word["durationMilliseconds"]) / 1000,
                                       text=word["text"], confidence=word.get("confidence"))
                        for word in phrase.get("words", [])
                    ],
                ))
            normalized = normalize_segments(segments, duration=duration)
        except (KeyError, TypeError, ValueError, AttributeError):
            raise STTError("azure returned invalid timestamps", provider=self.name) from None
        return STTResponse(provider=self.name, language=language, latency_ms=int((perf_counter() - started) * 1000),
                           segments=normalized)
