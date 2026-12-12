"""Shared speech-to-text provider types."""

from typing import Protocol

from pydantic import BaseModel, Field


class TranscriptWord(BaseModel):
    """Word spans measured from the beginning of the audio chunk."""

    start_sec: float = Field(ge=0.0)
    end_sec: float = Field(ge=0.0)
    text: str
    confidence: float | None = None


class TranscriptSegment(BaseModel):
    """A timestamped segment with optional word alignment."""

    start_sec: float = Field(ge=0.0)
    end_sec: float = Field(ge=0.0)
    text: str
    confidence: float | None = None
    words: list[TranscriptWord] = Field(default_factory=list)


class STTRequest(BaseModel):
    """A single chunk and its speech recognition settings."""

    job_id: str
    chunk_index: int = Field(ge=0)
    audio_bytes: bytes
    mime_type: str = "audio/flac"
    language: str = "vi"


class STTResponse(BaseModel):
    """A provider's normalized transcript and latency."""

    provider: str
    language: str
    latency_ms: int = Field(ge=0)
    segments: list[TranscriptSegment]


class STTProvider(Protocol):
    """The speech recognition interface used by all callers."""

    name: str

    def transcribe(self, request: STTRequest) -> STTResponse:
        """Transcribe a single 16 kHz mono chunk into chunk-local timestamped segments."""
        ...
