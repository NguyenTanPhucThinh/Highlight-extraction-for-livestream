# Third-Party Commercial STT Provider Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Implementation Boundary:** Only `serving/stt/providers/` may import commercial STT vendor SDKs

---

## 1. Python Provider Interface (`STTProvider`)

All runtime callers (`serving/spark/` and tests) must depend strictly on this protocol:

```python
from typing import Protocol
from pydantic import BaseModel, Field


class TranscriptWord(BaseModel):
    start_sec: float = Field(ge=0.0)
    end_sec: float = Field(ge=0.0)
    text: str
    confidence: float | None = None


class TranscriptSegment(BaseModel):
    start_sec: float = Field(ge=0.0)
    end_sec: float = Field(ge=0.0)
    text: str
    confidence: float | None = None
    words: list[TranscriptWord] = Field(default_factory=list)


class STTRequest(BaseModel):
    job_id: str
    chunk_index: int = Field(ge=0)
    audio_bytes: bytes
    mime_type: str = "audio/flac"
    language: str = "vi"


class STTResponse(BaseModel):
    provider: str
    language: str
    latency_ms: int = Field(ge=0)
    segments: list[TranscriptSegment]


class STTProvider(Protocol):
    name: str

    def transcribe(self, request: STTRequest) -> STTResponse:
        """Transcribe a single 16 kHz mono audio chunk into chunk-local timestamped segments."""
        ...
```

---

## 2. Provider Mapping & Configuration

| `STT_PROVIDER` Value | Target Service | Language Setting | Notes |
| :--- | :--- | :--- | :--- |
| `deepgram` (Primary) | Deepgram Nova-2 (`DEEPGRAM_API_KEY`) | `language=vi`, `punctuate=true`, `utterances=true` | Preferred commercial adapter for Vietnamese timestamps and high HTTP concurrency |
| `google` | Google Cloud Speech-to-Text (`GOOGLE_APPLICATION_CREDENTIALS`) | `language_code=vi-VN`, `enable_word_time_offsets=true` | Alternate adapter for GCP trial credits |
| `azure` | Azure AI Speech (`AZURE_SPEECH_KEY`, `AZURE_SPEECH_REGION`) | `language=vi-VN`, detailed word-level timestamps | Alternate adapter for Azure credits |
| `mock` | Local `MockSTTProvider` | `vi` | Deterministic segments for CI, load tests, and zero-cost local development |

---

## 3. Retry, Rate-Limit & Normalization Invariants

1. **Chunk-Local Timestamps:** Every `TranscriptSegment.start_sec` and `end_sec` returned by `transcribe()` must be relative to the chunk `[0.0, chunk_duration]`.
2. **Word-to-Segment Grouping:** If a vendor returns only flat word timestamps without utterance boundaries, the provider adapter groups words into sentence segments using silence gap `> 0.7s`, max segment duration `12.0s`, or terminal punctuation `.?!` (consistent with `labeling/asr_transcribe.py`).
3. **Retry Policy:** HTTP `429`, `502`, `503`, `504`, and socket timeouts retry up to `STT_MAX_RETRIES` (default `3`) with exponential backoff + random jitter.
4. **Permanent Errors:** HTTP `400`, `401`, `403`, or malformed audio fail fast without backoff and route to `livestream.pipeline.dlq`.
