# Pluggable STT & VLM Provider Contracts

> **Layer:** Layer 2 - Contracts (SSoT)
> **Implementation Boundaries:**
> - Commercial STT SDKs strictly inside `serving/stt/providers/`
> - External VLM SDKs strictly inside `serving/vlm_worker/providers/`

---

## 1. Speech-to-Text Interface (`STTProvider`)

Train and serving MUST use the same `STT_PROVIDER` (or aligned Vietnamese ASR quality) and apply the identical **STT Hallucination Filter** below so session-wide TF-IDF distributions match between `training/` and `serving/`.
Segment-level timestamps (`start_sec`, `end_sec`, `text`) are sufficient for Pipeline 2 (`HUONG_DAN.md` `frame_words` distributes tokens uniformly across each segment).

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
    session_id: str
    segment_index: int = Field(ge=0)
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
        """Transcribe a single overlapped 16 kHz mono FLAC segment into local timestamped segments."""
        ...
```

### Shared STT Hallucination Filter (Mandatory Before Writing `segments_<k>.jsonl`)
Empirical testing in `HUONG_DAN.md` showed music/shouting causes severe STT hallucination (e.g., 47 of 66 segments discarded on one noisy live).
Every segment returned by `STTProvider` must pass a deterministic filter before deduplication and writing to `features/<session_id>/segments_<k>.jsonl`:
1. Drop empty or punctuation-only text.
2. Drop repetitive token/n-gram hallucination loops (e.g., same phrase repeated `>= 3` times inside one segment).
3. Drop known channel/subtitle hallucination boilerplate phrases (configurable blocklist, e.g., `"dang ky kenh"`, `"la la school"`, `"cam on cac ban da xem"`).
4. Record filtered segment count in logs/metrics for visibility.

### STT Provider Mapping

| `STT_PROVIDER` Value | Target Service | Language Setting | Notes |
| :--- | :--- | :--- | :--- |
| `deepgram` (Primary) | Deepgram Nova-3 (`DEEPGRAM_API_KEY`, `DEEPGRAM_MODEL`, default `nova-3`) | `language=vi`, `punctuate=true`, `utterances=true` | Preferred commercial adapter for Vietnamese accuracy & concurrency |
| `google` | Google Cloud Speech-to-Text (`GOOGLE_APPLICATION_CREDENTIALS`) | `language_code=vi-VN` | Alternate adapter for GCP credits |
| `azure` | Azure AI Speech (`AZURE_SPEECH_KEY`, `AZURE_SPEECH_REGION`) | `language_code=vi-VN` | Alternate adapter for Azure credits |
| `mock` | Local `MockSTTProvider` | `vi` | Deterministic Vietnamese sales segments for CI, Live Replay, and laptop demos |

---

## 2. Async Post-Clip VLM Interface (`VLMProvider`)

Pipeline 3 (`serving/vlm_worker/`) consumes finalized clips from `livestream.clips.cut` and invokes `VLMProvider` asynchronously with **4-6 SigLIP-selected keyframes** + full clip STT transcript + `shopping_snapshots` (combining `active_shopping_snapshot_at_start` for products pinned before `start_sec` with any in-clip `OecLiveShoppingEvent` entries).
For commercial providers, `serving/vlm_worker/` enforces a per-replica token bucket, honors `Retry-After` headers with exponential backoff plus jitter, and uses Kafka `consumer.pause()`/`resume()` during throttling so transient `429` responses do not burn retries into `FAILED`.

```python
from typing import Protocol
from pydantic import BaseModel, Field


class VLMKeyframeInput(BaseModel):
    frame_index: int = Field(ge=0)
    image_bytes: bytes
    mime_type: str = "image/jpeg"


class VLMExtractRequest(BaseModel):
    session_id: str
    clip_id: str
    highlight_id: str
    start_sec: float = Field(ge=0.0)
    end_sec: float = Field(gt=0.0)
    transcript: str
    shopping_snapshots: list[dict[str, object]] = Field(default_factory=list)
    keyframes: list[VLMKeyframeInput] = Field(min_length=1)


class VLMExtractResponse(BaseModel):
    provider: str
    model: str
    latency_ms: int = Field(ge=0)
    product_name: str | None = None
    price_text: str | None = None
    promo_text: str | None = None
    product_confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    best_frame_index: int = Field(ge=0)


class VLMProvider(Protocol):
    name: str

    def extract_product(self, request: VLMExtractRequest) -> VLMExtractResponse:
        """Extract structured product name, price, promo text, and best frame from a completed clip."""
        ...
```

### VLM Provider Mapping

| `VLM_PROVIDER` Value | Runtime Mode | Hardware Target | Notes |
| :--- | :--- | :--- | :--- |
| `mock` (Default CI/Laptop) | Deterministic heuristic using transcript + shopping snapshot | 15 GiB CPU laptop / CI | Zero API cost; picks frame closest to `seed_sec` or shopping event |
| `gemini` | Gemini multimodal API (`VLM_API_KEY`) | Laptop or VPS | Structured JSON extraction over 4-6 JPEG keyframes + transcript |
| `openai_compatible` | OpenAI-compatible endpoint (`VLM_BASE_URL`, `VLM_MODEL`) | Self-hosted Qwen2.5-VL / InternVL GPU or hosted API | Swap vision models cleanly via `.env` |
