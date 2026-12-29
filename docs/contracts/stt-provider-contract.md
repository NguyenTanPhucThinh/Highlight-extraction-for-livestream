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

Pipeline 3 (`serving/vlm_worker/`) consumes finalized clips from `livestream.clips.cut` and invokes `VLMProvider` asynchronously with **4-6 SigLIP-selected keyframes**, full clip STT transcript, timestamped `transcript_segments`, `shopping_snapshots` (combining `active_shopping_snapshot_at_start` for products pinned before `start_sec` with any in-clip `OecLiveShoppingEvent` entries), `interaction_stats`, and `boundary_context`.
Per ADR-012, a **single VLM call** performs both structured product enrichment (`product_name`, `price_text`, `promo_text`, `product_confidence`, `best_frame_index`) and structured highlight explanation (`explanation: HighlightExplanation`), persisted in `clips.explanation_json`.
For commercial providers, `serving/vlm_worker/` enforces a per-replica token bucket, honors `Retry-After` headers with exponential backoff plus jitter, and uses Kafka `consumer.pause()`/`resume()` during throttling so transient `429` responses do not burn retries into `FAILED`.

```python
from typing import Any, Protocol
from pydantic import BaseModel, ConfigDict, Field, model_validator


class VLMKeyframeInput(BaseModel):
    frame_index: int = Field(ge=0)
    image_bytes: bytes
    mime_type: str = "image/jpeg"


class HighlightEvidenceItem(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    source_type: str = Field(min_length=1)  # transcript | keyframe | ocr | comment | interaction | shopping
    timestamp_sec: float = Field(ge=0.0)
    quote: str = Field(min_length=1)
    label: str | None = None


class HighlightExplanation(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    highlight_type: str = Field(min_length=1)
    summary: str = Field(min_length=1)
    special_reason: str = Field(min_length=1)
    call_to_action: str | None = None
    evidence: list[HighlightEvidenceItem] = Field(default_factory=list)
    boundary_reason_start: str | None = None
    boundary_reason_end: str | None = None
    uncertainties: list[str] = Field(default_factory=list)
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)


class VLMExtractRequest(BaseModel):
    session_id: str
    clip_id: str
    highlight_id: str
    start_sec: float = Field(ge=0.0)
    end_sec: float = Field(gt=0.0)
    transcript: str
    shopping_snapshots: list[dict[str, object]] = Field(default_factory=list)
    keyframes: list[VLMKeyframeInput] = Field(min_length=1)
    clip_start_sec: float | None = Field(default=None, ge=0.0)
    clip_end_sec: float | None = Field(default=None, gt=0.0)
    interaction_stats: dict[str, Any] | None = None
    boundary_context: dict[str, Any] | None = None
    transcript_segments: list[dict[str, Any]] | None = None

    @model_validator(mode="after")
    def _validate_clip_window(self) -> "VLMExtractRequest":
        if (
            self.clip_start_sec is not None
            and self.clip_end_sec is not None
            and self.clip_end_sec <= self.clip_start_sec
        ):
            raise ValueError("clip_end_sec must be greater than clip_start_sec")
        return self


class VLMExtractResponse(BaseModel):
    provider: str
    model: str
    latency_ms: int = Field(ge=0)
    product_name: str | None = None
    price_text: str | None = None
    promo_text: str | None = None
    product_confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    best_frame_index: int = Field(ge=0)
    explanation: HighlightExplanation | None = None


class VLMProvider(Protocol):
    name: str

    def extract_product(self, request: VLMExtractRequest) -> VLMExtractResponse:
        """Extract product metadata and grounded highlight explanation in a single VLM call."""
        ...
```

### Canonical Explanation Enumerations

- **Canonical `HighlightEvidenceItem.source_type` values:**
  - `transcript`: Direct spoken quote from `transcript_segments` or `transcript`.
  - `keyframe`: Visual scene observation grounded in one of the submitted SigLIP keyframes.
  - `ocr`: On-screen price tag, voucher banner, or product overlay text visible in a keyframe.
  - `comment`: Viewer comment burst or sales keyword spike observed in 5s metrics.
  - `interaction`: Quantitative 5-second engagement metric (likes, gifts, shares, viewer spike, `model2_score`).
  - `shopping`: Pinned product card or `OecLiveShoppingEvent` snapshot.
- **Canonical `HighlightExplanation.highlight_type` values:**
  - `flash_deal`: Time-limited flash price, countdown, or live-only voucher drop.
  - `price_drop`: Explicit price reduction or discount comparison announced by the host.
  - `demo_proof`: Live product demonstration, texture close-up, swatch, or before/after proof.
  - `bundle_offer`: Multi-item combo, free gift, or buy-X-get-Y offer.
  - `scarcity_urgency`: Low-stock warning, limited batch callout, or closing cart urgency.
  - `viewer_qna`: Host answering high-intent viewer questions about sizing, ingredients, or usage.
  - `host_peak`: High-energy sales pitch peak without a specific discount or demo tag.

### Strict No-Hallucination Grounding Rules & Fallback

1. **Ground Every Claim:** `summary`, `special_reason`, `call_to_action`, `boundary_reason_start`, and `boundary_reason_end` MUST cite only facts observable in the submitted keyframes, `transcript`, `transcript_segments`, `shopping_snapshots`, `interaction_stats`, or `boundary_context`.
2. **Surface Gaps Explicitly:** If audio is noisy, price overlay is unreadable, or boundary cues are ambiguous, record that limitation in `uncertainties` rather than guessing numbers or product claims.
3. **Strict Model Validation:** Both `HighlightEvidenceItem` and `HighlightExplanation` enforce `extra="forbid"` and `allow_inf_nan=False`, with `timestamp_sec >= 0.0` and `confidence` bounded in `[0.0, 1.0]`.
4. **Backward-Compatibility Fallback:** Callers and providers that do not supply `clip_start_sec`, `clip_end_sec`, `interaction_stats`, `boundary_context`, or `transcript_segments` remain 100% valid, and `VLMExtractResponse.explanation` defaults to `None`.
   When `explanation` is `None`, the API and UI display a concise fallback card derived from `product_name`, `price_text`, `promo_text`, `expansion_mode`, and `confidence` without failing clip delivery.

### VLM Provider Mapping

| `VLM_PROVIDER` Value | Runtime Mode | Hardware Target | Notes |
| :--- | :--- | :--- | :--- |
| `mock` (Default CI/Laptop) | Deterministic heuristic using transcript, shopping snapshot, interaction stats, and boundary context | 15 GiB CPU laptop / CI | Zero API cost; picks frame closest to `seed_sec` or shopping event and emits grounded `HighlightExplanation` |
| `gemini` | Gemini multimodal API (`VLM_API_KEY`) | Laptop or VPS | Single-call structured JSON extraction + highlight explanation over 4-6 JPEG keyframes + context |
| `openai_compatible` | OpenAI-compatible endpoint (`VLM_BASE_URL`, `VLM_MODEL`) | Self-hosted Qwen2.5-VL / InternVL GPU or hosted API | Swap vision models cleanly via `.env` |
