# Feature Specification: Commercial STT Adapters & Served AI Model Service

> **Status:** Approved
> **Target Modules:** `serving/stt/` + `serving/model_service/`
> **Related Contracts:** [`stt-provider-contract.md`](../../contracts/stt-provider-contract.md), [`model-inference-contract.md`](../../contracts/model-inference-contract.md)

---

## 1. Goal & Scope

### Primary Goal
Provide a clean, resilient adapter layer for third-party Vietnamese commercial STT services (`Deepgram`, `Google Cloud STT`, `Azure Speech`, `Mock`) alongside a standalone HTTP `model-service` serving predictions from the self-trained highlight classifier.

### In-Scope
- [x] `STTProvider` protocol and provider factory (`serving/stt/factory.py`) driven by `STT_PROVIDER`.
- [x] Retry/backoff HTTP handling for commercial STT providers plus word-to-sentence segment grouping.
- [x] Deterministic `MockSTTProvider` supporting CI, unit tests, and zero-cost Docker verification.
- [x] `serving/model_service/` FastAPI app loading `MODEL_ARTIFACT_URI` (or deterministic keyword/heuristic mock predictor when `MODEL_INFERENCE_MODE=mock`), exposing `POST /v1/predict` and `GET /health`.

### Out-of-Scope
- Training loops, dataset labeling, or PhoWhisper fine-tuning (handled externally in `training/`).

---

## 2. Data & Control Flow

```mermaid
flowchart LR
    Spark["Spark UDF / Caller"] -->|"STTRequest (audio bytes, vi)"| Factory["STTProvider Factory"]
    Factory -->|"STT_PROVIDER=deepgram"| DG["Deepgram Provider"]
    Factory -->|"STT_PROVIDER=google"| GC["Google Cloud STT Provider"]
    Factory -->|"STT_PROVIDER=azure"| AZ["Azure Speech Provider"]
    Factory -->|"STT_PROVIDER=mock"| MK["MockSTTProvider"]

    Spark -->|"POST /v1/predict (window)"| MS["model-service FastAPI"]
    MS -->|"MODEL_INFERENCE_MODE=http (PyTorch/ONNX)"| PT["Loaded Self-Trained Predictor (model.pt / model.onnx)"]
    MS -->|"MODEL_INFERENCE_MODE=mock"| MP["Deterministic Mock Predictor"]
```

---

## 3. Invariants & Edge Cases

- **SDK Isolation:** Vendor SDK imports are strictly isolated inside `serving/stt/providers/`.
- **Rate-Limit Resilience:** `429 Too Many Requests` respects `Retry-After` headers when present and uses bounded exponential backoff + jitter otherwise.
- **Model Startup Readiness:** `GET /health` returns HTTP `503` if `MODEL_INFERENCE_MODE=http` and the PyTorch (`model.pt`) or ONNX (`model.onnx`) artifact fails to load, preventing Spark from routing batches to an uninitialized service.
- **Tokenizer Encapsulation:** Any Vietnamese word segmentation required by the trained checkpoint runs inside `serving/model_service/` per `config.json`.

---

## 4. Acceptance Criteria (Gherkin)

```gherkin
Scenario: Transcribe Vietnamese audio chunk via configured provider
  Given STT_PROVIDER=deepgram and a valid 16 kHz mono FLAC chunk
  When STTProvider.transcribe() is called
  Then it returns chunk-local segments with non-overlapping start_sec < end_sec and Vietnamese text

Scenario: Score sliding window via model-service
  Given a running model-service container with MODEL_INFERENCE_MODE=mock
  When Spark sends POST /v1/predict with 64 transcript segments
  Then model-service returns 64 segment_scores in [0.0, 1.0] within 100ms
```
