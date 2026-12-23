# Execution Checklist: Commercial STT Adapters & Served AI Model Service

> **Specification:** [spec.md](./spec.md)
> **Status:** Completed

---

## Phase 1: STT Provider Layer (`serving/stt/`)
- [x] Implement Pydantic models and `STTProvider` protocol in `serving/stt/contracts.py`.
- [x] Implement word-to-segment grouping helper in `serving/stt/grouping.py`.
- [x] Implement `MockSTTProvider`, `DeepgramSTTProvider` (primary), plus optional `GoogleSTTProvider` and `AzureSTTProvider` inside `serving/stt/providers/`.
- [x] Implement exponential-backoff retry wrapper and provider factory in `serving/stt/factory.py`.

## Phase 2: Served AI Model Service (`serving/model_service/`)
- [x] Verify hash before loading embedded SentencePiece ONNX and test [M9.5 development HTTP inference](../../runbooks/m95-development.md).
- [ ] Validate optional M9.5 overlay on a running Docker stack.
- [x] Implement `PredictRequest`, `PredictResponse`, and `HighlightPredictor` protocol in `serving/model_service/schemas.py`.
- [x] Implement `MockHighlightPredictor` (deterministic scoring for integration tests and early infra verification).
- [x] Implement `TorchHighlightPredictor` and optional `OnnxHighlightPredictor` adapters loading `model.pt` or `model.onnx` + `config.json` from MinIO/volume when `training/` publishes artifacts.
- [x] Implement FastAPI service (`GET /health`, `POST /v1/predict`) with `inference_latency_ms` instrumentation.

## Phase 3: Tests & Verification
- [x] Unit test word-to-segment grouping, retry handling on mocked `429`/`503` responses, and `DeepgramSTTProvider` response parsing.
- [x] Unit test `POST /v1/predict` contract validation and score bounds `[0.0, 1.0]`.
- [x] Verify mock STT cues clear the default five-second clip minimum through the real interval decoder.
- [x] Run `python3 scripts/check_guardrails.py` and `pytest`.
