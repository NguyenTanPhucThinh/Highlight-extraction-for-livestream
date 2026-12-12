# Execution Checklist: Commercial STT Adapters & Served AI Model Service

> **Specification:** [spec.md](./spec.md)
> **Status:** Not Started

---

## Phase 1: STT Provider Layer (`serving/stt/`)
- [ ] Implement Pydantic models and `STTProvider` protocol in `serving/stt/contracts.py`.
- [ ] Implement word-to-segment grouping helper in `serving/stt/grouping.py`.
- [ ] Implement `MockSTTProvider`, `DeepgramSTTProvider` (primary), plus optional `GoogleSTTProvider` and `AzureSTTProvider` inside `serving/stt/providers/`.
- [ ] Implement exponential-backoff retry wrapper and provider factory in `serving/stt/factory.py`.

## Phase 2: Served AI Model Service (`serving/model_service/`)
- [ ] Implement `PredictRequest`, `PredictResponse`, and `HighlightPredictor` protocol in `serving/model_service/schemas.py`.
- [ ] Implement `MockHighlightPredictor` (deterministic scoring for integration tests and early infra verification).
- [ ] Implement `TorchHighlightPredictor` and optional `OnnxHighlightPredictor` adapters loading `model.pt` or `model.onnx` + `config.json` from MinIO/volume when `training/` publishes artifacts.
- [ ] Implement FastAPI service (`GET /health`, `POST /v1/predict`) with `inference_latency_ms` instrumentation.

## Phase 3: Tests & Verification
- [ ] Unit test word-to-segment grouping, retry handling on mocked `429`/`503` responses, and `DeepgramSTTProvider` response parsing.
- [ ] Unit test `POST /v1/predict` contract validation and score bounds `[0.0, 1.0]`.
- [ ] Run `python3 scripts/check_guardrails.py` and `pytest`.
