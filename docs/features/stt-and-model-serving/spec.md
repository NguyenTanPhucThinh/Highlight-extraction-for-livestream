# Feature Specification: STT, Feature Encoder, `model2`, `O(1)` Expansion & VLM Adapters

> **Status:** Approved Target Spec (Pending Code Refactor - Phase 3)
> **Target Modules:** `serving/stt/` + `serving/model_service/` + `serving/vlm_worker/providers/`
> **Related Contracts:** [`stt-provider-contract.md`](../../contracts/stt-provider-contract.md), [`model-inference-contract.md`](../../contracts/model-inference-contract.md)

---

## 1. Goal & Scope

Provide pluggable Vietnamese STT (with mandatory shared hallucination filter), the single-container Served AI `model-service` (`/v1/encode`, `/v1/model2/predict`, `/v1/expand`), and pluggable `VLMProvider` adapters for async Pipeline 3 enrichment.

### In-Scope
- [ ] `STTProvider` (`deepgram`, `google`, `azure`, `mock`) aligned with `training/` STT choice + shared **STT Hallucination Filter** (repetitive loops, music hallucinations, promo boilerplate).
- [ ] `serving/model_service/` endpoints:
  - `GET /health` (independent status for `encoder`, `model2`, `expansion`; HTTP `503` on bad manifest/`expansion_head.json`)
  - `POST /v1/encode` (single-pass SigLIP `siglip-base-patch16-224` `float16[768]` + audio encoder writing `features/<session_id>/frames_<from>_<to>.parquet`, plus deterministic mock mode)
  - `POST /v1/model2/predict` (Pipeline 1 batched causal 5s highlight detector with missing-modality flags including dual-chat dropout, plus mock mode)
  - `POST /v1/expand` (Pipeline 2 `O(1)` 6-feature expansion using `HUONG_DAN.md` math + `total_frames` + pruned local-vocab `running_df_counts` + `expansion_head.json` + `[-60s, +120s]` fallback)
- [ ] `VLMProvider` protocol (`mock`, `gemini`, `openai_compatible`) isolated under `serving/vlm_worker/providers/`, accepting `active_shopping_snapshot_at_start` alongside in-clip shopping events.

### Out-of-Scope
- Training loops or importing `training/` internals.
- Running VLM synchronously inside `model-service` or Spark.

---

## 2. Invariants & Acceptance Criteria

- **Single-Pass Encoding:** SigLIP runs **once per 5-second frame** in `/v1/encode`; `/v1/expand` and `serving/vlm_worker/` strictly reuse `features/<session_id>/frames_*.parquet`.
- **Exact `O(1)` Equivalence:** Passing `running_img_mean`, explicit `total_frames`, and pruned local-vocab `running_df_counts` to `/v1/expand` produces identical `start_sec`/`end_sec` as full-session `HUONG_DAN.md` computation while keeping HTTP payloads compact.
- **Safe Fallback:** `mode="fixed"`, `>20%` missing images (`<=20%` forward-fills previous vector), or `/v1/expand` errors return fixed `[-60s, +120s]`.
- **Startup Validation:** Invalid `expansion_head.json` (wrong feature names, lengths, `std <= 0`, NaN/Inf) fails readiness with HTTP `503`.
- **Provider Isolation:** Commercial STT SDKs stay inside `serving/stt/providers/`; VLM SDKs stay inside `serving/vlm_worker/providers/`.
