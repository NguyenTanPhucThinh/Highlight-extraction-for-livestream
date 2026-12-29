# Execution Checklist: STT, Feature Encoder, `model2`, `O(1)` Expansion & VLM Adapters

> **Specification:** [spec.md](./spec.md)
> **Status:** Complete (Phase 3 scoped verification)

---

- [x] Implement shared STT Hallucination Filter (empty/punct, repeated loops, promo blocklist) in `serving/stt/`.
- [x] Update `STTRequest` (`session_id`, `segment_index`, `audio_bytes`, `mime_type`, `language`) and preserve `MockSTTProvider` determinism.
- [x] Implement `POST /v1/encode` writing `features/<session_id>/frames_<from>_<to>.parquet` (`frame_index`, `has_image`, `image_vector` `float16[768]`, `audio_vector`) + mock mode.
- [x] Implement `POST /v1/model2/predict` (batched micro-batch scoring + missing-modality flags including dual-chat dropout) + mock mode.
- [x] Implement `POST /v1/expand` using exact `HUONG_DAN.md` reference math + `O(1)` running stats (`running_img_mean`, explicit `total_frames`, pruned local-vocab `running_df_counts`), strict `expansion_head.json` startup validation, and `[-60s, +120s]` fallback.
- [x] Implement `VLMProvider` (`mock`, `gemini`, `openai_compatible`) isolated under `serving/vlm_worker/providers/`.
- [x] Test all `HUONG_DAN.md` simulated expansion cases, `O(1)` vs. full-history numerical equivalence, fallback triggers, and bad manifest HTTP `503`.
- [x] Run `python3 scripts/check_guardrails.py` and the Phase 1-3 scoped `pytest` suites.
