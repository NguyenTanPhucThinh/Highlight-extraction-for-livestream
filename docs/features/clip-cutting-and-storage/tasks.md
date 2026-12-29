# Execution Checklist: Zero-Edit FFmpeg Cutter & Async Pipeline 3 VLM Worker

> **Specification:** [spec.md](./spec.md)
> **Status:** Complete (Phase 5 of Refactor)

---

- [x] Update `serving/cutter/ffmpeg_cut.py` for multi-segment FFmpeg `concat` `-c copy` (filter-free re-encode fallback when drift > `CLIP_MAX_KEYFRAME_SNAP_SEC=3.5`).
- [x] Update `serving/cutter/worker.py` to persist `clips` (`cut_status='READY'`, `vlm_status='PENDING'`; idempotent `cut_status='FAILED'` upsert on permanent failure), log `clip_cut`/`end_to_end_cut`, transition `sessions.status` (`READY`/`PARTIAL` on `is_final_batch=true`), and publish `livestream.clips.cut` (key `clip_id`, forwarding `active_shopping_snapshot_at_start`).
- [x] Implement `serving/vlm_worker/` keyframe sampler reusing SigLIP Parquet vectors (4-6 diverse + seed-proximal frames) and Python `tarfile` JPEG extractor (no FFmpeg filters).
- [x] Wire full-clip transcript + `active_shopping_snapshot_at_start` + in-clip `OecLiveShoppingEvent` snapshots into `VLMProvider.extract_product()` (with per-replica token bucket, `Retry-After` backoff + jitter, and Kafka `consumer.pause()`/`resume()`), upload `product.jpg`, update `clips` (`vlm_status='READY'|'FAILED'`), log `vlm_enrich`/`end_to_end_vlm`, and emit `livestream.clips.ready` (DLQ on permanent failure without breaking playback).
- [x] Add synthetic multi-segment `.ts` + `_frames.tar` + SigLIP Parquet tests (including VLM failure isolation) and pass `check_guardrails.py` + `pytest`.
