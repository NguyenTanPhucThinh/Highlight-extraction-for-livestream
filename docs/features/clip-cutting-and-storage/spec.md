# Feature Specification: Zero-Edit FFmpeg Cutter & Async Pipeline 3 VLM Worker

> **Status:** Approved Target Spec (Pending Code Refactor - Phase 5)
> **Target Modules:** `serving/cutter/` + `serving/vlm_worker/`
> **Related Contracts:** [`kafka-events-contract.md`](../../contracts/kafka-events-contract.md), [`database-schema-contract.md`](../../contracts/database-schema-contract.md), [`stt-provider-contract.md`](../../contracts/stt-provider-contract.md), [`video-chunking-and-cutting.md`](../../specs/video-chunking-and-cutting.md)

---

## 1. Goal & Scope

Decouple fast **zero-edit FFmpeg clip cutting (`serving/cutter/`)** from slow **post-clip VLM product enrichment (`serving/vlm_worker/`)** via `livestream.clips.cut` so playable clips reach users immediately with **zero backpressure** on Spark or Cutter.

### In-Scope
- **`serving/cutter/` (Stateless Consumer on `livestream.highlights.ready`):**
  - Download only covering `seg_XXXXX.ts` segments and concatenate with FFmpeg `concat` demuxer (`-c copy -avoid_negative_ts make_zero -movflags +faststart`; filter-free `libx264`/`aac` fallback if drift > `CLIP_MAX_KEYFRAME_SNAP_SEC=3.5`).
  - Upload `clips/<session_id>/<highlight_id>.mp4`, upsert `clips` (`cut_status='READY'`, `vlm_status='PENDING'`), log `clip_cut` + `end_to_end_cut` metrics, and emit **`livestream.clips.cut`** (key `clip_id`, forwarding `active_shopping_snapshot_at_start`).
  - On permanent cut failure: idempotently upsert `clips` (`cut_status='FAILED'`, `vlm_status='FAILED'`, `cut_error`) keyed on `UNIQUE(highlight_id)` and emit DLQ (`stage="clip_cut"`).
  - On `is_final_batch = true` (including empty sentinel): verify `COUNT(clips) == total_highlights_emitted` and transition `sessions.status` to `READY` (or `PARTIAL` if `ws_status='DEGRADED'` or any clip has `cut_status='FAILED'`), emitting `livestream.clips.ready` if empty.
- **`serving/vlm_worker/` (Async Consumer on `livestream.clips.cut`, Pipeline 3):**
  - Load existing SigLIP vectors from `features/<session_id>/frames_*.parquet` over `[start_sec, end_sec)` and select **4-6 diverse, seed-proximal keyframes** (~90% fewer VLM tokens).
  - Extract selected JPEG bytes directly from `seg_XXXXX_frames.tar` via Python `tarfile` (zero FFmpeg filter usage).
  - Load full-clip transcript from `features/<session_id>/segments_*.jsonl` and combine `active_shopping_snapshot_at_start` with any in-clip `OecLiveShoppingEvent` snapshots from `sessions/<session_id>/events/seg_*.jsonl`.
  - Enforce per-replica token bucket rate limiting, honor `Retry-After` headers with exponential backoff plus jitter, and use Kafka `consumer.pause()`/`resume()` during throttling.
  - Call pluggable `VLMProvider` (`mock`/`gemini`/`openai_compatible`) -> `{product_name, price_text, promo_text, product_confidence, best_frame_index}`.
  - Upload `clips/<session_id>/<highlight_id>_product.jpg`, update `clips` (`vlm_status='READY'`), log `vlm_enrich` + `end_to_end_vlm` metrics, and emit **`livestream.clips.ready`**.
  - On permanent VLM failure: set `vlm_status='FAILED'`, emit DLQ (`stage="vlm_enrich"`), and emit `livestream.clips.ready` so clip playback stays unaffected.

### Out-of-Scope
- Any FFmpeg filter flags (`-vf`, `-af`, `-filter_complex`, `drawtext`, `subtitles=`, `crop=`, `scale=`, `overlay=`, `setpts=`, `loudnorm`).
- Synchronous VLM calls inside Spark or Cutter.

---

## 2. Invariants & Acceptance Criteria

- **Zero Backpressure:** Slow or failing VLM calls never block `serving/cutter/` or delay `session.clip_cut` SSE playback.
- **Zero-Edit Guardrail:** `scripts/check_guardrails.py` confirms zero banned FFmpeg filter flags inside `serving/cutter/`.
- **Single-Owner `READY` Transition:** Only `is_final_batch = true` in `serving/cutter/` marks `sessions.status = 'READY'` (or `'PARTIAL'` when `ws_status='DEGRADED'` or any clip row has `cut_status='FAILED'`), independent of `clips.vlm_status`.
