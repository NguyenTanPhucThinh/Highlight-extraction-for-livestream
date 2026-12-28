# ADR-007: Incremental Mid-Video Highlight Emission and Clip Cutting

> **Status:** Superseded by [ADR-009](009-auto-monitored-tiktok-live-and-replay-ingestion.md) and [ADR-010](010-multi-scale-nucleus-expansion-and-product-extraction.md)
> **Date:** 2026-12-07
> **Note:** Incremental mid-stream emission and deterministic UUIDv5 highlight IDs are retained in spirit, but the transcript-only `W=64` frontier is replaced by the 5s nucleus detector and 60-100s observation lookahead architecture.

---

## 1. Context

In the initial pipeline specification, Spark Structured Streaming scored overlapping transcript windows (`W = 64`, `stride = 32`) incrementally as audio chunks arrived, yet downstream clip cutting and `livestream.highlights.ready` assumed a single consolidated, globally ranked list per `job_id`.
Under that model, long livestreams (1 to 3 hours) had to finish STT and scoring for the entire video before `serving/cutter/` could extract the first highlight short or push playable clips to the UI.
Furthermore, enforcing `UNIQUE (job_id, rank)` on `highlights` and marking `jobs.status = 'READY'` unconditionally after a `livestream.highlights.ready` batch would cause rank collisions, broken foreign keys on `clips.highlight_id`, and premature `READY` transitions if applied to mid-video batches.

## 2. Decision

1. **Safe-to-Finalize Frontier in Spark:**
   - Spark's `applyInPandasWithState` operator buffers deduplicated transcript segments per `job_id` keyed by `chunk_index` until contiguous prefix coverage exists.
   - A segment `s` at global index `idx` has finalized `p_mean(s)` once all sliding windows covering `idx` have been scored (`idx < next_unscored_win_start`).
   - While streaming, publish `F` (`finalized_until_sec`) as the minimum of the last finalized segment's `end_sec` and the lower bound on future segment starts.
   - That lower bound is the minimum of the earliest `start_sec` of any buffered, unscored, or held segment and `chunk_end_sec - CHUNK_OVERLAP_SEC` for every non-final chunk awaiting its successor, clamped to zero for the video timeline.
   - A geometry-failed chunk contributes no transcript or trusted overlap bound.
   - Once all chunks `0..total_chunks-1` are accounted for and the tail is scored, publish `F = max(max_chunk_end_sec, last_segment_end_sec)`.
   - A merged candidate highlight interval `[start_sec, end_sec]` (`duration >= CLIP_MIN_DURATION_SEC`) is emitted mid-video as soon as `F - end_sec > CLIP_MERGE_GAP_SEC` (strictly greater), guaranteeing no later segment can merge into it.
   - Trailing intervals within `CLIP_MERGE_GAP_SEC` of `F` stay in Spark state until `F` advances or all chunks `0..total_chunks-1` (including `is_last_chunk = true`) finish and flush the tail.
   - Spark evicts finalized segments strictly prior to the active window overlap tail and trailing open interval after each committed batch to keep state memory bounded.
   - Spark always emits a final `livestream.highlights.ready` event with `is_final_batch = true` (even with `highlights: []` on zero-highlight videos or empty tails).
2. **Deterministic `highlight_id` and Dynamic Ranking:**
   - Generate `highlight_id` deterministically as lowercase UUIDv5 using `uuid.NAMESPACE_URL` and canonical key `f"highlight:{job_id}:{int(round(start_sec * 1000))}:{int(round(end_sec * 1000))}"`.
   - Replace `rank INTEGER NOT NULL` and `UNIQUE (job_id, rank)` on `highlights` with `batch_seq INTEGER NOT NULL DEFAULT 0` and `UNIQUE (job_id, start_sec, end_sec)` (`ON CONFLICT (id) DO UPDATE`).
   - Compute `rank` dynamically at query time (`ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY confidence DESC, start_sec ASC)`), treating ranks as provisional while `STREAMING`/`CUTTING` and final once `READY`.
3. **Incremental Kafka Protocol and Single-Owner `READY` Transition:**
   - Add `batch_seq`, `is_final_batch`, `finalized_until_sec`, and `total_highlights_emitted` to `livestream.highlights.ready`, and omit static `rank`.
   - Add `batch_seq`, `is_final_batch`, `status`, `new_clip_ids`, and cumulative `clip_count` to `livestream.clips.ready`.
   - Add `highlights_finalized BOOLEAN NOT NULL DEFAULT FALSE` and `expected_clips INTEGER` to `jobs`.
   - Keep `jobs.status = 'STREAMING'` while cutting mid-video batches (`is_final_batch = false`).
   - Spark transitions `jobs.status = 'CUTTING'` and sets `highlights_finalized = TRUE` / `expected_clips` when committing `is_final_batch = true`.
   - Cutter transitions `jobs.status = 'READY'` and `completed_at = NOW()` only after processing `is_final_batch = true` and verifying `COUNT(clips) == total_highlights_emitted`.
4. **Range-Friendly FFmpeg Input for Multi-Batch Cutting:**
   - Pass a short-lived MinIO presigned URL directly to FFmpeg so `-ss <start> -to <end> -i "<presigned_url>"` fetches byte ranges via HTTP `Range` requests instead of downloading multi-GB `video.mp4` on every batch.
   - Keep a per-job local temp cache (`/tmp/cutter/<job_id>/video.mp4`) cleaned up on `is_final_batch = true` (plus TTL/LRU eviction) as fallback for non-faststart MP4s or accurate-seek re-encoding, while preserving all zero-edit FFmpeg filter guardrails.

## 3. Alternatives Considered

- **Emit highlights only once per job after `is_last_chunk`:** Simpler state management, but delays all clip cutting and UI playback until the entire livestream finishes STT and scoring.
- **Re-rank and rewrite `highlights.rank` in PostgreSQL on every batch:** Creates lock contention and risks FK/constraint collisions under retries compared to query-time `ROW_NUMBER()` and deterministic UUIDv5 keys.

## 4. Consequences

- **Positive:** End-to-end time-to-first-clip drops sharply on long livestreams because storage, chunking, STT, sliding-window scoring, FFmpeg clip cutting, and dashboard playback overlap concurrently mid-video.
- **Positive:** Deterministic UUIDv5 `highlight_id` keeps MinIO object paths (`clips/<job_id>/<highlight_id>.mp4`) and `clips.highlight_id` foreign keys stable across retries and incremental batches.
- **Trade-offs:** Spark stateful logic must track `finalized_until_sec` and evict already-emitted prefixes cleanly, and Cutter must guard `READY` transitions behind `is_final_batch = true` and clip-count verification.
