# Feature Specification: Spark Stateless Fan-Out & Stateful Pipeline 1 + 2 (`O(1)`)

> **Status:** Approved Target Spec (Pending Code Refactor - Phase 4)
> **Target Module:** `serving/spark/`
> **Related Docs:** [`big-data-pipeline.md`](../../foundations/big-data-pipeline.md), [`kafka-events-contract.md`](../../contracts/kafka-events-contract.md), [`video-chunking-and-cutting.md`](../../specs/video-chunking-and-cutting.md), [ADR-011](../../decisions/011-spark-state-and-minio-feature-store-over-redis.md)

---

## 1. Goal & Scope

Execute Tier 0B stateless feature fan-out (`session_id:seg_bucket`) and stateful Spark Structured Streaming (`session_id` with **RocksDB State Store**) powering **Pipeline 1** (`model2` + `group_runs` last-frame seed) and **Pipeline 2** (`O(1)` running stats + `+195s` lookahead + `/v1/expand` + `finish()`).

### In-Scope
- [x] **Tier 0B Fan-Out:** Consume `livestream.media.segments` (key `session_id:seg_bucket`), invoke `STTProvider` (+ hallucination filter + 2s midpoint dedup -> `segments_<k>.jsonl`, plus optional `POST /v1/encode-text` -> `speech_<from>_<to>.parquet` when `ENABLE_SPEECH_EMBEDDING=True` with clean fallback) and `POST /v1/encode` (forwarding `actual_start_sec`, `audio_overlap_sec`, `events_jsonl_uri` -> `frames_<from>_<to>.parquet`), emit `livestream.frames.ready` re-keyed by `session_id` carrying compact `segment_metadata` on **both** `stt` and `encode`.
  On permanent segment failure (DLQ), emit a `"status": "DEGRADED"` tombstone so Spark never deadlocks.
- [x] **Tier 1 - Pipeline 1 (`applyInPandasWithState` + RocksDB):**
  - Maintain online causal z-score stats (`online_zscore`, `events_zscore` 8 cols, `audio_zscore` 8 cols), `last_viewer_count`, `img_sum[768]`, `img_count`, and `df_count` inside checkpointed Spark state (preventing replay split-brain), advancing frames sequentially by `frame_index` with `SEGMENT_JOIN_TIMEOUT_SEC=30` safety-net timeout.
  - Batch ready frames across the micro-batch into `POST /v1/model2/predict` (HTTP keep-alive pool, bounded timeout, passing up to `MODEL2_CTX_FRAMES - 1` `context_frames`, `audio_features_z`, `events_features_z`, `has_comment`, and `has_chat=false` on `DEVICE_BLOCKED`).
  - Run stateful `group_runs(gap=2, shortest=3, longest=12)` choosing **last frame** as `seed_frame` -> persist `highlight_seeds` & emit `livestream.highlights.seeds`.
- [ ] **Tier 2 - Pipeline 2:**
  - Wait until `finalized_until_sec >= seed_sec + 195.0` (or `is_final_segment=true`), snapshotting `img_sum`/`df_count` at exact `frame == seed + 37`.
  - Call `POST /v1/expand` with `running_img_mean`, explicit `total_frames` (`end`), and `running_df_counts` pruned to the local `[max(0, first - 9), end)` vocabulary (fallback `[-60s, +120s]` on error).
  - Apply chronological `finish(min_sec=20, max_sec=300)` (skip covered seeds, clamp `start = max(start, last_emitted_end_sec)`, exclude `DROPPED_SHORT`/`SKIPPED_COVERED` from `total_highlights_emitted`, never merge adjacent bursts by time, never retract emitted clips).
  - Persist `timeline_frames_5s`, `highlights` (`run_start_sec`, `seed_sec`, `expansion_mode`, `head_version` in `metadata`), 10-stage `pipeline_metrics`, MinIO `analytics/metrics/`, and emit `livestream.highlights.ready` (with covering `.ts` `segment_uris`, `active_shopping_snapshot_at_start`, + final sentinel).
- [ ] Bounded ring-buffer eviction (`min(open_run_start, earliest_pending_seed, current_frame) - 35`) and bounded `df_count` vocabulary cap (`max_df_vocab_size = 8192`, preserving active `frame_grams` and recurring `df >= 4` terms while evicting stale `df < 4` noise `(count, last_seen_frame, gram)` ascending).

### Out-of-Scope
- FFmpeg video cutting (`serving/cutter/`).
- VLM product/price extraction (`serving/vlm_worker/`).
- Externalizing mutable streaming counters outside Spark checkpointed state (ADR-011).

---

## 2. Invariants & Acceptance Criteria

- **Micro-Batch & Checkpoint Invariance:** Splitting batches differently, receiving out-of-order segments, or restarting from checkpoint produces identical `seed_frame`s and deterministic UUIDv5 `highlight_id`s, with PostgreSQL first-writer `ResolvedSeedDecision` stability across crash-window retries.
- **No Retraction:** Once a highlight emits to `livestream.highlights.ready`, it is never modified or retracted.
- **Empty Final Sentinel:** Sessions with zero highlights still emit `is_final_batch = true` so `serving/cutter/` marks `READY`.
- **Constant Memory:** Hot ring buffer and bounded `df_count` (`max_df_vocab_size = 8192`, keeping total serialized RocksDB session state strictly under 2 MB) stay `O(1)` across 4-hour broadcasts even under unbounded ASR vocabulary growth.
