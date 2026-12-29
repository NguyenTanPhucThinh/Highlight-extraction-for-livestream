# Execution Checklist: Spark Stateless Fan-Out & Stateful Pipeline 1 + 2 (`O(1)`)

> **Specification:** [spec.md](./spec.md)
> **Status:** Implemented (Phase 4 of Refactor)

---

- [x] Implement Tier 0B micro-batch worker consuming `livestream.media.segments` (`session_id:seg_bucket`), running STT + hallucination filter + 2s midpoint dedup and `POST /v1/encode`, emitting `livestream.frames.ready` (`session_id`, carrying `segment_metadata` on both modalities and `"DEGRADED"` tombstones on DLQ).
- [x] Enable Spark RocksDB State Store config and define serializable `SessionStreamState` (`img_sum`, `img_count`, `df_count`, causal z-score stats, `open_run`, `pending_seeds`, `last_emitted_end_sec`, bounded hot buffer) with `SEGMENT_JOIN_TIMEOUT_SEC=30`.
- [x] Implement batched `POST /v1/model2/predict` (keep-alive pool, bounded timeout) and stateful `group_runs(gap=2, shortest=3, longest=12)` choosing last frame as `seed_frame`, emitting `livestream.highlights.seeds`.
- [x] Implement `+195s` lookahead gate (sequential per-frame snapshot at exact `frame == seed + 37`) calling `POST /v1/expand` with `total_frames` and pruned local-vocab `running_df_counts` (fallback `[-60s, +120s]` on error), chronological `finish(20..300s)` (excluding `DROPPED_SHORT`/`SKIPPED_COVERED` from `total_highlights_emitted`), and ring-buffer eviction (`earliest_active - 35`).
- [x] Persist `timeline_frames_5s`, `highlight_seeds`, `highlights`, `pipeline_metrics`, MinIO Parquet analytics, and emit `livestream.highlights.ready` (forwarding `active_shopping_snapshot_at_start` and always ending with `is_final_batch = true`).
- [x] Verify streaming vs. batch equivalence for `group_runs` (across random splits), out-of-order recovery, checkpoint replay, zero-highlight finalization, and bounded memory over a simulated 3-hour session.
- [x] Run `test_spark_stream_logic.py`, the real-service Spark runtime check (including checkpoint recovery and processing-time join/completed/stalled timeouts), `check_guardrails.py`, and the scoped cumulative Phase 1-4 `pytest` suites.
