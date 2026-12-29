# Big Data Streaming Pipeline Mechanics

> **Layer:** Layer 1 - Foundations
> **Audience:** Pipeline engineers implementing `serving/collector/`, `serving/spark/`, `serving/model_service/`, `serving/cutter/`, and `serving/vlm_worker/`

---

## 1. Stateless vs. Stateful Partitioning Duality

Mixing heavy stateless encoders with ordered stateful sequence logic under a single Kafka partition key creates severe bottlenecks.
This pipeline explicitly separates them across Kafka topic boundaries:

| Workload Type | Stages | Partition Key | Why |
| :--- | :--- | :--- | :--- |
| **Stateless (max horizontal fan-out)** | STT + Hallucination Filter, SigLIP `/v1/encode`, FFmpeg Cutter, Async VLM Worker | `session_id:seg_bucket` or `clip_id` | Even one 4-hour livestream fans out across multiple parallel workers for heavy CPU/GPU/API work |
| **Stateful (strict temporal order)** | Online z-score, `img_sum`/`df_count` running stats, `model2` causal sequence, `group_runs`, `+195s` lookahead, `finish()` | `session_id` | Guarantees deterministic ordering, exact `O(1)` running statistics, and replay-safe checkpoint recovery |

---

## 2. Scaling Pipeline 2 from `O(N^2)` to `O(1)` (Mathematically Identical)

The reference prototype in `highlight-expansion/HUONG_DAN.md` reads **all session frames `0..end`** on every highlight call to compute:
- `image[:end].mean(0)` (background subtraction so SigLIP compares products rather than the same room/host), and
- `tfidf(grams[:end])` (dense matrix over the entire broadcast; ~115 MB per call on a 4-hour live = 2,880 frames).

To eliminate S3 read amplification and RAM spikes while preserving **bit-for-bit identical math (`IoU = 0.81`)**, Spark maintains two lightweight **sufficient statistics** inside per-session checkpointed RocksDB state:

1. **Exact Running Image Mean in `O(1)` (3 KB/session):**
   - Maintain `img_sum: float32[768]` and `img_count: int`.
   - On each new valid frame `v_k`: `img_sum += v_k; img_count += 1`.
   - When a seed resolves at `end = seed + 37`: `global_img_mean = img_sum / max(1, img_count)` equals `image[:end].mean(0)`.
   - `/v1/expand` fetches **only the local ~70-frame slice `[first - 9, end)`** (~105 KB instead of ~4.5 MB).

2. **Bounded Running Session TF-IDF in `O(1)` (~500x Less RAM):**
   - Maintain `df_count: dict[str, int]` (frame document frequency for unigrams and bigrams), `df_last_seen: dict[str, int]`, and `total_frames: int` (< 1 MB/session).
   - Cap `len(df_count) <= max_df_vocab_size` (`8192` by default) by deterministically evicting lowest-frequency, oldest-last-seen entries `(count, last_seen_frame, gram)` ascending while preserving active `frame_grams` hot-window vocabulary first.
   - This bounds RocksDB serialized checkpoint state strictly under 2 MB even on multi-hour broadcasts with unbounded unique ASR tokens, preserving all recurring `df >= 4` terms ahead of stale `df < 4` noise.
   - Because `word_same` and `word_cut` for `[first, last)` only read frames inside `[first - 9, end)` (~70 frames), filter `kept = {g : 4 <= df_count[g] <= 0.25 * end}` and construct the TF-IDF matrix **strictly for those ~70 frames and their active vocabulary** (~300-600 columns = **< 200 KB**), weighted by `log(end / df_count[g])`.
   - Exact equivalence to `HUONG_DAN.md` on all `df >= 4` vocabulary, cutting memory ~500x and CPU latency from ~70 ms to ~5-10 ms independent of livestream length (10 min or 10 hours).

3. **Bounded Hot Ring-Buffer Eviction:**
   - Because `cut[first]` reads `9` frames before `first = seed - 24`, the oldest frame any pending seed requires is **`seed - 33`**.
   - Evict hot per-frame entries strictly older than `min(open_run_start, earliest_pending_seed, current_frame) - 35` (~175s before oldest pending seed, **~0.5-1.5 MB/session**).
   - Cold embeddings and transcripts remain durably in MinIO Parquet (`features/<session_id>/`).

---

## 3. Checkpoint-Consistent State & Durable Feature Store

Per [ADR-011](../decisions/011-spark-state-and-minio-feature-store-over-redis.md):
- **Split-Brain Prevention:** Keeping mutable counters (`img_sum`, `df_count`, `open_run`, `pending_seeds`) inside Spark RocksDB checkpointed state guarantees atomic consistency with Kafka offsets on crash recovery and replay, avoiding double-counting.
- **Durable Feature Store:** Storing immutable embeddings and transcripts in MinIO Parquet guarantees pending seeds never lose frames under memory pressure.

---

## 4. End-to-End Micro-Batch Execution Flow

1. **Tier 0A (`livestream.media.segments`):** Collector closes a 10s `.ts` segment, probes exact bounds via `ffprobe`, aligns Webcast events via `timestamp_iso - recording.started_at`, updates in-memory `active_shopping_snapshot`, uploads `.ts`, overlapped `.flac`, 5s frame `_frames.tar` (`IMAGES_PER_FRAME=1`), and `.jsonl`, and publishes anonymous 5s chat counts plus `active_shopping_snapshot` keyed by `session_id:seg_bucket`.
2. **Tier 0B (`livestream.frames.ready`):** Stateless workers run `STTProvider` + shared **STT Hallucination Filter** + 2s midpoint overlap dedup (writing `segments_<k>.jsonl`) and call batched `POST /v1/encode` (writing `frames_<from>_<to>.parquet` `float16[768]`), re-keying lightweight references plus `segment_metadata` (on both `stt` and `encode`) by `session_id`.
   On permanent segment failure (DLQ), Tier 0B emits a `"status": "DEGRADED"` tombstone so Spark never deadlocks.
3. **Tier 1 - Pipeline 1 (`livestream.highlights.seeds`):** Spark `applyInPandasWithState` (RocksDB) advances frames sequentially by `frame_index`, updates causal z-score, `img_sum`, `df_count`, calls batched `POST /v1/model2/predict` (micro-batch batching, HTTP keep-alive, bounded timeouts, missing-chat flags during `DEVICE_BLOCKED`), runs stateful `group_runs(gap=2, shortest=3, longest=12)`, selects the **last frame** as `seed_frame`, persists `highlight_seeds`, and emits `livestream.highlights.seeds`.
4. **Tier 2 - Pipeline 2 (`livestream.highlights.ready` -> `livestream.clips.cut`):**
   - When `finalized_until_sec >= seed_sec + 195.0` (or `is_final_segment=true`), Spark snapshots `img_sum`/`df_count` at exact `frame == seed + 37` and calls `POST /v1/expand` with `total_frames` (`end`) and `running_df_counts` pruned strictly to the local slice `[max(0, first - 9), end)` vocabulary (auto-fallback to `[-60s, +120s]` if `mode="fixed"`, `>20%` missing images, or HTTP error).
   - Applies chronological `finish(min_sec=20, max_sec=300)` without merging adjacent bursts by time (excluding `DROPPED_SHORT`/`SKIPPED_COVERED` from `total_highlights_emitted`), assigns UUIDv5 `highlight_id`, emits `livestream.highlights.ready` with covering `.ts` `segment_uris` and `active_shopping_snapshot_at_start` (always emitting an `is_final_batch=true` sentinel).
   - `serving/cutter/` concatenates `.ts` segments with zero-edit FFmpeg `-c copy` (~0.3s/clip), saves `clip.mp4`, persists `clips` (`cut_status='READY'`, `vlm_status='PENDING'`), and emits `livestream.clips.cut` (forwarding `active_shopping_snapshot_at_start`).
5. **Tier 3 - Pipeline 3 (`livestream.clips.ready`):** Independent `serving/vlm_worker/` consumes `livestream.clips.cut` (keyed by `clip_id`), uses existing SigLIP vectors to select 4-6 diverse keyframes (cutting VLM token cost ~90%), extracts JPEGs via Python `tarfile`, invokes `VLMProvider` (with per-replica token bucket, `Retry-After` backoff with jitter, and Kafka `consumer.pause()`/`resume()`) passing transcript + `active_shopping_snapshot_at_start` + in-clip `OecLiveShoppingEvent` snapshots, saves `product.jpg`, updates `clips` (`vlm_status='READY'`), and emits `livestream.clips.ready`.

---

## 5. Failure Isolation & Recovery

- **TikTok `DEVICE_BLOCKED`:** Collector continues video/audio as `ws_status='DEGRADED'`; `model2` receives dual-chat missing flags; Pipeline 2 expands from SigLIP + STT; Pipeline 3 runs VLM without shopping snapshots.
- **Slow or Failing VLM:** Isolated entirely behind `livestream.clips.cut`; raw clips remain playable/downloadable immediately while VLM retries or dead-letters (`vlm_status='FAILED'`).
- **Join-Barrier Deadlock Protection:** Tier 0B emits a `"status": "DEGRADED"` tombstone on `livestream.frames.ready` whenever routing a failed segment to DLQ, and Spark enforces a safety-net `SEGMENT_JOIN_TIMEOUT_SEC=30` so one missing modality never freezes `finalized_until_sec`.
- **Cutter Terminal State Safety:** On permanent cut failure, `serving/cutter/` idempotently upserts `clips` (`cut_status='FAILED'`, `vlm_status='FAILED'`) keyed on `UNIQUE(highlight_id)` so `sessions.status` transitions cleanly to `'PARTIAL'` instead of stalling in `'FINALIZING'`.
- **Out-of-Order Segments & Crashes:** Spark buffers by `frame_index` until contiguous coverage or join timeout advances; RocksDB checkpoints, deterministic UUIDv5 keys, and PostgreSQL first-writer `ResolvedSeedDecision` recovery prevent duplicate rows or second clip identities across crash retries.
- **State TTLs:** Completed session tombstones expire after `SPARK_COMPLETED_STATE_TTL_SEC=3600`; stalled incomplete sessions expire after `SPARK_STALLED_STATE_TTL_SEC=86400`.
