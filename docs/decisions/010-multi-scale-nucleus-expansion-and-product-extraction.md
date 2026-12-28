# ADR-010: Four-Tier / Three-Pipeline Big Data Highlight Architecture (Single-Pass Features, O(1) Expansion, Async VLM)

> **Status:** Accepted
> **Date:** 2026-12-28 (Updated 2026-12-29)
> **Supersedes:** [ADR-004](004-served-ai-model-service-and-contract.md) and [ADR-007](007-incremental-mid-video-highlight-emission-and-cutting.md)
> **Related:** [ADR-009](009-auto-monitored-tiktok-live-and-replay-ingestion.md), [ADR-011](011-spark-state-and-minio-feature-store-over-redis.md)

---

## 1. Context

The team's empirical Pipeline 2 specification (`highlight-expansion/HUONG_DAN.md`, measured on 37 products across 4 channels and 17 real interaction peaks) established strong, data-backed findings:
- **Same-product expansion works without an LLM:** Reusing SigLIP `768`-dim image embeddings from `model2`, Vietnamese STT transcripts (TF-IDF within the session), transition cues, and relative minutes before/after a seed via a 6-feature linear head (`expansion_head.json`) achieves **IoU = 0.81** in ~70 ms CPU (no `e5-small` or `bge-m3` needed).
- **Adjacent frames are runs, not independent highlights:** Each interaction peak spawns a contiguous run of positive 5-second frames; 9 of 17 runs on channel A cross a product switch, so choosing the **LAST frame of the run** as `seed_frame` matches the triggering product 17/17 times (+0.10 IoU over the midpoint).
- **Wider lookahead is required:** Viewer price-confirmation peaks occur a median of 57 seconds after the host starts pitching a product, and sales pitches run 20-300 seconds; probing `-120s` to `+180s` (`BACK=24`, `AHEAD=36`, wait `seed + 195s`) prevents truncating real product clips.
- **Naive full-history recomputation does not scale:** Calling `image[:end].mean(0)` and dense `tfidf(grams[:end])` from frame 0 on every highlight is `O(N^2)` in S3 read amplification and memory (~115 MB per call on a 4-hour broadcast).
- **VLM product extraction is expensive:** Running a Vision-Language Model (VLM) on every 5-second frame is infeasible, whereas running it asynchronously only on finalized clips cuts calls by 50-100x.

## 2. Decision

Adopt a **Four-Tier / Three-Pipeline Big Data Architecture** with strict decoupling between stateless fan-out, stateful sequence logic, zero-edit cutting, and asynchronous VLM enrichment:

1. **Tier 0B - Stateless Multimodal Feature Extraction (`session_id:seg_bucket` partitioning):**
   - Fan out `livestream.media.segments` across parallel workers even within a single livestream.
   - Run pluggable `STTProvider` (unified with `training/` STT choice) followed by a shared **STT Hallucination Filter** (strips repetitive n-gram loops, music hallucinations, and channel-promo boilerplate) and midpoint 2s overlap deduplication, writing immutable `features/<session_id>/segments_<seg_idx>.jsonl`.
   - Call `POST /v1/encode` (batched SigLIP `siglip-base-patch16-224` + audio encoder) **EXACTLY ONCE per 5-second frame**, writing immutable `features/<session_id>/frames_<from>_<to>.parquet` (`frame_index`, `has_image`, `image_vector` float16[768], `audio_vector`).
   - Emit Claim-Check `livestream.frames.ready` re-keyed strictly by `session_id`.

2. **Tier 1 - Pipeline 1: 5-Second Highlight Detector (`session_id` stateful, Spark RocksDB):**
   - Maintain exact causal online running statistics inside Spark checkpointed state: running mean/std for causal z-score, `img_sum: float32[768]` + `img_count` (3 KB/session), and `df_count: dict[str, int]` + `total_frames` (< 1 MB/session).
   - Call `POST /v1/model2/predict` (causal sequence model looking back 12-36 frames = 60-180s with explicit missing-modality flags, including simultaneous dual-chat dropout for `DEVICE_BLOCKED`).
   - Apply `HIGHLIGHT_SEED_THRESHOLD=0.50` and stateful `group_runs(gap=2, shortest=3, longest=12)`, selecting the **last frame** as `seed_frame`.
   - Persist `highlight_seeds` and emit `livestream.highlights.seeds`. Pipeline 1 contains **zero expansion or product-extraction logic**.

3. **Tier 2 - Pipeline 2: `O(1)` Same-Product Expansion & Zero-Edit Cutting:**
   - Buffer each `seed_frame` until `finalized_until_sec >= seed_sec + 195.0` (180s lookahead + 15s word-window padding) or `is_final_segment = true`.
   - Evict hot ring-buffer entries older than `min(open_run_start, earliest_pending_seed, current_frame) - 35` (~175s before oldest pending seed, covering `first - 9 = seed - 33` needed by `word_cut`).
   - Call `POST /v1/expand` (~5-70 ms CPU, pure NumPy + `expansion_head.json`) passing `O(1)` `running_img_mean` and `df_count` so the service reads only the local ~70-frame slice `[first - 9, end)` (~140 KB instead of ~115 MB full-session dense TF-IDF; mathematically identical to `HUONG_DAN.md`).
   - Compute the 6 sign-constrained features (`image_same`, `word_same`, `word_cut`, `cue_count`, `minutes_before`, `minutes_after`) relative to `±15s` (`REF=3`), evaluate linear log-odds, and select the contiguous span containing `seed` via 2-way Kadane `argmax(cumsum)`.
   - Fall back automatically to fixed `[-60s, +120s]` if `mode == "fixed"`, `> 20%` of window frames lack images (<= 20% forward-fills previous vector), or `/v1/expand` fails after retries.
   - Apply chronological `finish(min_sec=20, max_sec=300)` without merging adjacent bursts by time (skip `seed_sec < last_emitted_end_sec`, clamp `start = max(start, last_emitted_end_sec)`).
   - Emit `livestream.highlights.ready` with covering `.ts` `segment_uris`.
   - `serving/cutter/` concatenates covering `.ts` segments with zero-edit FFmpeg `-c copy` (~0.3s/clip; filter-free re-encode fallback if drift > `2.0s`), saves `clips/<session_id>/<highlight_id>.mp4`, persists `clips` (`vlm_status='PENDING'`), and emits `livestream.clips.cut`.

4. **Tier 3 - Pipeline 3: Async Post-Clip VLM Product Enrichment (`serving/vlm_worker/`):**
   - Independent consumer group reading `livestream.clips.cut` (keyed by `clip_id`), guaranteeing **zero backpressure** on Spark or Cutter.
   - Reuses existing SigLIP vectors from `features/<session_id>/frames_*.parquet` to sample **4-6 diverse, seed-proximal keyframes** (cutting VLM token cost ~90%), extracted directly from `_frames.tar` via Python `tarfile` (zero FFmpeg filters).
   - Calls pluggable `VLMProvider` (`mock`, `gemini`, or `openai_compatible` for Qwen2.5-VL / InternVL / hosted APIs) with selected keyframes + full clip STT transcript + optional `OecLiveShoppingEvent` snapshots -> extracts `{product_name, price_text, promo_text, product_confidence, best_frame_index}`.
   - Uploads `clips/<session_id>/<highlight_id>_product.jpg`, updates PostgreSQL `clips` (`vlm_status='READY'`), and emits `livestream.clips.ready` so the dashboard enriches clip cards progressively via SSE.

## 3. Alternatives Considered

- **Run SigLIP inside `/v1/model2/predict` and re-run inside `/v1/expand`:** Rejected because ~0.6 s/image CPU cost would bottleneck every channel and double GPU/CPU spend; Tier 0B single-pass Feature Store serves all three pipelines from one computation.
- **Load full session vectors `0..end` inside `/v1/expand`:** Rejected due to `O(N^2)` S3 read amplification and ~115 MB dense TF-IDF matrices per 4-hour broadcast; `O(1)` running statistics give bit-for-bit identical scores at constant cost.
- **Run VLM synchronously inside Spark or Cutter:** Rejected because 2-10s/clip VLM latency or API rate limits would stall Kafka offsets and delay playable clips.
- **Use a separate text embedding model (`e5-small` / `bge-m3`) for expansion:** Rejected based on `HUONG_DAN.md` empirical results showing `e5-small` receives zero weight and `bge-m3` does not outperform simple session TF-IDF.

## 4. Consequences

- **Positive:** Mathematically aligned with real team experiments (`IoU = 0.81`), constant `O(1)` expansion memory and I/O regardless of livestream duration, independent horizontal scaling per tier, zero VLM backpressure on core clip delivery, and full mock/fallback support for 15 GiB laptop runs.
- **Trade-offs:** Clips appear ~3 minutes 15 seconds (`+195s` lookahead) after a peak moment during live broadcasts (acceptable per team spec and fast-forwarded in Live Replay demos); production weights require team-annotated product boundaries (~15 streamers / ~150 products) before replacing the experimental `expansion_head.json`.
