# Media Segmenting, `O(1)` Expansion Math & Zero-Edit Clip Cutting Spec

> **Layer:** Master Specifications
> **Reference:** Aligned with `highlight-expansion/HUONG_DAN.md` (IoU `0.81` reference math) scaled to `O(1)` streaming
> **Purpose:** Lock exact timing, clock sync, STT filtering, `group_runs`, 6-feature expansion, `finish()`, zero-edit cutting, and VLM keyframe sampling rules

---

## 1. Rolling 10s Segmenting, Clock Sync & 5s Frame Cadence (Tier 0A)

- `SEG_DURATION_SEC = 10`, `FRAME_SEC = 5`, `IMAGES_PER_FRAME = 1` (default, supports `1..5`), `AUDIO_OVERLAP_SEC = 2.0`.
1. **Session Clock Lock:** Record `recording.started_at` when FFmpeg writes the first frame; align every Webcast event using `timestamp_iso - recording.started_at` (avoiding the measured 2.6-2.9s `elapsed_sec` drift).
2. **Reconnect Rule:** Any stream disconnect/reconnect opens a **new `session_id`** so `frame_index = k` covers `[5k, 5k+5)` contiguously with no gaps.
3. **Rolling MPEG-TS:** Run FFmpeg `-c copy -f segment -segment_time 10 -reset_timestamps 0` into `seg_XXXXX.ts`; probe true bounds with `ffprobe` so `actual_start_sec(k) = actual_end_sec(k - 1)` and `actual_end_sec(k) = round(actual_start_sec(k) + d_k, 3)`.
4. **Overlapped FLAC:** For `k > 0`, prepend the final `2.0s` of `seg_{k-1}.ts` (`audio_start_sec = max(0.0, actual_start_sec(k) - 2.0)`) and export 16 kHz mono FLAC.
5. **5s Frame Bundle:** Extract `IMAGES_PER_FRAME` (`1..5`, default `1`) JPEGs per fixed 5-second frame `k` (~480 px width) at `(k + (i + 0.5) / IMAGES_PER_FRAME) * FRAME_SEC` into `seg_XXXXX_frames.tar` (`frame_XXXXXX.jpg` when `1`, `frame_XXXXXX_i.jpg` when `> 1`).
6. **Anonymous Chat Counts & Pinned Product Context:** Aggregate `comments_count`, `sales_keywords_count`, `likes_count`, `gift_diamonds`, `shares_count`, `follows_count`, `joins_count`, `viewer_count`, and `shopping_events_count` per 5s frame (never send usernames or user IDs into Kafka), and track the latest pinned `OecLiveShoppingEvent` in memory per session as nullable `active_shopping_snapshot`.

---

## 2. STT Overlap Dedup & Hallucination Filter (Tier 0B)

1. **Global Offset Shift:** Add `audio_start_sec(k)` to segment-local `(start_sec, end_sec)`.
2. **Midpoint Seam Deduplication (`k > 0`):** With `handoff_sec(k) = actual_start_sec(k) - (AUDIO_OVERLAP_SEC / 2.0)`, keep segments/words from `seg_{k-1}` whose midpoint `< handoff_sec(k)` and from `seg_k` whose midpoint `>= handoff_sec(k)`.
3. **Shared STT Hallucination Filter:** Drop empty/punctuation-only text, repetitive n-gram loops (`>= 3` repeats in one segment), and channel-promo hallucination boilerplate before writing `features/<session_id>/segments_<k>.jsonl`.

---

## 3. Pipeline 1: `group_runs` Last-Frame Seed Selection

Defaults: `HIGHLIGHT_SEED_THRESHOLD = 0.50`, `HIGHLIGHT_RUN_GAP_FRAMES = 2`, `HIGHLIGHT_RUN_MIN_FRAMES = 3`, `HIGHLIGHT_RUN_MAX_FRAMES = 12`.

1. Frame `k` is positive (`1`) when `model2_score >= HIGHLIGHT_SEED_THRESHOLD`, else `0`.
2. Extend the open run if `k - run_end <= gap + 1` and `k - run_start < longest`; otherwise close the open run.
3. Also close the open run when `3` consecutive finalized `0` frames pass, on reaching `12` frames (`60s`), or on `is_final_segment = true`.
4. Discard runs shorter than `3` frames (`15s`).
5. Set **`seed_frame = run_end_frame`** (the **last frame** of the run, empirically matching the triggering product 17/17 times vs. 8/17 for the first frame).

---

## 4. Pipeline 2: `O(1)` 6-Feature Same-Product Expansion (`HUONG_DAN.md`)

Parameters from `expansion_head.json`: `FRAME_SEC = 5`, `BACK = 24` (`-120s`), `AHEAD = 36` (`+180s`), `REF = 3` (`±15s`), `fallback_sec = [60, 120]`.

1. **Lookahead Gate & Exact Snapshot:** Advance Spark frames sequentially by `frame_index` inside each micro-batch so fast replay (`4x`/`max`) never drifts running counters past the horizon.
   Wait until `finalized_until_sec >= seed_sec + 195.0` (180s lookahead + 15s word-window padding) or `is_final_segment = true`, freezing/snapshotting `img_sum`/`df_count` at exact `end = min(available_frames, seed + AHEAD + 1)` (`seed + 37` when unbounded).
2. **Probe Window & Local Slice:**
   - Probe range: `first = max(0, seed - BACK)`, `last = min(end, seed + AHEAD)`.
   - Fetch only the local slice **`[max(0, first - 9), end)`** (~70 frames) from MinIO `features/<session_id>/` (never frames `0..first-10`).
3. **`O(1)` Sufficient Statistics (Identical to Full-Session Reference):**
   - `global_img_mean = img_sum / max(1, img_count)` accumulated over `0..end` in Spark RocksDB state.
   - `kept = {g : 4 <= df_count[g] <= 0.25 * total_frames}` where `total_frames = end`, weighted by `log(total_frames / df_count[g])`.
   - Spark prunes `running_df_counts` sent to `POST /v1/expand` strictly to the active vocabulary appearing inside `[max(0, first - 9), end)` and constructs the TF-IDF matrix over those ~70 local frames (< 200 KB).
4. **Six Features for Every Frame `i` in `[first, last)`:**
   - `image_same`: cosine of mean-subtracted SigLIP vector vs. `±REF` centroid around `seed`, smoothed over 25s (`[i-2..i+2]`).
   - `word_same`: cosine of 20s-window TF-IDF vector (`[5i-7.5s, 5i+12.5s]`, valid if `>= 5` words) vs. `±REF` centroid, smoothed over 25s.
   - `word_cut`: max topic-shift `cut[j] = 1 - cos(mean(x[j-9:j-1]), mean(x[j+1:j+9]))` for `j` between `i` and `seed`.
   - `cue_count`: count (capped at `2`) of transition cues (`{"qua mã", "qua mà", "hoa mã", "hết mã", "tiếp tục", "tiếp theo"}`) between `i` and `seed`.
   - `minutes_before`: `max(0, (seed - i) * 5 / 60)`.
   - `minutes_after`: `max(0, (i - seed) * 5 / 60)`.
5. **Log-Odds & 2-Way Kadane Span Selection:**
   - `odds = ((features - mean) / std) @ weight + bias`.
   - `start = seed - argmax(cumsum(odds[at::-1]))`, `stop = seed + argmax(cumsum(odds[at:]))`.
   - Output `start_sec = start * 5`, `end_sec = (stop + 1) * 5`.
6. **Fallback Rule:** Return fixed `[max(0, seed_sec - 60), min(end * 5, seed_sec + 120)]` (`mode = "fixed"`) when `expansion_head.json` has `mode = "fixed"`, when `> 20%` of window frames lack images (`<= 20%` forward-fills previous vector), or when `/v1/expand` fails after retries.
7. **Streaming `finish()` (No Retraction, No Time-Gap Merging):**
   - Process seeds chronologically.
   - Skip any seed with `seed_sec < last_emitted_end_sec`.
   - Clamp `start_sec = max(start_sec, last_emitted_end_sec)` and enforce `20.0 <= end_sec - start_sec <= 300.0`; seeds marked `SKIPPED_COVERED` or `DROPPED_SHORT` are excluded from `total_highlights_emitted`.
   - Never modify or retract clips already emitted to `serving/cutter/`.

---

## 5. Zero-Edit Multi-Segment Cutting & VLM Keyframe Selection

1. **Zero-Edit FFmpeg `concat` Cut (`serving/cutter/`):**
   - Download only the ordered `seg_XXXXX.ts` files covering `[start_sec, end_sec)`.
   - Compute `local_start = max(0.0, start_sec - first_seg.actual_start_sec)` and `local_end = local_start + (end_sec - start_sec)`.
   ```bash
   ffmpeg -hide_banner -loglevel error -y \
     -f concat -safe 0 -i <concat_list.txt> \
     -ss <local_start> -to <local_end> \
     -c copy -avoid_negative_ts make_zero -movflags +faststart \
     <output_clip_mp4>
   ```
   - Fallback (no filter flags) if `ffprobe` drift exceeds `CLIP_MAX_KEYFRAME_SNAP_SEC=3.5` (matching typical TikTok 2-4s GOP intervals):
   ```bash
   ffmpeg -hide_banner -loglevel error -y \
     -f concat -safe 0 -i <concat_list.txt> \
     -ss <local_start> -to <local_end> \
     -c:v libx264 -preset veryfast -crf 20 -c:a aac -movflags +faststart \
     <output_clip_mp4>
   ```
   - Forbidden flags in `serving/cutter/`: `-vf`, `-af`, `-filter_complex`, `drawtext`, `subtitles=`, `crop=`, `scale=`, `overlay=`, `setpts=`, `loudnorm`.
2. **SigLIP-Guided Keyframe Selection (`serving/vlm_worker/`):**
   - Load existing SigLIP vectors from `features/<session_id>/frames_*.parquet` over `[start_sec, end_sec)`.
   - Select **4-6 diverse keyframes** (including `seed_frame`, start/middle/end representatives, and greedy max-cosine-distance diversity picks), reducing VLM token cost ~90%.
   - Extract those JPEG bytes directly from `seg_XXXXX_frames.tar` via Python `tarfile` (preferring `frame_XXXXXX.jpg` and falling back to the middle `frame_XXXXXX_i.jpg` sample, with zero FFmpeg invocation) and upload the chosen `best_frame_index` JPEG to `clips/<session_id>/<highlight_id>_product.jpg`.
