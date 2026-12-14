# Video Chunking, Timestamp Re-Alignment & Zero-Edit Clip Cutting Spec

> **Layer:** Master Specifications
> **Purpose:** Define deterministic audio chunking math, overlap deduplication, interval merging, and zero-edit FFmpeg cutting rules

---

## 1. Overlapping Audio Chunking Math

Long livestream videos (`duration_sec = D`) are split into 16 kHz mono FLAC (or WAV fallback) chunks before entering Kafka.
Let:
- `C = CHUNK_DURATION_SEC` (default `30.0` seconds)
- `O = CHUNK_OVERLAP_SEC` (default `5.0` seconds)
- `S = C - O` = stride between chunk starts (default `25.0` seconds)

For chunk index `i = 0, 1, 2, ...`:
- `chunk_start_sec(i) = i * S`
- `chunk_end_sec(i) = min(chunk_start_sec(i) + C, D)`
- Stop after emitting chunk `i` where `chunk_end_sec(i) >= D` (mark `is_last_chunk = true`).
- If the uncovered remainder after chunk `i` is shorter than `1.0` second (`0 < D - chunk_end_sec(i) < 1.0`), extend chunk `i` to `D` and mark it final.
- The first chunk reports `overlap_sec = 0`; later chunks report the overlap with the preceding chunk.

For videos with an audio stream, pad uncovered parts of each window with silence without shifting source audio timestamps.
Before creating a chunk record or event, verify the FLAC contains decodable mono audio at 16 kHz for the planned window within sample precision.
An exhausted probe or extraction deadline fails the job and sends `MEDIA_TIMEOUT` to the ingest dead-letter topic.

Example (`D = 68s`, `C = 30s`, `O = 5s`, `S = 25s`):
- `chunk 0`: `[0.0, 30.0]`
- `chunk 1`: `[25.0, 55.0]` (5s overlap with chunk 0 on `[25.0, 30.0]`)
- `chunk 2`: `[50.0, 68.0]` (`is_last_chunk = true`, 5s overlap with chunk 1 on `[50.0, 55.0]`)

---

## 2. Global Timestamp Re-Alignment & Overlap Deduplication

Commercial STT providers return timestamps relative to the chunk file `[0.0, chunk_duration]`.

1. **Global Offset Shift:**
   - For every word or segment `(local_start, local_end, text)` in `chunk_i`:
   - `global_start = round(chunk_start_sec(i) + local_start, 3)`
   - `global_end = round(chunk_start_sec(i) + local_end, 3)`

2. **Deterministic Midpoint Cut for Overlapping Regions (`i > 0`):**
   - Chunk `i - 1` and chunk `i` overlap on `[chunk_start_sec(i), chunk_start_sec(i) + O]`.
   - Define the handoff boundary `handoff_sec(i) = chunk_start_sec(i) + (O / 2.0)` (for default `O = 5.0`, `handoff_sec = chunk_start_sec(i) + 2.5`).
   - Keep a segment/word from `chunk_{i-1}` if its midpoint `(global_start + global_end) / 2.0 < handoff_sec(i)`.
   - Keep a segment/word from `chunk_i` if its midpoint `(global_start + global_end) / 2.0 >= handoff_sec(i)`.
   - Because each handoff boundary partitions the timeline cleanly, no duplicate words appear at chunk seams while words split near edges retain full acoustic context in at least one chunk.

3. **Sentence / Segment Normalization:**
   - Normalized transcript segments follow the exact field contract `{"start": float, "end": float, "text": str}` (plus `segment_index`), preserving schema compatibility with `data/transcripts/<live_id>.jsonl` in `labeling/`.

---

## 3. Sliding Window Inference & Interval Consolidation

1. Spark groups deduplicated global transcript segments by `job_id` ordered by `global_start`.
2. Segments are packed into sliding context windows of `W = MODEL_WINDOW_SEGMENTS` (default `64`) with stride `MODEL_WINDOW_STRIDE` (default `32`).
3. A segment `s` at global index `idx` has finalized `p_mean(s)` once all sliding windows covering `idx` have been scored (`idx < next_unscored_win_start`), computed as the arithmetic mean of predicted highlight probabilities across those windows.
4. While streaming, publish `F` (`finalized_until_sec`) as the minimum of the last finalized segment's `end_sec` and the lower bound on future segment starts.
   - The future-start bound is the minimum of the earliest `start_sec` of any buffered, unscored, or held segment and `chunk_end_sec - CHUNK_OVERLAP_SEC` for every non-final chunk awaiting its successor, clamped to zero for the video timeline.
   - A geometry-failed chunk contributes no transcript or trusted overlap bound.
   - Once all chunks `0..total_chunks-1` are accounted for and the tail is scored, publish `F = max(max_chunk_end_sec, last_segment_end_sec)`.
5. **Safe-to-Emit Mid-Video Frontier & Interval Merging:**
   - Mark finalized segment `s` positive when `p_mean(s) >= MODEL_CONFIDENCE_THRESHOLD` (default `0.50`).
   - Merge consecutive positive segments into candidate intervals `[start_sec, end_sec]`.
   - Merge two adjacent intervals `[a_start, a_end]` and `[b_start, b_end]` whenever `b_start - a_end <= CLIP_MERGE_GAP_SEC` (default `10.0s`, optional same-label constraint when `label` is present).
   - A candidate interval `[start_sec, end_sec]` with duration `>= CLIP_MIN_DURATION_SEC` (default `5.0s`) is **safe to emit mid-video** immediately once `F - end_sec > CLIP_MERGE_GAP_SEC` (strictly greater, guaranteeing no subsequent chunk can merge into it).
   - Trailing intervals within `CLIP_MERGE_GAP_SEC` of `F` stay in Spark state until `F` advances past `end_sec + CLIP_MERGE_GAP_SEC` or all chunks `0..total_chunks-1` (including `is_last_chunk = true`) complete, at which point Spark scores any partial tail window and flushes remaining intervals (`is_final_batch = true`).
   - Compute interval `confidence = mean(p_mean(s))` over member segments, derive deterministic lowercase UUIDv5 `highlight_id` from `(job_id, start_ms, end_ms)`, and compute display `rank` dynamically at query time (`confidence DESC, start_sec ASC`) rather than blocking clip cutting.

---

## 4. Zero-Edit FFmpeg Clip Cutting Rules

The output must contain raw extracted video/audio cuts with **zero post-processing edits**.

### Input Access Across Incremental Mid-Video Batches
- **Primary Input (`HTTP Range` Presigned URL):** Pass a short-lived MinIO presigned URL as `<input_video_mp4>` so FFmpeg fetches only the needed byte ranges around `<start_sec>`..`<end_sec>` rather than re-downloading a multi-GB `video.mp4` on every mid-video batch.
- **Fallback Input (Per-Job Local Temp Cache):** When a non-faststart MP4 or accurate-seek re-encode requires local file access, cache `video.mp4` under `/tmp/cutter/<job_id>/video.mp4`, reuse it across batches for that `job_id`, and remove it on `is_final_batch = true` (backed by a container TTL/LRU sweeper for crash recovery).

### Primary Mode (`CLIP_CUT_MODE=stream_copy`, Default)
```bash
ffmpeg -hide_banner -loglevel error -y \
  -ss <start_sec> -to <end_sec> -i <input_video_mp4> \
  -c copy -avoid_negative_ts make_zero -movflags +faststart \
  <output_clip_mp4>
```
- Runs at disk I/O speed (~0.1-0.5s per clip) with negligible CPU usage on a 4-core laptop.
- Preserves original resolution, bitrate, audio codec, and aspect ratio bit-for-bit.

### Keyframe Snap Check & Accurate Fallback
- After stream-copy extraction, probe actual cut start/duration via `ffprobe` (or check keyframe index before cutting).
- If the nearest preceding keyframe causes start/duration drift greater than `CLIP_MAX_KEYFRAME_SNAP_SEC` (default `2.0s`) and `CLIP_CUT_MODE` permits fallback (`stream_copy_with_fallback` or explicit `accurate_reencode`), extract with input+output accurate seek and plain codec re-encode:
```bash
ffmpeg -hide_banner -loglevel error -y \
  -ss <start_sec> -to <end_sec> -i <input_video_mp4> \
  -c:v libx264 -preset veryfast -crf 20 -c:a aac -movflags +faststart \
  <output_clip_mp4>
```
- **Strictly Forbidden Flags:** Never pass `-vf`, `-af`, `drawtext`, `subtitles`, `crop`, `pad`, `scale`, `overlay`, or `setpts`.
