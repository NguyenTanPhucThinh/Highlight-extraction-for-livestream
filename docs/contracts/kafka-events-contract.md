# Kafka Events Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Broker:** Apache Kafka (KRaft mode, `KAFKA_BOOTSTRAP_SERVERS`)
> **Payload Policy:** Claim-check JSON only (max 64 KB; raw video, `.ts`, audio, frame, vector, or base64 media bytes strictly forbidden; zero viewer PII)

---

## 1. Topics Overview (7 Canonical Topics)

| Topic | Partitions (Local / VPS) | Partition Key | Producer | Consumer |
| :--- | :---: | :--- | :--- | :--- |
| `livestream.media.segments` | 6 / 32 | `session_id:seg_bucket` | `serving/collector/` | Tier 0B STT & Encoder Workers |
| `livestream.frames.ready` | 6 / 32 | `session_id` | Tier 0B STT & Encoder Workers | `serving/spark/` (Pipeline 1 + 2) |
| `livestream.highlights.seeds` | 3 / 12 | `session_id` | `serving/spark/` (Pipeline 1) | `serving/api/` (SSE) / audit |
| `livestream.highlights.ready` | 3 / 12 | `session_id` | `serving/spark/` (Pipeline 2) | `serving/cutter/` |
| `livestream.clips.cut` | 3 / 12 | `clip_id` | `serving/cutter/` | `serving/vlm_worker/` & `serving/api/` (SSE) |
| `livestream.clips.ready` | 3 / 12 | `session_id` | `serving/vlm_worker/` (or Cutter on empty final) | `serving/api/` (SSE relay) |
| `livestream.pipeline.dlq` | 3 / 6 | `session_id` | Any worker / Spark | Telemetry / Operator replay |

---

## 2. Canonical Envelope Fields

Every Kafka JSON payload must include:
- `schema_version`: `"2.0"`
- `event_id`: UUID v4 string
- `session_id`: lowercase UUID string matching `sessions.id`
- `emitted_at`: ISO-8601 UTC timestamp (`2026-12-29T10:00:00Z`)

---

## 3. Topic Payloads

### 3.1. `livestream.media.segments` (Key: `session_id:seg_bucket`)
Emitted by `serving/collector/` when a rolling 10-second MPEG-TS segment closes and its bundle is uploaded to MinIO.
Chat counters are **strictly anonymous per-5-second-frame aggregates** (zero usernames or viewer IDs).
`active_shopping_snapshot` is nullable and carries the latest pinned `OecLiveShoppingEvent` tracked in collector memory for the active session so downstream VLM enrichment keeps pre-window product context.
Event timestamps are synced via `timestamp_iso - recording.started_at`.
```json
{
  "schema_version": "2.0",
  "event_id": "b62f8c7b-399e-4c4f-b8cc-3f554f6c0901",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-29T10:00:22Z",
  "source_mode": "live",
  "ws_status": "CONNECTED",
  "segment_index": 2,
  "is_final_segment": false,
  "actual_start_sec": 20.04,
  "actual_end_sec": 30.08,
  "audio_start_sec": 18.04,
  "audio_end_sec": 30.08,
  "audio_overlap_sec": 2.0,
  "sample_rate_hz": 16000,
  "video_ts_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/segments/seg_00002.ts",
  "audio_flac_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/audio/seg_00002.flac",
  "frames_tar_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/frames/seg_00002_frames.tar",
  "events_jsonl_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/events/seg_00002.jsonl",
  "active_shopping_snapshot": {
    "product_id": "1729401234",
    "title": "Ao thun cotton form rong",
    "price_text": "99.000d",
    "pinned_at_sec": 12.4
  },
  "frames_5s": [
    {
      "frame_index": 4,
      "frame_entry": "frame_000004.jpg",
      "comments_count": 14,
      "sales_keywords_count": 6,
      "likes_count": 120,
      "gift_diamonds": 10,
      "shares_count": 2,
      "follows_count": 1,
      "joins_count": 8,
      "viewer_count": 540,
      "shopping_events_count": 1,
      "has_chat": true
    }
  ]
}
```

### 3.2. `livestream.frames.ready` (Key: `session_id`)
Emitted by Tier 0B stateless workers once STT (+ hallucination filter) or SigLIP/audio encoding finishes for a segment (no raw embedding arrays in Kafka).
Both `modality="encode"` and `modality="stt"` carry the compact `segment_metadata` object (~1-2 KB, well within the 64 KB Claim-Check limit) so Spark stays self-contained without cross-topic joins or DB polling.
When Tier 0B exhausts retries and routes a segment to `livestream.pipeline.dlq`, it **must** also emit a `"status": "DEGRADED"` tombstone here (`"artifact_uri": null`, `has_image_flags` all `false` for `encode` or `"has_text": false` for `stt`) so Spark advances cleanly without head-of-line deadlocks.
```json
{
  "schema_version": "2.0",
  "event_id": "2c8d04de-8e7b-4f88-9d8c-72a908b90111",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-29T10:00:24Z",
  "segment_index": 2,
  "is_final_segment": false,
  "modality": "encode",
  "status": "OK",
  "frame_indices": [4, 5],
  "has_image_flags": [true, true],
  "has_text": null,
  "features_uri": "s3://highlight-lake/features/9f11a4f4-31be-450b-8c7e-1234567890ab/",
  "artifact_uri": "s3://highlight-lake/features/9f11a4f4-31be-450b-8c7e-1234567890ab/frames_000004_000005.parquet",
  "latency_ms": 620,
  "segment_metadata": {
    "ws_status": "CONNECTED",
    "actual_start_sec": 20.04,
    "actual_end_sec": 30.08,
    "video_ts_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/segments/seg_00002.ts",
    "frames_tar_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/frames/seg_00002_frames.tar",
    "events_jsonl_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/events/seg_00002.jsonl",
    "active_shopping_snapshot": {
      "product_id": "1729401234",
      "title": "Ao thun cotton form rong",
      "price_text": "99.000d",
      "pinned_at_sec": 12.4
    },
    "frames_5s": [
      {
        "frame_index": 4,
        "frame_entry": "frame_000004.jpg",
        "comments_count": 14,
        "sales_keywords_count": 6,
        "likes_count": 120,
        "gift_diamonds": 10,
        "shares_count": 2,
        "follows_count": 1,
        "joins_count": 8,
        "viewer_count": 540,
        "shopping_events_count": 1,
        "has_chat": true
      }
    ]
  }
}
```
When `"modality": "stt"`, `has_text` is `true` (or `false` on a `"DEGRADED"` tombstone) and `artifact_uri` points to `features/<session_id>/segments_00002.jsonl`.

### 3.3. `livestream.highlights.seeds` (Key: `session_id`)
Emitted by Pipeline 1 (Spark stateful) when `group_runs(gap=2, shortest=3, longest=12)` closes a positive run and chooses its **last frame** as `seed_frame`.
```json
{
  "schema_version": "2.0",
  "event_id": "71f0a111-1111-4444-8888-222222222201",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-29T10:08:25Z",
  "model_version": "model2-v1-mock",
  "seed_id": "6c4e12aa-4d5e-5f11-9001-123456789001",
  "run_start_frame": 90,
  "run_end_frame": 96,
  "seed_frame": 96,
  "seed_sec": 480.0,
  "run_frame_count": 7,
  "confidence": 0.87
}
```

### 3.4. `livestream.highlights.ready` (Key: `session_id`)
Emitted by Pipeline 2 (Spark stateful) after `+195s` lookahead clears, `POST /v1/expand` runs, and chronological `finish(min_sec=20, max_sec=300)` approves the non-overlapping span.
A final event with `is_final_batch = true` is always emitted when `is_final_segment = true` completes, even when `highlights` is empty.
`total_highlights_emitted` counts only approved highlights actually emitted on this topic; `DROPPED_SHORT` and `SKIPPED_COVERED` seeds are excluded.
Each highlight forwards `active_shopping_snapshot_at_start` (nullable) from the segment metadata covering `start_sec`.
```json
{
  "schema_version": "2.0",
  "event_id": "83f712ea-f0e7-44a0-af43-8a7411b69a22",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-29T10:11:40Z",
  "batch_seq": 0,
  "is_final_batch": false,
  "finalized_until_sec": 675.0,
  "total_highlights_emitted": 1,
  "highlights": [
    {
      "highlight_id": "795e2c81-893c-590f-bad5-12744fc5fc83",
      "source_seed_id": "6c4e12aa-4d5e-5f11-9001-123456789001",
      "run_start_sec": 450.0,
      "seed_sec": 480.0,
      "start_sec": 400.0,
      "end_sec": 600.0,
      "confidence": 0.87,
      "expansion_mode": "learned",
      "head_version": "thu-nghiem-2026-12-28",
      "active_shopping_snapshot_at_start": {
        "product_id": "1729401234",
        "title": "Ao thun cotton form rong",
        "price_text": "99.000d",
        "pinned_at_sec": 395.2
      },
      "segments": [
        {
          "segment_index": 40,
          "actual_start_sec": 399.8,
          "actual_end_sec": 409.9,
          "video_ts_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/segments/seg_00040.ts",
          "frames_tar_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/frames/seg_00040_frames.tar"
        }
      ]
    }
  ]
}
```

### 3.5. `livestream.clips.cut` (Key: `clip_id`)
Emitted by `serving/cutter/` immediately after zero-edit FFmpeg `concat -c copy` finishes so clips become playable right away while Pipeline 3 VLM runs asynchronously.
```json
{
  "schema_version": "2.0",
  "event_id": "a909a812-3bd7-4c11-94b2-200000000005",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-29T10:11:42Z",
  "clip_id": "a1b2c3d4-0000-4000-8000-000000000001",
  "highlight_id": "795e2c81-893c-590f-bad5-12744fc5fc83",
  "batch_seq": 0,
  "is_final_batch": false,
  "start_sec": 400.0,
  "end_sec": 600.0,
  "seed_sec": 480.0,
  "clip_minio_uri": "s3://highlight-lake/clips/9f11a4f4-31be-450b-8c7e-1234567890ab/795e2c81-893c-590f-bad5-12744fc5fc83.mp4",
  "features_uri": "s3://highlight-lake/features/9f11a4f4-31be-450b-8c7e-1234567890ab/",
  "active_shopping_snapshot_at_start": {
    "product_id": "1729401234",
    "title": "Ao thun cotton form rong",
    "price_text": "99.000d",
    "pinned_at_sec": 395.2
  },
  "frames_tar_uris": [
    "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/frames/seg_00040_frames.tar"
  ],
  "events_jsonl_uris": [
    "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/events/seg_00040.jsonl"
  ]
}
```

### 3.6. `livestream.clips.ready` (Key: `session_id`)
Emitted by `serving/vlm_worker/` once Pipeline 3 VLM enrichment finishes (or marks `FAILED` without breaking clip playback), and by `serving/cutter/` for empty final sentinels (`is_final_batch = true`).
Consumers must use `isolation.level=read_committed`.
```json
{
  "schema_version": "2.0",
  "event_id": "f409a812-3bd7-4c11-94b2-200000000010",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-29T10:11:46Z",
  "clip_id": "a1b2c3d4-0000-4000-8000-000000000001",
  "highlight_id": "795e2c81-893c-590f-bad5-12744fc5fc83",
  "batch_seq": 0,
  "is_final_batch": false,
  "status": "STREAMING",
  "vlm_status": "READY",
  "product_name": "Ao thun cotton form rong",
  "price_text": "99.000d",
  "clip_count": 1
}
```

### 3.7. `livestream.pipeline.dlq` (Key: `session_id`)
Emitted whenever any stage exhausts retries or encounters a permanent error.
`original_payload` carries S3 Claim-Check URIs only (never raw media or vectors).
```json
{
  "schema_version": "2.0",
  "event_id": "4c22e9b0-0c77-46c2-a44c-999999999901",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-29T10:11:50Z",
  "stage": "vlm_enrich",
  "segment_index": null,
  "error_code": "VLM_TIMEOUT",
  "error_message": "VLM provider timed out after 3 retries",
  "original_payload": {
    "clip_minio_uri": "s3://highlight-lake/clips/9f11a4f4-31be-450b-8c7e-1234567890ab/795e2c81-893c-590f-bad5-12744fc5fc83.mp4"
  }
}
```
