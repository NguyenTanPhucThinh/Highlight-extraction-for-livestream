# Kafka Events Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Broker:** Apache Kafka (KRaft mode, `KAFKA_BOOTSTRAP_SERVERS`)
> **Payload Policy:** Claim-check JSON only (max 64 KB; raw video/audio bytes strictly forbidden)

---

## 1. Topics Overview

| Topic | Partitions (Local / VPS) | Partition Key | Producer | Consumer |
| :--- | :---: | :--- | :--- | :--- |
| `livestream.video.uploaded` | 3 / 12 | `job_id` | `serving/api/` | `serving/ingest/` |
| `livestream.audio.chunks` | 6 / 24 | `job_id` or `job_id:bucket` | `serving/ingest/` | `serving/spark/` |
| `livestream.highlights.ready` | 3 / 12 | `job_id` | `serving/spark/` | `serving/cutter/` |
| `livestream.clips.ready` | 3 / 12 | `job_id` | `serving/cutter/` | `serving/api/` (SSE relay) |
| `livestream.pipeline.dlq` | 3 / 6 | `job_id` | Any worker / Spark | Telemetry / Operator replay |

---

## 2. Canonical Envelope Fields

Every Kafka JSON payload must include:
- `schema_version`: `"1.0"`
- `event_id`: UUID v4 string
- `job_id`: UUID string matching `jobs.id`
- `emitted_at`: ISO-8601 UTC timestamp (`2026-12-06T12:00:00Z`)

---

## 3. Topic Payloads

### 3.1. `livestream.video.uploaded`
Emitted when a recorded `.mp4` video finishes direct upload to MinIO and is verified via `POST /api/v1/uploads/{job_id}/complete`.
`duration_sec` is optional (`null` at upload completion and populated when `serving/ingest/` inspects the object with `ffprobe`).
```json
{
  "schema_version": "1.0",
  "event_id": "2c8d04de-8e7b-4f88-9d8c-72a908b90111",
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-06T12:00:00Z",
  "source_filename": "live_sample_01.mp4",
  "video_minio_uri": "s3://highlight-lake/uploads/9f11a4f4-31be-450b-8c7e-1234567890ab/video.mp4",
  "duration_sec": null,
  "file_size_bytes": 824192000
}
```

### 3.2. `livestream.audio.chunks`
Emitted per extracted overlapping 16 kHz mono audio chunk.
```json
{
  "schema_version": "1.0",
  "event_id": "b62f8c7b-399e-4c4f-b8cc-3f554f6c0901",
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-06T12:00:08Z",
  "chunk_index": 12,
  "total_chunks": 144,
  "is_last_chunk": false,
  "chunk_start_sec": 300.0,
  "chunk_end_sec": 330.0,
  "overlap_sec": 5.0,
  "sample_rate_hz": 16000,
  "audio_minio_uri": "s3://highlight-lake/chunks/9f11a4f4-31be-450b-8c7e-1234567890ab/chunk_00012.flac"
}
```

### 3.3. `livestream.highlights.ready`
Emitted incrementally by Spark Structured Streaming whenever newly finalized highlight intervals clear the `CLIP_MERGE_GAP_SEC` safety frontier and are committed to PostgreSQL.
A final event with `is_final_batch = true` is always emitted once all chunks `0..total_chunks-1` are finalized, even when `highlights` is empty (such as zero-highlight videos or empty tails).
Keying both `livestream.highlights.ready` and `livestream.clips.ready` by `job_id` preserves per-job `batch_seq` ordering across partitions.
`highlight_id` is a deterministic lowercase UUIDv5 derived from `(job_id, start_ms, end_ms)` so downstream writes remain idempotent without static pre-final `rank` fields.
```json
{
  "schema_version": "1.0",
  "event_id": "83f712ea-f0e7-44a0-af43-8a7411b69a22",
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-06T12:02:15Z",
  "batch_seq": 0,
  "is_final_batch": false,
  "finalized_until_sec": 300.0,
  "total_highlights_emitted": 1,
  "video_minio_uri": "s3://highlight-lake/uploads/9f11a4f4-31be-450b-8c7e-1234567890ab/video.mp4",
  "model_version": "v1-mock",
  "highlights": [
    {
      "highlight_id": "795e2c81-893c-590f-bad5-12744fc5fc83",
      "start_sec": 160.2,
      "end_sec": 214.8,
      "confidence": 0.91,
      "label": "highlight"
    }
  ]
}
```

### 3.4. `livestream.clips.ready`
Emitted incrementally by the FFmpeg Clip Cutter worker as each highlight batch is cut and persisted to MinIO and PostgreSQL.
Mid-video batches report `"status": "STREAMING"` and `"is_final_batch": false`.
Only the final batch (`is_final_batch: true`) transitions `"status"` to `"READY"` after verifying all expected highlights for the job have corresponding clips.
The cutter commits each result and its input offset in the same Kafka transaction, using a stable producer identity per input partition and consumer group.
Consumers of `livestream.clips.ready` must use `isolation.level=read_committed` so aborted deliveries are never surfaced.
```json
{
  "schema_version": "1.0",
  "event_id": "f409a812-3bd7-4c11-94b2-200000000010",
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-06T12:02:22Z",
  "batch_seq": 0,
  "is_final_batch": false,
  "status": "STREAMING",
  "new_clip_ids": [
    "a1b2c3d4-0000-4000-8000-000000000001"
  ],
  "clip_count": 1
}
```

### 3.5. `livestream.pipeline.dlq`
Emitted whenever a stage fails permanently after exhausting retries.
Consumers of `livestream.pipeline.dlq` must also use `isolation.level=read_committed` because the cutter publishes its dead letters transactionally.
`original_payload` is an empty object or contains only `video_minio_uri` and/or `audio_minio_uri` S3 references for replay.
```json
{
  "schema_version": "1.0",
  "event_id": "4c22e9b0-0c77-46c2-a44c-999999999901",
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-06T12:01:40Z",
  "stage": "stt_transcribe",
  "chunk_index": 12,
  "error_code": "STT_PROVIDER_TIMEOUT",
  "error_message": "Deepgram request timed out after 3 retries",
  "original_payload": {}
}
```
