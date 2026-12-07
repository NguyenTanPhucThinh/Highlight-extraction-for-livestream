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
Emitted when a recorded `.mp4` video finishes uploading to MinIO.
```json
{
  "schema_version": "1.0",
  "event_id": "2c8d04de-8e7b-4f88-9d8c-72a908b90111",
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-06T12:00:00Z",
  "source_filename": "live_sample_01.mp4",
  "video_minio_uri": "s3://highlight-lake/uploads/9f11a4f4-31be-450b-8c7e-1234567890ab/video.mp4",
  "duration_sec": 3600.5,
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
Emitted by Spark Structured Streaming once consolidated highlight intervals are written to PostgreSQL.
```json
{
  "schema_version": "1.0",
  "event_id": "83f712ea-f0e7-44a0-af43-8a7411b69a22",
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-06T12:02:15Z",
  "video_minio_uri": "s3://highlight-lake/uploads/9f11a4f4-31be-450b-8c7e-1234567890ab/video.mp4",
  "model_version": "v1-mock",
  "highlights": [
    {
      "highlight_id": "e1c11820-90b5-4d2e-9440-100000000001",
      "rank": 1,
      "start_sec": 160.2,
      "end_sec": 214.8,
      "confidence": 0.91,
      "label": "highlight"
    }
  ]
}
```

### 3.4. `livestream.clips.ready`
Emitted by the FFmpeg Clip Cutter worker once all highlight shorts for a job are written to MinIO and PostgreSQL.
```json
{
  "schema_version": "1.0",
  "event_id": "f409a812-3bd7-4c11-94b2-200000000010",
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "emitted_at": "2026-12-06T12:02:22Z",
  "status": "READY",
  "clip_count": 4
}
```

### 3.5. `livestream.pipeline.dlq`
Emitted whenever a stage fails permanently after exhausting retries.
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
