# Feature Specification: Ingest & Overlapping Audio Chunking

> **Status:** Approved
> **Target Modules:** `serving/api/` (upload route) + `serving/ingest/` (splitter worker)
> **Related Contracts:** [`storage-layout-contract.md`](../../contracts/storage-layout-contract.md), [`kafka-events-contract.md`](../../contracts/kafka-events-contract.md), [`video-chunking-and-cutting.md`](../../specs/video-chunking-and-cutting.md)

---

## 1. Goal & Scope

### Primary Goal
Enable concurrent upload of multiple recorded livestream `.mp4` videos and deterministically split each video into overlapping 16 kHz mono FLAC chunks streamed into Kafka for parallel Spark processing.

### In-Scope
- [x] Batch multipart upload API (`POST /api/v1/jobs/batch`) streaming video files directly to MinIO (`uploads/<job_id>/video.mp4`).
- [x] PostgreSQL `jobs` row initialization (`UPLOADED` -> `CHUNKING` -> `STREAMING`).
- [x] `Ingest Splitter` Kafka consumer reading `livestream.video.uploaded`, running `ffprobe` duration detection, extracting 16 kHz mono audio chunks (`CHUNK_DURATION_SEC`, `CHUNK_OVERLAP_SEC`), uploading chunks to MinIO (`chunks/<job_id>/`), inserting `video_chunks` rows, and publishing `livestream.audio.chunks` events.

### Out-of-Scope
- Live RTMP/TikTokLive stream recording (handled exclusively in offline `crawler/`).
- Transcription or highlight classification logic.

---

## 2. Data & Control Flow

```mermaid
sequenceDiagram
    autonumber
    participant Client as Web UI / Client
    participant API as FastAPI Upload API
    participant MinIO as MinIO (highlight-lake)
    participant PG as PostgreSQL
    participant Kafka as Kafka Broker
    participant Split as Ingest Splitter Worker

    Client->>API: POST /api/v1/jobs/batch (N x .mp4)
    loop For each uploaded file
        API->>MinIO: Stream upload to uploads/<job_id>/video.mp4
        API->>PG: INSERT INTO jobs (status='UPLOADED')
        API->>Kafka: Produce livestream.video.uploaded
    end
    API-->>Client: 202 Accepted (job_ids)
    Kafka->>Split: Consume livestream.video.uploaded
    Split->>MinIO: Fetch uploads/<job_id>/video.mp4
    Split->>Split: ffprobe duration + FFmpeg chunk split (16 kHz mono FLAC)
    loop For chunk_index = 0..M-1
        Split->>MinIO: Put chunks/<job_id>/chunk_<idx>.flac
        Split->>PG: Upsert video_chunks row
        Split->>Kafka: Produce livestream.audio.chunks (with is_last_chunk flag)
    end
    Split->>PG: UPDATE jobs SET status='STREAMING', total_chunks=M
```

---

## 3. Invariants & Edge Cases

- **Claim-Check Invariant:** Only `audio_minio_uri` and chunk timing metadata are sent to Kafka; audio bytes never enter Kafka payloads.
- **Trailing Short Chunk Rule:** Trailing remainders shorter than `1.0s` extend the preceding chunk rather than emitting a tiny chunk.
- **Corrupt / Audio-less Video:** If `ffprobe` detects missing audio stream or corrupted container, mark `jobs.status = 'FAILED'` and emit `livestream.pipeline.dlq` (`stage = "ingest_chunk"`).
- **Concurrency Cap:** Bound local FFmpeg worker subprocess concurrency (`INGEST_MAX_WORKERS=2` default) so parallel uploads do not starve a 4-core CPU laptop.

---

## 4. Acceptance Criteria (Gherkin)

```gherkin
Scenario: Upload 3 recorded livestream videos concurrently
  Given 3 valid .mp4 files with audio tracks
  When the client calls POST /api/v1/jobs/batch
  Then FastAPI persists all 3 videos to MinIO uploads/ and creates 3 jobs in PostgreSQL
  And Ingest Splitter extracts overlapping 16 kHz mono FLAC chunks with exact global offsets
  And the final chunk of each job carries is_last_chunk = true

Scenario: Video missing an audio stream
  Given a silent or video-only .mp4 upload
  When Ingest Splitter inspects the file with ffprobe
  Then the job transitions to FAILED with an explicit error_message
  And a DLQ event is emitted to livestream.pipeline.dlq
```
