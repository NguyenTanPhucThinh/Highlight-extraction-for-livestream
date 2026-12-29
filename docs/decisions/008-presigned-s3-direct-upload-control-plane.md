# ADR-008: Presigned S3 Direct Upload Control Plane and Alignment Clarifications

> **Status:** Superseded by [ADR-009](009-auto-monitored-tiktok-live-and-replay-ingestion.md)
> **Date:** 2026-12-13
> **Updates:** Upload flow in [ADR-002](002-recorded-multi-video-parallel-ingest.md) and [ADR-006](006-open-single-workspace-web-ui.md)
> **Note:** Direct browser video upload is removed in favor of automated TikTok Live channel monitoring and Live Replay ingestion in `serving/collector/`.

---

## 1. Context

The runtime serving system ingests multiple 1-to-4-hour recorded `.mp4` livestream videos (typically 500 MB to 2+ GB each) concurrently.
Routing raw upload bytes through FastAPI `multipart/form-data` (`POST /api/v1/jobs/batch`) causes Starlette to spool large request bodies to temporary container disk, introduces a double network hop (`Client -> FastAPI -> MinIO`), creates all-or-nothing batch failure behavior, and risks proxy timeouts and memory pressure on a 15 GiB RAM laptop.

During the same architecture review, two runtime alignment points also needed explicit clarity across contracts and diagrams:
- Commercial STT calls execute via an in-process `STTProvider` adapter inside Spark rather than an extra HTTP proxy container.
- The served model microservice should support ONNX Runtime (`model.onnx`) alongside PyTorch (`model.pt`) for CPU efficiency.

---

## 2. Decision

1. **Presigned S3 Direct Upload Control Plane (`init -> PUT -> complete`):**
   - Replace `POST /api/v1/jobs/batch` with a two-step control-plane handshake:
     1. `POST /api/v1/uploads/init`: validates `.mp4` filename, `video/mp4` content type, and `0 < file_size_bytes <= UPLOAD_MAX_SIZE_BYTES` (default 5 GiB single-PUT limit), and returns a fresh `job_id` plus a short-lived presigned MinIO `PUT` URL signed against `MINIO_PUBLIC_ENDPOINT`.
     2. Client streams `video.mp4` directly to MinIO (`uploads/<job_id>/video.mp4`) with independent per-file progress bars, cancellation, and retries.
     3. `POST /api/v1/uploads/{job_id}/complete`: runs an authoritative MinIO `HEAD` (`stat_object`) check, records `jobs (id=job_id, status='UPLOADED', file_size_bytes=<MinIO Content-Length>)` idempotently (`ON CONFLICT (id) DO NOTHING`), and publishes `livestream.video.uploaded` keyed by `job_id` only on first job creation.
   - Do not create a PostgreSQL `jobs` row on `init`, preventing orphaned database rows when a client cancels or drops mid-upload.
   - Configure MinIO bucket CORS at Docker Compose bootstrap and attach a 24-hour lifecycle TTL to expire unconfirmed uploads in `uploads/`.
2. **In-Process `STTProvider` Invocation:**
   - Keep `STTProvider.transcribe()` running in-process inside Spark's `Iterator Pandas UDF` (`serving/stt/providers/`), calling commercial vendor HTTP APIs directly with bounded async concurrency rather than deploying a separate `/v1/transcribe` proxy service.
3. **Optional ONNX Runtime Support in `model-service`:**
   - Support both PyTorch (`model.pt`) and ONNX Runtime (`model.onnx`) inside `serving/model_service/`, selected via `config.json` (`model_format`, `artifact_filename`) without changing `POST /v1/predict`.

---

## 3. Alternatives Considered

- **FastAPI streaming multipart (`POST /api/v1/jobs/batch`):** Simpler CORS setup, but forces raw media through the API tier, triggers `/tmp` disk spooling on large uploads, and couples N files into one fragile HTTP request.
- **Browser S3 Multipart Upload orchestration (`CreateMultipartUpload` / `UploadPart` / `CompleteMultipartUpload`):** Handles objects > 5 GiB, but adds part-ETag state and client complexity unnecessary for 1-4 hour livestreams (deferred under YAGNI).
- **Standalone `/v1/transcribe` microservice:** Adds container RAM overhead and an extra audio-byte network hop on a 15 GiB laptop without providing the shared-weight RAM savings that justify `model-service`.

---

## 4. Architectural Invariants & Consequences

- **Architectural Invariants:**
  - FastAPI never buffers or proxies raw upload `.mp4` bytes.
  - `POST /api/v1/uploads/{job_id}/complete` always verifies object existence and non-zero byte size via MinIO `HEAD` before inserting into PostgreSQL or publishing `livestream.video.uploaded`.
  - `MINIO_PUBLIC_ENDPOINT` must match the browser-reachable scheme/host/port so presigned `PUT` signatures validate cleanly.
- **Positive:** Keeps FastAPI lightweight (<100 MB RAM), enables true per-file upload progress/retry, enforces Claim-Check from byte zero, and allows faster CPU inference with ONNX Runtime.
- **Trade-offs:** Requires configuring MinIO bucket CORS and `MINIO_PUBLIC_ENDPOINT` (or a reverse-proxy `/s3/` path) in local and VPS environments.
