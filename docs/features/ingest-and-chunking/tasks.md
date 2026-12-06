# Execution Checklist: Ingest & Overlapping Audio Chunking

> **Specification:** [spec.md](./spec.md)
> **Status:** Not Started

---

## Phase 1: Contracts & Math
- [ ] Implement Pydantic models for `VideoUploadedEvent` and `AudioChunkEvent` in `serving/common/events.py`.
- [ ] Implement pure chunk-window generator function `plan_audio_chunks(duration_sec, chunk_sec, overlap_sec)` matching `video-chunking-and-cutting.md`.

## Phase 2: MinIO & FFmpeg Splitter
- [ ] Implement streaming multipart upload handler in `serving/api/routes/jobs.py` (storing directly to MinIO without buffering full multi-GB video in RAM).
- [ ] Implement `serving/ingest/splitter.py` using `ffprobe` + FFmpeg `-ar 16000 -ac 1 -c:a flac`.
- [ ] Record `ingest_chunk` latency in `pipeline_metrics` and emit `livestream.audio.chunks`.

## Phase 3: Tests & Verification
- [ ] Unit test `plan_audio_chunks` edge cases (`duration < chunk_sec`, trailing `< 1.0s` tail, exact multiples).
- [ ] Integration test upload -> MinIO -> Kafka event emission with mock Kafka or Testcontainers.
- [ ] Run `python3 scripts/check_guardrails.py` and `pytest`.
