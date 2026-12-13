# MinIO Object Storage Layout Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Bucket:** `highlight-lake` (`MINIO_BUCKET`)

---

## 1. Canonical Bucket Prefix Tree

```text
highlight-lake/
├── uploads/<job_id>/video.mp4                 # Original uploaded recorded livestream video
├── chunks/<job_id>/chunk_<00000>.flac         # Overlapping 16 kHz mono FLAC audio chunks
├── transcripts/<job_id>/transcript.jsonl      # Consolidated transcript lines {"start","end","text"}
├── transcripts/<job_id>/chunks.parquet        # Per-chunk STT output stored by Spark
├── analytics/metrics/date=<YYYY-MM-DD>/*.parquet # SE363 streaming latency/throughput Parquet sink
├── clips/<job_id>/<highlight_id>.mp4          # Raw extracted short clips (no visual/audio edits)
└── models/active/model.pt (or model.onnx) + config.json # Active self-trained model artifact + config.json
```

---

## 2. Object Rules & Lifecycle Policies

| Prefix | Format | Writer | Reader(s) | Retention Policy (Default) |
| :--- | :--- | :--- | :--- | :--- |
| `uploads/<job_id>/` | `.mp4` | Client (direct presigned `PUT` via `serving/api/`) | `serving/ingest/`, `serving/cutter/` | 7 days after clip completion (24h TTL for unconfirmed uploads) |
| `chunks/<job_id>/` | `.flac` (16 kHz mono) | `serving/ingest/` | `serving/spark/` | 3 days after `READY` |
| `transcripts/<job_id>/` | `.jsonl` + `.parquet` | `serving/spark/` | `serving/api/`, analytics | 30 days |
| `analytics/metrics/` | `.parquet` | `serving/spark/` | Benchmark & reporting notebooks | Persistent for SE363 evaluation |
| `clips/<job_id>/` | `.mp4` (`+faststart`) | `serving/cutter/` | `serving/api/` (stream/download to UI) | 30 days |
| `models/active/` | `.pt` or `.onnx` + `config.json` | Offline release (`training/`) | `serving/model_service/` | Versioned (`models/versions/<tag>/`) |

---

## 3. Path & Identifier Constraints

- All `<job_id>` and `<highlight_id>` values are lowercase UUID strings.
- `<highlight_id>` is generated deterministically as lowercase UUIDv5 from `(job_id, start_ms, end_ms)` so MinIO clip paths (`clips/<job_id>/<highlight_id>.mp4`) remain rank-independent and idempotent across mid-video batches and retries.
- Never store real TikTok usernames, shop names, or customer PII inside object keys or MinIO metadata tags.
- `transcripts/<job_id>/transcript.jsonl` preserves line-delimited JSON objects with keys `{"start": float, "end": float, "text": str}` compatible with `labeling/transcript_to_tasks.py`.
- Spark persists incremental transcripts in PostgreSQL and writes both canonical transcript objects before publishing the final highlight batch.
- Mid-video highlight consumers use the video claim check and do not depend on canonical transcript snapshots.
