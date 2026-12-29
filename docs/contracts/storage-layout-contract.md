# MinIO Object Storage Layout Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Bucket:** `highlight-lake` (`MINIO_BUCKET`)

---

## 1. Canonical Bucket Prefix Tree

```text
highlight-lake/
├── sessions/<session_id>/
│   ├── segments/seg_<00000>.ts                 # Rolling 10s MPEG-TS video+audio segment (-c copy)
│   ├── audio/seg_<00000>.flac                  # 16 kHz mono FLAC with 2s left overlap for STT
│   ├── frames/seg_<00000>_frames.tar           # 5s frame JPEGs (IMAGES_PER_FRAME=1..5, frame_<000000>.jpg or frame_<000000>_<i>.jpg)
│   ├── events/seg_<00000>.jsonl                # Synchronized Webcast events (VLM shopping context + MinIO-only comment embeddings)
│   └── transcript.jsonl                        # Consolidated deduplicated session transcript
├── features/<session_id>/                      # Append-only Feature Store shared by Pipelines 1, 2 & 3
│   ├── frames_<from>_<to>.parquet              # frame_index, has_image, image_vector (float16[768]), has_audio, audio_stats (float32[7]), audio_vector, has_comment, comment_vector (float16[768])
│   ├── speech_<from>_<to>.parquet              # frame_index, has_speech, speech_vector (float16[768])
│   └── segments_<00000>.jsonl                  # Hallucination-filtered, deduplicated {"start_sec","end_sec","text"}
├── clips/<session_id>/
│   ├── <highlight_id>.mp4                      # Zero-edit extracted short clip (+faststart, 20-300s)
│   └── <highlight_id>_product.jpg              # Best keyframe extracted from _frames.tar via Python tarfile
├── uploads/<upload_id>/                        # Resumable chunked browser upload staging (72h TTL)
│   ├── parts/part_<00000>                      # Staged raw video chunks uploaded via PUT /api/v1/uploads/{upload_id}/parts/{part_number}
│   ├── video.mp4                               # Assembled raw video once completed
│   ├── events.jsonl                            # Optional uploaded Webcast events sidecar
│   ├── transcript.jsonl                        # Optional uploaded transcript sidecar
│   └── session.json                            # Optional upload recording metadata sidecar
├── exports/
│   └── <job_id>.zip                            # Async multi-clip zip export archive + manifest.json + manifest.csv (24h TTL)
├── analytics/metrics/date=<YYYY-MM-DD>/*.parquet # SE363 10-stage streaming metrics Parquet
└── models/active/
    ├── encoder/                                # SigLIP (siglip-base-patch16-224) + audio encoder artifact
    ├── text_encoder/                           # PhoBERT [CLS] text encoder artifact + config.json
    ├── model2/                                 # Pipeline 1 causal 5s highlight detector + config.json
    └── expansion/
        └── expansion_head.json                 # Pipeline 2 6-feature linear head weights (shared with training/)
```

---

## 2. Object Rules & Lifecycle Policies

| Prefix | Format | Writer | Reader(s) | Retention (Default) |
| :--- | :--- | :--- | :--- | :--- |
| `sessions/<session_id>/segments/` | `.ts` (MPEG-TS) | `serving/collector/` | `serving/cutter/` | 3 days after terminal |
| `sessions/<session_id>/audio/` | `.flac` (16 kHz mono) | `serving/collector/` | Tier 0B STT & Encoder | 3 days after terminal |
| `sessions/<session_id>/frames/` | `.tar` (JPEG, 5s cadence) | `serving/collector/` | Tier 0B Encoder, `serving/vlm_worker/` | 3 days after terminal |
| `sessions/<session_id>/events/` | `.jsonl` | `serving/collector/` | `model-service` (`/v1/encode` comments), `serving/vlm_worker/`, audit | 30 days |
| `features/<session_id>/frames_*.parquet` | `.parquet` (append-only) | `model-service` (`/v1/encode`) | `serving/spark/`, `/v1/model2/predict`, `/v1/expand`, `serving/vlm_worker/` | 30 days |
| `features/<session_id>/speech_*.parquet` | `.parquet` (append-only) | `model-service` (`/v1/encode-text`) | `serving/spark/`, `/v1/model2/predict` | 30 days |
| `features/<session_id>/segments_*.jsonl` | `.jsonl` (append-only) | Tier 0B STT worker | `/v1/expand`, `serving/vlm_worker/` | 30 days |
| `clips/<session_id>/<highlight_id>.mp4` | `.mp4` (`+faststart`) | `serving/cutter/` | `serving/api/` (range stream/download), export builder | 30 days |
| `clips/<session_id>/<highlight_id>_product.jpg` | `.jpg` | `serving/vlm_worker/` | `serving/api/` (product image), export builder | 30 days |
| `uploads/<upload_id>/` | `.mp4`, `.jsonl`, `.json`, raw chunk parts | `serving/api/` (chunked upload handler) | `serving/collector/` (replay/ingest), cleanup job | 72 hours (`UPLOAD_RETENTION_HOURS`) |
| `exports/<job_id>.zip` | `.zip` (MP4s + manifests + optional JPEGs) | `serving/api/` (async export worker) | `serving/api/` (download stream), cleanup job | 24 hours (`EXPORT_ZIP_TTL_HOURS`) |
| `analytics/metrics/` | `.parquet` | `serving/spark/` | Benchmark & SE363 reports | Persistent |
| `models/active/{encoder,text_encoder,model2,expansion}/` | `.pt`/`.onnx` + `.json` | Offline release (`training/` / `scripts/`) | `serving/model_service/` | Versioned |

---

## 3. Path & Identifier Constraints

- All `<session_id>`, `<highlight_id>`, `<clip_id>`, `<upload_id>`, and `<job_id>` values are opaque lowercase UUID strings; never store real TikTok usernames, shop names, room IDs, or viewer PII inside MinIO object keys or tags.
- `uploads/<upload_id>/` parts and assembled files are scoped strictly to the opaque `<upload_id>` prefix and MUST be removed on upload abort (`DELETE /api/v1/uploads/{upload_id}`) or after `UPLOAD_RETENTION_HOURS` (default `72` hours).
- `exports/<job_id>.zip` archives are scoped strictly to the opaque `<job_id>` key, MUST NOT buffer entire archives in API heap memory during download streaming, and expire after `EXPORT_ZIP_TTL_HOURS` (default `24` hours).
- Inside `exports/<job_id>.zip`, archive entries use deterministic sanitized folder paths (`<channel>/<session>/highlight-<rank>_<start>-<end>.mp4`, `manifest.json`, `manifest.csv`) derived at archive assembly time without altering MinIO object key anonymity.
- `features/<session_id>/` files are **append-only / immutable** so `/v1/expand` replays referencing `available_frames` stay deterministic.
- `frame_index = k` corresponds strictly to session window `[5k, 5k+5)`.
- `<highlight_id>` is deterministic lowercase UUIDv5 from `f"highlight:{session_id}:{start_ms}:{end_ms}"`; `<seed_id>` is UUIDv5 from `f"seed:{session_id}:{run_start_frame}:{seed_frame}"`.
- `features/<session_id>/frames_<from>_<to>.parquet` stores zero-padded 6-digit frame bounds with columns `[frame_index, has_image, image_vector, has_audio, audio_stats, audio_vector, has_comment, comment_vector]`.
- `features/<session_id>/speech_<from>_<to>.parquet` stores zero-padded 6-digit frame bounds with columns `[frame_index, has_speech, speech_vector]` (`float16[768]`).
