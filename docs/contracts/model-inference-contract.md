# Served AI Model Inference Contract (`serving/model_service/`)

> **Layer:** Layer 2 - Contracts (SSoT)
> **Purpose:** Decouple `serving/` from offline `training/` across Tier 0B (`/v1/encode`), Pipeline 1 (`/v1/model2/predict`), and Pipeline 2 (`/v1/expand`)

---

## 1. Endpoints Overview

| Method | Path | Pipeline Stage | Notes |
| :--- | :--- | :--- | :--- |
| `GET` | `/health` | Readiness | Reports independent status, version, mode (`mock`/`pytorch`/`onnx`/`learned`/`fixed`), and artifact URI for `encoder`, `model2`, and `expansion` (fails closed `503` if internal `text_encoder` fails startup) |
| `POST` | `/v1/encode` | Tier 0B (Stateless) | Runs SigLIP (`siglip-base-patch16-224`, `IMAGES_PER_FRAME=1..5` averaged without L2 normalization) + pure-NumPy 7-stat audio extractor + optional PhoBERT `COMMENT_V=2` comment encoder (all comments per 5s frame packed into `<= 256`-token chunks and mean-pooled) ONCE per 5s frame; writes `features/<session_id>/frames_<from>_<to>.parquet` |
| `POST` | `/v1/encode-text` | Tier 0B (Stateless) | Runs PhoBERT `[CLS]` text encoder ONCE per 5s speech frame; writes immutable `features/<session_id>/speech_<from>_<to>.parquet` |
| `POST` | `/v1/model2/predict` | Pipeline 1 (5s Detector) | Causal 5-branch (`vision`, `speech`, `audio`, `comment`, `events`) `CTX=12` 5s highlight detector with missing-modality flags and backward-compatible mock/legacy support |
| `POST` | `/v1/expand` | Pipeline 2 (Expansion) | `O(1)` 6-feature linear expansion using `expansion_head.json` + `[-60s, +120s]` safe fallback |

*Note:* Pipeline 3 (async post-clip VLM product extraction) runs separately in `serving/vlm_worker/` behind `VLMProvider` (see [`stt-provider-contract.md`](stt-provider-contract.md)) so heavy VLM calls never share the low-latency `model-service` process.

---

## 2. `GET /health`

```json
{
  "status": "ok",
  "models": {
    "encoder": {"status": "ok", "model_version": "siglip-base-patch16-224", "mode": "mock"},
    "model2": {"status": "ok", "model_version": "model2-v1-mock", "mode": "mock"},
    "expansion": {"status": "ok", "model_version": "thu-nghiem-2026-12-28", "mode": "learned"}
  }
}
```
Returns HTTP `503` if any required artifact, `text_encoder`, or `expansion_head.json` fails schema/NaN/feature-name validation.
The `models` object preserves the exact three keys `{"encoder", "model2", "expansion"}`.

---

## 3. `POST /v1/encode` (Single-Pass Multimodal Feature Extractor)

Consumes a batch of 5-second frames from one rolling 10s segment and reads JPEGs from `frames_tar_uri`.
It runs SigLIP once per frame sample (averaging samples per frame into raw finite `float16[768]` without L2 unit normalization), strips `audio_overlap_sec` before computing pure-NumPy 7-dim `audio_stats` (`[db_mean, db_max, db_std, f0_mean, f0_std, silence_ratio, spectral_centroid_mean]`), optionally reads all non-empty comments per frame from MinIO `events_jsonl_uri` and encodes them with `TextEncoder` (`COMMENT_V=2`: word-segmented, packed into `<= 256`-token chunks, mean-pooled per frame), and writes immutable 8-column `features/<session_id>/frames_<from>_<to>.parquet` to MinIO.

**Request:**
```json
{
  "schema_version": "2.0",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "segment_index": 2,
  "frames_tar_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/frames/seg_00002_frames.tar",
  "audio_flac_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/audio/seg_00002.flac",
  "actual_start_sec": 20.04,
  "audio_overlap_sec": 2.0,
  "events_jsonl_uri": "s3://highlight-lake/sessions/9f11a4f4-31be-450b-8c7e-1234567890ab/events/seg_00002.jsonl",
  "enable_comment_embedding": true,
  "frames": [
    {"frame_index": 4, "frame_entry": "frame_000004.jpg"},
    {"frame_index": 5, "frame_entry": "frame_000005.jpg"}
  ]
}
```

**Response:**
```json
{
  "schema_version": "2.0",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "model_version": "siglip-base-patch16-224",
  "artifact_uri": "s3://highlight-lake/features/9f11a4f4-31be-450b-8c7e-1234567890ab/frames_000004_000005.parquet",
  "has_image_flags": [true, true],
  "has_comment_flags": [true, false],
  "inference_latency_ms": 620
}
```

---

## 3.1. `POST /v1/encode-text` (PhoBERT Speech Text Embedding)

Encodes per-frame midpoint speech transcripts into `float16[768]` `[CLS]` embeddings and writes immutable `features/<session_id>/speech_<from>_<to>.parquet` (`[frame_index, has_speech, speech_vector]`) with `IfNoneMatch="*"`.

**Request:**
```json
{
  "schema_version": "2.0",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "segment_index": 2,
  "frames": [
    {"frame_index": 4, "text": "Chot don ao cotton 99k"},
    {"frame_index": 5, "text": ""}
  ]
}
```

**Response:**
```json
{
  "schema_version": "2.0",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "model_version": "phobert-base",
  "artifact_uri": "s3://highlight-lake/features/9f11a4f4-31be-450b-8c7e-1234567890ab/speech_000004_000005.parquet",
  "has_speech_flags": [true, false],
  "inference_latency_ms": 12
}
```

---

## 4. `POST /v1/model2/predict` (Pipeline 1: 5s Causal Highlight Detector)

Scores one or more 5-second frames using causal history (`<= t`, up to `ctx_frames=12` frames via optional `context_frames`) across the 5 branches (`vision`, `speech`, `audio`, `comment`, `events`) with explicit inverted `missing_flags` (`1.0=missing`) so `DEVICE_BLOCKED` dual-chat outages and disabled text toggles degrade gracefully.
Spark batches ready frames across the active micro-batch into batched `/v1/model2/predict` calls using HTTP keep-alive connection pooling and bounded timeouts rather than issuing per-frame serial requests.
When the exported ONNX manifest sets `tokenizer_or_encoder="external_feature_store"`, `OnnxModel2Predictor` reads `vision`, `comment`, and `speech` vectors from MinIO (`load_segments=False`), reads `audio_features_z` and `events_features_z` from the request, groups causal sliding windows by sequence length `T`, and scores `scores[:, -1]` against `manifest.threshold` (falling back to `HIGHLIGHT_SEED_THRESHOLD`).

**Request:**
```json
{
  "schema_version": "2.0",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "features_uri": "s3://highlight-lake/features/9f11a4f4-31be-450b-8c7e-1234567890ab/",
  "context_frames": [],
  "frames": [
    {
      "frame_index": 96,
      "has_image": true,
      "has_audio": true,
      "has_text": true,
      "has_chat": true,
      "has_comment": true,
      "text": "Giam soc chi con 99k trong 2 phut nha",
      "chat_counts_z": {
        "comments_count": 2.4,
        "sales_keywords_count": 3.1,
        "likes_count": 1.8,
        "gift_diamonds": 0.5,
        "viewer_count": 0.9,
        "shopping_events_count": 2.0
      },
      "audio_features_z": [0.1, 0.2, 0.0, 0.4, -0.1, 0.5, -0.3, 0.2],
      "events_features_z": [1.1, 0.8, 0.0, 0.2, 0.5, 0.3, 0.4, 1.5]
    }
  ]
}
```

**Response:**
```json
{
  "schema_version": "2.0",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "model_version": "model2-v1-mock",
  "inference_latency_ms": 9,
  "predictions": [
    {
      "frame_index": 96,
      "score": 0.87,
      "is_positive": true
    }
  ]
}
```

---

## 5. `POST /v1/expand` (Pipeline 2: `O(1)` 6-Feature Same-Product Expansion)

Implements the exact reference algorithm from `highlight-expansion/HUONG_DAN.md`, optimized to **`O(1)`** using Spark's checkpointed `running_img_mean` and `running_df_counts` so `/v1/expand` reads only the local ~70-frame slice `[first - 9, end)` (~140 KB) instead of the entire broadcast.

### 5.1. Request & Response
```json
{
  "schema_version": "2.0",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "seed_frame": 96,
  "available_frames": 135,
  "total_frames": 133,
  "features_uri": "s3://highlight-lake/features/9f11a4f4-31be-450b-8c7e-1234567890ab/",
  "running_img_mean": [0.012, -0.008, "... 768 floats (optional; fallback reads 0..end if omitted)"],
  "running_df_counts": {"ao thun": 18, "cotton": 12, "99k": 6}
}
```
```json
{
  "schema_version": "2.0",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "seed_frame": 96,
  "start_sec": 400.0,
  "end_sec": 600.0,
  "mode": "learned",
  "head_version": "thu-nghiem-2026-12-28",
  "inference_latency_ms": 8
}
```
- The service **never reads any frame past `available_frames`**, keeping retries deterministic.
- `total_frames` is required and equals the exact expansion horizon `end = min(available_frames, seed + AHEAD + 1)`; IDF weighting `log(total_frames / df_count[g])` and the upper document-frequency cutoff `0.25 * total_frames` strictly use `total_frames` rather than drifting with newer micro-batch arrivals.
- Spark **must** prune `running_df_counts` to contain only the active unigram/bigram vocabulary appearing inside the local slice `[max(0, first - 9), end)` (~300-600 keys, keeping HTTP payloads only a few KB on 4-hour broadcasts).
- `mode` reports `"learned"` or `"fixed"` actually used.
- Automatically returns fixed **`[-60s, +120s]`** (clamped to `[0, available_frames * 5]`) when:
  1. `expansion_head.json` has `"mode": "fixed"`, OR
  2. More than `20%` of frames inside the probe window lack images (`has_image = false`; `<= 20%` forward-fills previous valid vector).

### 5.2. `expansion_head.json` Schema (`models/active/expansion/expansion_head.json`)
```json
{
  "schema_version": "1.0",
  "head_version": "thu-nghiem-2026-12-28",
  "mode": "learned",
  "frame_sec": 5,
  "back_frames": 24,
  "ahead_frames": 36,
  "reference_frames": 3,
  "fallback_sec": [60, 120],
  "image_encoder": "siglip-base-patch16-224",
  "images_per_frame": 1,
  "features": ["image_same", "word_same", "word_cut", "cue_count", "minutes_before", "minutes_after"],
  "mean": [0.2899, 0.1306, 0.96, 0.1271, 0.4261, 0.8452],
  "std": [0.2954, 0.2144, 0.0624, 0.3988, 0.63, 0.9695],
  "weight": [0.7076, 1.3145, -1.562, -0.6879, -0.8154, -1.0782],
  "bias": 2.306
}
```
**Startup Validation:** Reject startup (HTTP `503`) if feature names differ from the 6 canonical names, array lengths mismatch, `std` contains `<= 0`, or any numeric value is non-finite.
**Training Sign Constraints:** `weight[0..1] >= 0` (`image_same`, `word_same`) and `weight[2..5] <= 0` (`word_cut`, `cue_count`, `minutes_before`, `minutes_after`).
**Experimental Note:** The sample weights above (trained on 37 products) unblock service integration immediately; replace once `training/` delivers validated weights meeting `HUONG_DAN.md` Section 4.4 gates.
