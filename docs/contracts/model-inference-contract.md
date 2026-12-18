# Highlight Model Inference Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Purpose:** Decouple the Big Data pipeline (`serving/`) from external model training (`training/`)

---

## 1. Boundary Principle

The `training/` track owns dataset creation, highlight semantic definitions, model architecture, and training.
The `serving/` track treats the self-trained model strictly as a black-box scoring service accepting timestamped Vietnamese transcript windows and returning highlight intervals or per-segment probabilities.

---

## 2. HTTP Service Contract (`serving/model_service/`)

### `GET /health`
Returns `model_version`, active runtime `mode` (`mock`, `pytorch`, or `onnx`), and resolved `artifact_uri` (`model.pt` or `model.onnx`).
```json
{
  "status": "ok",
  "model_version": "v1-mock",
  "mode": "mock",
  "artifact_uri": "s3://highlight-lake/models/active/model.pt"
}
```

### `POST /v1/predict`
Accepts one or more sliding windows of transcript segments for a `job_id`.

**Request Payload:**
```json
{
  "schema_version": "1.0",
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "window_index": 0,
  "segments": [
    {
      "segment_index": 0,
      "start_sec": 12.4,
      "end_sec": 16.1,
      "text": "Em nay giup giam tham va duong am rat tot nha moi nguoi."
    }
  ],
  "context": {
    "candidate_products": []
  }
}
```

**Response Payload:**
```json
{
  "schema_version": "1.0",
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "model_version": "v1-mock",
  "inference_latency_ms": 14,
  "segment_scores": [
    {
      "segment_index": 0,
      "score": 0.87,
      "label": "highlight",
      "metadata": {}
    }
  ]
}
```

---

## 3. Shared Python Predictor Protocol (Served vs. Embedded AI Parity)

Both `serving/model_service/` (Served AI mode) and the optional Embedded AI benchmark Pandas UDF must implement the same Python contract:

```python
class HighlightPredictor(Protocol):
    model_version: str

    def predict_window(self, request: PredictRequest) -> PredictResponse:
        """Score every segment in a transcript sliding window in [0.0, 1.0]."""
        ...
```

---

## 4. Compatibility Rules for External `training/` Artifacts

When `training/` publishes a trained model to MinIO (`models/active/model.pt` or `models/active/model.onnx`, plus `config.json`):
1. `config.json` must declare `model_version`, `model_format` (`"pytorch"` or `"onnx"`), `artifact_filename`, `window_segments`, `window_stride`, `tokenizer_or_encoder`, and `requires_word_segmentation`.
2. `tokenizer_or_encoder` must be `"embedded"`: the export contains any required tokenizer or encoder, and the service does not load a separate vocabulary or tokenize to numeric IDs.
   When `requires_word_segmentation` is `true`, `model_service/` applies PyVi word segmentation before passing strings to the export.
   When `requires_word_segmentation` is `false`, the export receives the original transcript strings.
3. A PyTorch export must be a trusted CPU TorchScript module whose `forward` accepts one `List[str]` and returns a one-dimensional floating-point tensor of shape `[batch]`.
   An ONNX export must expose one `tensor(string)` input and one floating-point tensor output, both with dynamic shape `[batch]`.
   Both runtimes must accept variable batch sizes and return one finite probability in `[0.0, 1.0]` per input string in the same order.
   Models that accept token IDs or produce logits, scalars, or `[batch, 1]` tensors must be adapted at export time.
4. An incompatible manifest or signature fails model startup and leaves readiness at HTTP `503`.
5. Optional `onnx_extension: "sentencepiece"` registers only the packaged ONNX Runtime Extensions library for an embedded SentencePiece graph, never a path from the manifest.
   This option requires `artifact_sha256` (lowercase SHA-256 of the ONNX bytes), checked before session creation.
   The M9.5 development export consumes one contiguous ordered window, with missing context at both edges, and is not production-approved.
6. Optional fields inside `segment_scores[].metadata` (such as `product_ref` or `product_score`) are passed through to PostgreSQL `highlights.metadata` without requiring pipeline code changes.
