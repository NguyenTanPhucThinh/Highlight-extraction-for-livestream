# ADR-004: Served AI Model Microservice Decoupled from Training

> **Status:** Superseded by [ADR-010](010-multi-scale-nucleus-expansion-and-product-extraction.md)
> **Date:** 2026-12-06
> **Note:** The single-endpoint `POST /v1/predict` contract is replaced by the three-stage Served AI contract (`/v1/nucleus/predict`, `/v1/expansion/predict`, `/v1/product/extract`).

---

## 1. Context

SE363 emphasizes comparing and choosing among Embedded AI (in-Spark), Served AI (API call from Spark), and Decoupled AI patterns.
The local development machine has 15 GiB RAM and 4 CPU cores, and exact highlight label semantics are owned separately by the `training/` track.

## 2. Decision

- Use **Served AI** as the primary runtime deployment: a single dedicated FastAPI `model-service` container holds one loaded copy of the self-trained model (`model.pt`) and exposes `POST /v1/predict` (`docs/contracts/model-inference-contract.md`).
- Spark Structured Streaming calls `model-service` in batched `Iterator Pandas UDF` requests over sliding transcript windows.
- Keep a clean Python `HighlightPredictor` interface inside `serving/model_service/` (supporting a deterministic mock predictor until `training/` exports `model.pt`) so an Embedded AI Pandas UDF benchmark mode can also be executed for SE363 evaluation.

## 3. Alternatives Considered

- **Primary Embedded AI inside Spark executors:** Each Spark Python worker duplicates transformer/PyTorch memory, risking OOM on a 15 GiB RAM laptop.
- **Direct import of `training/` code inside `serving/spark/`:** Tightly couples pipeline stability to training experiments and breaks team ownership boundaries.

## 4. Consequences

- **Positive:** Avoids duplicated model RAM overhead, isolates model crashes from Spark workers, allows independent VPS scaling of `model-service`, and lets `serving/` proceed before `model.pt` is finalized.
- **Trade-offs:** Adds local HTTP serialization latency (~5-20ms per batched window) compared to in-process memory access.
