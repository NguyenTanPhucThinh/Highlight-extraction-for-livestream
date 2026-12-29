# ADR-011: Spark RocksDB State Store and MinIO Feature Store for Stateful Streaming

> **Status:** Accepted
> **Date:** 2026-12-29
> **Related:** [ADR-001](001-hybrid-spark-kafka-streaming-architecture.md), [ADR-009](009-auto-monitored-tiktok-live-and-replay-ingestion.md), [ADR-010](010-multi-scale-nucleus-expansion-and-product-extraction.md)

---

## 1. Context

While scaling Pipeline 2 (`O(1)` running image mean, running session TF-IDF `df_count`, and local ~70-frame slice reads for `/v1/expand`) and multi-replica collector coordination, the team evaluated how to keep stateful processing replay-safe and operations simple without adding unnecessary moving parts.

## 2. Decision

Use the existing three core primitives for mutable streaming state, durable features, and collector coordination:

1. **Spark Structured Streaming RocksDB State Store (for `O(1)` running stats & lookahead buffers):**
   - Stores `img_sum[768]`, `img_count`, `df_count`, `df_last_seen`, `open_run`, `pending_seeds`, `last_emitted_end_sec`, and the bounded hot frame ring buffer directly inside Spark checkpointed state.
   - Caps `df_count` strictly at `max_df_vocab_size = 8192` by evicting lowest-frequency, oldest-last-seen entries `(count, last_seen_frame, gram)` outside the active hot window, preserving `df >= 4` terms while keeping serialized per-session RocksDB state unconditionally under 2 MB.
   - Guarantees **exactly-once consistency** with Kafka offsets on crash recovery and replay, preventing split-brain double-counting (`img_sum += v_k`, `df_count += 1`), while PostgreSQL first-writer `ResolvedSeedDecision` lookup stabilizes expansion outcomes across crash retries before batch checkpoint commit.

2. **MinIO Parquet Feature Store (for 5-second embeddings & STT transcripts):**
   - Persists immutable embeddings and transcripts durably with lifecycle retention so pending seeds never lose data due to memory eviction.
   - Layout and compaction optimizations should be addressed directly in the storage/service layer (e.g., windowed Parquet batching and in-process LRU caches) before introducing extra caching infrastructure.

3. **PostgreSQL 16 (for channel leasing, metadata, and telemetry):**
   - Multi-replica collector coordination uses `SELECT ... FOR UPDATE SKIP LOCKED` with `lease_owner` and `lease_expires_at` on `channels`.
   - Telemetry queries (`GET /api/v1/telemetry/summary`) run on indexed PostgreSQL tables.
   - SSE updates stream from Kafka (`livestream.highlights.seeds`, `livestream.clips.cut`, `livestream.clips.ready`) plus PostgreSQL deltas.

## 3. Reconsideration Trigger

Additional external caching or coordination infrastructure is not part of the baseline architecture and would only be evaluated if concrete production benchmarks prove the native stack (`Kafka + Spark RocksDB + MinIO + PostgreSQL`) cannot meet target latency or quota requirements.

## 4. Consequences

- **Positive:** Fewer moving parts, stronger crash-recovery correctness (atomic Kafka/RocksDB state), and lightweight resource footprint on a 15 GiB laptop and standard VPS deployments.
- **Trade-offs:** High-scale deployments must address small-file read amplification and API quota governance through storage compaction, bounded in-process caches, per-replica consumer groups, or API gateways.
