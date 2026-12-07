# ADR-003: Pluggable Commercial STT Provider for Vietnamese Timestamped Transcripts

> **Status:** Accepted
> **Date:** 2026-12-06
> **Supersedes:** Self-hosted Modal/PhoWhisper runtime STT requirement in earlier `DECISIONS.md`

---

## 1. Context

The target domain is Vietnamese e-commerce livestreams, and the local laptop has no NVIDIA GPU.
The runtime architecture uses a third-party commercial STT service (Deepgram, Google Cloud STT, Azure Speech, or AssemblyAI) to transcribe audio chunks into timestamped Vietnamese text before highlight classification.

## 2. Decision

- Define a strict `STTProvider` adapter protocol in `docs/contracts/stt-provider-contract.md` requiring Vietnamese (`vi` / `vi-VN`) support and sub-segment/word timestamps.
- Implement **Deepgram (`vi`)** as the primary commercial adapter, alongside optional Google Cloud STT (`vi-VN`) and Azure Speech (`vi-VN`) adapters.
- Provide a deterministic `MockSTTProvider` reading fixture transcripts or generating repeatable segments so CI pipelines and local infrastructure smoke tests run without consuming paid API credits.

## 3. Alternatives Considered

- **Direct vendor SDK calls inside Spark UDFs:** Creates tight vendor lock-in and makes local/CI testing without API keys impossible.
- **CPU-local `faster-whisper` inside Spark:** Too slow on a 4-core i3 laptop for concurrent multi-video streams.

## 4. Consequences

- **Positive:** Decouples pipeline orchestration from STT vendor specifics, enables offline CI verification, and handles rate limits centrally via retry/backoff policies.
- **Trade-offs:** Requires maintaining an adapter wrapper and normalizing vendor-specific JSON payloads into the canonical transcript segment schema.
