# Execution Checklist: [Feature Name]

> **Specification:** [spec.template.md](./spec.template.md)
> **Status:** Not Started

---

## Execution Rules
1. Implement strictly in architectural order: `Contracts / Schemas` -> `Storage & Messaging` -> `Core Processing` -> `API / UI` -> `Tests`.
2. Run guardrails and unit tests after every phase.
3. Mark `[x]` upon completion.

---

## Phase 1: Contracts & Configuration
- [ ] Define Pydantic models / TypeScript types aligned with `docs/contracts/`.
- [ ] Validate environment configuration variables against `.env.example`.

## Phase 2: Core Implementation
- [ ] Implement storage and Kafka/HTTP adapters.
- [ ] Implement processing logic with idempotent persistence and telemetry timing.

## Phase 3: Tests & Verification
- [ ] Add unit tests covering boundary math, error handling, and contract validation.
- [ ] Add integration test using mock adapters (`MockSTTProvider` / mock predictor).
- [ ] Run:
  ```bash
  python3 -m unittest scripts/test_check_guardrails.py
  python3 scripts/check_guardrails.py
  pytest
  ```
