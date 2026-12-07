# ADR-006: Open Single-Workspace React/Vite + FastAPI Dashboard

> **Status:** Accepted
> **Date:** 2026-12-06
> **Supersedes:** Login-gated Streamlit web note in `serving/README.md`

---

## 1. Context

The previous `serving/README.md` sketch proposed FastAPI + Streamlit with user login.
However, the project targets an internal SE363 Big Data course demonstration and parallel video processing tool where multi-file upload UX, SSE streaming progress, HTML5 range clip playback, and interactive system telemetry charts are primary needs, while user authentication/RBAC adds unnecessary boilerplate.

## 2. Decision

- Build `serving/web/` as an open single-workspace SPA using **React 19 + Vite + TypeScript + Tailwind CSS + shadcn/ui + Recharts** (aligning with the web architecture in `rehab-assist-app`).
- Expose clean REST + Server-Sent Events (SSE) endpoints from **FastAPI (`serving/api/`)**.
- Omit login, user tables, and RBAC per YAGNI for this milestone.

## 3. Alternatives Considered

- **Streamlit UI:** Full-script reruns handle multi-file parallel upload queues, live SSE telemetry graphs, and responsive clip players poorly compared to React + Vite.
- **JWT auth + user management:** Adds schema and frontend routing overhead without serving core Big Data course requirements.

## 4. Consequences

- **Positive:** Smooth parallel upload progress, crisp SE363 telemetry charts, clean API-first decoupling, and faster end-to-end delivery.
- **Trade-offs:** If exposed on a public VPS outside course demos, reverse-proxy basic auth or JWT middleware should be added before external users upload media.
