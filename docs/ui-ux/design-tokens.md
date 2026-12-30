# UI Design Tokens

> **Stack:** Tailwind CSS + shadcn/ui (Radix primitives) + Lucide icons + Recharts
> **Aesthetic:** Clean, data-dense media operations workspace optimized for desktop/laptop monitoring

---

## 1. Semantic Palette

| Token | Hex | Usage |
| :--- | :--- | :--- |
| `--bg-canvas` | `#F8FAFC` | Workspace page canvas |
| `--bg-surface` | `#FFFFFF` | Cards, watchlist rows, clip & VLM product panels |
| `--border-subtle` | `#E2E8F0` | Dividers and card outlines |
| `--text-primary` | `#0F172A` | Headings, timestamps, numeric KPIs |
| `--text-secondary` | `#475569` | Subtitles, metadata captions |
| `--accent-primary` | `#2563EB` | Primary actions, selected clip span |
| `--status-ready` | `#16A34A` | `READY` sessions, `vlm_status=READY`, healthy services |
| `--status-live` | `#EF4444` | `LIVE` / `RECORDING` TikTok channel indicator |
| `--status-active` | `#D97706` | `STREAMING`, `FINALIZING`, `PARTIAL`, `vlm_status=PENDING` |
| `--status-offline` | `#64748B` | `OFFLINE` or paused watched channels |
| `--status-failed` | `#DC2626` | `FAILED` sessions, `vlm_status=FAILED`, DLQ alerts |

---

## 2. Sidebar & Mode Surface Tokens

| Token | Hex | Usage |
| :--- | :--- | :--- |
| `--sidebar-bg` | `#0F172A` | Persistent left navigation rail surface |
| `--sidebar-active` | `#1E293B` | Active navigation item highlight inside the sidebar |
| `--operator-accent` | `#7C3AED` | Operator Mode toggle badge and `SYSTEM OPERATIONS` active indicator |

---

## 3. Confidence Tier & Review Status Tokens

### 3.1. Highlight & VLM Confidence Tiers

| Token | Hex | Usage |
| :--- | :--- | :--- |
| `--confidence-high` | `#15803D` | High confidence score (`>= 0.80`) text and badge stroke |
| `--confidence-high-bg` | `#DCFCE7` | High confidence badge background |
| `--confidence-medium` | `#B45309` | Medium confidence score (`0.55 - 0.79`) text and badge stroke |
| `--confidence-medium-bg` | `#FEF3C7` | Medium confidence badge background |
| `--confidence-low` | `#B91C1C` | Low confidence score (`< 0.55`) text and badge stroke |
| `--confidence-low-bg` | `#FEE2E2` | Low confidence badge background |

### 3.2. Clip Review Statuses

| Token | Hex | Usage |
| :--- | :--- | :--- |
| `--review-unreviewed` | `#475569` | `UNREVIEWED` clip badge text and icon |
| `--review-unreviewed-bg` | `#F1F5F9` | `UNREVIEWED` clip badge background |
| `--review-approved` | `#15803D` | `APPROVED` clip badge text and check action |
| `--review-approved-bg` | `#DCFCE7` | `APPROVED` clip badge background |
| `--review-rejected` | `#B91C1C` | `REJECTED` clip badge text and archive/exclude state |
| `--review-rejected-bg` | `#FEE2E2` | `REJECTED` clip badge background |

---

## 4. 5-Second Timeline & Trace Waterfall Tokens

### 4.1. 5-Second Timeline Layer Tokens

| Token | Hex | Timeline Layer |
| :--- | :--- | :--- |
| `--layer-seed` | `#F97316` | Pipeline 1 `seed_frame` markers (`highlight_seeds`) |
| `--layer-probe` | `#DBEAFE` | Pipeline 2 `-120s..+180s` probe window overlay (selected seed) |
| `--layer-clip` | `#2563EB` | Finalized expanded clip span (`20-300s`, `highlights` / `clips`) |
| `--layer-activity` | `#0EA5E9` | 5-second `model2_score` and anonymous chat curve (`timeline_frames_5s`) |

### 4.2. Operator Trace Waterfall Span Tokens

| Token | Hex | Span Status |
| :--- | :--- | :--- |
| `--trace-wait` | `#94A3B8` | Queue/buffer wait segment (`wait_ms`) before worker execution |
| `--trace-processing` | `#2563EB` | Active stage execution (`processing_ms`, `RUNNING` / `SUCCEEDED`) |
| `--trace-retrying` | `#D97706` | Backoff or transient retry attempt (`RETRYING`, `retry_count > 0`) |
| `--trace-failed` | `#DC2626` | Terminal stage failure (`FAILED`) or DLQ emission |
| `--trace-skipped` | `#CBD5E1` | Intentionally bypassed stage (`SKIPPED`, e.g., `SKIPPED_COVERED` seed) |

---

## 5. Typography & Formatting Rules

- Use sans-serif UI typography (`Inter` / system UI) for labels and controls.
- Use monospace tabular numbers (`font-mono tabular-nums`) for timestamps (`00:06:40.0 -> 00:10:00.0`), processed minutes (`30.3 min`), prices (`99.000d`), confidence scores (`0.87`), waterfall durations (`wait 42 ms / run 260 ms`), and latency KPIs (`8 ms`).
- Display icons via `lucide-react` vector SVGs rather than emojis or raster icons.
