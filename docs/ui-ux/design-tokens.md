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

## 2. 5-Second Timeline Layer Tokens

| Token | Hex | Timeline Layer |
| :--- | :--- | :--- |
| `--layer-seed` | `#F97316` | Pipeline 1 `seed_frame` markers (`highlight_seeds`) |
| `--layer-probe` | `#DBEAFE` | Pipeline 2 `-120s..+180s` probe window overlay (selected seed) |
| `--layer-clip` | `#2563EB` | Finalized expanded clip span (`20-300s`, `highlights` / `clips`) |
| `--layer-activity` | `#0EA5E9` | 5-second `model2_score` and anonymous chat curve (`timeline_frames_5s`) |

---

## 3. Typography & Formatting Rules

- Use sans-serif UI typography (`Inter` / system UI) for labels and controls.
- Use monospace tabular numbers (`font-mono tabular-nums`) for timestamps (`00:06:40.0 -> 00:10:00.0`), processed minutes (`30.3 min`), prices (`99.000d`), confidence scores (`0.87`), and latency KPIs (`8 ms`).
- Display icons via `lucide-react` vector SVGs rather than emojis or raster icons.
