# UI Design Tokens

> **Stack:** Tailwind CSS + shadcn/ui (Radix primitives) + Lucide icons + Recharts
> **Aesthetic:** Clean, data-dense media operations workspace optimized for desktop/laptop monitoring

---

## 1. Semantic Palette

| Token | Hex | Usage |
| :--- | :--- | :--- |
| `--bg-canvas` | `#F8FAFC` | Workspace page canvas |
| `--bg-surface` | `#FFFFFF` | Cards, upload dropzone, clip panels |
| `--border-subtle` | `#E2E8F0` | Dividers and card outlines |
| `--text-primary` | `#0F172A` | Headings, timestamps, numeric KPIs |
| `--text-secondary` | `#475569` | Subtitles, metadata captions |
| `--accent-primary` | `#2563EB` | Primary actions, active highlight marker |
| `--status-ready` | `#16A34A` | `READY` jobs, healthy services, cut clips |
| `--status-active` | `#D97706` | `CHUNKING`, `STREAMING`, `CUTTING` progress |
| `--status-failed` | `#DC2626` | `FAILED` jobs, DLQ alerts |

---

## 2. Typography & Formatting Rules

- Use sans-serif UI typography (`Inter` / system UI) for labels and controls.
- Use monospace tabular numbers (`font-mono tabular-nums`) for all video timestamps (`00:02:40.2 -> 00:03:34.8`), chunk indices (`12/144`), confidence scores (`0.91`), and latency KPIs (`18 ms`).
- Display all icons via `lucide-react` vector SVGs rather than emojis or raster icons.
