import { useLayoutEffect, useRef, useState } from 'react';
import type { HighlightSeed, HighlightWithClip, TimelineFrame5s } from '../../shared/api/types';
import { clockTime, timeRange } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Card } from '../../shared/ui/card';

const TARGET_SIZE = 44;
const MARKER_GAP = 4;

export function FiveSecondTimelineBar({
  frames5s,
  seeds,
  highlights,
  duration,
  selectedHighlightId,
  selectedSeedId,
  onSelectHighlight,
  onSelectSeed,
}: {
  frames5s: TimelineFrame5s[];
  seeds: HighlightSeed[];
  highlights: HighlightWithClip[];
  duration: number | null;
  selectedHighlightId?: string;
  selectedSeedId?: string;
  onSelectHighlight: (id: string) => void;
  onSelectSeed: (id: string) => void;
}) {
  const track = useRef<HTMLDivElement>(null);
  const [trackWidth, setTrackWidth] = useState(TARGET_SIZE);

  useLayoutEffect(() => {
    const element = track.current;
    if (!element) return;
    setTrackWidth(element.getBoundingClientRect().width);
    if (typeof ResizeObserver === 'undefined') return;
    const observer = new ResizeObserver(([entry]) => setTrackWidth(entry.contentRect.width));
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  const available = Math.max(TARGET_SIZE, trackWidth);
  const total = Math.max(
    duration ?? 0,
    ...frames5s.map(frame => frame.end_sec),
    ...seeds.map(seed => seed.seed_sec + 5),
    ...highlights.map(highlight => highlight.end_sec),
    1,
  );

  const selectedSeed = seeds.find(item => item.seed_id === selectedSeedId);
  const probeStart = selectedSeed ? Math.max(0, selectedSeed.seed_sec - 120) : null;
  const probeEnd = selectedSeed ? Math.min(total, selectedSeed.seed_sec + 180) : null;

  const orderedHighlights = [...highlights].sort((left, right) => left.start_sec - right.start_sec);
  const clipLaneEnds: number[] = [];
  const orderedSeeds = [...seeds].sort((left, right) => left.seed_sec - right.seed_sec);
  const seedLaneEnds: number[] = [];

  const maxChat = Math.max(
    1,
    ...frames5s.map(frame => frame.comments_count + frame.sales_keywords_count * 2),
  );
  const activityPoints = frames5s
    .map(frame => {
      const x = ((frame.start_sec + 2.5) / total) * 100;
      const score = frame.model2_score ?? 0;
      const chatRatio = (frame.comments_count + frame.sales_keywords_count * 2) / maxChat;
      const heightRatio = Math.min(1, Math.max(score, chatRatio * 0.8));
      const y = 38 - heightRatio * 34;
      return `${x.toFixed(2)},${y.toFixed(2)}`;
    })
    .join(' ');

  return (
    <Card data-testid="five-second-timeline" role="region" aria-label="5-second session timeline" className="space-y-3">
      <div className="surface-heading">
        <h2>Livestream Timeline</h2>
        <div className="flex flex-wrap gap-3 text-xs text-muted">
          <span className="inline-flex items-center gap-1.5">
            <span className="size-2.5 rounded-full bg-layer-activity" /> Engagement & detection score
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="size-2.5 rounded-full bg-layer-seed" /> Candidate peaks
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="size-2.5 rounded-sm border border-blue-200 bg-layer-probe" /> Context search window
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="size-2.5 rounded-sm bg-layer-clip" /> Extracted shorts
          </span>
        </div>
      </div>

      <div className="relative rounded-lg bg-slate-100 p-2">
        {probeStart !== null && probeEnd !== null && probeEnd > probeStart && (
          <div
            data-testid="probe-window-overlay"
            aria-label={`Search window ${timeRange(probeStart, probeEnd)}`}
            className="pointer-events-none absolute inset-y-2 rounded bg-layer-probe/80"
            style={{
              left: `${(probeStart / total) * 100}%`,
              width: `${((probeEnd - probeStart) / total) * 100}%`,
            }}
          />
        )}

        {frames5s.length > 0 && (
          <svg
            aria-hidden="true"
            viewBox="0 0 100 40"
            preserveAspectRatio="none"
            className="relative mb-2 h-10 w-full rounded bg-surface/70"
          >
            <polyline
              fill="none"
              stroke="#0ea5e9"
              strokeWidth="1.5"
              vectorEffect="non-scaling-stroke"
              points={activityPoints}
            />
          </svg>
        )}

        <div ref={track} className="relative grid min-w-[44px] grid-cols-[minmax(0,1fr)] gap-1">
          {orderedSeeds.map(seed => {
            const left = Math.max(0, Math.min(available - TARGET_SIZE, (available * seed.seed_sec) / total));
            let lane = seedLaneEnds.findIndex(end => end <= left);
            if (lane === -1) lane = seedLaneEnds.length;
            seedLaneEnds[lane] = left + TARGET_SIZE + MARKER_GAP;
            const active = selectedSeedId === seed.seed_id;
            return (
              <button
                key={seed.seed_id}
                type="button"
                data-testid="seed-marker"
                aria-label={`Peak candidate at ${clockTime(seed.seed_sec)}`}
                title={`Seed #${seed.seed_frame} (${seed.seed_id})`}
                aria-pressed={active}
                className={cn(
                  'relative col-start-1 min-h-[44px] overflow-hidden rounded-md border px-0.5 text-[11px] font-semibold',
                  active
                    ? 'border-orange-700 bg-layer-seed text-white'
                    : 'border-orange-300 bg-orange-100 text-orange-950',
                )}
                style={{ marginLeft: left, width: TARGET_SIZE, gridRow: lane + 1 }}
                onClick={() => onSelectSeed(seed.seed_id)}
              >
                <span className="numeric block truncate">{clockTime(seed.seed_sec)}</span>
              </button>
            );
          })}

          {orderedHighlights.length ? (
            orderedHighlights.map(highlight => {
              const width = Math.max(TARGET_SIZE, (available * (highlight.end_sec - highlight.start_sec)) / total);
              const start = Math.max(0, Math.min(available - width, (available * highlight.start_sec) / total));
              let lane = clipLaneEnds.findIndex(end => end <= start);
              if (lane === -1) lane = clipLaneEnds.length;
              clipLaneEnds[lane] = start + width + MARKER_GAP;
              const active = selectedHighlightId === highlight.highlight_id;
              const baseRow = (seedLaneEnds.length || 0) + lane + 1;
              return (
                <button
                  key={highlight.highlight_id}
                  type="button"
                  data-testid="timeline-marker"
                  aria-label={`Highlight #${highlight.rank} at ${timeRange(highlight.start_sec, highlight.end_sec)}`}
                  title={`Highlight #${highlight.rank} (${highlight.highlight_id})`}
                  aria-pressed={active}
                  className={cn(
                    'relative col-start-1 min-h-[44px] rounded-md border text-xs font-semibold',
                    active
                      ? 'border-blue-700 bg-layer-clip text-white'
                      : highlight.clip?.cut_status === 'FAILED'
                        ? 'border-red-300 bg-red-100 text-red-900'
                        : highlight.clip
                          ? 'border-green-300 bg-green-100 text-green-900'
                          : 'border-amber-300 bg-amber-100 text-amber-900',
                  )}
                  style={{ marginLeft: start, width, gridRow: baseRow }}
                  onClick={() => onSelectHighlight(highlight.highlight_id)}
                >
                  #{highlight.rank}
                </button>
              );
            })
          ) : (
            <p className="p-2 text-sm text-muted">No expanded shorts yet.</p>
          )}
        </div>
      </div>

      <div className="numeric flex justify-between text-xs text-muted">
        <span>{clockTime(0)}</span>
        <span>{duration !== null || highlights.length > 0 || seeds.length > 0 ? clockTime(total) : 'Streaming'}</span>
      </div>
    </Card>
  );
}
