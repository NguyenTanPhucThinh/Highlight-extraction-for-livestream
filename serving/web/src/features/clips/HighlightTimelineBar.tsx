import { useLayoutEffect, useRef, useState } from 'react';
import type { Highlight } from '../../shared/api/types';
import { timestamp } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Card } from '../../shared/ui/card';

const targetSize = 44;
const markerGap = 4;

export function HighlightTimelineBar({ highlights, duration, selected, onSelect }: {
  highlights: Highlight[]; duration: number | null; selected: string | undefined; onSelect: (id: string) => void;
}) {
  const track = useRef<HTMLDivElement>(null);
  const [trackWidth, setTrackWidth] = useState(targetSize);
  useLayoutEffect(() => {
    const element = track.current;
    if (!element) return;
    setTrackWidth(element.getBoundingClientRect().width);
    if (typeof ResizeObserver === 'undefined') return;
    const observer = new ResizeObserver(([entry]) => setTrackWidth(entry.contentRect.width));
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  const available = Math.max(targetSize, trackWidth);
  const total = Math.max(duration ?? 0, ...highlights.map(highlight => highlight.end_sec), 1);
  const ordered = [...highlights].sort((left, right) => left.start_sec - right.start_sec);
  const laneEnds: number[] = [];
  return <Card aria-labelledby="timeline-heading" className="space-y-3">
    <h2 id="timeline-heading">Highlight timeline</h2>
    <div className="rounded-lg bg-slate-100 p-2">
      <div ref={track} className="grid min-w-[44px] grid-cols-[minmax(0,1fr)] gap-1">
        {ordered.length ? ordered.map(highlight => {
          const width = Math.max(targetSize, available * (highlight.end_sec - highlight.start_sec) / total);
          const start = Math.max(0, Math.min(available - width, available * highlight.start_sec / total));
          let lane = laneEnds.findIndex(end => end <= start);
          if (lane === -1) lane = laneEnds.length;
          laneEnds[lane] = start + width + markerGap;
          const active = selected === highlight.highlight_id;
          return <button key={highlight.highlight_id} type="button" data-testid="timeline-marker"
            aria-label={`Highlight #${highlight.rank} at ${timestamp(highlight.start_sec)}`} aria-pressed={active}
            className={cn('relative col-start-1 min-h-[44px] rounded-md border text-xs font-semibold', active ? 'border-blue-600 bg-accent text-white' : highlight.clip ? 'border-green-300 bg-green-100 text-green-900' : 'border-amber-300 bg-amber-100 text-amber-900')}
            style={{ marginLeft: start, width, gridRow: lane + 1 }}
            onClick={() => onSelect(highlight.highlight_id)}>{highlight.rank}</button>;
        }) : <p className="p-2 text-sm text-muted">No highlights yet.</p>}
      </div>
    </div>
    <div className="numeric flex justify-between text-xs text-muted"><span>{timestamp(0)}</span><span>{duration !== null || highlights.length > 0 ? timestamp(total) : 'Unknown duration'}</span></div>
  </Card>;
}
