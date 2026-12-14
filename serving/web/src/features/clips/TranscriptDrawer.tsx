import { useEffect, useRef, useState } from 'react';
import type { Highlight, Segment } from '../../shared/api/types';
import { timestamp } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Card } from '../../shared/ui/card';

export function TranscriptDrawer({ segments, highlight }: { segments: Segment[]; highlight?: Highlight }) {
  const [query, setQuery] = useState('');
  const list = useRef<HTMLOListElement>(null);
  const visible = segments.filter(segment => segment.text.toLocaleLowerCase('vi').includes(query.trim().toLocaleLowerCase('vi')));
  useEffect(() => {
    const scroller = list.current;
    const selection = scroller?.querySelector<HTMLElement>('[data-in-window="true"]');
    if (scroller && selection) scroller.scrollTop = selection.offsetTop;
  }, [highlight, segments, query]);

  return <Card className="space-y-3" aria-labelledby="transcript-heading">
    <div className="surface-heading"><h2 id="transcript-heading">Transcript</h2>
      <input className="field max-w-full" type="search" aria-label="Search transcript" placeholder="Search transcript…" value={query} onChange={event => setQuery(event.target.value)} />
    </div>
    <ol ref={list} className="relative max-h-64 divide-y divide-line overflow-y-auto">
      {visible.map(segment => {
        const active = !!highlight && segment.end_sec > highlight.start_sec && segment.start_sec < highlight.end_sec;
        return <li key={segment.segment_index} data-in-window={active} className={cn('flex flex-wrap gap-x-4 gap-y-1 px-2 py-2.5 text-sm', active && 'bg-blue-50')}>
          <span className="numeric text-xs text-muted">{timestamp(segment.start_sec)}</span><span lang="vi" className="min-w-0 [overflow-wrap:anywhere]">{segment.text}</span>
        </li>;
      })}
    </ol>
    {!visible.length && <p className="text-sm text-muted">{segments.length ? 'No matching transcript segments.' : 'No transcript segments yet.'}</p>}
  </Card>;
}
