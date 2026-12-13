import { Download, Play } from 'lucide-react';
import { apiUrl } from '../../shared/api/client';
import type { Highlight } from '../../shared/api/types';
import { timestamp } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

export function HighlightListCard({ highlights, selected, onSelect }: { highlights: Highlight[]; selected?: string; onSelect: (id: string) => void }) {
  return <Card className="space-y-3" aria-labelledby="ranked-heading">
    <h2 id="ranked-heading">Ranked highlights</h2>
    {highlights.length === 0 ? <p className="text-sm text-muted">Ranked results will appear as the job runs.</p> : <ol className="grid max-h-[31rem] gap-2 overflow-y-auto pr-1">
      {highlights.map(item => <li key={item.highlight_id} className={cn('min-w-0 rounded-lg border border-line p-3', selected === item.highlight_id && 'border-blue-200 bg-blue-50/60')}>
        <div className="flex min-w-0 items-start justify-between gap-2">
          <div className="min-w-0 space-y-1">
            <p className="text-sm font-semibold [overflow-wrap:anywhere]">#{item.rank} · {item.label}</p>
            <p className="numeric flex flex-wrap gap-x-2 text-xs text-muted"><span>{timestamp(item.start_sec)}</span><span>to {timestamp(item.end_sec)}</span></p>
          </div>
          <div className="flex shrink-0 gap-1">
            <Button variant="outline" className="min-w-11 px-2" aria-label={`Select highlight #${item.rank}`} aria-pressed={selected === item.highlight_id}
              onClick={() => onSelect(item.highlight_id)}><Play size={15} /></Button>
            {item.clip && <Button asChild variant="ghost" className="min-w-11 px-2"><a href={apiUrl(item.clip.download_url)} aria-label={`Download highlight #${item.rank}`}><Download size={16} /></a></Button>}
          </div>
        </div>
        <p className="numeric mt-2 text-xs text-muted">{(item.end_sec - item.start_sec).toFixed(1)}s · {item.confidence.toFixed(2)} confidence · {item.clip ? item.clip.cut_mode.replaceAll('_', ' ') : 'Awaiting clip'}</p>
      </li>)}
    </ol>}
  </Card>;
}
