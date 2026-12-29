import { Download, Play } from 'lucide-react';
import { apiUrl } from '../../shared/api/client';
import type { HighlightWithClip } from '../../shared/api/types';
import { timestamp } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

export function RankedHighlightsCard({
  highlights,
  selectedHighlightId,
  onSelect,
}: {
  highlights: HighlightWithClip[];
  selectedHighlightId?: string;
  onSelect: (highlightId: string) => void;
}) {
  return (
    <Card className="space-y-3" aria-labelledby="ranked-heading">
      <h2 id="ranked-heading">Ranked highlights</h2>
      {highlights.length === 0 ? (
        <p className="text-sm text-muted">Ranked clips will appear after +195s lookahead expansion.</p>
      ) : (
        <ol className="grid max-h-[22rem] gap-2 overflow-y-auto pr-1">
          {highlights.map(item => (
            <li
              key={item.highlight_id}
              className={cn(
                'min-w-0 rounded-lg border border-line p-3',
                selectedHighlightId === item.highlight_id && 'border-blue-300 bg-blue-50/60',
              )}
            >
              <div className="flex min-w-0 items-start justify-between gap-2">
                <div className="min-w-0 space-y-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="text-sm font-semibold">#{item.rank}</span>
                    <Badge status={item.expansion_mode} />
                    {item.clip && <Badge status={item.clip.vlm_status} label={`VLM ${item.clip.vlm_status.toLowerCase()}`} />}
                  </div>
                  <p className="numeric text-xs text-muted">
                    {timestamp(item.start_sec)} to {timestamp(item.end_sec)} · conf {item.confidence.toFixed(2)}
                  </p>
                </div>
                <div className="flex shrink-0 gap-1">
                  <Button
                    variant="outline"
                    className="min-h-11 min-w-11 px-2"
                    aria-label={`Select highlight #${item.rank}`}
                    aria-pressed={selectedHighlightId === item.highlight_id}
                    onClick={() => onSelect(item.highlight_id)}
                  >
                    <Play size={15} />
                  </Button>
                  {item.clip?.cut_status === 'READY' && item.clip.download_url && (
                    <Button asChild variant="ghost" className="min-h-11 min-w-11 px-2">
                      <a href={apiUrl(item.clip.download_url)} aria-label={`Download highlight #${item.rank}`}>
                        <Download size={16} />
                      </a>
                    </Button>
                  )}
                </div>
              </div>
            </li>
          ))}
        </ol>
      )}
    </Card>
  );
}
