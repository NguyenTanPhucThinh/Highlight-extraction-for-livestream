import { Archive, Download, Play } from 'lucide-react';
import { apiUrl } from '../../shared/api/client';
import type { ClipReviewStatus, HighlightWithClip } from '../../shared/api/types';
import { durationLabel, timeRange } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { confidenceTier } from './ConfidenceBadgePopover';

function reviewLabel(status: ClipReviewStatus): string {
  switch (status) {
    case 'APPROVED':
      return 'Approved';
    case 'REJECTED':
      return 'Rejected';
    case 'UNREVIEWED':
      return 'Unreviewed';
  }
}

export function RankedHighlightsCard({
  highlights,
  selectedHighlightId,
  selectedClipIds = [],
  onSelect,
  onToggleSelectClip,
  onExportSelected,
}: {
  highlights: HighlightWithClip[];
  selectedHighlightId?: string;
  selectedClipIds?: string[];
  onSelect: (highlightId: string) => void;
  onToggleSelectClip?: (clipId: string) => void;
  onExportSelected?: () => void;
}) {
  return (
    <Card className="space-y-3" aria-labelledby="ranked-heading">
      <div className="surface-heading">
        <h2 id="ranked-heading">Ranked Highlights</h2>
        {selectedClipIds.length > 0 && onExportSelected && (
          <Button type="button" variant="primary" onClick={onExportSelected}>
            <Archive size={14} aria-hidden="true" />
            Export Selected ({selectedClipIds.length})
          </Button>
        )}
      </div>

      {highlights.length === 0 ? (
        <p className="text-sm text-muted">Ranked shorts will appear once candidate highlights are expanded.</p>
      ) : (
        <ol className="grid max-h-[24rem] gap-2 overflow-y-auto pr-1">
          {highlights.map(item => {
            const tier = confidenceTier(item.confidence);
            const pct = Math.round(item.confidence * 100);
            const clip = item.clip;
            const isChecked = clip ? selectedClipIds.includes(clip.clip_id) : false;

            return (
              <li
                key={item.highlight_id}
                title={`Highlight ${item.highlight_id}`}
                className={cn(
                  'min-w-0 rounded-lg border border-line p-3',
                  selectedHighlightId === item.highlight_id && 'border-blue-300 bg-blue-50/60',
                )}
              >
                <div className="flex min-w-0 items-start justify-between gap-2">
                  <div className="flex min-w-0 items-start gap-2.5">
                    {clip?.cut_status === 'READY' && onToggleSelectClip && (
                      <label className="inline-flex min-h-11 min-w-11 shrink-0 cursor-pointer items-center justify-center rounded-md hover:bg-slate-100">
                        <input
                          type="checkbox"
                          className="size-4 accent-accent"
                          aria-label={`Select highlight #${item.rank} for ZIP export`}
                          checked={isChecked}
                          onChange={() => onToggleSelectClip(clip.clip_id)}
                        />
                      </label>
                    )}
                    <div className="min-w-0 space-y-1">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <span className="text-sm font-semibold">#{item.rank}</span>
                        <Badge status={tier.status} label={`${tier.label} · ${pct}%`} />
                        {clip && <Badge status={clip.review_status} label={reviewLabel(clip.review_status)} />}
                      </div>
                      <p className="numeric text-xs text-muted">
                        {timeRange(item.start_sec, item.end_sec)} · {durationLabel(item.end_sec - item.start_sec)}
                      </p>
                      {clip?.product?.product_name && (
                        <p className="truncate text-xs font-medium text-ink">{clip.product.product_name}</p>
                      )}
                    </div>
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
                    {clip?.cut_status === 'READY' && clip.download_url && (
                      <Button asChild variant="ghost" className="min-h-11 min-w-11 px-2">
                        <a href={apiUrl(clip.download_url)} aria-label={`Download highlight #${item.rank}`}>
                          <Download size={16} />
                        </a>
                      </Button>
                    )}
                  </div>
                </div>
              </li>
            );
          })}
        </ol>
      )}
    </Card>
  );
}
