import { ArrowRight, Film } from 'lucide-react';
import { Link } from 'react-router-dom';
import { apiUrl } from '../../shared/api/client';
import type { LibraryClipItem } from '../../shared/api/types';
import { durationLabel, formatHighlightType, timeRange } from '../../shared/lib/format';
import { Card } from '../../shared/ui/card';

export function LatestShortsStrip({ shorts }: { shorts: LibraryClipItem[] }) {
  return (
    <Card data-testid="latest-shorts-strip" aria-label="Latest ready shorts" className="space-y-3">
      <div className="surface-heading">
        <div className="flex items-center gap-2">
          <Film size={18} className="text-accent" aria-hidden="true" />
          <h2>Latest Ready Shorts</h2>
        </div>
        <Link to="/library" className="inline-flex min-h-11 items-center gap-1 text-xs font-semibold text-accent hover:underline">
          Open Shorts Library <ArrowRight size={14} aria-hidden="true" />
        </Link>
      </div>

      {shorts.length ? (
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
          {shorts.map(clip => (
            <div key={clip.clip_id} className="flex gap-3 rounded-lg border border-line bg-canvas/50 p-3">
              <div className="size-16 shrink-0 overflow-hidden rounded-md bg-slate-200">
                {clip.product?.image_url ? (
                  <img
                    src={apiUrl(clip.product.image_url)}
                    alt={clip.product.product_name ?? 'Short product preview'}
                    className="size-full object-cover"
                  />
                ) : (
                  <div className="grid size-full place-items-center text-muted">
                    <Film size={20} aria-hidden="true" />
                  </div>
                )}
              </div>
              <div className="flex min-w-0 flex-1 flex-col justify-between gap-1.5">
                <div className="min-w-0">
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className="truncate text-sm font-semibold text-ink">
                      {clip.product?.product_name ?? `Highlight #${clip.rank}`}
                    </span>
                    {clip.product?.price_text && (
                      <span className="numeric text-xs font-semibold text-ready">{clip.product.price_text}</span>
                    )}
                  </div>
                  <p className="mt-0.5 line-clamp-1 text-xs text-muted">
                    {clip.explanation?.summary ??
                      (clip.explanation?.highlight_type
                        ? formatHighlightType(clip.explanation.highlight_type)
                        : `${timeRange(clip.start_sec, clip.end_sec)} (${durationLabel(clip.duration_sec)})`)}
                  </p>
                </div>
                <div className="flex items-center justify-between gap-2 text-xs">
                  <span className="numeric text-muted">{clip.unique_id ? `@${clip.unique_id}` : 'Uploaded video'}</span>
                  <Link
                    to={`/sessions/${clip.session_id}`}
                    className="inline-flex min-h-11 items-center gap-1 font-semibold text-accent hover:underline"
                  >
                    View <ArrowRight size={13} aria-hidden="true" />
                  </Link>
                </div>
              </div>
            </div>
          ))}
        </div>
      ) : (
        <p className="rounded-lg bg-canvas p-4 text-sm text-muted">
          Ready shorts with extracted product details will appear here automatically.
        </p>
      )}
    </Card>
  );
}
