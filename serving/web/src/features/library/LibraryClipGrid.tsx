import { Check, Download, Eye, Film, X } from 'lucide-react';
import { useState } from 'react';
import { apiUrl } from '../../shared/api/client';
import type { ClipReviewStatus, LibraryClipItem } from '../../shared/api/types';
import { durationLabel, timeRange } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { confidenceTier } from '../clips/ConfidenceBadgePopover';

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

function ClipThumb({ url, alt }: { url: string | null; alt: string }) {
  const [failed, setFailed] = useState(false);

  if (!url || failed) {
    return (
      <div className="grid size-20 shrink-0 place-items-center rounded-lg border border-line bg-slate-100 text-muted">
        <Film size={22} aria-hidden="true" />
      </div>
    );
  }

  return (
    <img
      src={apiUrl(url)}
      alt={alt}
      onError={() => setFailed(true)}
      className="size-20 shrink-0 rounded-lg border border-line object-cover"
    />
  );
}

export function LibraryClipGrid({
  clips,
  total,
  pending,
  selectedClipIds,
  busyClipId,
  onToggleSelectClip,
  onPreviewClip,
  onQuickReview,
}: {
  clips: LibraryClipItem[];
  total: number;
  pending: boolean;
  selectedClipIds: string[];
  busyClipId: string | null;
  onToggleSelectClip: (clipId: string) => void;
  onPreviewClip: (clip: LibraryClipItem) => void;
  onQuickReview: (clip: LibraryClipItem, status: ClipReviewStatus) => void;
}) {
  if (pending) {
    return (
      <Card>
        <p role="status" className="text-sm text-muted">
          Loading shorts...
        </p>
      </Card>
    );
  }

  if (clips.length === 0) {
    return (
      <Card>
        <p className="rounded-lg bg-canvas p-6 text-center text-sm text-muted">
          No shorts matched your current selection or filters.
        </p>
      </Card>
    );
  }

  return (
    <div data-testid="library-clip-grid" className="space-y-3">
      <p className="text-xs font-medium text-muted">
        Showing {clips.length} of {total} shorts
      </p>

      <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-3">
        {clips.map(clip => {
          const tier = confidenceTier(clip.confidence);
          const pct = Math.round(clip.confidence * 100);
          const checked = selectedClipIds.includes(clip.clip_id);
          const isApproved = clip.review_status === 'APPROVED';
          const isRejected = clip.review_status === 'REJECTED';
          const productTitle = clip.product?.product_name || `Highlight #${clip.rank}`;

          return (
            <Card key={clip.clip_id} data-testid="library-clip-card" className="flex flex-col justify-between gap-3">
              <div className="space-y-3">
                <div className="flex items-start justify-between gap-2">
                  <div className="flex min-w-0 items-start gap-3">
                    <ClipThumb url={clip.product?.image_url ?? null} alt={productTitle} />
                    <div className="min-w-0 space-y-1">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <span className="text-xs font-semibold text-muted">#{clip.rank}</span>
                        <Badge status={tier.status} label={`${tier.label} · ${pct}%`} />
                      </div>
                      <p className="line-clamp-1 text-sm font-semibold text-ink [overflow-wrap:anywhere]">
                        {productTitle}
                      </p>
                      {clip.product?.price_text && (
                        <p className="numeric text-xs font-semibold text-accent">{clip.product.price_text}</p>
                      )}
                      <p className="numeric text-xs text-muted">
                        {timeRange(clip.start_sec, clip.end_sec)} · {durationLabel(clip.duration_sec)}
                      </p>
                    </div>
                  </div>

                  {clip.cut_status === 'READY' && (
                    <label className="inline-flex min-h-11 min-w-11 shrink-0 cursor-pointer items-center justify-center rounded-md hover:bg-slate-100">
                      <input
                        type="checkbox"
                        className="size-4 accent-accent"
                        aria-label={`Select ${productTitle} for ZIP export`}
                        checked={checked}
                        onChange={() => onToggleSelectClip(clip.clip_id)}
                      />
                    </label>
                  )}
                </div>

                {clip.explanation?.summary && (
                  <p className="line-clamp-2 text-xs text-muted [overflow-wrap:anywhere]">
                    {clip.explanation.summary}
                  </p>
                )}

                <div className="flex flex-wrap items-center gap-1.5">
                  <Badge status={clip.review_status} label={reviewLabel(clip.review_status)} />
                  <Badge status={clip.vlm_status} label={`AI ${clip.vlm_status.toLowerCase()}`} />
                  <span className="text-xs text-muted">
                    {clip.unique_id ? `@${clip.unique_id}` : 'Uploaded video'}
                  </span>
                </div>
              </div>

              <div className="flex flex-wrap items-center justify-between gap-2 border-t border-line pt-3">
                <div className="flex flex-wrap items-center gap-1.5">
                  <Button type="button" variant="outline" onClick={() => onPreviewClip(clip)}>
                    <Eye size={14} aria-hidden="true" />
                    Preview
                  </Button>
                  {clip.cut_status === 'READY' && clip.download_url && (
                    <Button asChild variant="ghost" className="px-2.5">
                      <a href={apiUrl(clip.download_url)} aria-label={`Download ${productTitle} MP4`}>
                        <Download size={15} aria-hidden="true" />
                      </a>
                    </Button>
                  )}
                </div>

                <div className="flex items-center gap-1">
                  <Button
                    type="button"
                    variant={isApproved ? 'primary' : 'outline'}
                    disabled={busyClipId === clip.clip_id}
                    aria-label={`Approve ${productTitle}`}
                    aria-pressed={isApproved}
                    className={cn('px-2.5', isApproved && 'bg-ready hover:bg-green-700')}
                    onClick={() => onQuickReview(clip, isApproved ? 'UNREVIEWED' : 'APPROVED')}
                  >
                    <Check size={14} aria-hidden="true" />
                  </Button>
                  <Button
                    type="button"
                    variant={isRejected ? 'danger' : 'outline'}
                    disabled={busyClipId === clip.clip_id}
                    aria-label={`Reject ${productTitle}`}
                    aria-pressed={isRejected}
                    className={cn('px-2.5', isRejected && 'bg-failed text-white hover:bg-red-700')}
                    onClick={() => onQuickReview(clip, isRejected ? 'UNREVIEWED' : 'REJECTED')}
                  >
                    <X size={14} aria-hidden="true" />
                  </Button>
                </div>
              </div>
            </Card>
          );
        })}
      </div>
    </div>
  );
}
