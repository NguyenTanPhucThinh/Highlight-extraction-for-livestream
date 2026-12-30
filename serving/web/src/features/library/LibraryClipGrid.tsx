import { Check, Download, Eye, Film, X } from 'lucide-react';
import { useState } from 'react';
import { apiUrl } from '../../shared/api/client';
import type { ClipReviewStatus, LibraryClipItem } from '../../shared/api/types';
import { durationLabel, timeRange } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { CardGridSkeleton, TableRowsSkeleton } from '../../shared/ui/skeleton';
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

function ClipThumb({
  url,
  alt,
  compact = false,
}: {
  url: string | null;
  alt: string;
  compact?: boolean;
}) {
  const [failed, setFailed] = useState(false);
  const sizeClass = compact ? 'size-12' : 'size-20';

  if (!url || failed) {
    return (
      <div
        className={cn(
          'grid shrink-0 place-items-center rounded-lg border border-line bg-slate-100 text-muted',
          sizeClass,
        )}
      >
        <Film size={compact ? 18 : 22} aria-hidden="true" />
      </div>
    );
  }

  return (
    <img
      src={apiUrl(url)}
      alt={alt}
      onError={() => setFailed(true)}
      className={cn('shrink-0 rounded-lg border border-line object-cover', sizeClass)}
    />
  );
}

export function LibraryClipGrid({
  clips,
  total,
  pending,
  hasMore = false,
  loadingMore = false,
  onLoadMore,
  viewMode = 'list',
  selectedClipIds,
  busyClipId,
  onToggleSelectClip,
  onPreviewClip,
  onQuickReview,
  onDirectDownloadClip,
}: {
  clips: LibraryClipItem[];
  total: number;
  pending: boolean;
  hasMore?: boolean;
  loadingMore?: boolean;
  onLoadMore?: () => void;
  viewMode?: 'list' | 'grid';
  selectedClipIds: string[];
  busyClipId: string | null;
  onToggleSelectClip: (clipId: string) => void;
  onPreviewClip: (clip: LibraryClipItem) => void;
  onQuickReview: (clip: LibraryClipItem, status: ClipReviewStatus) => void;
  onDirectDownloadClip: (clip: LibraryClipItem) => void;
}) {
  if (pending) {
    return viewMode === 'grid' ? (
      <CardGridSkeleton cards={6} columnsClassName="md:grid-cols-2 xl:grid-cols-3" label="Loading shorts..." />
    ) : (
      <TableRowsSkeleton rows={5} columns={6} label="Loading shorts..." />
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

  if (viewMode === 'list') {
    return (
      <div className="space-y-3">
        <p className="text-xs font-medium text-muted">
          Showing {clips.length} of {total} shorts
        </p>

        <div
          data-testid="library-clip-list"
          className="overflow-x-auto rounded-xl border border-line bg-surface shadow-xs"
        >
          <table className="w-full text-left text-sm md:table-fixed">
            <thead className="hidden border-b border-line bg-canvas/80 text-xs font-semibold uppercase tracking-wide text-muted md:table-header-group">
              <tr>
                <th className="w-14 px-2 py-3 text-center">
                  <span className="sr-only">Select</span>
                </th>
                <th className="px-3 py-3">Name</th>
                <th className="w-24 px-3 py-3">Duration</th>
                <th className="w-32 px-3 py-3">Confidence</th>
                <th className="w-36 px-3 py-3">Status</th>
                <th className="w-56 px-4 py-3 text-right">Actions</th>
              </tr>
            </thead>
            <tbody className="block divide-y divide-line md:table-row-group">
              {clips.map(clip => {
                const tier = confidenceTier(clip.confidence);
                const pct = Math.round(clip.confidence * 100);
                const checked = selectedClipIds.includes(clip.clip_id);
                const isApproved = clip.review_status === 'APPROVED';
                const isRejected = clip.review_status === 'REJECTED';
                const productTitle = clip.product?.product_name || `Highlight #${clip.rank}`;

                return (
                  <tr
                    key={clip.clip_id}
                    data-testid="library-clip-row"
                    className="block px-3.5 py-3 transition-colors hover:bg-slate-50/80 md:table-row md:p-0"
                  >
                    <td className="inline-block align-middle md:table-cell md:px-2 md:py-2.5 md:text-center">
                      {clip.cut_status === 'READY' ? (
                        <label className="inline-flex min-h-11 min-w-11 cursor-pointer items-center justify-center rounded-md hover:bg-slate-100">
                          <input
                            type="checkbox"
                            className="size-4 accent-accent"
                            aria-label={`Select ${productTitle} for ZIP export`}
                            checked={checked}
                            onChange={() => onToggleSelectClip(clip.clip_id)}
                          />
                        </label>
                      ) : (
                        <span className="inline-block min-w-11 text-center text-xs text-muted">-</span>
                      )}
                    </td>

                    <td className="block min-w-0 align-middle md:table-cell md:px-3 md:py-2.5">
                      <div className="flex min-w-0 items-center gap-3">
                        <ClipThumb url={clip.product?.image_url ?? null} alt={productTitle} compact />
                        <div className="min-w-0 flex-1 space-y-0.5">
                          <div className="flex min-w-0 items-center gap-1.5">
                            <span className="shrink-0 text-xs font-semibold text-muted">#{clip.rank}</span>
                            <p className="truncate font-semibold text-ink [overflow-wrap:anywhere]">
                              {productTitle}
                            </p>
                          </div>
                          {clip.explanation?.summary && (
                            <p className="line-clamp-1 text-xs text-muted [overflow-wrap:anywhere]">
                              {clip.explanation.summary}
                            </p>
                          )}
                          <p className="numeric text-xs text-muted">
                            {timeRange(clip.start_sec, clip.end_sec)}
                            {clip.product?.price_text ? ` · ${clip.product.price_text}` : ''}
                          </p>
                        </div>
                      </div>
                    </td>

                    <td className="mt-1.5 inline-block pr-3 align-middle text-xs text-muted md:mt-0 md:table-cell md:whitespace-nowrap md:px-3 md:py-2.5 md:text-sm">
                      <span className="numeric">{durationLabel(clip.duration_sec)}</span>
                    </td>

                    <td className="mt-1.5 inline-block pr-3 align-middle md:mt-0 md:table-cell md:whitespace-nowrap md:px-3 md:py-2.5">
                      <Badge status={tier.status} label={`${tier.label} · ${pct}%`} />
                    </td>

                    <td className="mt-1.5 block align-middle md:mt-0 md:table-cell md:px-3 md:py-2.5">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <Badge status={clip.review_status} label={reviewLabel(clip.review_status)} />
                        <Badge status={clip.vlm_status} label={`AI ${clip.vlm_status.toLowerCase()}`} />
                      </div>
                    </td>

                    <td className="mt-2 block align-middle md:mt-0 md:table-cell md:whitespace-nowrap md:px-4 md:py-2.5 md:text-right">
                      <div className="flex flex-wrap items-center justify-end gap-1 md:flex-nowrap">
                        <Button
                          type="button"
                          variant="outline"
                          className="min-h-11 px-3"
                          onClick={() => onPreviewClip(clip)}
                        >
                          <Eye size={14} aria-hidden="true" />
                          Preview
                        </Button>
                        <Button
                          type="button"
                          variant={isApproved ? 'primary' : 'outline'}
                          disabled={busyClipId === clip.clip_id}
                          aria-label={`Approve ${productTitle}`}
                          aria-pressed={isApproved}
                          className={cn('min-h-11 min-w-11 px-2.5', isApproved && 'bg-ready hover:bg-green-700')}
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
                          className={cn('min-h-11 min-w-11 px-2.5', isRejected && 'bg-failed text-white hover:bg-red-700')}
                          onClick={() => onQuickReview(clip, isRejected ? 'UNREVIEWED' : 'REJECTED')}
                        >
                          <X size={14} aria-hidden="true" />
                        </Button>
                        {clip.cut_status === 'READY' && clip.download_url && (
                          <Button
                            type="button"
                            variant="ghost"
                            aria-label={`Download ${productTitle} MP4`}
                            title="Download MP4"
                            className="min-h-11 min-w-11 px-2.5"
                            onClick={() => onDirectDownloadClip(clip)}
                          >
                            <Download size={15} aria-hidden="true" />
                          </Button>
                        )}
                      </div>
                    </td>
                  </tr>
                );
              })}
              {loadingMore && (
                <TableRowsSkeleton asTableRows rows={2} columns={6} label="Loading more shorts..." />
              )}
            </tbody>
          </table>
        </div>
        {hasMore && onLoadMore && (
          <div className="flex justify-end">
            <Button
              type="button"
              variant="outline"
              data-testid="load-more-library-clips"
              disabled={loadingMore}
              onClick={onLoadMore}
              className="min-h-11"
            >
              {loadingMore ? 'Loading more...' : 'Load more'}
            </Button>
          </div>
        )}
      </div>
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
                    <Button
                      type="button"
                      variant="ghost"
                      aria-label={`Download ${productTitle} MP4`}
                      className="min-h-11 min-w-11 px-2.5"
                      onClick={() => onDirectDownloadClip(clip)}
                    >
                      <Download size={15} aria-hidden="true" />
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
                    className={cn('min-h-11 min-w-11 px-2.5', isApproved && 'bg-ready hover:bg-green-700')}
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
                    className={cn('min-h-11 min-w-11 px-2.5', isRejected && 'bg-failed text-white hover:bg-red-700')}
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
      {loadingMore && (
        <CardGridSkeleton cards={3} columnsClassName="md:grid-cols-2 xl:grid-cols-3" label="Loading more shorts..." />
      )}
      {hasMore && onLoadMore && (
        <div className="flex justify-end">
          <Button
            type="button"
            variant="outline"
            data-testid="load-more-library-clips"
            disabled={loadingMore}
            onClick={onLoadMore}
            className="min-h-11"
          >
            {loadingMore ? 'Loading more...' : 'Load more'}
          </Button>
        </div>
      )}
    </div>
  );
}
