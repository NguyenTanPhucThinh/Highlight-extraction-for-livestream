import { ArrowUpRight, Check, X } from 'lucide-react';
import { Link } from 'react-router-dom';
import { apiUrl } from '../../shared/api/client';
import type { ClipReviewStatus, LibraryClipItem } from '../../shared/api/types';
import { durationLabel, formatHighlightType, timeRange } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Modal } from '../../shared/ui/modal';

export function ClipPreviewModal({
  clip,
  onClose,
  onQuickReview,
  busy,
}: {
  clip: LibraryClipItem | null;
  onClose: () => void;
  onQuickReview: (clip: LibraryClipItem, status: ClipReviewStatus) => void;
  busy: boolean;
}) {
  if (!clip) return null;

  const title = clip.product?.product_name || `Highlight #${clip.rank}`;
  const isApproved = clip.review_status === 'APPROVED';
  const isRejected = clip.review_status === 'REJECTED';

  return (
    <Modal
      open={Boolean(clip)}
      onClose={onClose}
      title={title}
      description={`${timeRange(clip.start_sec, clip.end_sec)} · ${durationLabel(clip.duration_sec)}`}
      dataTestId="clip-preview-modal"
    >
      <div className="space-y-4">
        {clip.cut_status === 'READY' && clip.stream_url ? (
          <video
            key={clip.clip_id}
            data-testid="preview-modal-video"
            controls
            playsInline
            preload="metadata"
            src={apiUrl(clip.stream_url)}
            className="aspect-video w-full rounded-lg bg-slate-950"
          />
        ) : (
          <p className="rounded-lg bg-slate-100 p-4 text-sm text-muted">Video stream is unavailable for this short.</p>
        )}

        <div className="space-y-2 rounded-lg border border-line bg-canvas/60 p-3 text-sm">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="font-semibold text-ink">Product Summary</span>
            {clip.product?.price_text && (
              <span className="numeric font-semibold text-accent">{clip.product.price_text}</span>
            )}
          </div>
          <p className="text-ink">{clip.product?.product_name || 'Unidentified product'}</p>
          {clip.product?.promo_text && <p className="text-xs text-muted">{clip.product.promo_text}</p>}
        </div>

        <div className="space-y-2 rounded-lg border border-line bg-canvas/60 p-3 text-sm">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="font-semibold text-ink">Why This Highlight</span>
            {clip.explanation?.highlight_type && (
              <Badge status="learned" label={formatHighlightType(clip.explanation.highlight_type)} />
            )}
          </div>
          {clip.explanation ? (
            <>
              <p className="font-medium text-ink">{clip.explanation.summary}</p>
              <p className="text-xs text-muted">{clip.explanation.special_reason}</p>
              {clip.explanation.call_to_action && (
                <p className="text-xs font-medium text-accent">Call to action: {clip.explanation.call_to_action}</p>
              )}
            </>
          ) : (
            <p className="text-xs text-muted">Highlight explanation is not available yet.</p>
          )}
        </div>

        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-line pt-3">
          <div className="flex flex-wrap items-center gap-2">
            <Button
              type="button"
              variant={isApproved ? 'primary' : 'outline'}
              disabled={busy}
              className={cn(isApproved && 'bg-ready hover:bg-green-700')}
              onClick={() => onQuickReview(clip, isApproved ? 'UNREVIEWED' : 'APPROVED')}
            >
              <Check size={15} aria-hidden="true" />
              Approve
            </Button>
            <Button
              type="button"
              variant={isRejected ? 'danger' : 'outline'}
              disabled={busy}
              className={cn(isRejected && 'bg-failed text-white hover:bg-red-700')}
              onClick={() => onQuickReview(clip, isRejected ? 'UNREVIEWED' : 'REJECTED')}
            >
              <X size={15} aria-hidden="true" />
              Reject
            </Button>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <Button asChild variant="outline">
              <Link
                data-testid="clip-inspect-trace-link"
                to={`/operator/sessions/${clip.session_id}/trace?entity_id=${encodeURIComponent(clip.clip_id)}&entity_type=clip`}
                onClick={onClose}
              >
                Inspect in Operator Trace
                <ArrowUpRight size={15} aria-hidden="true" />
              </Link>
            </Button>
            <Button asChild variant="outline">
              <Link to={`/sessions/${clip.session_id}`} onClick={onClose}>
                Open Full Session
                <ArrowUpRight size={15} aria-hidden="true" />
              </Link>
            </Button>
          </div>
        </div>
      </div>
    </Modal>
  );
}
