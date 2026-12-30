import { RefreshCw, ShoppingBag, Sparkles } from 'lucide-react';
import { useEffect, useState } from 'react';
import { apiUrl, errorMessage } from '../../shared/api/client';
import type { ClipSummary } from '../../shared/api/types';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

export function ClipVlmProductCard({
  clip,
  onRetryVlm,
}: {
  clip?: ClipSummary | null;
  onRetryVlm?: (clipId: string) => Promise<unknown>;
}) {
  const [imageFailed, setImageFailed] = useState(false);
  const [retrying, setRetrying] = useState(false);
  const [retryFeedback, setRetryFeedback] = useState('');
  const [retryError, setRetryError] = useState('');

  const imageUrl = clip?.product?.image_url ?? null;
  const clipId = clip?.clip_id;

  useEffect(() => {
    setImageFailed(false);
    setRetryFeedback('');
    setRetryError('');
  }, [clipId, imageUrl]);

  const canRetry =
    Boolean(onRetryVlm) &&
    Boolean(clip) &&
    clip?.cut_status === 'READY' &&
    (clip?.vlm_status === 'FAILED' || clip?.vlm_status === 'PENDING');

  async function handleRetry() {
    if (!clip || !onRetryVlm) return;
    setRetrying(true);
    setRetryFeedback('');
    setRetryError('');
    try {
      await onRetryVlm(clip.clip_id);
      setRetryFeedback('AI product & highlight analysis queued.');
    } catch (reason) {
      setRetryError(errorMessage(reason));
    } finally {
      setRetrying(false);
    }
  }

  return (
    <Card data-testid="clip-vlm-card" role="region" aria-label="Product enrichment" className="space-y-3">
      <div className="surface-heading">
        <div className="flex items-center gap-2">
          <Sparkles size={16} aria-hidden="true" className="text-accent" />
          <h2>Product Enrichment</h2>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {clip && <Badge status={clip.vlm_status} />}
          {canRetry && (
            <Button
              type="button"
              variant="outline"
              data-testid="retry-vlm-btn"
              disabled={retrying}
              onClick={() => void handleRetry()}
            >
              <RefreshCw size={14} aria-hidden="true" />
              {retrying ? 'Queuing...' : 'Retry AI Details'}
            </Button>
          )}
        </div>
      </div>

      {retryFeedback && (
        <p role="status" className="text-xs font-medium text-accent">
          {retryFeedback}
        </p>
      )}
      {retryError && (
        <p role="alert" className="text-xs text-red-700">
          {retryError}
        </p>
      )}

      {!clip || clip.cut_status === 'FAILED' ? (
        <p className="text-sm text-muted">
          {clip?.cut_status === 'FAILED'
            ? 'Unavailable because clip cutting failed.'
            : 'Select a ready clip to view detected product details.'}
        </p>
      ) : clip.vlm_status === 'PENDING' ? (
        <p role="status" className="rounded-lg bg-amber-50 p-3 text-sm text-amber-900">
          Enriching product name, price, and promo details asynchronously...
        </p>
      ) : clip.vlm_status === 'FAILED' ? (
        <p role="status" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          Product enrichment failed{clip.vlm_error ? `: ${clip.vlm_error}` : '.'}
        </p>
      ) : (
        <div className="flex flex-wrap items-start gap-4">
          {clip.product?.image_url && !imageFailed ? (
            <img
              src={apiUrl(clip.product.image_url)}
              alt={clip.product.product_name ?? 'Featured product'}
              onError={() => setImageFailed(true)}
              className="size-24 shrink-0 rounded-lg border border-line object-cover"
            />
          ) : (
            <div className="grid size-24 shrink-0 place-items-center rounded-lg border border-line bg-slate-100 text-muted">
              <ShoppingBag size={22} aria-hidden="true" />
            </div>
          )}
          <div className="min-w-0 flex-1 space-y-1.5">
            <p className="text-base font-semibold [overflow-wrap:anywhere]">
              {clip.product?.product_name || 'Unidentified product'}
            </p>
            {clip.product?.price_text && (
              <p className="numeric text-sm font-semibold text-accent">{clip.product.price_text}</p>
            )}
            {clip.product?.promo_text && (
              <p className="text-xs text-muted [overflow-wrap:anywhere]">{clip.product.promo_text}</p>
            )}
            {clip.product?.product_confidence != null && (
              <p
                className="numeric text-xs text-muted"
                title={
                  clip.product.best_frame_index != null
                    ? `Keyframe index ${clip.product.best_frame_index}`
                    : undefined
                }
              >
                Product confidence: {Math.round(clip.product.product_confidence * 100)}%
              </p>
            )}
          </div>
        </div>
      )}
    </Card>
  );
}
