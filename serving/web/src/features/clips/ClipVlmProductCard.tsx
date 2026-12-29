import { ShoppingBag, Sparkles } from 'lucide-react';
import { apiUrl } from '../../shared/api/client';
import type { ClipSummary } from '../../shared/api/types';
import { Badge } from '../../shared/ui/badge';
import { Card } from '../../shared/ui/card';

export function ClipVlmProductCard({ clip }: { clip?: ClipSummary | null }) {
  return (
    <Card data-testid="clip-vlm-card" role="region" aria-label="Product enrichment" className="space-y-3">
      <div className="surface-heading">
        <div className="flex items-center gap-2">
          <Sparkles size={16} aria-hidden="true" className="text-accent" />
          <h2>Product enrichment (VLM)</h2>
        </div>
        {clip && <Badge status={clip.vlm_status} />}
      </div>

      {!clip || clip.cut_status === 'FAILED' ? (
        <p className="text-sm text-muted">
          {clip?.cut_status === 'FAILED' ? 'Unavailable because clip cutting failed.' : 'Select a cut clip to view VLM product metadata.'}
        </p>
      ) : clip.vlm_status === 'PENDING' ? (
        <p role="status" className="rounded-lg bg-amber-50 p-3 text-sm text-amber-900">
          Enriching product name, price, and promo details asynchronously…
        </p>
      ) : clip.vlm_status === 'FAILED' ? (
        <p role="status" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          Product enrichment failed{clip.vlm_error ? `: ${clip.vlm_error}` : '.'}
        </p>
      ) : (
        <div className="flex flex-wrap items-start gap-4">
          {clip.product?.image_url ? (
            <img
              src={apiUrl(clip.product.image_url)}
              alt={clip.product.product_name ?? 'Featured product'}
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
              <p className="numeric text-xs text-muted">
                Confidence {clip.product.product_confidence.toFixed(2)}
                {clip.product.best_frame_index != null ? ` · keyframe f${clip.product.best_frame_index}` : ''}
              </p>
            )}
          </div>
        </div>
      )}
    </Card>
  );
}
