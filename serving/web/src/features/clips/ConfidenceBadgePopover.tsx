import { ChevronDown, Info } from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import type { ClipConfidenceBreakdown, ExpansionMode } from '../../shared/api/types';
import { cn } from '../../shared/lib/utils';

export function confidenceTier(score: number): {
  status: 'high_confidence' | 'medium_confidence' | 'low_confidence';
  label: 'High' | 'Medium' | 'Low';
  toneClass: string;
} {
  if (score >= 0.8) {
    return {
      status: 'high_confidence',
      label: 'High',
      toneClass: 'bg-confidence-high-bg text-confidence-high border-green-200',
    };
  }
  if (score >= 0.55) {
    return {
      status: 'medium_confidence',
      label: 'Medium',
      toneClass: 'bg-confidence-medium-bg text-confidence-medium border-amber-200',
    };
  }
  return {
    status: 'low_confidence',
    label: 'Low',
    toneClass: 'bg-confidence-low-bg text-confidence-low border-red-200',
  };
}

export function ConfidenceBadgePopover({
  confidence,
  rank,
  expansionMode,
  productConfidence,
  breakdown,
}: {
  confidence: number;
  rank: number;
  expansionMode: ExpansionMode;
  productConfidence?: number | null;
  breakdown?: ClipConfidenceBreakdown | null;
}) {
  const [open, setOpen] = useState(false);
  const containerRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) return;
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') setOpen(false);
    };
    const handlePointerDown = (event: MouseEvent) => {
      if (containerRef.current && !containerRef.current.contains(event.target as Node)) {
        setOpen(false);
      }
    };
    window.addEventListener('keydown', handleKeyDown);
    window.addEventListener('mousedown', handlePointerDown);
    return () => {
      window.removeEventListener('keydown', handleKeyDown);
      window.removeEventListener('mousedown', handlePointerDown);
    };
  }, [open]);

  const tier = confidenceTier(confidence);
  const pct = Math.round(confidence * 100);
  const effectiveMode = breakdown?.expansion_mode ?? expansionMode;
  const effectiveProductConf = breakdown?.product_confidence ?? productConfidence ?? null;
  const rankReason = breakdown?.rank_reason || `Ranked #${rank} by highlight confidence`;

  return (
    <div ref={containerRef} className="relative inline-block">
      <button
        type="button"
        data-testid="confidence-badge-btn"
        aria-expanded={open}
        aria-label="Confidence breakdown"
        onClick={() => setOpen(value => !value)}
        className={cn(
          'inline-flex min-h-11 items-center gap-1.5 rounded-full border px-3 py-1 text-xs font-semibold transition-opacity hover:opacity-90',
          tier.toneClass,
        )}
      >
        <span className="size-1.5 rounded-full bg-current" />
        <span className="numeric">
          {tier.label} · {pct}%
        </span>
        <ChevronDown size={13} aria-hidden="true" />
      </button>

      {open && (
        <div
          role="dialog"
          data-testid="confidence-popover"
          aria-label="Confidence calculation breakdown"
          className="absolute right-0 z-30 mt-2 w-72 max-w-[calc(100vw-2rem)] rounded-xl border border-line bg-surface p-4 text-xs shadow-xl"
        >
          <div className="mb-2.5 flex items-center gap-1.5 font-semibold text-ink">
            <Info size={14} className="text-accent" aria-hidden="true" />
            <span>Confidence Breakdown</span>
          </div>
          <dl className="space-y-2">
            <div className="flex items-start justify-between gap-2">
              <dt className="text-muted">Peak score vs threshold</dt>
              <dd className="numeric text-right font-semibold text-ink">
                {breakdown?.seed_peak_score != null
                  ? `${Math.round(breakdown.seed_peak_score * 100)}% (min ${Math.round(breakdown.seed_threshold * 100)}%)`
                  : `${pct}% overall`}
              </dd>
            </div>
            <div className="flex items-start justify-between gap-2">
              <dt className="text-muted">Clip boundary mode</dt>
              <dd className="font-semibold text-ink">{effectiveMode === 'learned' ? 'Learned' : 'Fixed'}</dd>
            </div>
            <div className="flex items-start justify-between gap-2">
              <dt className="text-muted">Product detail confidence</dt>
              <dd className="numeric font-semibold text-ink">
                {effectiveProductConf != null ? `${Math.round(effectiveProductConf * 100)}%` : 'Pending / N/A'}
              </dd>
            </div>
            <div className="border-t border-line pt-2">
              <dt className="text-muted">Rank reason</dt>
              <dd className="mt-0.5 text-ink [overflow-wrap:anywhere]">{rankReason}</dd>
            </div>
          </dl>
        </div>
      )}
    </div>
  );
}
