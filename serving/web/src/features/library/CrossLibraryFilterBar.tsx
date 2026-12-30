import { RotateCcw, Search, SlidersHorizontal } from 'lucide-react';
import { useState } from 'react';
import type {
  ClipReviewStatus,
  ClipVlmStatus,
  LibraryChannelSummary,
  LibraryClipsQuery,
  LibrarySortOrder,
} from '../../shared/api/types';
import { cn } from '../../shared/lib/utils';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

export interface LibraryFilterState {
  q: string;
  channel_id: string;
  date_from: string;
  date_to: string;
  review_status: ClipReviewStatus | '';
  vlm_status: ClipVlmStatus | '';
  highlight_type: string;
  min_confidence: string;
  sort: LibrarySortOrder;
}

export const DEFAULT_LIBRARY_FILTERS: LibraryFilterState = {
  q: '',
  channel_id: '',
  date_from: '',
  date_to: '',
  review_status: '',
  vlm_status: '',
  highlight_type: '',
  min_confidence: '',
  sort: 'newest',
};

export function hasActiveLibraryFilters(filters: LibraryFilterState): boolean {
  return Boolean(
    filters.q.trim() ||
      filters.channel_id ||
      filters.date_from ||
      filters.date_to ||
      filters.review_status ||
      filters.vlm_status ||
      filters.highlight_type ||
      filters.min_confidence,
  );
}

export function filtersToQuery(
  filters: LibraryFilterState,
  scopedChannelId?: string | null,
  scopedSessionId?: string | null,
): LibraryClipsQuery {
  return {
    q: filters.q.trim() || undefined,
    channel_id: filters.channel_id || scopedChannelId || undefined,
    session_id: scopedSessionId || undefined,
    date_from: filters.date_from ? `${filters.date_from}T00:00:00Z` : undefined,
    date_to: filters.date_to ? `${filters.date_to}T23:59:59Z` : undefined,
    review_status: filters.review_status || undefined,
    vlm_status: filters.vlm_status || undefined,
    highlight_type: filters.highlight_type || undefined,
    min_confidence: filters.min_confidence ? Number(filters.min_confidence) : undefined,
    sort: filters.sort,
    limit: 60,
  };
}

function countSecondaryFilters(filters: LibraryFilterState): number {
  return [
    filters.channel_id,
    filters.date_from,
    filters.date_to,
    filters.review_status,
    filters.vlm_status,
    filters.highlight_type,
    filters.min_confidence,
    filters.sort !== 'newest' ? filters.sort : '',
  ].filter(Boolean).length;
}

export function CrossLibraryFilterBar({
  filters,
  channels,
  onChange,
  onClear,
}: {
  filters: LibraryFilterState;
  channels: LibraryChannelSummary[];
  onChange: (next: LibraryFilterState) => void;
  onClear: () => void;
}) {
  const [mobileFiltersOpen, setMobileFiltersOpen] = useState(false);
  const active = hasActiveLibraryFilters(filters);
  const secondaryFilterCount = countSecondaryFilters(filters);

  return (
    <Card data-testid="cross-library-filter-bar" className="space-y-3">
      <div className="grid gap-2.5 sm:grid-cols-2 lg:grid-cols-4">
        <div className="flex items-center gap-2 sm:col-span-2">
          <div className="relative min-w-0 flex-1">
            <Search
              size={16}
              className="pointer-events-none absolute top-1/2 left-3 -translate-y-1/2 text-muted"
              aria-hidden="true"
            />
            <input
              type="search"
              aria-label="Search shorts"
              placeholder="Search products, promos, or highlight reasons..."
              value={filters.q}
              onChange={event => onChange({ ...filters, q: event.target.value })}
              className="field w-full pl-9"
            />
          </div>

          <Button
            type="button"
            variant="outline"
            className="min-h-11 shrink-0 gap-1.5 px-3 sm:hidden"
            aria-expanded={mobileFiltersOpen}
            aria-controls="library-secondary-filters"
            onClick={() => setMobileFiltersOpen(open => !open)}
          >
            <SlidersHorizontal size={15} aria-hidden="true" />
            <span>Filters</span>
            {secondaryFilterCount > 0 && (
              <span className="numeric rounded-full bg-accent px-1.5 py-0.5 text-[11px] leading-none font-semibold text-white">
                {secondaryFilterCount}
              </span>
            )}
          </Button>
        </div>

        <select
          aria-label="Filter by channel"
          value={filters.channel_id}
          onChange={event => onChange({ ...filters, channel_id: event.target.value })}
          className={cn('field', !mobileFiltersOpen && 'hidden sm:block')}
        >
          <option value="">All channels</option>
          {channels.map(channel => (
            <option key={channel.channel_id} value={channel.channel_id}>
              {channel.channel_id === 'unassigned'
                ? 'Unassigned Uploads'
                : channel.display_name || `@${channel.unique_id}`}
            </option>
          ))}
        </select>

        <select
          aria-label="Sort shorts"
          value={filters.sort}
          onChange={event => onChange({ ...filters, sort: event.target.value as LibrarySortOrder })}
          className={cn('field', !mobileFiltersOpen && 'hidden sm:block')}
        >
          <option value="newest">Sort: Newest</option>
          <option value="confidence">Sort: Confidence</option>
          <option value="duration">Sort: Duration</option>
          <option value="rank">Sort: Rank</option>
        </select>
      </div>

      <div
        id="library-secondary-filters"
        className={cn('gap-2.5 sm:grid sm:grid-cols-2 lg:grid-cols-6', mobileFiltersOpen ? 'grid' : 'hidden')}
      >
        <select
          aria-label="Review status"
          value={filters.review_status}
          onChange={event => onChange({ ...filters, review_status: event.target.value as ClipReviewStatus | '' })}
          className="field"
        >
          <option value="">Review: All</option>
          <option value="UNREVIEWED">Unreviewed</option>
          <option value="APPROVED">Approved</option>
          <option value="REJECTED">Rejected</option>
        </select>

        <select
          aria-label="AI details status"
          value={filters.vlm_status}
          onChange={event => onChange({ ...filters, vlm_status: event.target.value as ClipVlmStatus | '' })}
          className="field"
        >
          <option value="">AI Details: All</option>
          <option value="READY">Ready</option>
          <option value="PENDING">Pending</option>
          <option value="FAILED">Failed</option>
        </select>

        <select
          aria-label="Highlight type"
          value={filters.highlight_type}
          onChange={event => onChange({ ...filters, highlight_type: event.target.value })}
          className="field"
        >
          <option value="">Type: All</option>
          <option value="flash_deal">Flash Deal</option>
          <option value="price_drop">Price Drop</option>
          <option value="demo_proof">Demo Proof</option>
          <option value="bundle_offer">Bundle Offer</option>
          <option value="scarcity_urgency">Scarcity / Urgency</option>
          <option value="viewer_qa">Viewer Q&A</option>
          <option value="host_peak">Host Peak</option>
        </select>

        <select
          aria-label="Minimum confidence"
          value={filters.min_confidence}
          onChange={event => onChange({ ...filters, min_confidence: event.target.value })}
          className="field"
        >
          <option value="">Confidence: Any</option>
          <option value="0.55">55%+</option>
          <option value="0.8">80%+</option>
        </select>

        <input
          type="date"
          aria-label="From date"
          value={filters.date_from}
          onChange={event => onChange({ ...filters, date_from: event.target.value })}
          className="field"
        />

        <div className="flex items-center gap-2">
          <input
            type="date"
            aria-label="To date"
            value={filters.date_to}
            onChange={event => onChange({ ...filters, date_to: event.target.value })}
            className="field min-w-0 flex-1"
          />
          {active && (
            <Button type="button" variant="ghost" onClick={onClear} aria-label="Clear filters">
              <RotateCcw size={15} aria-hidden="true" />
              Clear
            </Button>
          )}
        </div>
      </div>
    </Card>
  );
}
