import type { HighlightSeed, HighlightWithClip } from '../../shared/api/types';
import { clockTime, formatSeedStatus } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Card } from '../../shared/ui/card';

function findCoveringRank(seed: HighlightSeed, highlights: HighlightWithClip[]): number | null {
  const bySeed = highlights.find(item => item.source_seed_id === seed.seed_id);
  if (bySeed) return bySeed.rank;
  const overlapping = highlights.find(
    item => seed.seed_sec >= item.start_sec && seed.seed_sec <= item.end_sec,
  );
  return overlapping?.rank ?? null;
}

export function SeedListPanel({
  seeds,
  highlights = [],
  selectedSeedId,
  onSelectSeed,
}: {
  seeds: HighlightSeed[];
  highlights?: HighlightWithClip[];
  selectedSeedId?: string;
  onSelectSeed: (seedId: string) => void;
}) {
  return (
    <Card className="space-y-3" aria-labelledby="seeds-heading">
      <div className="surface-heading">
        <h2 id="seeds-heading">Highlight Candidates</h2>
        <span className="numeric text-xs text-muted">{seeds.length} total</span>
      </div>
      {seeds.length === 0 ? (
        <p className="text-sm text-muted">Waiting for high-activity highlight candidates from the stream...</p>
      ) : (
        <ul className="grid max-h-[18rem] gap-2 overflow-y-auto pr-1">
          {seeds.map(seed => {
            const active = selectedSeedId === seed.seed_id;
            const coveredRank = seed.status === 'SKIPPED_COVERED' ? findCoveringRank(seed, highlights) : null;
            const statusText = formatSeedStatus(seed.status, coveredRank);
            return (
              <li key={seed.seed_id}>
                <button
                  type="button"
                  aria-pressed={active}
                  title={`Seed #${seed.seed_frame} (${seed.seed_id})`}
                  onClick={() => onSelectSeed(seed.seed_id)}
                  className={cn(
                    'min-h-11 w-full rounded-lg border p-2.5 text-left text-sm transition-colors',
                    active ? 'border-orange-400 bg-orange-50/70' : 'border-line hover:bg-slate-50',
                  )}
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span className="numeric font-semibold">Peak at {clockTime(seed.seed_sec)}</span>
                    <Badge status={seed.status} label={statusText} />
                  </div>
                  <p className="numeric mt-1 text-xs text-muted">
                    {seed.run_frame_count * 5}s peak window · {Math.round(seed.confidence * 100)}% detection score
                  </p>
                </button>
              </li>
            );
          })}
        </ul>
      )}
    </Card>
  );
}
