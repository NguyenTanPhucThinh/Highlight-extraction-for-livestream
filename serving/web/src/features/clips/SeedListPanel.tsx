import type { HighlightSeed } from '../../shared/api/types';
import { timestamp } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Card } from '../../shared/ui/card';

export function SeedListPanel({
  seeds,
  selectedSeedId,
  onSelectSeed,
}: {
  seeds: HighlightSeed[];
  selectedSeedId?: string;
  onSelectSeed: (seedId: string) => void;
}) {
  return (
    <Card className="space-y-3" aria-labelledby="seeds-heading">
      <div className="surface-heading">
        <h2 id="seeds-heading">Pipeline 1 seeds</h2>
        <span className="numeric text-xs text-muted">{seeds.length} total</span>
      </div>
      {seeds.length === 0 ? (
        <p className="text-sm text-muted">Waiting for Pipeline 1 positive runs (3-12 frames)…</p>
      ) : (
        <ul className="grid max-h-[18rem] gap-2 overflow-y-auto pr-1">
          {seeds.map(seed => {
            const active = selectedSeedId === seed.seed_id;
            return (
              <li key={seed.seed_id}>
                <button
                  type="button"
                  aria-pressed={active}
                  onClick={() => onSelectSeed(seed.seed_id)}
                  className={cn(
                    'w-full min-h-11 rounded-lg border p-2.5 text-left text-sm transition-colors',
                    active ? 'border-orange-400 bg-orange-50/70' : 'border-line hover:bg-slate-50',
                  )}
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span className="numeric font-semibold">
                      Seed f{seed.seed_frame} · {timestamp(seed.seed_sec)}
                    </span>
                    <Badge status={seed.status} />
                  </div>
                  <p className="numeric mt-1 text-xs text-muted">
                    Run f{seed.run_start_frame}-f{seed.run_end_frame} ({seed.run_frame_count} frames) · conf{' '}
                    {seed.confidence.toFixed(2)}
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
