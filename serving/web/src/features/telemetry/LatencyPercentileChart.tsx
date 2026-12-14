import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import type { StageStats } from '../../shared/api/types';
import { Card } from '../../shared/ui/card';

export function LatencyPercentileChart({ stages }: { stages: Record<string, StageStats> }) {
  const data = Object.entries(stages).map(([stage, values]) => ({ stage: stage.replaceAll('_', ' '), ...values }));
  return <Card data-testid="latency-percentile-chart" aria-labelledby="percentile-heading">
    <h2 id="percentile-heading">Stage latency percentiles</h2>
    <p className="mb-3 text-sm text-muted">Milliseconds per recorded stage sample</p>
    {!data.length ? <p className="text-sm text-muted">No stage samples in this window.</p> :
      <div className="h-63 min-w-0 text-xs sm:h-72">
        <ResponsiveContainer width="100%" height="100%" minWidth={0}>
          <BarChart data={data} layout="vertical" margin={{ top: 3, right: 12, bottom: 0, left: 0 }}>
            <CartesianGrid stroke="#e2e8f0" horizontal={false} /><XAxis type="number" unit=" ms" />
            <YAxis type="category" dataKey="stage" width={96} tick={{ fontSize: 11 }} />
            <Tooltip /><Legend /><Bar dataKey="p50" fill="#2563eb" /><Bar dataKey="p95" fill="#0f172a" /><Bar dataKey="avg" fill="#94a3b8" />
          </BarChart>
        </ResponsiveContainer>
      </div>}
  </Card>;
}
