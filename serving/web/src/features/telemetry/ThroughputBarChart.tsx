import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import type { Telemetry } from '../../shared/api/types';
import { Card } from '../../shared/ui/card';

export function ThroughputBarChart({ summary }: { summary: Telemetry }) {
  const modes = summary.deployment_mode_breakdown;
  const data = Object.keys(summary.stage_latency_ms)
    .filter(stage => (summary.stage_latency_ms[stage]?.count ?? 0) > 0)
    .map(stage => ({
      stage: stage.replaceAll('_', ' '),
      served: modes.served_ai?.stage_latency_ms[stage]?.avg ?? null,
      embedded: modes.embedded_ai?.stage_latency_ms[stage]?.avg ?? null,
    }));

  return (
    <Card role="region" aria-label="Deployment mode comparison">
      <h2>Deployment mode comparison</h2>
      <p className="mb-3 text-sm text-muted">Mean stage latency by mode</p>
      {!data.length ? (
        <p className="text-sm text-muted">No mode samples in this window.</p>
      ) : (
        <div className="h-72 min-w-0 text-xs sm:h-80">
          <ResponsiveContainer width="100%" height="100%" minWidth={0}>
            <BarChart data={data} layout="vertical" margin={{ top: 3, right: 12, bottom: 0, left: 8 }}>
              <CartesianGrid stroke="#e2e8f0" horizontal={false} />
              <XAxis type="number" unit=" ms" />
              <YAxis type="category" dataKey="stage" width={116} tick={{ fontSize: 11 }} />
              <Tooltip />
              <Legend />
              <Bar dataKey="served" name="Served AI" fill="#2563eb" />
              <Bar dataKey="embedded" name="Embedded AI" fill="#0f766e" />
            </BarChart>
          </ResponsiveContainer>
        </div>
      )}
    </Card>
  );
}
