import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import type { Telemetry } from '../../shared/api/types';
import { Card } from '../../shared/ui/card';
import { E2E_STAGE_KEYS } from './LatencyPercentileChart';

export function ThroughputBarChart({ summary }: { summary: Telemetry }) {
  const modes = summary.deployment_mode_breakdown;
  const perStage = summary.stage_latency_groups?.per_stage_ms ?? summary.stage_latency_ms;
  const data = Object.keys(perStage)
    .filter(
      stage =>
        !E2E_STAGE_KEYS.includes(stage as (typeof E2E_STAGE_KEYS)[number]) && (perStage[stage]?.count ?? 0) > 0,
    )
    .map(stage => ({
      stage: stage.replaceAll('_', ' '),
      served: modes.served_ai?.stage_latency_ms[stage]?.avg ?? null,
      embedded: modes.embedded_ai?.stage_latency_ms[stage]?.avg ?? null,
    }));

  const servedSamples = modes.served_ai?.total_samples ?? 0;
  const embeddedSamples = modes.embedded_ai?.total_samples ?? 0;

  return (
    <Card data-testid="deployment-mode-chart" role="region" aria-label="Deployment mode comparison">
      <div className="surface-heading">
        <h2>Deployment mode comparison</h2>
        <span className="numeric text-xs text-muted">
          served_ai ({servedSamples}) vs embedded_ai ({embeddedSamples})
        </span>
      </div>
      <p className="mb-3 text-sm text-muted">Mean per-stage processing latency by deployment mode (ms)</p>
      {!data.length ? (
        <p className="text-sm text-muted">No mode samples in this window.</p>
      ) : (
        <div className="h-72 min-w-0 text-xs sm:h-80">
          <ResponsiveContainer width="100%" height="100%" minWidth={0}>
            <BarChart data={data} layout="vertical" margin={{ top: 4, right: 16, bottom: 0, left: 8 }}>
              <CartesianGrid stroke="#e2e8f0" horizontal={false} />
              <XAxis type="number" unit=" ms" />
              <YAxis type="category" dataKey="stage" width={128} tick={{ fontSize: 11 }} />
              <Tooltip formatter={value => (value == null ? '' : `${Math.round(Number(value))} ms`)} />
              <Legend />
              <Bar dataKey="served" name="Served AI (ms)" fill="#2563eb" />
              <Bar dataKey="embedded" name="Embedded AI (ms)" fill="#0f766e" />
            </BarChart>
          </ResponsiveContainer>
        </div>
      )}
    </Card>
  );
}
