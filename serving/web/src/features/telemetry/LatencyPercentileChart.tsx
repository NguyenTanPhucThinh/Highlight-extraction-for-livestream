import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import type { StageStats } from '../../shared/api/types';
import { Card } from '../../shared/ui/card';

export const CANONICAL_STAGES = [
  'collect_segment',
  'stt_api',
  'feature_encode',
  'model2_predict',
  'expand_clip',
  'spark_microbatch',
  'clip_cut',
  'vlm_enrich',
  'end_to_end_cut',
  'end_to_end_vlm',
] as const;

export function LatencyPercentileChart({ stages }: { stages: Record<string, StageStats> }) {
  const orderedKeys = [
    ...CANONICAL_STAGES.filter(stage => stage in stages),
    ...Object.keys(stages).filter(stage => !CANONICAL_STAGES.includes(stage as (typeof CANONICAL_STAGES)[number])),
  ];
  const data = orderedKeys
    .filter(stage => (stages[stage]?.count ?? 0) > 0 || CANONICAL_STAGES.includes(stage as (typeof CANONICAL_STAGES)[number]))
    .map(stage => ({
      stage: stage.replaceAll('_', ' '),
      ...stages[stage],
    }));

  const hasSamples = Object.values(stages).some(item => item.count > 0);

  return (
    <Card data-testid="latency-percentile-chart" role="region" aria-label="10-stage latency percentiles">
      <h2>10-stage latency percentiles</h2>
      <p className="mb-3 text-sm text-muted">Milliseconds per recorded stage sample across all 10 SE363 stages</p>
      {!data.length || !hasSamples ? (
        <p className="text-sm text-muted">No stage samples in this window.</p>
      ) : (
        <div className="h-72 min-w-0 text-xs sm:h-80">
          <ResponsiveContainer width="100%" height="100%" minWidth={0}>
            <BarChart data={data} layout="vertical" margin={{ top: 3, right: 12, bottom: 0, left: 8 }}>
              <CartesianGrid stroke="#e2e8f0" horizontal={false} />
              <XAxis type="number" unit=" ms" />
              <YAxis type="category" dataKey="stage" width={116} tick={{ fontSize: 11 }} />
              <Tooltip />
              <Legend />
              <Bar dataKey="p50" fill="#2563eb" />
              <Bar dataKey="p95" fill="#0f172a" />
              <Bar dataKey="avg" fill="#94a3b8" />
            </BarChart>
          </ResponsiveContainer>
        </div>
      )}
    </Card>
  );
}
