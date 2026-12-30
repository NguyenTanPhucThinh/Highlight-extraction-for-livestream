import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import type { StageStats } from '../../shared/api/types';
import { Card } from '../../shared/ui/card';

export const PER_STAGE_KEYS = [
  'collect_segment',
  'stt_api',
  'feature_encode',
  'model2_predict',
  'expand_clip',
  'spark_microbatch',
  'clip_cut',
  'vlm_enrich',
] as const;

export const E2E_STAGE_KEYS = ['end_to_end_cut', 'end_to_end_vlm'] as const;

export const CANONICAL_STAGES = [...PER_STAGE_KEYS, ...E2E_STAGE_KEYS] as const;

const STAGE_LABELS: Record<string, string> = {
  collect_segment: 'Collect segment',
  stt_api: 'STT transcription',
  feature_encode: 'Feature encode',
  model2_predict: 'Model2 scorer',
  expand_clip: 'Clip expansion',
  spark_microbatch: 'Spark microbatch',
  clip_cut: 'Zero-edit cut',
  vlm_enrich: 'Async VLM enrich',
  end_to_end_cut: 'End-to-end cut',
  end_to_end_vlm: 'End-to-end VLM',
};

function stageLabel(stage: string): string {
  return STAGE_LABELS[stage] ?? stage.replaceAll('_', ' ');
}

export function PerStageLatencyChart({ stages }: { stages: Record<string, StageStats> }) {
  const orderedKeys = [
    ...PER_STAGE_KEYS.filter(stage => stage in stages),
    ...Object.keys(stages).filter(
      stage =>
        !PER_STAGE_KEYS.includes(stage as (typeof PER_STAGE_KEYS)[number]) &&
        !E2E_STAGE_KEYS.includes(stage as (typeof E2E_STAGE_KEYS)[number]),
    ),
  ];

  const data = orderedKeys
    .filter(stage => (stages[stage]?.count ?? 0) > 0 || PER_STAGE_KEYS.includes(stage as (typeof PER_STAGE_KEYS)[number]))
    .map(stage => ({
      stage: stageLabel(stage),
      p50: Math.round(stages[stage]?.p50 ?? 0),
      p95: Math.round(stages[stage]?.p95 ?? 0),
      avg: Math.round(stages[stage]?.avg ?? 0),
    }));

  const hasSamples = orderedKeys.some(stage => (stages[stage]?.count ?? 0) > 0);

  return (
    <Card data-testid="per-stage-latency-chart" role="region" aria-label="Per-stage processing latency">
      <div className="surface-heading">
        <h2>Per-stage processing latency (ms)</h2>
        <span className="numeric text-xs text-muted">8 pipeline stages - unit: ms</span>
      </div>
      <p className="mb-3 text-sm text-muted">
        Milliseconds per recorded stage sample across collector, STT, encoder, Spark, cutter, and VLM.
      </p>
      {!data.length || !hasSamples ? (
        <p className="text-sm text-muted">No per-stage samples in this window.</p>
      ) : (
        <div className="h-72 min-w-0 text-xs sm:h-80">
          <ResponsiveContainer width="100%" height="100%" minWidth={0}>
            <BarChart data={data} layout="vertical" margin={{ top: 4, right: 16, bottom: 0, left: 8 }}>
              <CartesianGrid stroke="#e2e8f0" horizontal={false} />
              <XAxis type="number" unit=" ms" />
              <YAxis type="category" dataKey="stage" width={128} tick={{ fontSize: 11 }} />
              <Tooltip formatter={value => (value == null ? '' : `${value} ms`)} />
              <Legend />
              <Bar dataKey="p50" name="p50 (ms)" fill="#2563eb" />
              <Bar dataKey="p95" name="p95 (ms)" fill="#0f172a" />
              <Bar dataKey="avg" name="avg (ms)" fill="#94a3b8" />
            </BarChart>
          </ResponsiveContainer>
        </div>
      )}
    </Card>
  );
}

export function EndToEndLatencyChart({ stages }: { stages: Record<string, StageStats> }) {
  const orderedKeys = [
    ...E2E_STAGE_KEYS.filter(stage => stage in stages),
    ...Object.keys(stages).filter(stage => !E2E_STAGE_KEYS.includes(stage as (typeof E2E_STAGE_KEYS)[number])),
  ];

  const data = orderedKeys
    .filter(stage => (stages[stage]?.count ?? 0) > 0 || E2E_STAGE_KEYS.includes(stage as (typeof E2E_STAGE_KEYS)[number]))
    .map(stage => ({
      stage: stageLabel(stage),
      p50: Number(((stages[stage]?.p50 ?? 0) / 1000).toFixed(2)),
      p95: Number(((stages[stage]?.p95 ?? 0) / 1000).toFixed(2)),
      avg: Number(((stages[stage]?.avg ?? 0) / 1000).toFixed(2)),
    }));

  const hasSamples = orderedKeys.some(stage => (stages[stage]?.count ?? 0) > 0);

  return (
    <Card data-testid="e2e-latency-chart" role="region" aria-label="End-to-end pipeline latency">
      <div className="surface-heading">
        <h2>End-to-end pipeline latency (s)</h2>
        <span className="numeric text-xs text-muted">2 end-to-end metrics - unit: s</span>
      </div>
      <p className="mb-3 text-sm text-muted">
        Seconds from segment capture through lookahead expansion, zero-edit clip cutting, and async VLM enrichment.
      </p>
      {!data.length || !hasSamples ? (
        <p className="text-sm text-muted">No end-to-end samples in this window.</p>
      ) : (
        <div className="h-60 min-w-0 text-xs sm:h-64">
          <ResponsiveContainer width="100%" height="100%" minWidth={0}>
            <BarChart data={data} layout="vertical" margin={{ top: 4, right: 16, bottom: 0, left: 8 }}>
              <CartesianGrid stroke="#e2e8f0" horizontal={false} />
              <XAxis type="number" unit=" s" />
              <YAxis type="category" dataKey="stage" width={128} tick={{ fontSize: 11 }} />
              <Tooltip formatter={value => (value == null ? '' : `${value} s`)} />
              <Legend />
              <Bar dataKey="p50" name="p50 (s)" fill="#7c3aed" />
              <Bar dataKey="p95" name="p95 (s)" fill="#0f172a" />
              <Bar dataKey="avg" name="avg (s)" fill="#94a3b8" />
            </BarChart>
          </ResponsiveContainer>
        </div>
      )}
    </Card>
  );
}

export function LatencyPercentileChart({ stages }: { stages: Record<string, StageStats> }) {
  return <PerStageLatencyChart stages={stages} />;
}
