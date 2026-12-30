import { Gauge, RefreshCw } from 'lucide-react';
import { useState } from 'react';
import { dateLabel } from '../../shared/lib/format';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { CardGridSkeleton } from '../../shared/ui/skeleton';
import { KafkaLagGauge } from './KafkaLagGauge';
import { EndToEndLatencyChart, PerStageLatencyChart } from './LatencyPercentileChart';
import { ServiceHealthGrid } from './ServiceHealthGrid';
import { ThroughputBarChart } from './ThroughputBarChart';
import { useTelemetry } from './useTelemetry';

export function TelemetryPage() {
  const [minutes, setMinutes] = useState(60);
  const [auto, setAuto] = useState(true);
  const [revision, setRevision] = useState(0);
  const { summary, health, summaryError, healthError } = useTelemetry(minutes, auto, revision);

  const perStageStats =
    summary?.stage_latency_groups?.per_stage_ms ??
    Object.fromEntries(
      Object.entries(summary?.stage_latency_ms ?? {}).filter(
        ([stage]) => stage !== 'end_to_end_cut' && stage !== 'end_to_end_vlm',
      ),
    );
  const e2eStats =
    summary?.stage_latency_groups?.end_to_end_ms ??
    Object.fromEntries(
      Object.entries(summary?.stage_latency_ms ?? {}).filter(
        ([stage]) => stage === 'end_to_end_cut' || stage === 'end_to_end_vlm',
      ),
    );

  return (
    <div className="page-stack" data-testid="operator-telemetry-page">
      <div className="page-heading border-l-operator">
        <p className="eyebrow text-operator">SE363 observability</p>
        <h1>System telemetry</h1>
        <p className="mt-1 text-sm text-muted">
          Split-scale 10-stage pipeline latency, throughput scope, deployment mode comparison, and component readiness.
        </p>
      </div>

      <div className="flex flex-wrap items-center gap-3">
        <label className="flex items-center gap-2 text-sm font-medium">
          Window
          <select className="field" value={minutes} onChange={event => setMinutes(Number(event.target.value))}>
            <option value={15}>15m</option>
            <option value={60}>60m</option>
            <option value={360}>6h</option>
            <option value={1440}>24h</option>
          </select>
        </label>
        <Button variant="outline" onClick={() => setRevision(value => value + 1)}>
          <RefreshCw size={16} aria-hidden="true" />
          Refresh
        </Button>
        <label className="flex min-h-11 cursor-pointer items-center gap-2 text-sm text-muted">
          <input
            className="size-4 accent-accent"
            type="checkbox"
            checked={auto}
            onChange={event => setAuto(event.target.checked)}
          />{' '}
          Auto-refresh (5s)
        </label>
        {summary && (
          <span className="text-xs text-muted sm:ml-auto">
            Window: <span className="numeric font-medium text-ink">{summary.window_minutes}m</span> - Updated{' '}
            <time dateTime={summary.generated_at}>{dateLabel(summary.generated_at)}</time>
          </span>
        )}
      </div>

      <ServiceHealthGrid health={health} error={healthError} />

      {summaryError && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {summaryError}
        </p>
      )}

      {summary ? (
        <>
          <div className="grid min-w-0 gap-3 sm:grid-cols-2">
            <KafkaLagGauge summary={summary} />
            <Card
              data-testid="throughput-explanation-card"
              className="flex items-start justify-between gap-3"
              role="region"
              aria-label="Live throughput scope"
            >
              <div className="min-w-0 space-y-1">
                <div className="flex flex-wrap items-center gap-2">
                  <h2>Live throughput</h2>
                  <span className="rounded-full bg-slate-100 px-2 py-0.5 text-[11px] font-medium text-muted">
                    {summary.window_minutes}m window
                  </span>
                </div>
                <p className="numeric text-2xl font-semibold text-ink">
                  {summary.throughput_live_min_per_wall_min.toFixed(2)} live min / wall min
                </p>
                <p className="numeric text-xs text-muted">
                  {summary.active_sessions} active / {summary.completed_sessions} completed sessions -{' '}
                  {summary.live_channels}/{summary.watched_channels} channels live
                </p>
                <p className="text-xs text-muted">
                  {summary.throughput_scope?.explanation ??
                    `Processed across ${summary.active_sessions} active and ${summary.completed_sessions} completed sessions in ${summary.window_minutes}m.`}
                </p>
              </div>
              <Gauge size={20} aria-hidden="true" className="shrink-0 text-accent" />
            </Card>
          </div>

          <div className="grid min-w-0 gap-4 lg:grid-cols-2">
            <PerStageLatencyChart stages={perStageStats} />
            <EndToEndLatencyChart stages={e2eStats} />
          </div>

          <ThroughputBarChart summary={summary} />
        </>
      ) : (
        !summaryError && (
          <CardGridSkeleton cards={4} columnsClassName="sm:grid-cols-2" label="Loading metrics..." />
        )
      )}
    </div>
  );
}
