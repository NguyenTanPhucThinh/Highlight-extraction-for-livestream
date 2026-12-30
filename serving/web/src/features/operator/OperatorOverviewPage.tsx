import { AlertTriangle, ArrowRight, ChevronDown, Gauge, Radio } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type {
  Health,
  OperatorAlertSseEvent,
  OperatorKafkaResponse,
  OperatorLogsResponse,
  ReplayLaunchResponse,
  ReplayPayload,
  Telemetry,
} from '../../shared/api/types';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { Skeleton } from '../../shared/ui/skeleton';
import { ReplayLauncherCard } from '../sessions/ReplayLauncherCard';
import { ServiceHealthGrid } from '../telemetry/ServiceHealthGrid';
import { OperatorQuickLinksCard } from './OperatorQuickLinksCard';
import { OperatorStreamControl } from './OperatorStreamControl';
import { useOperatorStream } from './useOperatorStream';

export function OperatorOverviewPage() {
  const [health, setHealth] = useState<Health>();
  const [healthError, setHealthError] = useState('');
  const [telemetry, setTelemetry] = useState<Telemetry>();
  const [kafka, setKafka] = useState<OperatorKafkaResponse>();
  const [errorLogs, setErrorLogs] = useState<OperatorLogsResponse>();
  const [liveAlerts, setLiveAlerts] = useState<OperatorAlertSseEvent[]>([]);
  const [loadError, setLoadError] = useState('');
  const [launchedReplay, setLaunchedReplay] = useState<ReplayLaunchResponse | null>(null);
  const [revision, setRevision] = useState(0);

  const loadSnapshot = useCallback((signal?: AbortSignal) => {
    setLoadError('');
    void api
      .health(signal)
      .then(data => {
        if (!signal?.aborted) {
          setHealth(data);
          setHealthError('');
        }
      })
      .catch(err => {
        if (!signal?.aborted && err?.name !== 'AbortError') setHealthError(errorMessage(err));
      });

    void Promise.all([
      api.telemetry(60, signal),
      api.getOperatorKafka(signal),
      api.getOperatorLogs({ level: 'error', limit: 5 }, signal),
    ])
      .then(([telemetryData, kafkaData, logsData]) => {
        if (signal?.aborted) return;
        setTelemetry(telemetryData);
        setKafka(kafkaData);
        setErrorLogs(logsData);
      })
      .catch(err => {
        if (!signal?.aborted && err?.name !== 'AbortError') setLoadError(errorMessage(err));
      });
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    loadSnapshot(controller.signal);
    return () => controller.abort();
  }, [loadSnapshot, revision]);

  const stream = useOperatorStream({
    onKafkaLag: data => setKafka(data),
    onAlertRaised: alert => setLiveAlerts(current => [alert, ...current].slice(0, 10)),
    onResync: () => setRevision(value => value + 1),
  });

  async function handleLaunchReplay(payload: ReplayPayload): Promise<ReplayLaunchResponse> {
    const launched = await api.launchReplay(payload);
    setLaunchedReplay(launched);
    setRevision(value => value + 1);
    return launched;
  }

  const dlqCount = kafka?.dlq_count ?? 0;
  const recentErrors = errorLogs?.total ?? 0;
  const hasAlerts = dlqCount > 0 || recentErrors > 0 || liveAlerts.length > 0;
  const lagValue = telemetry?.kafka_consumer_lag ?? null;
  const lagReason =
    kafka?.status_reason && kafka.probe_status === 'unavailable'
      ? `Kafka probe unavailable (${kafka.status_reason})`
      : telemetry?.kafka_lag_reason || kafka?.status_reason || 'No lag status reported';

  return (
    <div className="page-stack" data-testid="operator-overview-page">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="page-heading border-l-operator">
          <p className="eyebrow text-operator">System Operations</p>
          <h1>Operator Overview</h1>
          <p className="mt-1 text-sm text-muted">
            Global infrastructure health, Kafka consumer lag, DLQ alerts, and pipeline diagnostics (60m window).
          </p>
        </div>
        <OperatorStreamControl
          connection={stream.connection}
          paused={stream.paused}
          bufferedCount={stream.bufferedCount}
          onTogglePause={stream.togglePause}
          onApplyUpdates={stream.applyUpdates}
        />
      </div>

      {loadError && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {loadError}
        </p>
      )}

      {hasAlerts && (
        <Card
          data-testid="operator-alert-banner"
          className="flex flex-wrap items-center justify-between gap-3 border-red-200 bg-red-50/70"
          role="region"
          aria-label="Active pipeline alerts"
        >
          <div className="flex min-w-0 items-start gap-3">
            <AlertTriangle size={20} className="mt-0.5 shrink-0 text-failed" aria-hidden="true" />
            <div className="min-w-0 space-y-0.5">
              <p className="text-sm font-semibold text-red-950">
                Active pipeline alerts: {recentErrors} recent error log(s), {dlqCount} DLQ message(s)
              </p>
              <p className="text-xs text-red-900">
                {liveAlerts[0]?.message || errorLogs?.items[0]?.message || 'Inspect structured logs or DLQ items to retry.'}
              </p>
            </div>
          </div>
          <Button asChild variant="outline" className="border-red-300 bg-white text-red-900 hover:bg-red-100">
            <Link to="/operator/logs">
              Open Logs & Alerts
              <ArrowRight size={15} aria-hidden="true" />
            </Link>
          </Button>
        </Card>
      )}

      <ServiceHealthGrid health={health} error={healthError} />

      <div className="grid min-w-0 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <Card className="space-y-1">
          <p className="text-xs font-medium text-muted">Sessions (60m scope)</p>
          {telemetry ? (
            <p className="numeric text-2xl font-semibold text-ink">{telemetry.active_sessions} active</p>
          ) : (
            <div role="status" aria-label="Loading sessions summary...">
              <Skeleton className="h-8 w-28" />
            </div>
          )}
          <p className="numeric text-xs text-muted">
            {telemetry
              ? `${telemetry.completed_sessions} completed - ${telemetry.failed_sessions} failed`
              : 'Awaiting telemetry'}
          </p>
        </Card>

        <Card className="space-y-1">
          <div className="flex items-center justify-between gap-2">
            <p className="text-xs font-medium text-muted">Kafka Consumer Lag</p>
            <Radio size={16} className="text-operator" aria-hidden="true" />
          </div>
          <p className="numeric text-2xl font-semibold text-ink">
            {lagValue === null ? 'Unavailable' : `${lagValue.toLocaleString()} msgs`}
          </p>
          <p className="text-xs text-muted">{lagReason}</p>
        </Card>

        <Card className="space-y-1">
          <p className="text-xs font-medium text-muted">DLQ Alert Count</p>
          {kafka ? (
            <p className="numeric text-2xl font-semibold text-ink">{kafka.dlq_count.toLocaleString()} msgs</p>
          ) : (
            <div role="status" aria-label="Loading DLQ count...">
              <Skeleton className="h-8 w-24" />
            </div>
          )}
          <p className="text-xs text-muted">
            <Link className="font-medium text-accent hover:underline" to="/operator/kafka">
              Inspect livestream.pipeline.dlq
            </Link>
          </p>
        </Card>

        <Card className="space-y-1">
          <div className="flex items-center justify-between gap-2">
            <p className="text-xs font-medium text-muted">
              Throughput ({telemetry?.window_minutes ?? 60}m window)
            </p>
            <Gauge size={16} className="text-accent" aria-hidden="true" />
          </div>
          {telemetry ? (
            <p className="numeric text-2xl font-semibold text-ink">
              {telemetry.throughput_live_min_per_wall_min.toFixed(2)} live min / wall min
            </p>
          ) : (
            <div role="status" aria-label="Loading throughput...">
              <Skeleton className="h-8 w-44 max-w-full" />
            </div>
          )}
          <p className="text-xs text-muted">
            {telemetry?.throughput_scope?.explanation ??
              (telemetry
                ? `${telemetry.active_sessions} active / ${telemetry.completed_sessions} completed sessions`
                : 'Awaiting throughput scope')}
          </p>
        </Card>
      </div>

      <OperatorQuickLinksCard generatedAt={telemetry?.generated_at} />

      <details data-testid="dev-replay-section" className="rounded-xl border border-line bg-surface p-4">
        <summary className="flex min-h-11 cursor-pointer list-none items-center justify-between gap-2 text-sm font-semibold text-ink">
          <span>Developer Fixture Replay (REPLAY_DATA_DIR)</span>
          <ChevronDown size={16} className="text-muted" aria-hidden="true" />
        </summary>
        <div className="mt-4 space-y-3">
          <ReplayLauncherCard onLaunch={handleLaunchReplay} />
          {launchedReplay && (
            <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-green-200 bg-green-50 p-3 text-xs text-green-900">
              <span>
                Launched session <span className="numeric font-semibold">{launchedReplay.session_id}</span>
              </span>
              <Link to={`/sessions/${launchedReplay.session_id}`} className="font-semibold text-accent hover:underline">
                Open launched session
              </Link>
            </div>
          )}
        </div>
      </details>
    </div>
  );
}
