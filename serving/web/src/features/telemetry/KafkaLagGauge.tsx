import { Radio } from 'lucide-react';
import type { Telemetry } from '../../shared/api/types';
import { Card } from '../../shared/ui/card';

const SOURCE_LABELS: Record<Telemetry['kafka_lag_source'], string> = {
  broker: 'Live broker offsets',
  metrics_fallback: 'Metrics fallback sample',
  unavailable: 'Lag probe unavailable',
};

export function KafkaLagGauge({ summary }: { summary: Telemetry }) {
  const lag = summary.kafka_consumer_lag;
  const sourceLabel = SOURCE_LABELS[summary.kafka_lag_source];
  const reason = summary.kafka_lag_reason?.trim();

  return (
    <Card data-testid="kafka-lag-gauge" className="flex items-start justify-between gap-3">
      <div className="min-w-0 space-y-1">
        <div className="flex flex-wrap items-center gap-2">
          <h2>Kafka consumer lag</h2>
          <span className="rounded-full bg-slate-100 px-2 py-0.5 text-[11px] font-medium text-muted">
            {summary.window_minutes}m scope
          </span>
        </div>
        <p className="numeric text-2xl font-semibold text-ink">
          {lag === null ? 'Unavailable' : `${lag.toLocaleString()} msgs`}
        </p>
        <p className="text-xs text-muted">{sourceLabel}</p>
        <p className="text-xs text-muted">
          {reason ||
            (lag === null
              ? 'Broker probe unavailable and no fallback lag recorded in this window.'
              : 'Estimated consumer lag across deployed pipeline topics.')}
        </p>
      </div>
      <Radio size={20} aria-hidden="true" className="shrink-0 text-accent" />
    </Card>
  );
}
