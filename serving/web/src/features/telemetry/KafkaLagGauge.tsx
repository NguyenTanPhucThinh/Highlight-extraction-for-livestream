import { Radio } from 'lucide-react';
import type { Telemetry } from '../../shared/api/types';
import { Card } from '../../shared/ui/card';

export function KafkaLagGauge({ summary }: { summary: Telemetry }) {
  const lag = summary.kafka_consumer_lag;
  const edgeLag = summary.edge_consumer_lag;
  const source = { broker: 'Broker offsets', metrics_fallback: 'Last recorded sample', unavailable: 'No lag data available' };
  return <Card className="flex items-start justify-between gap-2">
    <div><h2>Kafka consumer lag</h2><p className="numeric mt-1 text-2xl font-semibold">{lag === null ? 'N/A' : lag.toLocaleString()}</p>
      <p className="text-xs text-muted">{source[summary.kafka_lag_source]}{lag !== null && ' · messages behind'}</p>
      {typeof edgeLag === 'number' && (
        <p className="mt-1 text-xs text-muted">Edge workers (ingest + cutter): {edgeLag.toLocaleString()}</p>
      )}
    </div>
    <Radio size={20} aria-hidden="true" className="text-accent" />
  </Card>;
}
