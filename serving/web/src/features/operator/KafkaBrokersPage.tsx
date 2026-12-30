import { AlertTriangle, RefreshCw } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { OperatorKafkaResponse } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { TableRowsSkeleton } from '../../shared/ui/skeleton';
import { DlqPreviewPanel } from './DlqPreviewPanel';
import { KafkaTopicLagTable } from './KafkaTopicLagTable';
import { OperatorStreamControl } from './OperatorStreamControl';
import { SparkCheckpointCard } from './SparkCheckpointCard';
import { useOperatorStream } from './useOperatorStream';

export function KafkaBrokersPage() {
  const [kafka, setKafka] = useState<OperatorKafkaResponse>();
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);

  const loadKafka = useCallback((signal?: AbortSignal) => {
    setLoading(true);
    setError('');
    void api
      .getOperatorKafka(signal)
      .then(res => {
        if (signal?.aborted) return;
        setKafka(res);
        setLoading(false);
      })
      .catch(err => {
        if (signal?.aborted || err?.name === 'AbortError') return;
        setError(errorMessage(err));
        setLoading(false);
      });
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    loadKafka(controller.signal);
    return () => controller.abort();
  }, [loadKafka, revision]);

  const stream = useOperatorStream({
    onKafkaLag: data => setKafka(data),
    onResync: () => setRevision(v => v + 1),
  });

  const probeUnavailable = kafka !== undefined && (kafka.probe_status === 'unavailable' || kafka.topics.length === 0);

  return (
    <div className="page-stack" data-testid="operator-kafka-page">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="page-heading border-l-operator">
          <p className="eyebrow text-operator">System Operations</p>
          <h1>Brokers & Queues</h1>
          <p className="mt-1 text-sm text-muted">
            7-topic Kafka partition offsets, consumer group lag, Spark checkpoint attribution, and DLQ preview.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <OperatorStreamControl
            connection={stream.connection}
            paused={stream.paused}
            bufferedCount={stream.bufferedCount}
            onTogglePause={stream.togglePause}
            onApplyUpdates={stream.applyUpdates}
          />
          <Button type="button" variant="outline" onClick={() => setRevision(v => v + 1)}>
            <RefreshCw size={15} aria-hidden="true" />
            Refresh
          </Button>
        </div>
      </div>

      {error && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error}
        </p>
      )}

      {probeUnavailable && kafka && (
        <Card
          data-testid="kafka-probe-banner"
          className="flex items-start gap-3 border-amber-300 bg-amber-50/80"
          role="alert"
        >
          <AlertTriangle size={20} className="mt-0.5 shrink-0 text-active" aria-hidden="true" />
          <div className="space-y-1 text-sm text-amber-950">
            <p className="font-semibold">
              Kafka broker probe status: {kafka.probe_status} ({kafka.status_reason})
            </p>
            <p className="text-xs text-amber-900">
              Live partition offsets or consumer lag are unavailable right now. Spark checkpoint attribution from
              PostgreSQL remains visible below.
            </p>
          </div>
        </Card>
      )}

      {loading && !kafka ? (
        <TableRowsSkeleton rows={7} columns={4} label="Loading Kafka brokers and topics..." />
      ) : kafka ? (
        <>
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted">
            <span>
              Probe status: <strong className="text-ink">{kafka.probe_status}</strong> ({kafka.status_reason})
            </span>
            <span>
              Generated <time dateTime={kafka.generated_at}>{dateLabel(kafka.generated_at)}</time>
            </span>
          </div>

          <KafkaTopicLagTable topics={kafka.topics} />

          <div className="grid min-w-0 gap-4 lg:grid-cols-2">
            <SparkCheckpointCard checkpoint={kafka.spark_checkpoint_lag} />
            <DlqPreviewPanel dlqCount={kafka.dlq_count} items={kafka.dlq_preview} />
          </div>
        </>
      ) : null}
    </div>
  );
}
