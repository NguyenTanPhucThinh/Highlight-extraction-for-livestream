import { Layers } from 'lucide-react';
import type { SparkCheckpointLagInfo } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Card } from '../../shared/ui/card';

export function SparkCheckpointCard({ checkpoint }: { checkpoint: SparkCheckpointLagInfo | null }) {
  const committedEntries = Object.entries(checkpoint?.committed_offsets ?? {});
  const lagEntries = Object.entries(checkpoint?.per_partition_lag ?? {});

  return (
    <Card data-testid="spark-checkpoint-card" className="space-y-3" role="region" aria-label="Spark checkpoint lag">
      <div className="surface-heading">
        <h2 className="flex items-center gap-2">
          <Layers size={18} className="text-operator" aria-hidden="true" />
          Spark Checkpoint Lag Attribution
        </h2>
        {checkpoint?.last_batch_at && (
          <span className="text-xs text-muted">
            Last batch <time dateTime={checkpoint.last_batch_at}>{dateLabel(checkpoint.last_batch_at)}</time>
          </span>
        )}
      </div>

      {!checkpoint ? (
        <p className="text-sm text-muted">
          No Spark checkpoint metadata recorded yet in system_settings (source topic: livestream.frames.ready).
        </p>
      ) : (
        <div className="space-y-3">
          <dl className="grid grid-cols-1 gap-3 sm:grid-cols-[minmax(0,2fr)_minmax(0,1fr)_minmax(0,1fr)]">
            <div className="min-w-0">
              <dt className="text-xs text-muted">Source Topic</dt>
              <dd className="min-w-0 break-all font-mono text-xs font-semibold text-ink">{checkpoint.source_topic}</dd>
            </div>
            <div className="min-w-0">
              <dt className="text-xs text-muted">Latest Batch ID</dt>
              <dd className="numeric text-sm font-semibold text-ink">
                {checkpoint.latest_batch_id === null ? 'Not committed yet' : `#${checkpoint.latest_batch_id}`}
              </dd>
            </div>
            <div className="min-w-0">
              <dt className="text-xs text-muted">Estimated Lag</dt>
              <dd className="numeric text-sm font-semibold text-ink">
                {checkpoint.estimated_lag === null
                  ? 'Unavailable (no broker offset match)'
                  : `${checkpoint.estimated_lag.toLocaleString()} msgs`}
              </dd>
            </div>
          </dl>

          {(committedEntries.length > 0 || lagEntries.length > 0) && (
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="rounded-lg border border-line bg-canvas/60 p-3">
                <p className="mb-1.5 text-xs font-semibold text-muted">Committed Offsets by Partition</p>
                {committedEntries.length === 0 ? (
                  <p className="text-xs text-muted">None recorded</p>
                ) : (
                  <dl className="grid grid-cols-2 gap-x-4 gap-y-1.5 text-xs">
                    {committedEntries.map(([part, offset]) => (
                      <div key={part} className="flex justify-between gap-2">
                        <dt className="font-mono text-muted">p{part}</dt>
                        <dd className="numeric font-medium text-ink">{offset.toLocaleString()}</dd>
                      </div>
                    ))}
                  </dl>
                )}
              </div>

              <div className="rounded-lg border border-line bg-canvas/60 p-3">
                <p className="mb-1.5 text-xs font-semibold text-muted">Per-Partition Lag (msgs)</p>
                {lagEntries.length === 0 ? (
                  <p className="text-xs text-muted">No per-partition lag breakdown</p>
                ) : (
                  <dl className="grid grid-cols-2 gap-x-4 gap-y-1.5 text-xs">
                    {lagEntries.map(([part, lag]) => (
                      <div key={part} className="flex justify-between gap-2">
                        <dt className="font-mono text-muted">p{part}</dt>
                        <dd className="numeric font-medium text-ink">{lag.toLocaleString()} msgs</dd>
                      </div>
                    ))}
                  </dl>
                )}
              </div>
            </div>
          )}
        </div>
      )}
    </Card>
  );
}
