import { AlertOctagon, ExternalLink, RotateCcw } from 'lucide-react';
import { useState } from 'react';
import { Link } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type { DlqPreviewItem } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { resolveDlqRetryTarget } from './operatorUtils';

export function DlqPreviewPanel({
  dlqCount,
  items,
}: {
  dlqCount: number;
  items: DlqPreviewItem[];
}) {
  const [retryingKey, setRetryingKey] = useState<string | null>(null);
  const [feedback, setFeedback] = useState<Record<string, string>>({});

  async function handleRetry(item: DlqPreviewItem, key: string) {
    const req = resolveDlqRetryTarget(item);
    if (!req) return;
    setRetryingKey(key);
    try {
      const res = await api.retryOperatorTarget(req);
      setFeedback(prev => ({
        ...prev,
        [key]: `Queued ${res.target_type} retry at ${dateLabel(res.retry_queued_at)}`,
      }));
    } catch (err) {
      setFeedback(prev => ({
        ...prev,
        [key]: `Retry failed: ${errorMessage(err)}`,
      }));
    } finally {
      setRetryingKey(null);
    }
  }

  return (
    <Card data-testid="dlq-preview-panel" className="space-y-3" role="region" aria-label="DLQ preview">
      <div className="surface-heading">
        <h2 className="flex items-center gap-2">
          <AlertOctagon size={18} className="text-failed" aria-hidden="true" />
          Dead-Letter Queue (livestream.pipeline.dlq)
        </h2>
        <span className="numeric text-xs font-semibold text-ink">{dlqCount.toLocaleString()} msgs</span>
      </div>

      {items.length === 0 ? (
        <p className="text-sm text-muted">
          {dlqCount === 0
            ? 'No dead-letter messages currently queued.'
            : `${dlqCount.toLocaleString()} DLQ message(s) counted; preview payload unavailable from probe.`}
        </p>
      ) : (
        <div className="divide-y divide-line">
          {items.map(item => {
            const key = `${item.topic}:${item.partition}:${item.offset}`;
            const retryTarget = resolveDlqRetryTarget(item);
            const rowFeedback = feedback[key];
            return (
              <div
                key={key}
                className="flex flex-col gap-2 py-3 sm:flex-row sm:items-start sm:justify-between"
              >
                <div className="min-w-0 space-y-1">
                  <div className="flex flex-wrap items-center gap-2 text-xs">
                    <Badge status="FAILED" label={item.error_code || 'DLQ'} />
                    {item.source_stage && (
                      <span className="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-ink">
                        {item.source_stage}
                      </span>
                    )}
                    <span className="numeric text-muted">
                      p{item.partition} / offset {item.offset}
                    </span>
                    {item.timestamp && (
                      <time className="text-muted" dateTime={item.timestamp}>
                        {dateLabel(item.timestamp)}
                      </time>
                    )}
                  </div>
                  <p className="text-sm text-ink [overflow-wrap:anywhere]">
                    {item.error_message || 'Sanitized DLQ failure payload (no error message recorded)'}
                  </p>
                  {rowFeedback && (
                    <p role="status" className="text-xs font-medium text-operator">
                      {rowFeedback}
                    </p>
                  )}
                </div>

                <div className="flex shrink-0 flex-wrap items-center gap-2">
                  {item.session_id && (
                    <>
                      <Button asChild variant="outline">
                        <Link
                          to={`/operator/sessions/${item.session_id}/trace${
                            item.entity_id ? `?entity_id=${encodeURIComponent(item.entity_id)}` : ''
                          }`}
                        >
                          Trace
                          <ExternalLink size={13} aria-hidden="true" />
                        </Link>
                      </Button>
                      <Button asChild variant="outline">
                        <Link to={`/sessions/${item.session_id}`}>
                          Session
                          <ExternalLink size={13} aria-hidden="true" />
                        </Link>
                      </Button>
                    </>
                  )}
                  {retryTarget && (
                    <Button
                      type="button"
                      variant="outline"
                      disabled={retryingKey === key}
                      onClick={() => void handleRetry(item, key)}
                    >
                      <RotateCcw size={14} aria-hidden="true" />
                      {retryingKey === key ? 'Retrying...' : 'Retry'}
                    </Button>
                  )}
                </div>
              </div>
            );
          })}
        </div>
      )}
    </Card>
  );
}
