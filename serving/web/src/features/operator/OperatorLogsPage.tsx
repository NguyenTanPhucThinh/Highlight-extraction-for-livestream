import { ExternalLink, RotateCcw } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type { OperatorLogItem, OperatorLogLevel } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { OperatorLogFilterBar } from './OperatorLogFilterBar';
import { OperatorStreamControl } from './OperatorStreamControl';
import { resolveLogRetryTarget } from './operatorUtils';
import { useOperatorStream } from './useOperatorStream';

export function OperatorLogsPage() {
  const [searchParams, setSearchParams] = useSearchParams();
  const [level, setLevel] = useState<string>(searchParams.get('level') ?? '');
  const [service, setService] = useState<string>(searchParams.get('service') ?? '');
  const [sessionId, setSessionId] = useState<string>(searchParams.get('session_id') ?? '');
  const [queryText, setQueryText] = useState<string>(searchParams.get('q') ?? '');

  const [items, setItems] = useState<OperatorLogItem[]>([]);
  const [total, setTotal] = useState(0);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [retryFeedback, setRetryFeedback] = useState<Record<string, string>>({});
  const [retryingId, setRetryingId] = useState<string | null>(null);
  const [revision, setRevision] = useState(0);

  const loadLogs = useCallback(
    (signal?: AbortSignal) => {
      setLoading(true);
      setError('');
      void api
        .getOperatorLogs(
          {
            level: (level || undefined) as OperatorLogLevel | undefined,
            service: service || undefined,
            session_id: sessionId.trim() || undefined,
            q: queryText.trim() || undefined,
            limit: 100,
          },
          signal,
        )
        .then(res => {
          if (signal?.aborted) return;
          setItems(res.items);
          setTotal(res.total);
          setLoading(false);
        })
        .catch(err => {
          if (signal?.aborted || err?.name === 'AbortError') return;
          setError(errorMessage(err));
          setLoading(false);
        });
    },
    [level, queryText, service, sessionId],
  );

  useEffect(() => {
    const controller = new AbortController();
    loadLogs(controller.signal);
    return () => controller.abort();
  }, [loadLogs, revision]);

  function updateParam(key: string, value: string) {
    const next = new URLSearchParams(searchParams);
    if (value.trim()) next.set(key, value.trim());
    else next.delete(key);
    setSearchParams(next, { replace: true });
  }

  const stream = useOperatorStream({
    onAlertRaised: alert => {
      if (level && alert.severity !== level) return;
      if (service && alert.service_name !== service) return;
      if (sessionId.trim() && alert.session_id !== sessionId.trim()) return;
      const liveItem: OperatorLogItem = {
        id: `alert-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
        timestamp: alert.timestamp,
        level: alert.severity,
        service: alert.service_name || 'pipeline',
        stage: alert.stage ?? null,
        session_id: alert.session_id ?? null,
        entity_type: alert.entity_type ?? null,
        entity_id: alert.entity_id ?? null,
        status: alert.severity === 'error' ? 'FAILED' : 'RETRYING',
        message: alert.message,
      };
      setItems(current => [liveItem, ...current].slice(0, 150));
      setTotal(count => count + 1);
    },
    onResync: () => setRevision(v => v + 1),
  });

  async function handleRetry(item: OperatorLogItem) {
    const req = resolveLogRetryTarget(item);
    if (!req) return;
    setRetryingId(item.id);
    try {
      const res = await api.retryOperatorTarget(req);
      setRetryFeedback(prev => ({
        ...prev,
        [item.id]: `Retry queued (${res.target_type}) at ${dateLabel(res.retry_queued_at)}`,
      }));
    } catch (err) {
      setRetryFeedback(prev => ({
        ...prev,
        [item.id]: `Retry failed: ${errorMessage(err)}`,
      }));
    } finally {
      setRetryingId(null);
    }
  }

  return (
    <div className="page-stack" data-testid="operator-logs-page">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="page-heading border-l-operator">
          <p className="eyebrow text-operator">System Operations</p>
          <h1>Logs & Alerts</h1>
          <p className="mt-1 text-sm text-muted">
            Structured pipeline event stream, failure diagnostics, and one-click targeted retries.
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

      <OperatorLogFilterBar
        level={level}
        service={service}
        sessionId={sessionId}
        queryText={queryText}
        onLevelChange={val => {
          setLevel(val);
          updateParam('level', val);
        }}
        onServiceChange={val => {
          setService(val);
          updateParam('service', val);
        }}
        onSessionIdChange={val => {
          setSessionId(val);
          updateParam('session_id', val);
        }}
        onQueryTextChange={val => {
          setQueryText(val);
          updateParam('q', val);
        }}
        onRefresh={() => setRevision(v => v + 1)}
      />

      {error && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error}
        </p>
      )}

      <Card className="space-y-3">
        <div className="surface-heading">
          <h2>Recent Pipeline Events</h2>
          <span className="numeric text-xs text-muted">{total} matching event(s)</span>
        </div>

        {loading && items.length === 0 ? (
          <p role="status" className="text-sm text-muted">
            Loading pipeline logs...
          </p>
        ) : items.length === 0 ? (
          <p className="text-sm text-muted">No pipeline logs match the current filters.</p>
        ) : (
          <div className="divide-y divide-line">
            {items.map(item => {
              const retryTarget = resolveLogRetryTarget(item);
              const feedback = retryFeedback[item.id];
              return (
                <div
                  key={item.id}
                  data-testid="operator-log-row"
                  className="flex flex-col gap-2 py-3 sm:flex-row sm:items-start sm:justify-between"
                >
                  <div className="min-w-0 space-y-1">
                    <div className="flex flex-wrap items-center gap-2 text-xs">
                      <Badge status={item.level} />
                      <span className="font-mono font-semibold text-ink">{item.service}</span>
                      {item.stage && (
                        <span className="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] text-muted">
                          {item.stage}
                        </span>
                      )}
                      {item.status && <Badge status={item.status as 'FAILED'} />}
                      <time className="numeric text-muted" dateTime={item.timestamp}>
                        {dateLabel(item.timestamp)}
                      </time>
                    </div>

                    <p className="text-sm text-ink [overflow-wrap:anywhere]">{item.message}</p>

                    {feedback && (
                      <p role="status" className="text-xs font-medium text-operator">
                        {feedback}
                      </p>
                    )}
                  </div>

                  <div className="flex shrink-0 flex-wrap items-center gap-2">
                    {item.session_id && (
                      <>
                        <Button asChild variant="outline">
                          <Link
                            to={`/operator/sessions/${item.session_id}/trace${
                              item.entity_id
                                ? `?entity_id=${encodeURIComponent(item.entity_id)}${
                                    item.entity_type ? `&entity_type=${encodeURIComponent(item.entity_type)}` : ''
                                  }`
                                : ''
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
                        data-testid="operator-retry-btn"
                        disabled={retryingId === item.id}
                        onClick={() => void handleRetry(item)}
                      >
                        <RotateCcw size={14} aria-hidden="true" />
                        {retryingId === item.id ? 'Retrying...' : 'Retry'}
                      </Button>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </Card>
    </div>
  );
}
