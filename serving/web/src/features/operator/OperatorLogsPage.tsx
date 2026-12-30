import { useCallback, useEffect, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type { OperatorLogItem, OperatorLogLevel } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { Skeleton, TableRowsSkeleton } from '../../shared/ui/skeleton';
import { OperatorLogFilterBar } from './OperatorLogFilterBar';
import { OperatorLogRow } from './OperatorLogRow';
import { OperatorStreamControl } from './OperatorStreamControl';
import { resolveLogRetryTarget } from './operatorUtils';
import { useOperatorStream } from './useOperatorStream';

const LOGS_BATCH_SIZE = 30;

export function OperatorLogsPage() {
  const [searchParams, setSearchParams] = useSearchParams();
  const [level, setLevel] = useState<string>(searchParams.get('level') ?? '');
  const [service, setService] = useState<string>(searchParams.get('service') ?? '');
  const [sessionId, setSessionId] = useState<string>(searchParams.get('session_id') ?? '');
  const [queryText, setQueryText] = useState<string>(searchParams.get('q') ?? '');

  const [items, setItems] = useState<OperatorLogItem[]>([]);
  const [total, setTotal] = useState(0);
  const [hasMore, setHasMore] = useState(false);
  const [loading, setLoading] = useState(true);
  const [loadingMore, setLoadingMore] = useState(false);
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
            limit: LOGS_BATCH_SIZE,
            offset: 0,
          },
          signal,
        )
        .then(res => {
          if (signal?.aborted) return;
          setItems(res.items);
          setTotal(res.total);
          setHasMore(res.has_more);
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

  async function handleLoadMore() {
    if (loadingMore || !hasMore) return;
    setLoadingMore(true);
    setError('');
    try {
      const res = await api.getOperatorLogs({
        level: (level || undefined) as OperatorLogLevel | undefined,
        service: service || undefined,
        session_id: sessionId.trim() || undefined,
        q: queryText.trim() || undefined,
        limit: LOGS_BATCH_SIZE,
        offset: items.length,
      });
      setItems(current => {
        const seen = new Set(current.map(row => row.id));
        return [...current, ...res.items.filter(row => !seen.has(row.id))];
      });
      setTotal(res.total);
      setHasMore(res.has_more);
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setLoadingMore(false);
    }
  }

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
        onLevelChange={val => { setLevel(val); updateParam('level', val); }}
        onServiceChange={val => { setService(val); updateParam('service', val); }}
        onSessionIdChange={val => { setSessionId(val); updateParam('session_id', val); }}
        onQueryTextChange={val => { setQueryText(val); updateParam('q', val); }}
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
          <span className="numeric text-xs text-muted">
            Showing {items.length} of {total} events
          </span>
        </div>

        {loading && items.length === 0 ? (
          <TableRowsSkeleton rows={6} columns={3} label="Loading pipeline logs..." />
        ) : items.length === 0 ? (
          <p className="text-sm text-muted">No pipeline logs match the current filters.</p>
        ) : (
          <>
            <div className="divide-y divide-line">
              {items.map(item => (
                <OperatorLogRow
                  key={item.id}
                  item={item}
                  feedback={retryFeedback[item.id]}
                  retrying={retryingId === item.id}
                  onRetry={row => void handleRetry(row)}
                />
              ))}

              {loadingMore && (
                <div role="status" aria-label="Loading more pipeline logs..." className="space-y-2 py-3">
                  <Skeleton className="h-12 w-full" />
                  <Skeleton className="h-12 w-full" />
                </div>
              )}
            </div>

            {hasMore && (
              <div className="flex justify-end border-t border-line pt-3">
                <Button
                  type="button"
                  variant="outline"
                  data-testid="load-more-logs"
                  disabled={loadingMore}
                  onClick={() => void handleLoadMore()}
                  className="min-h-11"
                >
                  {loadingMore ? 'Loading more...' : 'Load more'}
                </Button>
              </div>
            )}
          </>
        )}
      </Card>
    </div>
  );
}
