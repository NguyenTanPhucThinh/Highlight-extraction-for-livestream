import { ExternalLink, RotateCcw } from 'lucide-react';
import { Link } from 'react-router-dom';
import type { OperatorLogItem } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { resolveLogRetryTarget } from './operatorUtils';

export function OperatorLogRow({
  item,
  feedback,
  retrying,
  onRetry,
}: {
  item: OperatorLogItem;
  feedback?: string;
  retrying: boolean;
  onRetry: (item: OperatorLogItem) => void;
}) {
  const retryTarget = resolveLogRetryTarget(item);

  return (
    <div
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
            disabled={retrying}
            onClick={() => onRetry(item)}
          >
            <RotateCcw size={14} aria-hidden="true" />
            {retrying ? 'Retrying...' : 'Retry'}
          </Button>
        )}
      </div>
    </div>
  );
}
