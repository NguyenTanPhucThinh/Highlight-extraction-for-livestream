import { Pause, Play, RefreshCw } from 'lucide-react';
import { cn } from '../../shared/lib/utils';
import { Button } from '../../shared/ui/button';
import type { OperatorStreamConnection } from './useOperatorStream';

const CONNECTION_LABEL: Record<OperatorStreamConnection, string> = {
  connecting: 'Connecting Operator SSE',
  live: 'Live Operator SSE',
  polling: 'Polling Fallback',
};

export function OperatorStreamControl({
  connection,
  paused,
  bufferedCount,
  onTogglePause,
  onApplyUpdates,
}: {
  connection: OperatorStreamConnection;
  paused: boolean;
  bufferedCount: number;
  onTogglePause: () => void;
  onApplyUpdates: () => void;
}) {
  return (
    <div className="flex flex-wrap items-center gap-2" data-testid="operator-stream-control">
      <span
        className={cn(
          'inline-flex min-h-11 items-center gap-2 rounded-lg border border-line bg-surface px-3 text-xs font-medium text-muted',
          connection === 'live' && !paused && 'border-green-200 bg-green-50/60 text-green-800',
          paused && 'border-amber-200 bg-amber-50/60 text-amber-900',
        )}
      >
        <span
          className={cn(
            'size-2 rounded-full',
            paused ? 'bg-active' : connection === 'live' ? 'bg-ready' : 'bg-offline',
          )}
        />
        <span>{paused ? 'Stream paused' : CONNECTION_LABEL[connection]}</span>
      </span>

      <Button
        type="button"
        variant={paused ? 'primary' : 'outline'}
        data-testid="operator-stream-toggle"
        onClick={onTogglePause}
      >
        {paused ? <Play size={15} aria-hidden="true" /> : <Pause size={15} aria-hidden="true" />}
        {paused ? 'Resume Live Stream' : 'Pause Live Stream'}
      </Button>

      {bufferedCount > 0 && (
        <div className="flex flex-wrap items-center gap-2">
          <span
            data-testid="operator-stream-buffered"
            className="numeric inline-flex min-h-11 items-center rounded-lg bg-purple-50 px-3 text-xs font-semibold text-operator"
          >
            {bufferedCount} buffered
          </span>
          <Button
            type="button"
            variant="outline"
            data-testid="operator-stream-apply"
            onClick={onApplyUpdates}
          >
            <RefreshCw size={15} aria-hidden="true" />
            Apply updates
          </Button>
        </div>
      )}
    </div>
  );
}
