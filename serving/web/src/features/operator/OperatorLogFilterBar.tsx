import { RefreshCw, Search } from 'lucide-react';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

const SERVICES = ['api', 'collector', 'stt', 'model-service', 'spark', 'cutter', 'vlm-worker'] as const;

export function OperatorLogFilterBar({
  level,
  service,
  sessionId,
  queryText,
  onLevelChange,
  onServiceChange,
  onSessionIdChange,
  onQueryTextChange,
  onRefresh,
}: {
  level: string;
  service: string;
  sessionId: string;
  queryText: string;
  onLevelChange: (value: string) => void;
  onServiceChange: (value: string) => void;
  onSessionIdChange: (value: string) => void;
  onQueryTextChange: (value: string) => void;
  onRefresh: () => void;
}) {
  return (
    <Card className="grid gap-3 md:grid-cols-[9rem_11rem_minmax(0,1fr)_minmax(0,1fr)_auto]">
      <label className="grid gap-1 text-xs font-medium text-muted">
        Level
        <select
          className="field"
          aria-label="Log level"
          value={level}
          onChange={e => onLevelChange(e.target.value)}
        >
          <option value="">All levels</option>
          <option value="error">Error</option>
          <option value="warn">Warn</option>
          <option value="info">Info</option>
        </select>
      </label>

      <label className="grid gap-1 text-xs font-medium text-muted">
        Service
        <select
          className="field"
          aria-label="Service"
          value={service}
          onChange={e => onServiceChange(e.target.value)}
        >
          <option value="">All services</option>
          {SERVICES.map(svc => (
            <option key={svc} value={svc}>
              {svc}
            </option>
          ))}
        </select>
      </label>

      <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
        Session ID
        <input
          type="text"
          className="field min-w-0"
          aria-label="Session ID filter"
          placeholder="Filter by session UUID..."
          value={sessionId}
          onChange={e => onSessionIdChange(e.target.value)}
        />
      </label>

      <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
        Search
        <span className="relative flex items-center">
          <Search size={15} className="pointer-events-none absolute left-3 text-muted" aria-hidden="true" />
          <input
            type="search"
            className="field min-w-0 w-full pl-9"
            aria-label="Search logs"
            placeholder="Stage, error message, entity..."
            value={queryText}
            onChange={e => onQueryTextChange(e.target.value)}
          />
        </span>
      </label>

      <div className="flex items-end">
        <Button type="button" variant="outline" className="w-full md:w-auto" onClick={onRefresh}>
          <RefreshCw size={15} aria-hidden="true" />
          Refresh
        </Button>
      </div>
    </Card>
  );
}
