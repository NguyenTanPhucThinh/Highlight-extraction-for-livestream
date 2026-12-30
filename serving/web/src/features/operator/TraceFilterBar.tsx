import { RefreshCw, Search } from 'lucide-react';
import type { SessionSummary } from '../../shared/api/types';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

const STAGES = [
  'collect_segment',
  'stt_api',
  'feature_encode',
  'model2_predict',
  'expand_clip',
  'clip_cut',
  'vlm_enrich',
] as const;

export function TraceFilterBar({
  sessions,
  activeSessionId,
  entityType,
  entityId,
  stage,
  status,
  onlySlowOrFailed,
  queryText,
  onSessionSelect,
  onEntityTypeChange,
  onEntityIdChange,
  onStageChange,
  onStatusChange,
  onOnlySlowOrFailedChange,
  onQueryTextChange,
  onRefresh,
  showSessionSelect = true,
}: {
  sessions: SessionSummary[];
  activeSessionId: string;
  entityType: string;
  entityId: string;
  stage: string;
  status: string;
  onlySlowOrFailed: boolean;
  queryText: string;
  onSessionSelect: (sessionId: string) => void;
  onEntityTypeChange: (value: string) => void;
  onEntityIdChange: (value: string) => void;
  onStageChange: (value: string) => void;
  onStatusChange: (value: string) => void;
  onOnlySlowOrFailedChange: (checked: boolean) => void;
  onQueryTextChange: (value: string) => void;
  onRefresh: () => void;
  showSessionSelect?: boolean;
}) {
  return (
    <Card className="grid gap-3 md:grid-cols-2 lg:grid-cols-4">
      {showSessionSelect && (
        <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
          Session
          <select
            className="field min-w-0"
            aria-label="Session"
            value={activeSessionId}
            onChange={e => onSessionSelect(e.target.value)}
          >
            {!activeSessionId && <option value="">Select a session...</option>}
            {activeSessionId && !sessions.some(s => s.session_id === activeSessionId) && (
              <option value={activeSessionId}>{activeSessionId}</option>
            )}
            {sessions.map(s => (
              <option key={s.session_id} value={s.session_id}>
                {s.unique_id ? `@${s.unique_id}` : s.room_title || 'Session'} ({s.session_id.slice(0, 8)})
              </option>
            ))}
          </select>
        </label>
      )}

      <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
        Entity Type
        <select
          className="field"
          aria-label="Entity Type"
          value={entityType}
          onChange={e => onEntityTypeChange(e.target.value)}
        >
          <option value="">All entities</option>
          <option value="segment">segment</option>
          <option value="seed">seed</option>
          <option value="clip">clip</option>
          <option value="session">session</option>
        </select>
      </label>

      <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
        Stage
        <select
          className="field"
          aria-label="Stage"
          value={stage}
          onChange={e => onStageChange(e.target.value)}
        >
          <option value="">All stages</option>
          {STAGES.map(st => (
            <option key={st} value={st}>
              {st}
            </option>
          ))}
        </select>
      </label>

      <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
        Status
        <select
          className="field"
          aria-label="Status"
          value={status}
          onChange={e => onStatusChange(e.target.value)}
        >
          <option value="">All statuses</option>
          <option value="QUEUED">QUEUED</option>
          <option value="RUNNING">RUNNING</option>
          <option value="SUCCEEDED">SUCCEEDED</option>
          <option value="RETRYING">RETRYING</option>
          <option value="FAILED">FAILED</option>
          <option value="SKIPPED">SKIPPED</option>
        </select>
      </label>

      <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
        Entity ID
        <input
          type="text"
          className="field min-w-0"
          aria-label="Entity ID"
          placeholder="Exact clip, seed, or segment ID..."
          value={entityId}
          onChange={e => onEntityIdChange(e.target.value)}
        />
      </label>

      <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
        Search
        <span className="relative flex items-center">
          <Search size={15} className="pointer-events-none absolute left-3 text-muted" aria-hidden="true" />
          <input
            type="search"
            className="field min-w-0 w-full pl-9"
            aria-label="Search traces"
            placeholder="Worker ID, error, metadata..."
            value={queryText}
            onChange={e => onQueryTextChange(e.target.value)}
          />
        </span>
      </label>

      <label className="flex min-h-11 cursor-pointer items-center gap-2 self-end rounded-lg border border-line bg-canvas px-3 text-xs font-medium text-ink">
        <input
          type="checkbox"
          className="size-4 accent-operator"
          checked={onlySlowOrFailed}
          onChange={e => onOnlySlowOrFailedChange(e.target.checked)}
        />
        Errors & Slow Only
      </label>

      {showSessionSelect && (
        <div className="flex items-end">
          <Button type="button" variant="outline" className="w-full" onClick={onRefresh}>
            <RefreshCw size={15} aria-hidden="true" />
            Refresh
          </Button>
        </div>
      )}
    </Card>
  );
}
