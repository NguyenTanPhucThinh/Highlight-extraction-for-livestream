import { ExternalLink, Info, RefreshCw } from 'lucide-react';
import { Link } from 'react-router-dom';
import { cn } from '../../shared/lib/utils';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { FunnelSkeleton, WaterfallSkeleton } from '../../shared/ui/skeleton';
import { HighlightLineagePanel } from './HighlightLineagePanel';
import { OperatorStreamControl } from './OperatorStreamControl';
import { SessionFunnelBar } from './SessionFunnelBar';
import { StageAccordionPanel } from './StageAccordionPanel';
import { TraceFilterBar } from './TraceFilterBar';
import { TraceSpanInspector } from './TraceSpanInspector';
import { TraceWaterfallTimeline } from './TraceWaterfallTimeline';
import { useSessionTrace } from './useSessionTrace';

export function SessionTracePage() {
  const {
    sessions,
    activeSessionId,
    activeTab,
    selectedClipId,
    setSelectedClipId,
    expandedStage,
    setExpandedStage,
    entityType,
    setEntityType,
    entityId,
    setEntityId,
    stage,
    setStage,
    status,
    setStatus,
    onlySlowOrFailed,
    setOnlySlowOrFailed,
    queryText,
    setQueryText,
    summary,
    loadingSummary,
    lineage,
    loadingLineage,
    loadingMoreSegments,
    lineageError,
    trace,
    loadingTrace,
    loadingMoreSpans,
    selectedSpan,
    setSelectedSpan,
    selectedLineage,
    setSelectedLineage,
    error,
    revision,
    refresh,
    stream,
    updateParams,
    handleSelectTab,
    handleFunnelStageClick,
    handleSessionSelect,
    handleLoadMoreSegments,
    handleLoadMoreAllSpans,
  } = useSessionTrace();

  const lineageSelectionKey = selectedLineage
    ? selectedLineage.span && selectedLineage.step.is_grouped
      ? `span-${selectedLineage.span.trace_id}`
      : `step-${selectedLineage.step.step_number}`
    : null;

  return (
    <div className="page-stack" data-testid="operator-trace-page">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="page-heading border-l-operator">
          <p className="eyebrow text-operator">System Operations</p>
          <h1>Session Trace Waterfall</h1>
          <p className="mt-1 text-sm text-muted">
            7-stage execution funnel, causal highlight lineage, and per-entity wait vs processing spans.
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
          {activeSessionId && (
            <Button asChild variant="outline">
              <Link to={`/sessions/${activeSessionId}`}>
                Open Session in User Workspace
                <ExternalLink size={14} aria-hidden="true" />
              </Link>
            </Button>
          )}
        </div>
      </div>

      <Card className="flex flex-wrap items-end justify-between gap-3">
        <label className="grid min-w-0 flex-1 gap-1 text-xs font-medium text-muted sm:max-w-md">
          Session
          <select className="field min-w-0" aria-label="Session" value={activeSessionId} onChange={e => handleSessionSelect(e.target.value)}>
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
        <Button type="button" variant="outline" onClick={refresh}>
          <RefreshCw size={15} aria-hidden="true" />
          Refresh
        </Button>
      </Card>

      {error && <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">{error}</p>}

      {!activeSessionId ? (
        <Card className="text-sm text-muted">Select a session to inspect its pipeline execution trace.</Card>
      ) : loadingSummary && !summary ? (
        <div className="space-y-4">
          <FunnelSkeleton label="Loading session trace funnel..." />
          <WaterfallSkeleton rows={6} label="Loading session trace details..." />
        </div>
      ) : summary && !summary.has_trace_data ? (
        <Card data-testid="trace-no-data-card" role="region" aria-label="Trace data unavailable" className="flex items-start gap-3 border-slate-200 bg-slate-50">
          <Info size={20} className="mt-0.5 shrink-0 text-accent" aria-hidden="true" />
          <div className="space-y-1 text-sm">
            <h2 className="text-base text-ink">Fine-grained trace spans unavailable</h2>
            <p className="text-muted">
              This session was processed before fine-grained trace instrumentation was enabled, so per-stage trace spans are unavailable. Run a new live capture or uploaded/replay session to inspect full 7-stage execution traces.
            </p>
          </div>
        </Card>
      ) : summary ? (
        <>
          <SessionFunnelBar
            stages={summary.stages}
            totalSpans={summary.total_spans}
            activeStage={activeTab === 'stage' ? expandedStage : null}
            onSelectStage={handleFunnelStageClick}
          />

          <div role="tablist" aria-label="Trace views" className="flex flex-wrap gap-2 border-b border-line pb-2">
            {([
              ['highlight', `Highlights (${summary.highlights.length})`, 'trace-tab-highlight'],
              ['stage', 'By Stage', 'trace-tab-stage'],
              ['all', 'All Spans', 'trace-tab-all'],
            ] as const).map(([key, label, testId]) => (
              <button
                key={key}
                type="button"
                role="tab"
                data-testid={testId}
                aria-selected={activeTab === key}
                onClick={() => handleSelectTab(key)}
                className={cn(
                  'min-h-11 rounded-lg px-4 text-sm font-semibold transition-colors',
                  activeTab === key ? 'bg-operator text-white' : 'border border-line bg-surface text-ink hover:bg-slate-50',
                )}
              >
                {label}
              </button>
            ))}
          </div>

          {activeTab === 'highlight' && (
            <>
              <HighlightLineagePanel
                highlights={summary.highlights}
                selectedClipId={selectedClipId}
                lineage={lineage}
                loading={loadingLineage}
                loadingMoreSegments={loadingMoreSegments}
                error={lineageError}
                selectedKey={lineageSelectionKey}
                onSelectClip={cid => {
                  setSelectedClipId(cid);
                  updateParams(next => {
                    next.set('view', 'highlight');
                    next.set('clip_id', cid);
                  });
                }}
                onLoadMoreSegments={() => void handleLoadMoreSegments()}
                onSelectTarget={target => setSelectedLineage(target)}
              />
              <TraceSpanInspector
                span={selectedLineage?.span ?? null}
                lineageStep={selectedLineage?.step ?? null}
                highlightSummary={selectedLineage?.summary ?? null}
                onRetried={refresh}
              />
            </>
          )}

          {activeTab === 'stage' && (
            <>
              <StageAccordionPanel
                sessionId={activeSessionId}
                stages={summary.stages}
                expandedStage={expandedStage}
                refreshNonce={revision}
                selectedTraceId={selectedSpan?.trace_id ?? null}
                onToggleStage={st => {
                  const nextStage = expandedStage === st ? null : st;
                  setExpandedStage(nextStage);
                  updateParams(next => {
                    next.set('view', 'stage');
                    if (nextStage) next.set('stage', nextStage);
                    else next.delete('stage');
                  });
                }}
                onSelectSpan={setSelectedSpan}
              />
              <TraceSpanInspector span={selectedSpan} onRetried={refresh} />
            </>
          )}

          {activeTab === 'all' && (
            <>
              <TraceFilterBar
                showSessionSelect={false}
                sessions={sessions}
                activeSessionId={activeSessionId}
                entityType={entityType}
                entityId={entityId}
                stage={stage}
                status={status}
                onlySlowOrFailed={onlySlowOrFailed}
                queryText={queryText}
                onSessionSelect={handleSessionSelect}
                onEntityTypeChange={val => { setEntityType(val); updateParams(n => val ? n.set('entity_type', val) : n.delete('entity_type')); }}
                onEntityIdChange={val => { setEntityId(val); setSelectedSpan(null); updateParams(n => val.trim() ? n.set('entity_id', val.trim()) : n.delete('entity_id')); }}
                onStageChange={val => { setStage(val); updateParams(n => val ? n.set('stage', val) : n.delete('stage')); }}
                onStatusChange={val => { setStatus(val); updateParams(n => val ? n.set('status', val) : n.delete('status')); }}
                onOnlySlowOrFailedChange={checked => { setOnlySlowOrFailed(checked); updateParams(n => checked ? n.set('only_slow_or_failed', 'true') : n.delete('only_slow_or_failed')); }}
                onQueryTextChange={val => { setQueryText(val); updateParams(n => val.trim() ? n.set('q', val.trim()) : n.delete('q')); }}
                onRefresh={refresh}
              />
              {loadingTrace && !trace ? (
                <WaterfallSkeleton rows={6} label="Loading session trace spans..." />
              ) : trace ? (
                <>
                  <TraceWaterfallTimeline
                    spans={trace.spans}
                    total={trace.total}
                    hasMore={trace.has_more}
                    loadingMore={loadingMoreSpans}
                    selectedTraceId={selectedSpan?.trace_id ?? null}
                    onSelectSpan={setSelectedSpan}
                    onLoadMore={() => void handleLoadMoreAllSpans()}
                  />
                  <TraceSpanInspector span={selectedSpan} onRetried={refresh} />
                </>
              ) : null}
            </>
          )}
        </>
      ) : null}
    </div>
  );
}
