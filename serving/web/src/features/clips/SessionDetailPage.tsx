import { ArrowLeft } from 'lucide-react';
import { useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import type { ClipCutSseEvent, ClipEnrichedSseEvent } from '../sessions/useSessionStream';
import { ClipVlmProductCard } from './ClipVlmProductCard';
import { FiveSecondTimelineBar } from './FiveSecondTimelineBar';
import { RankedHighlightsCard } from './RankedHighlightsCard';
import { SeedListPanel } from './SeedListPanel';
import { ShortClipPlayer } from './ShortClipPlayer';
import { useSessionDetail } from './useSessionDetail';

export function SessionDetailPage({
  sessionRevisions = {},
  syncRevision = 0,
  clipEnrichedEvents = [],
  clipCutEvents = [],
}: {
  sessionRevisions?: Record<string, number>;
  syncRevision?: number;
  clipEnrichedEvents?: ClipEnrichedSseEvent[];
  clipCutEvents?: ClipCutSseEvent[];
}) {
  const { sessionId } = useParams();
  return sessionId ? (
    <SessionDetailView
      key={sessionId}
      sessionId={sessionId}
      revision={syncRevision + (sessionRevisions[sessionId] ?? 0)}
      clipEnrichedEvents={clipEnrichedEvents}
      clipCutEvents={clipCutEvents}
    />
  ) : (
    <h1>Session not found</h1>
  );
}

function SessionDetailView({
  sessionId,
  revision,
  clipEnrichedEvents,
  clipCutEvents,
}: {
  sessionId: string;
  revision: number;
  clipEnrichedEvents: ClipEnrichedSseEvent[];
  clipCutEvents: ClipCutSseEvent[];
}) {
  const { session, error, reload } = useSessionDetail(sessionId, revision, clipEnrichedEvents, clipCutEvents);
  const [selectedHighlightId, setSelectedHighlightId] = useState<string>();
  const [selectedSeedId, setSelectedSeedId] = useState<string>();

  const highlight =
    session?.highlights.find(item => item.highlight_id === selectedHighlightId) ??
    session?.highlights.find(item => item.clip !== null) ??
    session?.highlights[0];

  const activeSeedId = selectedSeedId ?? highlight?.source_seed_id ?? session?.seeds[0]?.seed_id;

  const title = session
    ? session.unique_id
      ? `@${session.unique_id}`
      : session.replay_source_ref || `Session ${session.session_id.slice(0, 8)}`
    : 'Session';

  return (
    <div className="page-stack" data-testid="session-detail-view" data-revision={revision}>
      <Button asChild variant="ghost" className="justify-self-start">
        <Link to="/">
          <ArrowLeft size={16} />
          Back to workspace
        </Link>
      </Button>
      {error && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error}{' '}
          <Button variant="outline" onClick={reload}>
            Retry
          </Button>
        </p>
      )}
      {!session ? (
        !error && <p role="status">Loading session…</p>
      ) : (
        <>
          <div className="page-heading">
            <p className="eyebrow">{session.source_mode} session</p>
            <h1 className="[overflow-wrap:anywhere]">{title}</h1>
            <div className="mt-2 flex flex-wrap items-center gap-x-3 gap-y-2 text-sm text-muted">
              <Badge status={session.status} />
              <span>{session.ws_status}</span>
              <span className="numeric">{session.processed_minutes.toFixed(1)} min</span>
              <span className="numeric">
                {session.processed_segments}/{session.total_segments} segments
              </span>
              <span>{session.highlights_finalized ? 'Finalized' : 'Streaming'}</span>
              <time dateTime={session.started_at}>{dateLabel(session.started_at)}</time>
            </div>
            {session.error_message && <p className="mt-2 text-sm text-red-700">{session.error_message}</p>}
          </div>

          <FiveSecondTimelineBar
            frames5s={session.frames_5s}
            seeds={session.seeds}
            highlights={session.highlights}
            duration={session.duration_sec}
            selectedHighlightId={highlight?.highlight_id}
            selectedSeedId={activeSeedId}
            onSelectHighlight={id => {
              setSelectedHighlightId(id);
              const linkedSeed = session.highlights.find(item => item.highlight_id === id)?.source_seed_id;
              if (linkedSeed) setSelectedSeedId(linkedSeed);
            }}
            onSelectSeed={seedId => {
              setSelectedSeedId(seedId);
              const linkedHl = session.highlights.find(item => item.source_seed_id === seedId);
              if (linkedHl) setSelectedHighlightId(linkedHl.highlight_id);
            }}
          />

          <div className="grid min-w-0 gap-5 lg:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]">
            <div className="grid min-w-0 gap-5">
              <ShortClipPlayer highlight={highlight} />
              <ClipVlmProductCard clip={highlight?.clip} />
            </div>

            <div className="grid min-w-0 content-start gap-5">
              <RankedHighlightsCard
                highlights={session.highlights}
                selectedHighlightId={highlight?.highlight_id}
                onSelect={id => {
                  setSelectedHighlightId(id);
                  const linkedSeed = session.highlights.find(item => item.highlight_id === id)?.source_seed_id;
                  if (linkedSeed) setSelectedSeedId(linkedSeed);
                }}
              />

              <SeedListPanel
                seeds={session.seeds}
                selectedSeedId={activeSeedId}
                onSelectSeed={seedId => {
                  setSelectedSeedId(seedId);
                  const linkedHl = session.highlights.find(item => item.source_seed_id === seedId);
                  if (linkedHl) setSelectedHighlightId(linkedHl.highlight_id);
                }}
              />
            </div>
          </div>
        </>
      )}
    </div>
  );
}
