import { useCallback, useState } from 'react';
import { useParams } from 'react-router-dom';
import type { ExportScope } from '../../shared/api/types';
import { Button } from '../../shared/ui/button';
import { DetailPageSkeleton } from '../../shared/ui/skeleton';
import { useDownloadTray } from '../exports/DownloadTrayContext';
import { ExportConfigModal } from '../exports/ExportConfigModal';
import type {
  ClipCutSseEvent,
  ClipEnrichedSseEvent,
  ClipReviewedSseEvent,
} from '../sessions/useSessionStream';
import { ClipReviewControls } from './ClipReviewControls';
import { ClipVlmProductCard } from './ClipVlmProductCard';
import { ConfidenceBadgePopover } from './ConfidenceBadgePopover';
import { FiveSecondTimelineBar } from './FiveSecondTimelineBar';
import { HighlightExplanationCard } from './HighlightExplanationCard';
import { RankedHighlightsCard } from './RankedHighlightsCard';
import { SeedListPanel } from './SeedListPanel';
import { SessionDetailHeader } from './SessionDetailHeader';
import { SessionStageProgressPanel } from './SessionStageProgressPanel';
import { ShortClipPlayer } from './ShortClipPlayer';
import { useSessionDetail } from './useSessionDetail';

export function SessionDetailPage({
  sessionRevisions = {},
  syncRevision = 0,
  clipEnrichedEvents = [],
  clipCutEvents = [],
  clipReviewedEvents = [],
}: {
  sessionRevisions?: Record<string, number>;
  syncRevision?: number;
  clipEnrichedEvents?: ClipEnrichedSseEvent[];
  clipCutEvents?: ClipCutSseEvent[];
  clipReviewedEvents?: ClipReviewedSseEvent[];
}) {
  const { sessionId } = useParams();
  return sessionId ? (
    <SessionDetailView
      key={sessionId}
      sessionId={sessionId}
      revision={syncRevision + (sessionRevisions[sessionId] ?? 0)}
      clipEnrichedEvents={clipEnrichedEvents}
      clipCutEvents={clipCutEvents}
      clipReviewedEvents={clipReviewedEvents}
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
  clipReviewedEvents,
}: {
  sessionId: string;
  revision: number;
  clipEnrichedEvents: ClipEnrichedSseEvent[];
  clipCutEvents: ClipCutSseEvent[];
  clipReviewedEvents: ClipReviewedSseEvent[];
}) {
  const { startZipDownload } = useDownloadTray();
  const { session, progress, error, reload, updateClipReview, retryClipVlm } = useSessionDetail(
    sessionId,
    revision,
    clipEnrichedEvents,
    clipCutEvents,
    clipReviewedEvents,
  );
  const [selectedHighlightId, setSelectedHighlightId] = useState<string>();
  const [selectedSeedId, setSelectedSeedId] = useState<string>();
  const [selectedClipIds, setSelectedClipIds] = useState<string[]>([]);
  const [seekRequest, setSeekRequest] = useState<{ sec: number; nonce: number } | null>(null);
  const [exportModal, setExportModal] = useState<{ open: boolean; scope: ExportScope }>({
    open: false,
    scope: 'session',
  });

  const toggleSelectClip = useCallback((clipId: string) => {
    setSelectedClipIds(current =>
      current.includes(clipId) ? current.filter(id => id !== clipId) : [...current, clipId],
    );
  }, []);

  const handleSeek = useCallback((sec: number) => {
    setSeekRequest(current => ({ sec, nonce: (current?.nonce ?? 0) + 1 }));
  }, []);

  const highlight =
    session?.highlights.find(item => item.highlight_id === selectedHighlightId) ??
    session?.highlights.find(item => item.clip !== null) ??
    session?.highlights[0];

  const activeSeedId = selectedSeedId ?? highlight?.source_seed_id ?? session?.seeds[0]?.seed_id;

  const sessionLabel = session
    ? session.unique_id
      ? `@${session.unique_id} session`
      : session.room_title || 'Session archive'
    : 'Session archive';

  return (
    <div className="page-stack" data-testid="session-detail-view" data-revision={revision}>
      {error && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error}{' '}
          <Button variant="outline" onClick={reload}>
            Retry
          </Button>
        </p>
      )}
      {!session ? (
        !error && <DetailPageSkeleton label="Loading session..." />
      ) : (
        <>
          <SessionDetailHeader
            session={session}
            engagement={progress?.engagement_summary ?? null}
            onDownloadSessionZip={() =>
              void startZipDownload(
                {
                  scope: 'session',
                  session_id: session.session_id,
                  include_rejected: false,
                  include_thumbnails: false,
                },
                sessionLabel,
              )
            }
            onReload={reload}
          />

          <SessionStageProgressPanel progress={progress} onRetryClipVlm={retryClipVlm} />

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
            <div className="grid min-w-0 content-start gap-5">
              <ShortClipPlayer
                highlight={highlight}
                seekRequest={seekRequest}
                headerBadge={
                  highlight ? (
                    <ConfidenceBadgePopover
                      confidence={highlight.confidence}
                      rank={highlight.rank}
                      expansionMode={highlight.expansion_mode}
                      productConfidence={highlight.clip?.product?.product_confidence}
                      breakdown={highlight.clip?.confidence_breakdown}
                    />
                  ) : undefined
                }
              />

              {highlight?.clip && (
                <ClipReviewControls
                  clip={highlight.clip}
                  sessionId={session.session_id}
                  rank={highlight.rank}
                  selectedForZip={selectedClipIds.includes(highlight.clip.clip_id)}
                  onToggleSelectZip={toggleSelectClip}
                  onUpdateReview={updateClipReview}
                />
              )}

              <ClipVlmProductCard clip={highlight?.clip} onRetryVlm={retryClipVlm} />

              <HighlightExplanationCard clip={highlight?.clip} onSeek={handleSeek} />
            </div>

            <div className="grid min-w-0 content-start gap-5">
              <RankedHighlightsCard
                highlights={session.highlights}
                selectedHighlightId={highlight?.highlight_id}
                selectedClipIds={selectedClipIds}
                onSelect={id => {
                  setSelectedHighlightId(id);
                  const linkedSeed = session.highlights.find(item => item.highlight_id === id)?.source_seed_id;
                  if (linkedSeed) setSelectedSeedId(linkedSeed);
                }}
                onToggleSelectClip={toggleSelectClip}
                onExportSelected={() => setExportModal({ open: true, scope: 'selected' })}
              />

              <SeedListPanel
                seeds={session.seeds}
                highlights={session.highlights}
                selectedSeedId={activeSeedId}
                onSelectSeed={seedId => {
                  setSelectedSeedId(seedId);
                  const linkedHl = session.highlights.find(item => item.source_seed_id === seedId);
                  if (linkedHl) setSelectedHighlightId(linkedHl.highlight_id);
                }}
              />
            </div>
          </div>

          <ExportConfigModal
            open={exportModal.open}
            onClose={() => setExportModal(current => ({ ...current, open: false }))}
            scope={exportModal.scope}
            sessionId={session.session_id}
            clipIds={selectedClipIds}
            targetLabel={
              exportModal.scope === 'selected'
                ? `${selectedClipIds.length} selected short${selectedClipIds.length === 1 ? '' : 's'}`
                : session.unique_id
                  ? `@${session.unique_id} session`
                  : session.room_title || 'this session'
            }
          />
        </>
      )}
    </div>
  );
}
