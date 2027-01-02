import { lazy, Suspense, useCallback, useEffect, useState } from 'react';
import { Navigate, Route, Routes } from 'react-router-dom';
import { ChannelsPage } from './features/channels/ChannelsPage';
import { SessionDetailPage } from './features/clips/SessionDetailPage';
import { DownloadTray } from './features/exports/DownloadTray';
import { DownloadTrayProvider } from './features/exports/DownloadTrayContext';
import { LibraryPage } from './features/library/LibraryPage';
import { DataflowPage } from './features/operator/DataflowPage';
import { KafkaBrokersPage } from './features/operator/KafkaBrokersPage';
import { OperatorLogsPage } from './features/operator/OperatorLogsPage';
import { OperatorOverviewPage } from './features/operator/OperatorOverviewPage';
import { ServicesModelsPage } from './features/operator/ServicesModelsPage';
import { SessionTracePage } from './features/operator/SessionTracePage';
import { SessionsListPage } from './features/sessions/SessionsListPage';
import {
  useSessionStream,
  type ClipCutSseEvent,
  type ClipEnrichedSseEvent,
  type ClipReviewedSseEvent,
  type ExportSseEvent,
  type StreamChange,
} from './features/sessions/useSessionStream';
import { WorkspacePage } from './features/sessions/WorkspacePage';
import { ChunkedUploadDrawer } from './features/uploads/ChunkedUploadDrawer';
import { api } from './shared/api/client';
import { AppShell } from './shared/layout/AppShell';
import { DetailPageSkeleton } from './shared/ui/skeleton';

const TelemetryPage = lazy(async () => ({
  default: (await import('./features/telemetry/TelemetryPage')).TelemetryPage,
}));

export function App() {
  const [sessionListRevision, setSessionListRevision] = useState(0);
  const [channelListRevision, setChannelListRevision] = useState(0);
  const [exportEvents, setExportEvents] = useState<ExportSseEvent[]>([]);
  const [syncRevision, setSyncRevision] = useState(0);
  const [sessionRevisions, setSessionRevisions] = useState<Record<string, number>>({});
  const [clipCutEvents, setClipCutEvents] = useState<ClipCutSseEvent[]>([]);
  const [clipEnrichedEvents, setClipEnrichedEvents] = useState<ClipEnrichedSseEvent[]>([]);
  const [clipReviewedEvents, setClipReviewedEvents] = useState<ClipReviewedSseEvent[]>([]);
  const [apiStatus, setApiStatus] = useState('Checking API');
  const [uploadDrawerOpen, setUploadDrawerOpen] = useState(false);

  const onStreamChange = useCallback(
    ({
      sessionIds,
      reloadSessionIds,
      channelsChanged,
      globalSync,
      clipCutEvents: cuts,
      clipEnrichedEvents: enriched,
      exportEvents,
      clipReviewedEvents: reviewed,
    }: StreamChange) => {
      if (channelsChanged || globalSync) {
        setChannelListRevision(value => value + 1);
      }
      if (sessionIds.length || globalSync) {
        setSessionListRevision(value => value + 1);
      }
      if (exportEvents.length) {
        setExportEvents(exportEvents);
      }
      if (globalSync) {
        setSyncRevision(value => value + 1);
      }
      if (cuts.length) {
        setClipCutEvents(cuts);
      }
      if (enriched.length) {
        setClipEnrichedEvents(enriched);
      }
      if (reviewed.length) {
        setClipReviewedEvents(reviewed);
      }
      if (reloadSessionIds.length) {
        setSessionRevisions(current => {
          const next = { ...current };
          for (const sessionId of reloadSessionIds) {
            next[sessionId] = (next[sessionId] ?? 0) + 1;
          }
          return next;
        });
      }
    },
    [],
  );

  const connection = useSessionStream(onStreamChange);

  useEffect(() => {
    const controller = new AbortController();
    const probe = () =>
      void api
        .health(controller.signal)
        .then(health => {
          if (!controller.signal.aborted) {
            setApiStatus(health.status === 'ok' ? 'API healthy' : 'API degraded');
          }
        })
        .catch(() => {
          if (!controller.signal.aborted) setApiStatus('API unavailable');
        });
    probe();
    const interval = window.setInterval(probe, 30_000);
    return () => {
      controller.abort();
      window.clearInterval(interval);
    };
  }, []);

  const openUploadDrawer = useCallback(() => setUploadDrawerOpen(true), []);
  const closeUploadDrawer = useCallback(() => setUploadDrawerOpen(false), []);

  const telemetryElement = (
    <Suspense fallback={<DetailPageSkeleton label="Loading telemetry..." />}>
      <TelemetryPage />
    </Suspense>
  );

  return (
    <DownloadTrayProvider exportEvents={exportEvents}>
      <AppShell connection={connection} apiStatus={apiStatus} onOpenUploadDrawer={openUploadDrawer}>
        <Routes>
          <Route
            path="/"
            element={
              <WorkspacePage
                sessionRefreshVersion={sessionListRevision}
                channelRefreshVersion={channelListRevision}
                onOpenUploadDrawer={openUploadDrawer}
              />
            }
          />
          <Route path="/channels" element={<ChannelsPage channelRefreshVersion={channelListRevision} />} />
          <Route
            path="/sessions"
            element={
              <SessionsListPage
                sessionRefreshVersion={sessionListRevision}
                onOpenUploadDrawer={openUploadDrawer}
              />
            }
          />
          <Route
            path="/sessions/:sessionId"
            element={
              <SessionDetailPage
                sessionRevisions={sessionRevisions}
                syncRevision={syncRevision}
                clipCutEvents={clipCutEvents}
                clipEnrichedEvents={clipEnrichedEvents}
                clipReviewedEvents={clipReviewedEvents}
              />
            }
          />
          <Route path="/library" element={<LibraryPage />} />
          <Route path="/library/channels/:channelId" element={<LibraryPage />} />
          <Route path="/library/channels/:channelId/sessions/:sessionId" element={<LibraryPage />} />
          <Route path="/exports" element={<Navigate to="/library" replace />} />
          <Route path="/downloads" element={<Navigate to="/library" replace />} />
          <Route path="/telemetry" element={telemetryElement} />
          <Route path="/operator/telemetry" element={telemetryElement} />
          <Route path="/operator" element={<OperatorOverviewPage />} />
          <Route path="/operator/dataflow" element={<DataflowPage />} />
          <Route path="/operator/trace" element={<SessionTracePage />} />
          <Route path="/operator/sessions/:sessionId/trace" element={<SessionTracePage />} />
          <Route path="/operator/kafka" element={<KafkaBrokersPage />} />
          <Route path="/operator/services" element={<ServicesModelsPage />} />
          <Route path="/operator/logs" element={<OperatorLogsPage />} />
          <Route path="*" element={<h1>Page not found</h1>} />
        </Routes>

        <ChunkedUploadDrawer
          open={uploadDrawerOpen}
          onClose={closeUploadDrawer}
          onUploaded={() => setSessionListRevision(value => value + 1)}
        />
        <DownloadTray />
      </AppShell>
    </DownloadTrayProvider>
  );
}
