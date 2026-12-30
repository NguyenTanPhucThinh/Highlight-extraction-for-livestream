import { lazy, Suspense, useCallback, useEffect, useState } from 'react';
import { Navigate, Route, Routes } from 'react-router-dom';
import { ChannelsPage } from './features/channels/ChannelsPage';
import { SessionDetailPage } from './features/clips/SessionDetailPage';
import { OperatorPlaceholderPage } from './features/operator/OperatorPlaceholderPage';
import { SessionsListPage } from './features/sessions/SessionsListPage';
import {
  useSessionStream,
  type ClipCutSseEvent,
  type ClipEnrichedSseEvent,
  type StreamChange,
} from './features/sessions/useSessionStream';
import { WorkspacePage } from './features/sessions/WorkspacePage';
import { ChunkedUploadDrawer } from './features/uploads/ChunkedUploadDrawer';
import { api } from './shared/api/client';
import { AppShell } from './shared/layout/AppShell';
import { Card } from './shared/ui/card';

const TelemetryPage = lazy(async () => ({
  default: (await import('./features/telemetry/TelemetryPage')).TelemetryPage,
}));

function StageTwoPlaceholder({
  title,
  description,
}: {
  title: string;
  description: string;
}) {
  return (
    <div className="page-stack">
      <div className="page-heading">
        <p className="eyebrow">Livestream Extraction</p>
        <h1>{title}</h1>
        <p className="mt-1 text-sm text-muted">{description}</p>
      </div>
      <Card>
        <p className="text-sm text-muted">
          This workspace view will be activated in Stage 2 alongside full library drill-down and export management.
        </p>
      </Card>
    </div>
  );
}

export function App() {
  const [sessionListRevision, setSessionListRevision] = useState(0);
  const [channelListRevision, setChannelListRevision] = useState(0);
  const [syncRevision, setSyncRevision] = useState(0);
  const [sessionRevisions, setSessionRevisions] = useState<Record<string, number>>({});
  const [clipCutEvents, setClipCutEvents] = useState<ClipCutSseEvent[]>([]);
  const [clipEnrichedEvents, setClipEnrichedEvents] = useState<ClipEnrichedSseEvent[]>([]);
  const [apiStatus, setApiStatus] = useState('Checking API');
  const [uploadDrawerOpen, setUploadDrawerOpen] = useState(false);

  const onStreamChange = useCallback(
    ({ sessionIds, channelsChanged, globalSync, clipCutEvents: cuts, clipEnrichedEvents: enriched }: StreamChange) => {
      if (channelsChanged || globalSync) {
        setChannelListRevision(value => value + 1);
      }
      if (sessionIds.length || globalSync) {
        setSessionListRevision(value => value + 1);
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
      const nonEnrichedSessions = sessionIds.filter(
        id => !enriched.some(item => item.session_id === id) || cuts.some(item => item.session_id === id),
      );
      if (nonEnrichedSessions.length) {
        setSessionRevisions(current => {
          const next = { ...current };
          for (const sessionId of nonEnrichedSessions) {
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
    <Suspense fallback={<p role="status">Loading telemetry...</p>}>
      <TelemetryPage />
    </Suspense>
  );

  return (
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
            />
          }
        />
        <Route
          path="/library"
          element={
            <StageTwoPlaceholder
              title="Shorts Library"
              description="Browse extracted shorts across channels, sessions, and filters."
            />
          }
        />
        <Route
          path="/exports"
          element={
            <StageTwoPlaceholder
              title="Downloads & Exports"
              description="Monitor async multi-clip zip archive builds and download ready bundles."
            />
          }
        />
        <Route path="/downloads" element={<Navigate to="/exports" replace />} />
        <Route path="/telemetry" element={telemetryElement} />
        <Route path="/operator/telemetry" element={telemetryElement} />
        <Route
          path="/operator"
          element={
            <OperatorPlaceholderPage
              title="Operator Overview"
              scope="Global worker health, Kafka consumer lag, DLQ alerts, and fixture replay tools."
            />
          }
        />
        <Route
          path="/operator/dataflow"
          element={
            <OperatorPlaceholderPage
              title="Data Flow DAG"
              scope="Live pipeline topology from collector through STT, encoder, Spark, cutter, and async VLM."
            />
          }
        />
        <Route
          path="/operator/trace"
          element={
            <OperatorPlaceholderPage
              title="Session Trace"
              scope="Per-entity wait and processing latency waterfalls across pipeline stages."
            />
          }
        />
        <Route
          path="/operator/sessions/:sessionId/trace"
          element={
            <OperatorPlaceholderPage
              title="Session Trace Waterfall"
              scope="Entity-level execution spans, retries, and failure details for the selected session."
            />
          }
        />
        <Route
          path="/operator/kafka"
          element={
            <OperatorPlaceholderPage
              title="Brokers & Queues"
              scope="7-topic partition offsets, consumer group lag, Spark checkpoint attribution, and DLQ inspection."
            />
          }
        />
        <Route
          path="/operator/services"
          element={
            <OperatorPlaceholderPage
              title="Services & Models"
              scope="Service readiness, loaded model versions, worker concurrency, and recent errors."
            />
          }
        />
        <Route
          path="/operator/logs"
          element={
            <OperatorPlaceholderPage
              title="Logs & Alerts"
              scope="Structured pipeline error stream, DLQ alerts, and targeted recovery retries."
            />
          }
        />
        <Route path="*" element={<h1>Page not found</h1>} />
      </Routes>

      <ChunkedUploadDrawer
        open={uploadDrawerOpen}
        onClose={closeUploadDrawer}
        onUploaded={() => setSessionListRevision(value => value + 1)}
      />
    </AppShell>
  );
}
