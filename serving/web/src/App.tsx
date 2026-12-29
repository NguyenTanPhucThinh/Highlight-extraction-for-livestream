import { lazy, Suspense, useCallback, useEffect, useState } from 'react';
import { Route, Routes } from 'react-router-dom';
import { SessionDetailPage } from './features/clips/SessionDetailPage';
import {
  useSessionStream,
  type ClipCutSseEvent,
  type ClipEnrichedSseEvent,
  type StreamChange,
} from './features/sessions/useSessionStream';
import { WorkspacePage } from './features/sessions/WorkspacePage';
import { api } from './shared/api/client';
import { AppShell } from './shared/layout/AppShell';

const TelemetryPage = lazy(async () => ({
  default: (await import('./features/telemetry/TelemetryPage')).TelemetryPage,
}));

export function App() {
  const [sessionListRevision, setSessionListRevision] = useState(0);
  const [channelListRevision, setChannelListRevision] = useState(0);
  const [syncRevision, setSyncRevision] = useState(0);
  const [sessionRevisions, setSessionRevisions] = useState<Record<string, number>>({});
  const [clipCutEvents, setClipCutEvents] = useState<ClipCutSseEvent[]>([]);
  const [clipEnrichedEvents, setClipEnrichedEvents] = useState<ClipEnrichedSseEvent[]>([]);
  const [apiStatus, setApiStatus] = useState('Checking API');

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

  return (
    <AppShell connection={connection} apiStatus={apiStatus}>
      <Routes>
        <Route
          path="/"
          element={
            <WorkspacePage
              sessionRefreshVersion={sessionListRevision}
              channelRefreshVersion={channelListRevision}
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
          path="/telemetry"
          element={
            <Suspense fallback={<p role="status">Loading telemetry…</p>}>
              <TelemetryPage />
            </Suspense>
          }
        />
        <Route path="*" element={<h1>Page not found</h1>} />
      </Routes>
    </AppShell>
  );
}
