import { lazy, Suspense, useCallback, useEffect, useState } from 'react';
import { Route, Routes } from 'react-router-dom';
import { JobDetailPage } from './features/clips/JobDetailPage';
import { WorkspacePage } from './features/jobs/WorkspacePage';
import { useJobStream, type StreamChange } from './features/jobs/useJobStream';
import { useParallelUpload } from './features/uploads/useParallelUpload';
import { AppShell } from './shared/layout/AppShell';
import { api } from './shared/api/client';

const TelemetryPage = lazy(async () => ({ default: (await import('./features/telemetry/TelemetryPage')).TelemetryPage }));

export function App() {
  const [uploadRevision, setUploadRevision] = useState(0);
  const [listRevision, setListRevision] = useState(0);
  const [syncRevision, setSyncRevision] = useState(0);
  const [jobRevisions, setJobRevisions] = useState<Record<string, number>>({});
  const [apiStatus, setApiStatus] = useState('Checking API');
  const onUploaded = useCallback(() => setUploadRevision(value => value + 1), []);
  const onStreamChange = useCallback(({ jobIds, globalSync }: StreamChange) => {
    setListRevision(value => value + 1);
    if (globalSync) setSyncRevision(value => value + 1);
    if (!jobIds.length) return;
    setJobRevisions(current => {
      const next = { ...current };
      for (const jobId of jobIds) next[jobId] = (next[jobId] ?? 0) + 1;
      return next;
    });
  }, []);
  const connection = useJobStream(onStreamChange);
  const uploads = useParallelUpload(onUploaded);
  useEffect(() => {
    const controller = new AbortController();
    const probe = () => void api.health(controller.signal).then(health => {
      if (!controller.signal.aborted) setApiStatus(health.status === 'ok' ? 'API healthy' : 'API degraded');
    }).catch(() => { if (!controller.signal.aborted) setApiStatus('API unavailable'); });
    probe();
    const interval = window.setInterval(probe, 30_000);
    return () => { controller.abort(); window.clearInterval(interval); };
  }, []);
  return <AppShell connection={connection} apiStatus={apiStatus}><Routes>
    <Route path="/" element={<WorkspacePage uploads={uploads} refreshVersion={uploadRevision + listRevision} />} />
    <Route path="/jobs/:jobId" element={<JobDetailPage jobRevisions={jobRevisions} syncRevision={syncRevision} />} />
    <Route path="/telemetry" element={<Suspense fallback={<p role="status">Loading telemetry…</p>}><TelemetryPage /></Suspense>} />
    <Route path="*" element={<h1>Page not found</h1>} />
  </Routes></AppShell>;
}
