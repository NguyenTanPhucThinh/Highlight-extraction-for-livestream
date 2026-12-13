import { useCallback, useEffect, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { JobSummary, Telemetry } from '../../shared/api/types';
import { BatchUploadDropzone } from '../uploads/BatchUploadDropzone';
import type { useParallelUpload } from '../uploads/useParallelUpload';
import { JobQueueTable } from './JobQueueTable';
import { PipelineSummaryStrip } from './PipelineSummaryStrip';

export function WorkspacePage({ uploads, refreshVersion }: { uploads: ReturnType<typeof useParallelUpload>; refreshVersion: number }) {
  const [jobs, setJobs] = useState<JobSummary[]>([]);
  const [telemetry, setTelemetry] = useState<Telemetry | null>(null);
  const [pending, setPending] = useState(true);
  const [error, setError] = useState('');
  const [deleteError, setDeleteError] = useState('');
  const [deleting, setDeleting] = useState<string | null>(null);
  const [revision, setRevision] = useState(0);
  const refresh = useCallback(() => setRevision(value => value + 1), []);
  useEffect(() => {
    const controller = new AbortController();
    api.jobs(controller.signal).then(result => {
      if (!controller.signal.aborted) { setJobs(result); setError(''); }
    }).catch(reason => {
      if (!controller.signal.aborted) setError(errorMessage(reason));
    }).finally(() => { if (!controller.signal.aborted) setPending(false); });
    return () => controller.abort();
  }, [revision, refreshVersion]);
  useEffect(() => {
    const controller = new AbortController();
    const load = () => api.telemetry(60, controller.signal).then(setTelemetry).catch(() => {});
    void load();
    const timer = window.setInterval(load, 15_000);
    return () => { controller.abort(); window.clearInterval(timer); };
  }, []);

  async function remove(job: JobSummary) {
    if (!window.confirm(`Delete ${job.source_filename} and its clips? This cannot be undone.`)) return;
    setDeleting(job.job_id);
    setDeleteError('');
    try {
      await api.deleteJob(job.job_id);
      setJobs(current => current.filter(item => item.job_id !== job.job_id));
      refresh();
    } catch (reason) { setDeleteError(errorMessage(reason)); }
    finally { setDeleting(null); }
  }

  return <div className="page-stack">
    <div className="page-heading"><p className="eyebrow">Operations</p><h1>Livestream workspace</h1>
      <p className="mt-1 text-sm text-muted">Upload MP4 recordings and follow each job as highlights are cut.</p></div>
    <PipelineSummaryStrip jobs={jobs} telemetry={telemetry} />
    <BatchUploadDropzone {...uploads} />
    {(error || deleteError) && <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">{error || deleteError}</p>}
    <JobQueueTable jobs={jobs} pending={pending} deleting={deleting} onDelete={job => void remove(job)} />
  </div>;
}
