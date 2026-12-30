import { Download, Film, RefreshCw, Trash2 } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type { ExportJobSummary, ExportScope, ExportStatus } from '../../shared/api/types';
import { byteLabel, dateLabel, expiryCountdown } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { Progress } from '../../shared/ui/progress';

function scopeLabel(scope: ExportScope): string {
  switch (scope) {
    case 'selected':
      return 'Selected shorts';
    case 'session':
      return 'Full session';
    case 'channel':
      return 'Channel archive';
  }
}

function statusLabel(status: ExportStatus): string {
  switch (status) {
    case 'PENDING':
      return 'Queued';
    case 'BUILDING':
      return 'Building ZIP';
    case 'READY':
      return 'Ready';
    case 'FAILED':
      return 'Failed';
    case 'EXPIRED':
      return 'Expired';
  }
}

export function ExportsPage({ exportRefreshVersion = 0 }: { exportRefreshVersion?: number }) {
  const [jobs, setJobs] = useState<ExportJobSummary[]>([]);
  const [pending, setPending] = useState(true);
  const [error, setError] = useState('');
  const [busyId, setBusyId] = useState<string | null>(null);
  const [manualTick, setManualTick] = useState(0);

  const loadJobs = useCallback(async (signal?: AbortSignal) => {
    try {
      const result = await api.listExportJobs(undefined, signal);
      if (!signal?.aborted) {
        setJobs(result);
        setError('');
      }
    } catch (reason) {
      if (!signal?.aborted) setError(errorMessage(reason));
    } finally {
      if (!signal?.aborted) setPending(false);
    }
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    void loadJobs(controller.signal);
    return () => controller.abort();
  }, [exportRefreshVersion, manualTick, loadJobs]);

  const hasActiveJob = jobs.some(job => job.status === 'PENDING' || job.status === 'BUILDING');

  useEffect(() => {
    if (!hasActiveJob) return;
    const timer = window.setInterval(() => {
      void loadJobs();
    }, 5000);
    return () => window.clearInterval(timer);
  }, [hasActiveJob, loadJobs]);

  async function handleDelete(jobId: string) {
    setBusyId(jobId);
    setError('');
    try {
      await api.deleteExportJob(jobId);
      setJobs(current => current.filter(item => item.job_id !== jobId));
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusyId(null);
    }
  }

  return (
    <div className="page-stack">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="page-heading">
          <p className="eyebrow">Livestream Extraction</p>
          <h1>Downloads & Exports</h1>
          <p className="mt-1 text-sm text-muted">
            Track multi-clip ZIP archives and download finished highlight bundles.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Button type="button" variant="outline" onClick={() => setManualTick(value => value + 1)}>
            <RefreshCw size={15} aria-hidden="true" />
            Refresh
          </Button>
          <Button asChild>
            <Link to="/library">
              <Film size={15} aria-hidden="true" />
              Browse Shorts Library
            </Link>
          </Button>
        </div>
      </div>

      {error && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error}
        </p>
      )}

      <Card data-testid="exports-list" role="region" aria-label="Downloads and exports" className="space-y-4">
        {pending && jobs.length === 0 ? (
          <p role="status" className="text-sm text-muted">
            Loading export jobs...
          </p>
        ) : jobs.length === 0 ? (
          <div className="rounded-lg bg-canvas p-6 text-center text-sm text-muted">
            No ZIP exports yet. Select shorts in a session or the Shorts Library to build your first archive.
          </div>
        ) : (
          <ul className="space-y-3">
            {jobs.map(job => {
              const pct =
                job.total_clips > 0
                  ? Math.min(100, Math.round((job.processed_clips / job.total_clips) * 100))
                  : job.status === 'READY'
                    ? 100
                    : 0;

              return (
                <li
                  key={job.job_id}
                  data-testid="export-job-card"
                  className="space-y-3 rounded-xl border border-line bg-canvas/40 p-4"
                >
                  <div className="flex flex-wrap items-start justify-between gap-3">
                    <div className="min-w-0 space-y-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="text-base font-semibold text-ink">{scopeLabel(job.scope)}</span>
                        <Badge status={job.status} label={statusLabel(job.status)} />
                        <span className="numeric text-xs text-muted" title={job.job_id}>
                          ID: {job.job_id.slice(0, 8)}
                        </span>
                      </div>
                      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted">
                        <span>Created {dateLabel(job.created_at)}</span>
                        <span className="numeric">
                          Size: {job.file_size_bytes != null ? byteLabel(job.file_size_bytes) : 'Calculating...'}
                        </span>
                        <span>{expiryCountdown(job.expires_at)}</span>
                      </div>
                    </div>

                    <div className="flex flex-wrap items-center gap-2">
                      {job.status === 'READY' && (
                        <Button asChild>
                          <a href={api.getExportDownloadUrl(job.job_id)} download>
                            <Download size={15} aria-hidden="true" />
                            Download ZIP
                          </a>
                        </Button>
                      )}
                      <Button
                        type="button"
                        variant="danger"
                        disabled={busyId === job.job_id}
                        aria-label={`Delete export ${job.job_id}`}
                        onClick={() => void handleDelete(job.job_id)}
                      >
                        <Trash2 size={15} aria-hidden="true" />
                        Delete
                      </Button>
                    </div>
                  </div>

                  <div className="space-y-1.5">
                    <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted">
                      <span className="numeric">
                        {job.processed_clips} / {job.total_clips} shorts packaged
                      </span>
                      <div className="flex flex-wrap gap-1.5">
                        {job.include_thumbnails && (
                          <span className="rounded-full border border-line bg-surface px-2 py-0.5 text-[11px] font-medium text-ink">
                            With thumbnails
                          </span>
                        )}
                        {job.include_rejected && (
                          <span className="rounded-full border border-line bg-surface px-2 py-0.5 text-[11px] font-medium text-amber-900">
                            Includes rejected
                          </span>
                        )}
                      </div>
                    </div>
                    <Progress value={pct} aria-label={`Export progress for ${scopeLabel(job.scope)}`} />
                  </div>

                  {job.status === 'FAILED' && (
                    <details className="rounded-lg border border-red-200 bg-red-50 p-3 text-xs text-red-900">
                      <summary className="cursor-pointer font-semibold">View error details</summary>
                      <p className="mt-2 [overflow-wrap:anywhere]">
                        {job.error_message || 'The export archive could not be built.'}
                      </p>
                    </details>
                  )}
                </li>
              );
            })}
          </ul>
        )}
      </Card>
    </div>
  );
}
