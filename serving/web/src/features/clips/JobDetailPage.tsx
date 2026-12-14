import { ArrowLeft } from 'lucide-react';
import { useCallback, useEffect, useRef, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type { JobDetail } from '../../shared/api/types';
import { byteLabel, dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { HighlightListCard } from './HighlightListCard';
import { HighlightTimelineBar } from './HighlightTimelineBar';
import { ShortClipPlayer } from './ShortClipPlayer';
import { TranscriptDrawer } from './TranscriptDrawer';

export function JobDetailPage({ jobRevisions = {}, syncRevision = 0 }: {
  jobRevisions?: Record<string, number>; syncRevision?: number;
}) {
  const { jobId } = useParams();
  return jobId
    ? <JobDetailView key={jobId} jobId={jobId} revision={syncRevision + (jobRevisions[jobId] ?? 0)} />
    : <h1>Recording not found</h1>;
}

function useJobDetail(jobId: string, revision: number) {
  const [job, setJob] = useState<JobDetail>();
  const [error, setError] = useState('');
  const [retry, setRetry] = useState(0);
  const controllerRef = useRef<AbortController | null>(null);
  const inFlightRef = useRef(false);
  const queuedRef = useRef(false);

  const load = useCallback(async () => {
    if (inFlightRef.current) { queuedRef.current = true; return; }
    const controller = controllerRef.current;
    if (!controller || controller.signal.aborted) return;
    inFlightRef.current = true;
    try {
      do {
        queuedRef.current = false;
        try {
          const result = await api.job(jobId, controller.signal);
          if (!controller.signal.aborted) { setJob(result); setError(''); }
        } catch (reason) {
          if (!controller.signal.aborted) setError(errorMessage(reason));
        }
      } while (queuedRef.current && !controller.signal.aborted);
    } finally {
      inFlightRef.current = false;
    }
  }, [jobId]);

  useEffect(() => {
    const controller = new AbortController();
    controllerRef.current = controller;
    inFlightRef.current = false;
    queuedRef.current = false;
    return () => {
      controller.abort();
      controllerRef.current = null;
      inFlightRef.current = false;
      queuedRef.current = false;
    };
  }, [jobId]);

  useEffect(() => { void load(); }, [revision, retry, load]);

  return { job, error, reload: useCallback(() => setRetry(value => value + 1), []) };
}

function JobDetailView({ jobId, revision }: { jobId: string; revision: number }) {
  const { job, error, reload } = useJobDetail(jobId, revision);
  const [selected, setSelected] = useState<string>();

  const highlight = job?.highlights.find(item => item.highlight_id === selected)
    ?? job?.highlights.find(item => item.clip !== null) ?? job?.highlights[0];
  return <div className="page-stack" data-testid="job-detail-view" data-revision={revision}>
    <Button asChild variant="ghost" className="justify-self-start"><Link to="/"><ArrowLeft size={16} />Back to workspace</Link></Button>
    {error && <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">{error} <Button variant="outline" onClick={reload}>Retry</Button></p>}
    {!job ? !error && <p role="status">Loading recording…</p> : <>
      <div className="page-heading">
        <p className="eyebrow">Recording details</p><h1 className="[overflow-wrap:anywhere]">{job.source_filename}</h1>
        <div className="mt-2 flex flex-wrap items-center gap-x-3 gap-y-2 text-sm text-muted">
          <Badge status={job.status} /><span>{job.highlights_finalized ? 'Final ranking' : 'Provisional ranking'}</span>
          <span className="numeric">{job.processed_chunks}/{job.total_chunks} chunks</span><span>{byteLabel(job.file_size_bytes)}</span>
          <time dateTime={job.created_at}>{dateLabel(job.created_at)}</time>
        </div>
        {job.error_message && <p className="mt-2 text-sm text-red-700">{job.error_message}</p>}
      </div>
      <HighlightTimelineBar highlights={job.highlights} duration={job.duration_sec} selected={highlight?.highlight_id} onSelect={setSelected} />
      <div className="grid min-w-0 gap-5 lg:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]">
        <ShortClipPlayer highlight={highlight} />
        <HighlightListCard highlights={job.highlights} selected={highlight?.highlight_id} onSelect={setSelected} />
      </div>
      <TranscriptDrawer segments={job.transcript_segments} highlight={highlight} />
    </>}
  </div>;
}
