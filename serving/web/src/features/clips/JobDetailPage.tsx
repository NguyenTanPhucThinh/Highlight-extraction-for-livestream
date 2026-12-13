import { ArrowLeft } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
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

export function JobDetailPage({ streamRevision = 0 }: { streamRevision?: number }) {
  const { jobId } = useParams();
  return jobId ? <JobDetailView key={jobId} jobId={jobId} streamRevision={streamRevision} /> : <h1>Recording not found</h1>;
}

function JobDetailView({ jobId, streamRevision }: { jobId: string; streamRevision: number }) {
  const [job, setJob] = useState<JobDetail>();
  const [error, setError] = useState('');
  const [selected, setSelected] = useState<string>();
  const [revision, setRevision] = useState(0);
  const refresh = useCallback(() => setRevision(value => value + 1), []);
  useEffect(() => {
    const controller = new AbortController();
    api.job(jobId, controller.signal).then(result => {
      if (!controller.signal.aborted) { setJob(result); setError(''); }
    }).catch(reason => { if (!controller.signal.aborted) setError(errorMessage(reason)); });
    return () => controller.abort();
  }, [jobId, revision, streamRevision]);

  const highlight = job?.highlights.find(item => item.highlight_id === selected)
    ?? job?.highlights.find(item => item.clip !== null) ?? job?.highlights[0];
  return <div className="page-stack">
    <Button asChild variant="ghost" className="justify-self-start"><Link to="/"><ArrowLeft size={16} />Back to workspace</Link></Button>
    {error && <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">{error} <Button variant="outline" onClick={refresh}>Retry</Button></p>}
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
