import { ArrowUpRight, Trash2 } from 'lucide-react';
import { Link } from 'react-router-dom';
import type { JobSummary } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { Progress } from '../../shared/ui/progress';

export function JobQueueTable({ jobs, pending, deleting, onDelete }: {
  jobs: JobSummary[]; pending: boolean; deleting: string | null; onDelete: (job: JobSummary) => void;
}) {
  const terminalStatuses = new Set(['READY', 'FAILED']);
  return <Card className="space-y-3">
    <h2>Live jobs queue</h2>
    <table aria-label="Live jobs queue" data-testid="job-queue-table" className="block w-full text-left text-sm lg:table lg:table-fixed">
      <thead className="sr-only lg:not-sr-only"><tr className="border-b border-line text-xs text-muted">
        {['Recording', 'Status', 'Chunks', 'Clips', 'Created', 'Actions'].map((label, index) => <th key={label} scope="col" className={`py-2 ${index === 0 ? 'w-[30%]' : ''}`}>{label}</th>)}
      </tr></thead>
      <tbody className="block lg:table-row-group">
        {jobs.map(job => <tr key={job.job_id} className="grid grid-cols-2 gap-x-4 gap-y-2 border-b border-line py-3 last:border-b-0 lg:table-row lg:py-0">
          <th scope="row" className="col-span-2 min-w-0 text-left font-medium [overflow-wrap:anywhere] lg:py-3 lg:pr-3">
            <Link className="underline-offset-4 hover:underline" to={`/jobs/${job.job_id}`}>{job.source_filename}</Link>
          </th>
          <td className="lg:py-3"><Badge status={job.status} /></td>
          <td className="space-y-1 lg:py-3 lg:pr-4"><span className="numeric text-xs"><span className="text-muted lg:sr-only">Chunks </span>{job.processed_chunks}/{job.total_chunks}</span>
            <Progress aria-label={`Chunks for ${job.source_filename}`} value={job.total_chunks ? 100 * job.processed_chunks / job.total_chunks : 0} /></td>
          <td className="numeric text-xs lg:py-3"><span className="text-muted lg:sr-only">Clips </span>{job.clip_count}</td>
          <td className="numeric text-xs text-muted lg:py-3">{dateLabel(job.created_at)}</td>
          <td className="col-span-2 flex justify-end gap-1 lg:table-cell lg:py-3">
            <Button asChild variant="ghost" className="min-w-11 px-2"><Link aria-label={`Open ${job.source_filename}`} to={`/jobs/${job.job_id}`}><ArrowUpRight size={17} /></Link></Button>
            <Button variant="danger" className="min-w-11 px-2" aria-label="Delete job" data-testid="delete-job-btn"
              title={terminalStatuses.has(job.status) ? `Delete ${job.source_filename}` : 'Available once the job reaches READY or FAILED'}
              disabled={deleting !== null || !terminalStatuses.has(job.status)} onClick={() => onDelete(job)}><Trash2 size={17} /></Button>
          </td>
        </tr>)}
      </tbody>
    </table>
    {!jobs.length && <p className="rounded-lg bg-canvas p-5 text-center text-sm text-muted">{pending ? 'Loading jobs…' : 'No jobs to display. Uploaded recordings appear here.'}</p>}
  </Card>;
}
