import type { JobStatus } from '../api/types';
import { cn } from '../lib/utils';

export function Badge({ status }: { status: JobStatus | 'ok' | 'error' }) {
  const palette = status === 'READY' || status === 'ok' ? 'bg-green-50 text-green-800'
    : status === 'FAILED' || status === 'error' ? 'bg-red-50 text-red-800'
      : status === 'UPLOADED' ? 'bg-blue-50 text-blue-800' : 'bg-amber-50 text-amber-800';
  return <span className={cn('inline-flex items-center gap-1.5 rounded-full px-2 py-1 text-xs font-semibold capitalize', palette)}>
    <span className="size-1.5 rounded-full bg-current" />{status.toLowerCase()}
  </span>;
}
