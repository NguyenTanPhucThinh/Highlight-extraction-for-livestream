import { useEffect, useState } from 'react';
import { apiUrl } from '../../shared/api/client';

const events = ['job.progress', 'job.clips_updated', 'job.completed', 'job.failed', 'job.resync'];

export interface StreamChange {
  jobIds: string[];
  globalSync: boolean;
}

export function useJobStream(onChange: (change: StreamChange) => void) {
  const [connection, setConnection] = useState<'connecting' | 'live' | 'polling'>('connecting');
  useEffect(() => {
    const source = new EventSource(apiUrl('/api/v1/jobs/stream'));
    let pending: number | undefined;
    let polling: number | undefined;
    const queued = new Set<string>();
    let globalSync = false;
    function refresh(jobId?: string) {
      if (jobId) queued.add(jobId);
      else globalSync = true;
      if (pending !== undefined) return;
      pending = window.setTimeout(() => {
        pending = undefined;
        const change: StreamChange = { jobIds: [...queued], globalSync };
        queued.clear();
        globalSync = false;
        onChange(change);
      }, 100);
    }
    function onEvent(event: Event) {
      if (event instanceof MessageEvent) {
        try {
          const jobId: unknown = JSON.parse(event.data)?.job_id;
          if (typeof jobId === 'string') { refresh(jobId); return; }
        } catch { return; }
      }
      refresh();
    }
    source.onopen = () => {
      setConnection('live');
      window.clearInterval(polling);
      polling = undefined;
      refresh();
    };
    source.onerror = () => {
      setConnection('polling');
      if (polling === undefined) {
        refresh();
        polling = window.setInterval(refresh, 5000);
      }
    };
    for (const event of events) source.addEventListener(event, onEvent);
    return () => { source.close(); window.clearTimeout(pending); window.clearInterval(polling); };
  }, [onChange]);
  return connection;
}
