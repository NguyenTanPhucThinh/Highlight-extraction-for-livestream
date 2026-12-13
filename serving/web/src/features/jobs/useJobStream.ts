import { useEffect, useState } from 'react';
import { apiUrl } from '../../shared/api/client';

const events = ['job.progress', 'job.clips_updated', 'job.completed', 'job.failed'];

export function useJobStream(onChange: (jobIds: string[]) => void) {
  const [connection, setConnection] = useState<'connecting' | 'live' | 'polling'>('connecting');
  useEffect(() => {
    const source = new EventSource(apiUrl('/api/v1/jobs/stream'));
    let pending: number | undefined;
    let polling: number | undefined;
    const queued = new Set<string>();
    function refresh(jobId?: string) {
      if (jobId) queued.add(jobId);
      if (pending !== undefined) return;
      pending = window.setTimeout(() => {
        pending = undefined;
        onChange([...queued]);
        queued.clear();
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
