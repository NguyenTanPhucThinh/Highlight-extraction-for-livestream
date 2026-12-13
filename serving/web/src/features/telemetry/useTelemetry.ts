import { useEffect, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { Health, Telemetry } from '../../shared/api/types';

export function useTelemetry(windowMinutes: number, autoRefresh: boolean, revision: number) {
  const [summary, setSummary] = useState<Telemetry>();
  const [health, setHealth] = useState<Health>();
  const [summaryError, setSummaryError] = useState('');
  const [healthError, setHealthError] = useState('');
  useEffect(() => {
    const controller = new AbortController();
    let pending = false;
    async function load() {
      if (pending) return;
      pending = true;
      await Promise.all([
        api.telemetry(windowMinutes, controller.signal).then(result => {
          if (!controller.signal.aborted) { setSummary(result); setSummaryError(''); }
        }).catch(error => { if (!controller.signal.aborted) setSummaryError(errorMessage(error)); }),
        api.health(controller.signal).then(result => {
          if (!controller.signal.aborted) { setHealth(result); setHealthError(''); }
        }).catch(error => { if (!controller.signal.aborted) setHealthError(errorMessage(error)); }),
      ]);
      pending = false;
    }
    void load();
    const timer = autoRefresh ? window.setInterval(load, 5000) : undefined;
    return () => { controller.abort(); window.clearInterval(timer); };
  }, [windowMinutes, autoRefresh, revision]);
  return { summary: summary?.window_minutes === windowMinutes ? summary : undefined, health, summaryError, healthError };
}
