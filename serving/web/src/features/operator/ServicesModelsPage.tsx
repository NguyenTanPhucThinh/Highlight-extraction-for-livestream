import { Cpu, RefreshCw, Server } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { Health, OperatorServicesResponse } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { CardGridSkeleton } from '../../shared/ui/skeleton';
import { formatMs, formatSafeValue } from './operatorUtils';

export function ServicesModelsPage() {
  const [servicesData, setServicesData] = useState<OperatorServicesResponse>();
  const [health, setHealth] = useState<Health>();
  const [error, setError] = useState('');
  const [loading, setLoading] = useState(true);
  const [revision, setRevision] = useState(0);

  const load = useCallback((signal?: AbortSignal) => {
    setLoading(true);
    setError('');
    void Promise.all([api.getOperatorServices(signal), api.health(signal)])
      .then(([svcRes, healthRes]) => {
        if (signal?.aborted) return;
        setServicesData(svcRes);
        setHealth(healthRes);
        setLoading(false);
      })
      .catch(err => {
        if (signal?.aborted || err?.name === 'AbortError') return;
        setError(errorMessage(err));
        setLoading(false);
      });
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    load(controller.signal);
    return () => controller.abort();
  }, [load, revision]);

  const vlmService = servicesData?.services.find(s => s.service_name === 'vlm-worker');
  const modelService = servicesData?.services.find(s => s.service_name === 'model-service');
  const sparkService = servicesData?.services.find(s => s.service_name === 'spark');

  const modelRows = [
    {
      component: 'encoder',
      label: 'Multimodal Feature Encoder (SigLIP)',
      version: health?.dependencies.encoder?.model_version || modelService?.model_version || 'unavailable',
      mode: health?.dependencies.encoder?.mode || modelService?.deployment_mode || 'unknown',
      status: health?.dependencies.encoder?.status || modelService?.status || 'idle',
      latencyMs: health?.dependencies.encoder?.latency_ms ?? modelService?.latency_ms ?? null,
    },
    {
      component: 'model2',
      label: 'Model2 5s Highlight Detector',
      version: health?.dependencies.model2?.model_version || sparkService?.model_version || 'unavailable',
      mode: health?.dependencies.model2?.mode || sparkService?.deployment_mode || 'unknown',
      status: health?.dependencies.model2?.status || sparkService?.status || 'idle',
      latencyMs: health?.dependencies.model2?.latency_ms ?? sparkService?.latency_ms ?? null,
    },
    {
      component: 'expansion',
      label: 'Clip Boundary Expansion Head',
      version:
        health?.dependencies.expansion?.model_version ||
        String(sparkService?.config_summary?.expansion_head ?? 'expansion_head'),
      mode: health?.dependencies.expansion?.mode || sparkService?.deployment_mode || 'unknown',
      status: health?.dependencies.expansion?.status || sparkService?.status || 'idle',
      latencyMs: health?.dependencies.expansion?.latency_ms ?? null,
    },
    {
      component: 'vlm_worker',
      label: 'Async VLM Product & Explanation Worker',
      version: vlmService?.model_version || 'unavailable',
      mode: String(vlmService?.config_summary?.vlm_provider ?? vlmService?.deployment_mode ?? 'unknown'),
      status: vlmService?.status || 'idle',
      latencyMs: vlmService?.latency_ms ?? null,
    },
  ] as const;

  return (
    <div className="page-stack" data-testid="operator-services-page">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="page-heading border-l-operator">
          <p className="eyebrow text-operator">System Operations</p>
          <h1>Services & Models</h1>
          <p className="mt-1 text-sm text-muted">
            Health status, queue depth, loaded model versions, and non-secret runtime configuration across all 7 services.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          {servicesData && (
            <span className="text-xs text-muted">
              Updated <time dateTime={servicesData.generated_at}>{dateLabel(servicesData.generated_at)}</time>
            </span>
          )}
          <Button type="button" variant="outline" onClick={() => setRevision(v => v + 1)}>
            <RefreshCw size={15} aria-hidden="true" />
            Refresh
          </Button>
        </div>
      </div>

      {error && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error}
        </p>
      )}

      {loading && !servicesData ? (
        <CardGridSkeleton
          cards={7}
          columnsClassName="md:grid-cols-2 xl:grid-cols-3"
          label="Loading service inventory..."
        />
      ) : (
        <>
          <section className="space-y-3" aria-label="Runtime services">
            <h2 className="flex items-center gap-2">
              <Server size={18} className="text-operator" aria-hidden="true" />
              7 Pipeline Services
            </h2>
            <div className="grid min-w-0 gap-4 md:grid-cols-2 xl:grid-cols-3">
              {(servicesData?.services ?? []).map(svc => {
                const configEntries = Object.entries(svc.config_summary ?? {});
                return (
                  <Card
                    key={svc.service_name}
                    data-testid={`service-card-${svc.service_name}`}
                    className="flex min-w-0 flex-col justify-between gap-3"
                  >
                    <div className="space-y-3">
                      <div className="surface-heading">
                        <h3 className="font-mono text-sm font-semibold text-ink">{svc.service_name}</h3>
                        <Badge status={svc.status} />
                      </div>

                      <dl className="grid grid-cols-2 gap-2 text-xs">
                        <div>
                          <dt className="text-muted">Health latency</dt>
                          <dd className="numeric font-semibold text-ink">{formatMs(svc.latency_ms)}</dd>
                        </div>
                        <div>
                          <dt className="text-muted">Deployment mode</dt>
                          <dd className="numeric font-semibold text-ink">{svc.deployment_mode}</dd>
                        </div>
                        <div>
                          <dt className="text-muted">Queue depth</dt>
                          <dd className="numeric font-semibold text-ink">{svc.queue_depth} items</dd>
                        </div>
                        <div>
                          <dt className="text-muted">Recent errors (60m)</dt>
                          <dd className="numeric font-semibold text-ink">{svc.recent_error_count}</dd>
                        </div>
                        <div>
                          <dt className="text-muted">Model / mode</dt>
                          <dd className="numeric truncate font-medium text-ink" title={svc.model_version ?? ''}>
                            {svc.model_version || 'none'}
                          </dd>
                        </div>
                        <div>
                          <dt className="text-muted">Last activity</dt>
                          <dd className="text-ink">
                            {svc.last_activity_at ? dateLabel(svc.last_activity_at) : 'No recent spans'}
                          </dd>
                        </div>
                      </dl>

                      {svc.last_error && (
                        <p className="rounded-lg bg-red-50 px-2.5 py-2 text-xs text-red-800 [overflow-wrap:anywhere]">
                          Last error: {svc.last_error}
                        </p>
                      )}
                    </div>

                    {configEntries.length > 0 && (
                      <div className="border-t border-line pt-2.5">
                        <p className="mb-1.5 text-[11px] font-semibold tracking-wide text-muted uppercase">
                          Runtime Config
                        </p>
                        <dl className="grid gap-1 text-xs">
                          {configEntries.map(([key, val]) => (
                            <div key={key} className="flex items-baseline justify-between gap-2">
                              <dt className="truncate font-mono text-muted">{key}</dt>
                              <dd className="numeric truncate font-medium text-ink">{formatSafeValue(val)}</dd>
                            </div>
                          ))}
                        </dl>
                      </div>
                    )}
                  </Card>
                );
              })}
            </div>
          </section>

          <Card data-testid="loaded-models-table" className="space-y-3">
            <div className="surface-heading">
              <h2 className="flex items-center gap-2">
                <Cpu size={18} className="text-operator" aria-hidden="true" />
                Loaded Model Versions
              </h2>
              <span className="text-xs text-muted">4 AI model components</span>
            </div>
            <div className="md:overflow-x-auto">
              <table className="block w-full border-collapse text-left text-sm md:table md:min-w-[540px]">
                <thead className="hidden md:table-header-group">
                  <tr className="border-b border-line text-xs text-muted">
                    <th className="py-2 pr-3 font-semibold">Component</th>
                    <th className="py-2 pr-3 font-semibold">Model Version</th>
                    <th className="py-2 pr-3 font-semibold">Runtime / Provider</th>
                    <th className="py-2 pr-3 font-semibold">Status</th>
                    <th className="py-2 font-semibold">Probe Latency (ms)</th>
                  </tr>
                </thead>
                <tbody className="block space-y-3 md:table-row-group md:space-y-0">
                  {modelRows.map(row => (
                    <tr
                      key={row.component}
                      className="grid grid-cols-2 gap-x-3 gap-y-2.5 rounded-xl border border-line bg-canvas/50 p-3 md:table-row md:rounded-none md:border-x-0 md:border-t-0 md:border-b md:border-line/70 md:bg-transparent md:p-0 md:last:border-none"
                    >
                      <td className="col-span-2 block md:table-cell md:py-2.5 md:pr-3">
                        <p className="font-mono text-xs font-semibold text-ink">{row.component}</p>
                        <p className="text-xs text-muted">{row.label}</p>
                      </td>
                      <td className="numeric block min-w-0 text-xs font-medium text-ink [overflow-wrap:anywhere] md:table-cell md:py-2.5 md:pr-3">
                        <span className="mb-0.5 block font-sans text-[11px] font-medium text-muted md:hidden">
                          Model Version
                        </span>
                        {row.version}
                      </td>
                      <td className="numeric block min-w-0 text-xs text-muted [overflow-wrap:anywhere] md:table-cell md:py-2.5 md:pr-3">
                        <span className="mb-0.5 block font-sans text-[11px] font-medium text-muted md:hidden">
                          Runtime / Provider
                        </span>
                        {row.mode}
                      </td>
                      <td className="block md:table-cell md:py-2.5 md:pr-3">
                        <span className="mb-0.5 block text-[11px] font-medium text-muted md:hidden">Status</span>
                        <Badge status={row.status} />
                      </td>
                      <td className="numeric block text-xs text-ink md:table-cell md:py-2.5">
                        <span className="mb-0.5 block font-sans text-[11px] font-medium text-muted md:hidden">
                          Probe Latency (ms)
                        </span>
                        {formatMs(row.latencyMs)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </Card>
        </>
      )}
    </div>
  );
}
