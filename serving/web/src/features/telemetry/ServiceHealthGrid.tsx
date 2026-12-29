import type { Health } from '../../shared/api/types';
import { Badge } from '../../shared/ui/badge';
import { Card } from '../../shared/ui/card';

const dependencies = [
  ['postgres', 'PostgreSQL'],
  ['minio', 'MinIO'],
  ['kafka', 'Kafka'],
  ['model_service', 'Model service'],
  ['encoder', 'Encoder'],
  ['model2', 'Model2'],
  ['expansion', 'Expansion'],
] as const;

export function ServiceHealthGrid({ health, error }: { health?: Health; error: string }) {
  return (
    <Card data-testid="service-health-grid" role="region" aria-label="Service health" className="space-y-3">
      <div className="surface-heading">
        <h2>Service health</h2>
        {health && (
          <p className="text-sm text-muted">{health.status === 'ok' ? 'All dependencies online' : 'Degraded'}</p>
        )}
      </div>
      {error && (
        <p role="alert" className="text-sm text-red-700">
          {error}
        </p>
      )}
      <ul className="grid grid-cols-2 gap-2 sm:grid-cols-3 lg:grid-cols-7">
        {dependencies.map(([key, label]) => {
          const check = health?.dependencies[key];
          return (
            <li key={key} className="space-y-1 rounded-lg border border-line p-3 text-sm">
              <p className="font-medium">{label}</p>
              {check ? <Badge status={check.status} /> : <span className="text-xs text-muted">Unknown</span>}
              {check?.mode && <p className="numeric text-xs text-muted">{check.mode}</p>}
              {check?.model_version && (
                <p className="numeric truncate text-xs text-muted" title={check.model_version}>
                  {check.model_version}
                </p>
              )}
              {check?.latency_ms != null && <p className="numeric text-xs text-muted">{check.latency_ms.toFixed(0)} ms</p>}
            </li>
          );
        })}
      </ul>
    </Card>
  );
}
