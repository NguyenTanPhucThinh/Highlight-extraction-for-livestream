import { Activity, ArrowRight, GitBranch, Network, ScrollText, Server, Waypoints } from 'lucide-react';
import { Link } from 'react-router-dom';
import { dateLabel } from '../../shared/lib/format';

const SIBLING_VIEWS = [
  {
    to: '/operator/dataflow',
    title: 'Data Flow DAG',
    desc: 'Interactive 7-stage pipeline graph with queue depths, percentiles, and topic lags.',
    Icon: GitBranch,
  },
  {
    to: '/operator/trace',
    title: 'Session Trace Waterfall',
    desc: 'Per-entity wait vs processing waterfall spans across segments, seeds, and clips.',
    Icon: Waypoints,
  },
  {
    to: '/operator/kafka',
    title: 'Brokers & Queues',
    desc: '7-topic partition offsets, consumer group lag, Spark checkpoint lag, and DLQ preview.',
    Icon: Network,
  },
  {
    to: '/operator/services',
    title: 'Services & Models',
    desc: '7-service health, loaded encoder/model2/expansion/VLM versions, and safe runtime config.',
    Icon: Server,
  },
  {
    to: '/operator/telemetry',
    title: 'System Telemetry',
    desc: 'Split-scale ms vs s SE363 latency charts, throughput explanation, and deployment mode stats.',
    Icon: Activity,
  },
  {
    to: '/operator/logs',
    title: 'Logs & Alerts',
    desc: 'Structured pipeline error feed with SSE pause/resume and targeted recovery retries.',
    Icon: ScrollText,
  },
] as const;

export function OperatorQuickLinksCard({ generatedAt }: { generatedAt?: string }) {
  return (
    <section className="space-y-3" aria-label="Operator diagnostic views">
      <div className="surface-heading">
        <h2>Diagnostic Views</h2>
        {generatedAt && (
          <span className="text-xs text-muted">
            Updated <time dateTime={generatedAt}>{dateLabel(generatedAt)}</time>
          </span>
        )}
      </div>
      <div className="grid min-w-0 gap-3 sm:grid-cols-2 lg:grid-cols-3">
        {SIBLING_VIEWS.map(({ to, title, desc, Icon }) => (
          <Link
            key={to}
            to={to}
            className="group flex min-h-11 flex-col justify-between gap-3 rounded-xl border border-line bg-surface p-4 transition-colors hover:border-operator/50 hover:bg-purple-50/20"
          >
            <div className="flex items-start justify-between gap-2">
              <div className="space-y-1">
                <p className="font-semibold text-ink group-hover:text-operator">{title}</p>
                <p className="text-xs text-muted">{desc}</p>
              </div>
              <Icon size={18} className="shrink-0 text-operator" aria-hidden="true" />
            </div>
            <span className="inline-flex items-center gap-1 text-xs font-semibold text-operator">
              Open view
              <ArrowRight size={13} aria-hidden="true" />
            </span>
          </Link>
        ))}
      </div>
    </section>
  );
}
