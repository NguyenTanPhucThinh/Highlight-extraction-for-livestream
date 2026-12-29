import { Activity, CircleCheck, Gauge, Radio } from 'lucide-react';
import type { ChannelSummary, SessionSummary, Telemetry } from '../../shared/api/types';
import { Card } from '../../shared/ui/card';

export function PipelineSummaryStrip({
  channels,
  sessions,
  telemetry,
}: {
  channels: ChannelSummary[];
  sessions: SessionSummary[];
  telemetry: Telemetry | null;
}) {
  const activeCount = sessions.filter(item => !['READY', 'PARTIAL', 'FAILED'].includes(item.status)).length;
  const completedCount = sessions.filter(item => item.status === 'READY' || item.status === 'PARTIAL').length;
  const liveChannels = channels.filter(item => item.enabled && ['LIVE', 'RECORDING'].includes(item.live_status)).length;
  const watchedChannels = channels.filter(item => item.enabled).length;

  const metrics = [
    { title: 'Active sessions', value: activeCount, Icon: Activity },
    { title: 'Completed sessions', value: completedCount, Icon: CircleCheck },
    { title: 'Live / watched', value: `${liveChannels} / ${watchedChannels}`, Icon: Radio },
    {
      title: 'Throughput',
      value: telemetry ? `${telemetry.throughput_live_min_per_wall_min.toFixed(2)}×` : 'N/A',
      Icon: Gauge,
    },
  ];

  return (
    <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
      {metrics.map(({ title, value, Icon }) => (
        <Card key={title} className="flex items-start justify-between gap-2">
          <div>
            <p className="text-xs font-medium text-muted sm:text-sm">{title}</p>
            <p className="numeric mt-1 text-xl font-semibold sm:text-2xl">{value}</p>
          </div>
          <Icon size={18} className="shrink-0 text-accent" aria-hidden="true" />
        </Card>
      ))}
    </div>
  );
}
