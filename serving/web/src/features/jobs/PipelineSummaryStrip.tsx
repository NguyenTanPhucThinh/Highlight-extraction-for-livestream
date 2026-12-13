import { Activity, CircleCheck, Film, Gauge } from 'lucide-react';
import type { JobSummary, Telemetry } from '../../shared/api/types';
import { Card } from '../../shared/ui/card';

export function PipelineSummaryStrip({ jobs, telemetry }: { jobs: JobSummary[]; telemetry: Telemetry | null }) {
  const metrics = [
    { title: 'Active jobs', value: jobs.filter(job => !['READY', 'FAILED'].includes(job.status)).length, Icon: Activity },
    { title: 'Completed jobs', value: jobs.filter(job => job.status === 'READY').length, Icon: CircleCheck },
    { title: 'Clips ready', value: jobs.reduce((sum, job) => sum + job.clip_count, 0), Icon: Film },
    { title: 'Throughput', value: telemetry ? `${telemetry.throughput_audio_min_per_wall_min.toFixed(2)}×` : 'N/A', Icon: Gauge },
  ];
  return <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
    {metrics.map(({ title, value, Icon }) => <Card key={title} className="flex items-start justify-between gap-2">
      <div><p className="text-xs font-medium text-muted sm:text-sm">{title}</p><p className="numeric mt-1 text-xl font-semibold sm:text-2xl">{value}</p></div>
      <Icon size={18} className="shrink-0 text-accent" aria-hidden="true" />
    </Card>)}
  </div>;
}
