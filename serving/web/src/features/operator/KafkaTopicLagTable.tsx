import { ChevronDown, ChevronRight } from 'lucide-react';
import { Fragment, useState } from 'react';
import type { KafkaTopicInfo } from '../../shared/api/types';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Card } from '../../shared/ui/card';

export function KafkaTopicLagTable({ topics }: { topics: KafkaTopicInfo[] }) {
  const [expandedTopics, setExpandedTopics] = useState<Record<string, boolean>>({});

  function toggleTopic(topic: string) {
    setExpandedTopics(current => ({ ...current, [topic]: !current[topic] }));
  }

  return (
    <Card className="space-y-3">
      <div className="surface-heading">
        <h2>7 Canonical v2 Topics</h2>
        <span className="numeric text-xs text-muted">{topics.length} topics</span>
      </div>

      {topics.length === 0 ? (
        <p className="text-sm text-muted">No topic metadata returned by the broker probe.</p>
      ) : (
        <div className="md:overflow-x-auto">
          <table className="block w-full border-collapse text-left text-sm md:table md:min-w-[680px]">
            <thead className="hidden md:table-header-group">
              <tr className="border-b border-line text-xs text-muted">
                <th className="py-2 pr-3 font-semibold">Topic</th>
                <th className="py-2 pr-3 font-semibold">Messages</th>
                <th className="py-2 pr-3 font-semibold">Consumer Groups & Lag</th>
                <th className="py-2 pr-3 font-semibold">Probe Status Reason</th>
                <th className="py-2 text-right font-semibold">Partitions</th>
              </tr>
            </thead>
            <tbody className="block md:table-row-group">
              {topics.map(topic => {
                const isExpanded = Boolean(expandedTopics[topic.topic]);
                const totalLag = topic.consumer_groups.reduce<number | null>((acc, grp) => {
                  if (grp.lag === null) return acc;
                  return (acc ?? 0) + grp.lag;
                }, null);
                const maxHighOffset =
                  topic.partitions.length > 0
                    ? Math.max(...topic.partitions.map(part => part.high_offset))
                    : null;
                const topicHealthy = topic.status_reason === 'ok' || topic.status_reason === 'healthy';

                return (
                  <Fragment key={topic.topic}>
                    <tr
                      data-testid="kafka-topic-row"
                      className={cn(
                        'mt-3 first:mt-0 grid grid-cols-1 gap-2.5 border border-line bg-canvas/40 p-3 md:mt-0 md:table-row md:rounded-none md:border-x-0 md:border-t-0 md:border-b md:border-line/80 md:bg-transparent md:p-0 md:align-top',
                        isExpanded ? 'rounded-t-xl border-b-0' : 'rounded-xl',
                      )}
                    >
                      <td className="block min-w-0 font-mono text-xs font-semibold text-ink [overflow-wrap:anywhere] md:table-cell md:whitespace-nowrap md:py-3 md:pr-3 md:[overflow-wrap:normal]">
                        {topic.topic}
                      </td>
                      <td className="numeric block text-xs text-ink md:table-cell md:py-3 md:pr-3">
                        <span className="mr-1.5 font-sans text-[11px] font-medium text-muted md:hidden">
                          Messages:
                        </span>
                        {topic.total_messages.toLocaleString()} msgs
                        {maxHighOffset !== null && (
                          <span className="ml-2 text-muted md:hidden">
                            (max offset: {maxHighOffset.toLocaleString()})
                          </span>
                        )}
                      </td>
                      <td className="block min-w-0 text-xs md:table-cell md:py-3 md:pr-3">
                        <p className="mb-1 text-[11px] font-medium text-muted md:hidden">
                          Consumer Groups &amp; Lag
                        </p>
                        {topic.consumer_groups.length === 0 ? (
                          <span className="text-muted">No registered consumer group ({topic.status_reason})</span>
                        ) : (
                          <ul className="space-y-1">
                            {topic.consumer_groups.map(grp => (
                              <li key={grp.group_id} className="flex flex-wrap items-center gap-x-2 gap-y-0.5">
                                <span className="font-mono text-ink [overflow-wrap:anywhere]">{grp.group_id}</span>
                                <span className="numeric text-muted">
                                  offset:{' '}
                                  {grp.committed_offset === null
                                    ? `unavailable (${topic.status_reason})`
                                    : grp.committed_offset.toLocaleString()}
                                </span>
                                <span className="numeric font-semibold text-ink">
                                  lag:{' '}
                                  {grp.lag === null
                                    ? `unavailable (${topic.status_reason})`
                                    : `${grp.lag.toLocaleString()} msgs`}
                                </span>
                              </li>
                            ))}
                          </ul>
                        )}
                      </td>
                      <td className="block text-xs md:table-cell md:py-3 md:pr-3">
                        <div className="flex flex-wrap items-center gap-2">
                          <span className="text-[11px] font-medium text-muted md:hidden">Probe Status:</span>
                          <Badge status={topicHealthy ? 'ok' : 'degraded'} label={topic.status_reason} />
                          {totalLag !== null && totalLag > 0 && (
                            <span className="numeric text-xs font-medium text-amber-900">
                              {totalLag.toLocaleString()} msgs lag
                            </span>
                          )}
                        </div>
                      </td>
                      <td className="block pt-1 md:table-cell md:py-3 md:text-right">
                        <button
                          type="button"
                          aria-expanded={isExpanded}
                          onClick={() => toggleTopic(topic.topic)}
                          className="inline-flex min-h-[44px] w-full items-center justify-center gap-1 whitespace-nowrap rounded-lg border border-line bg-surface px-3 text-xs font-semibold text-ink hover:bg-canvas md:w-auto md:justify-start"
                        >
                          {isExpanded ? (
                            <ChevronDown size={14} aria-hidden="true" />
                          ) : (
                            <ChevronRight size={14} aria-hidden="true" />
                          )}
                          <span className="md:hidden">Partitions - </span>
                          {topic.partitions.length} part.
                        </button>
                      </td>
                    </tr>

                    {isExpanded && (
                      <tr className="block rounded-b-xl border border-t-0 border-line bg-canvas/70 md:table-row md:rounded-none md:border-x-0 md:border-b md:border-line">
                        <td colSpan={5} className="block px-3 pb-3 pt-2 md:table-cell md:px-4 md:py-3">
                          {topic.partitions.length === 0 ? (
                            <p className="text-xs text-muted">
                              No partition offset bounds reported ({topic.status_reason}).
                            </p>
                          ) : (
                            <table className="w-full border-collapse text-left text-[11px] sm:text-xs">
                              <thead>
                                <tr className="border-b border-line text-muted">
                                  <th className="py-1.5 pr-2 font-semibold sm:pr-3">Partition</th>
                                  <th className="py-1.5 pr-2 font-semibold sm:pr-3">Low Offset</th>
                                  <th className="py-1.5 pr-2 font-semibold sm:pr-3">High Offset</th>
                                  <th className="py-1.5 font-semibold">Message Count</th>
                                </tr>
                              </thead>
                              <tbody>
                                {topic.partitions.map(part => (
                                  <tr key={part.partition} className="border-b border-line/50 last:border-none">
                                    <td className="numeric py-1.5 pr-2 font-semibold text-ink sm:pr-3">
                                      {part.partition}
                                    </td>
                                    <td className="numeric py-1.5 pr-2 text-muted sm:pr-3">
                                      {part.low_offset.toLocaleString()}
                                    </td>
                                    <td className="numeric py-1.5 pr-2 text-muted sm:pr-3">
                                      {part.high_offset.toLocaleString()}
                                    </td>
                                    <td className="numeric py-1.5 font-medium text-ink">
                                      {part.message_count.toLocaleString()} msgs
                                    </td>
                                  </tr>
                                ))}
                              </tbody>
                            </table>
                          )}
                        </td>
                      </tr>
                    )}
                  </Fragment>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </Card>
  );
}
