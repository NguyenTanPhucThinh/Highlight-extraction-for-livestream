import { ChevronDown, ChevronRight } from 'lucide-react';
import { Fragment, useState } from 'react';
import type { KafkaTopicInfo } from '../../shared/api/types';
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
        <div className="overflow-x-auto">
          <table className="w-full min-w-[680px] border-collapse text-left text-sm">
            <thead>
              <tr className="border-b border-line text-xs text-muted">
                <th className="py-2 pr-3 font-semibold">Topic</th>
                <th className="py-2 pr-3 font-semibold">Messages</th>
                <th className="py-2 pr-3 font-semibold">Consumer Groups & Lag</th>
                <th className="py-2 pr-3 font-semibold">Probe Status Reason</th>
                <th className="py-2 text-right font-semibold">Partitions</th>
              </tr>
            </thead>
            <tbody>
              {topics.map(topic => {
                const isExpanded = Boolean(expandedTopics[topic.topic]);
                const totalLag = topic.consumer_groups.reduce<number | null>((acc, grp) => {
                  if (grp.lag === null) return acc;
                  return (acc ?? 0) + grp.lag;
                }, null);
                const topicHealthy = topic.status_reason === 'ok' || topic.status_reason === 'healthy';

                return (
                  <Fragment key={topic.topic}>
                    <tr data-testid="kafka-topic-row" className="border-b border-line/80 align-top">
                      <td className="py-3 pr-3 font-mono text-xs font-semibold text-ink">{topic.topic}</td>
                      <td className="numeric py-3 pr-3 text-xs text-ink">
                        {topic.total_messages.toLocaleString()} msgs
                      </td>
                      <td className="py-3 pr-3 text-xs">
                        {topic.consumer_groups.length === 0 ? (
                          <span className="text-muted">No registered consumer group ({topic.status_reason})</span>
                        ) : (
                          <ul className="space-y-1">
                            {topic.consumer_groups.map(grp => (
                              <li key={grp.group_id} className="flex flex-wrap items-center gap-2">
                                <span className="font-mono text-ink">{grp.group_id}</span>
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
                      <td className="py-3 pr-3 text-xs">
                        <div className="flex flex-wrap items-center gap-2">
                          <Badge status={topicHealthy ? 'ok' : 'degraded'} label={topic.status_reason} />
                          {totalLag !== null && totalLag > 0 && (
                            <span className="numeric text-xs font-medium text-amber-900">
                              {totalLag.toLocaleString()} msgs lag
                            </span>
                          )}
                        </div>
                      </td>
                      <td className="py-3 text-right">
                        <button
                          type="button"
                          aria-expanded={isExpanded}
                          onClick={() => toggleTopic(topic.topic)}
                          className="inline-flex min-h-11 items-center gap-1 whitespace-nowrap rounded-lg border border-line bg-surface px-3 text-xs font-semibold text-ink hover:bg-canvas"
                        >
                          {isExpanded ? <ChevronDown size={14} aria-hidden="true" /> : <ChevronRight size={14} aria-hidden="true" />}
                          {topic.partitions.length} part.
                        </button>
                      </td>
                    </tr>

                    {isExpanded && (
                      <tr className="border-b border-line bg-canvas/70">
                        <td colSpan={5} className="px-4 py-3">
                          {topic.partitions.length === 0 ? (
                            <p className="text-xs text-muted">
                              No partition offset bounds reported ({topic.status_reason}).
                            </p>
                          ) : (
                            <table className="w-full border-collapse text-left text-xs">
                              <thead>
                                <tr className="border-b border-line text-muted">
                                  <th className="py-1.5 pr-3 font-semibold">Partition</th>
                                  <th className="py-1.5 pr-3 font-semibold">Low Offset</th>
                                  <th className="py-1.5 pr-3 font-semibold">High Offset</th>
                                  <th className="py-1.5 font-semibold">Message Count</th>
                                </tr>
                              </thead>
                              <tbody>
                                {topic.partitions.map(part => (
                                  <tr key={part.partition} className="border-b border-line/50 last:border-none">
                                    <td className="numeric py-1.5 pr-3 font-semibold text-ink">{part.partition}</td>
                                    <td className="numeric py-1.5 pr-3 text-muted">
                                      {part.low_offset.toLocaleString()}
                                    </td>
                                    <td className="numeric py-1.5 pr-3 text-muted">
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
