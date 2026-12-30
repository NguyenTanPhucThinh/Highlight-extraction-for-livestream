import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { Link, MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import {
  health,
  highlightLineage,
  highlightLineageNextSegments,
  libraryClips,
  noTraceSessionSummary,
  operatorDataflow,
  operatorKafka,
  operatorKafkaUnavailable,
  operatorLogs,
  operatorServices,
  operatorSessionTrace,
  sessionDetail,
  sessionId,
  sessionTraceSummary,
  telemetry,
} from '../../test/fixtures';
import { ClipPreviewModal } from '../library/ClipPreviewModal';
import { DataflowPage } from './DataflowPage';
import { KafkaBrokersPage } from './KafkaBrokersPage';
import { OperatorLogsPage } from './OperatorLogsPage';
import { OperatorOverviewPage } from './OperatorOverviewPage';
import { resolveDlqRetryTarget, resolveLogRetryTarget } from './operatorUtils';
import { ServicesModelsPage } from './ServicesModelsPage';
import { SessionTracePage } from './SessionTracePage';

class MockEventSource extends EventTarget {
  static instances: MockEventSource[] = [];
  onopen: (() => void) | null = null;
  onerror: (() => void) | null = null;
  close = vi.fn();
  constructor(readonly url: string) {
    super();
    MockEventSource.instances.push(this);
  }
}

describe('Operator Console screens', () => {
  beforeEach(() => {
    MockEventSource.instances = [];
    vi.stubGlobal('EventSource', MockEventSource);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('renders OperatorOverviewPage with health strip, KPIs, alert banner, 6 sibling links, and Developer Fixture Replay', async () => {
    const user = userEvent.setup();
    vi.spyOn(api, 'health').mockResolvedValue(health);
    vi.spyOn(api, 'telemetry').mockResolvedValue(telemetry);
    vi.spyOn(api, 'getOperatorKafka').mockResolvedValue(operatorKafka);
    vi.spyOn(api, 'getOperatorLogs').mockResolvedValue(operatorLogs);
    const replaySpy = vi.spyOn(api, 'launchReplay').mockResolvedValue({
      session_id: 'replay-new-1',
      channel_id: null,
      source_mode: 'replay',
      replay_source_ref: 'demo_fixture',
      replay_speed: 4,
      status: 'STREAMING',
      ws_status: 'REPLAY',
      started_at: '2026-12-30T10:00:00Z',
    });

    render(
      <MemoryRouter initialEntries={['/operator']}>
        <Routes>
          <Route path="/operator" element={<OperatorOverviewPage />} />
        </Routes>
      </MemoryRouter>,
    );

    const page = await screen.findByTestId('operator-overview-page');
    expect(within(page).getByText('Operator Overview')).toBeInTheDocument();
    expect(await screen.findByTestId('operator-alert-banner')).toHaveTextContent('1 DLQ message(s)');
    expect(screen.getByText('4.50 live min / wall min')).toBeInTheDocument();
    expect(screen.getByText('4 msgs')).toBeInTheDocument();

    for (const href of [
      '/operator/dataflow',
      '/operator/trace',
      '/operator/kafka',
      '/operator/services',
      '/operator/telemetry',
      '/operator/logs',
    ]) {
      expect(page.querySelector(`a[href="${href}"]`)).not.toBeNull();
    }

    const replaySection = screen.getByTestId('dev-replay-section');
    await user.click(within(replaySection).getByText(/Developer Fixture Replay/));
    await user.type(within(replaySection).getByLabelText(/Source path/i), 'demo_fixture');
    await user.click(within(replaySection).getByRole('button', { name: /Launch replay/i }));
    expect(replaySpy).toHaveBeenCalledWith({ source_path: 'demo_fixture', events_path: undefined, speed: '4x' });
    expect(await within(replaySection).findByRole('link', { name: 'Open launched session' })).toHaveAttribute(
      'href',
      '/sessions/replay-new-1',
    );
  });

  it('renders DataflowPage with 7 stage nodes, scope/window selectors, and clickable detail panel', async () => {
    const user = userEvent.setup();
    vi.spyOn(api, 'sessions').mockResolvedValue([sessionDetail]);
    const dfSpy = vi.spyOn(api, 'getOperatorDataflow').mockResolvedValue(operatorDataflow);

    render(
      <MemoryRouter initialEntries={['/operator/dataflow']}>
        <Routes>
          <Route path="/operator/dataflow" element={<DataflowPage />} />
        </Routes>
      </MemoryRouter>,
    );

    await screen.findByTestId('dag-node-collector');
    for (const nodeId of ['collector', 'stt', 'encoder', 'spark_p1', 'spark_p2', 'cutter', 'vlm_worker']) {
      expect(screen.getByTestId(`dag-node-${nodeId}`)).toBeInTheDocument();
    }

    await user.click(screen.getByTestId('dag-node-vlm_worker'));
    const detail = screen.getByTestId('dag-node-detail');
    expect(detail).toHaveTextContent('Async VLM Worker');
    expect(detail).toHaveTextContent('vlm-worker-1');
    expect(detail).toHaveTextContent('p50 140 ms / p95 210 ms');

    await user.selectOptions(screen.getByRole('combobox', { name: 'Window' }), '15');
    expect(dfSpy).toHaveBeenLastCalledWith({ session_id: undefined, window_minutes: 15 }, expect.any(AbortSignal));

    await user.selectOptions(screen.getByRole('combobox', { name: 'Scope' }), sessionId);
    expect(dfSpy).toHaveBeenLastCalledWith({ session_id: sessionId, window_minutes: 15 }, expect.any(AbortSignal));
  });

  it('renders 2-level SessionTracePage with 7-stage funnel, highlight lineage, grouped segment Load more, By Stage lazy accordion, All Spans pagination, Hybrid Inspector, and honest no-trace card', async () => {
    const user = userEvent.setup();
    const pendingClipId = sessionDetail.highlights[1].clip!.clip_id;
    const failedLineage = {
      ...highlightLineage,
      clip_id: pendingClipId,
      highlight_id: 'second',
      highlight_summary: {
        ...highlightLineage.highlight_summary,
        clip_id: pendingClipId,
        highlight_id: 'second',
        rank: 2,
        vlm_status: 'FAILED' as const,
        product_name: null,
        price_text: null,
        promo_text: null,
      },
      steps: highlightLineage.steps.map(step =>
        step.step_number === 7
          ? {
              ...step,
              status: 'FAILED' as const,
              failed_count: 1,
              succeeded_count: 0,
              error_message: 'VLM provider request timed out after 3000ms',
              spans: [operatorSessionTrace.spans[2]],
            }
          : step,
      ),
    };

    vi.spyOn(api, 'sessions').mockResolvedValue([sessionDetail]);
    const summarySpy = vi
      .spyOn(api, 'getOperatorSessionTraceSummary')
      .mockResolvedValue(sessionTraceSummary);
    const lineageSpy = vi
      .spyOn(api, 'getOperatorHighlightLineage')
      .mockImplementation(async (_sid, cid, params) => {
        if (cid === pendingClipId) return failedLineage;
        if ((params?.segment_offset ?? 0) >= 10) return highlightLineageNextSegments;
        return highlightLineage;
      });
    const traceSpy = vi
      .spyOn(api, 'getOperatorSessionTrace')
      .mockResolvedValueOnce({
        ...operatorSessionTrace,
        spans: [operatorSessionTrace.spans[2]],
        total: 2,
        has_more: true,
        limit: 30,
        offset: 0,
      })
      .mockResolvedValueOnce({
        ...operatorSessionTrace,
        spans: [operatorSessionTrace.spans[0]],
        total: 2,
        has_more: false,
        limit: 30,
        offset: 1,
      })
      .mockResolvedValueOnce({
        ...operatorSessionTrace,
        total: 4,
        has_more: true,
        limit: 30,
        offset: 0,
      })
      .mockResolvedValueOnce({
        ...operatorSessionTrace,
        spans: [
          {
            ...operatorSessionTrace.spans[0],
            trace_id: 999,
            entity_id: '1',
          },
        ],
        total: 4,
        has_more: false,
        limit: 30,
        offset: 3,
      });
    const retrySpy = vi.spyOn(api, 'retryOperatorTarget').mockResolvedValue({
      accepted: true,
      target_type: 'clip_vlm',
      target_id: pendingClipId,
      retry_queued_at: '2026-12-30T10:05:00Z',
    });

    render(
      <MemoryRouter
        initialEntries={[`/operator/sessions/${sessionId}/trace?entity_id=${pendingClipId}&entity_type=clip`]}
      >
        <Routes>
          <Route path="/operator/sessions/:sessionId/trace" element={<SessionTracePage />} />
        </Routes>
      </MemoryRouter>,
    );

    const funnel = await screen.findByTestId('session-funnel-bar');
    for (const label of ['Capture', 'STT', 'Encode', 'Model2', 'Expand', 'Cut', 'VLM']) {
      expect(funnel).toHaveTextContent(label);
    }

    expect(summarySpy).toHaveBeenCalledWith(sessionId, expect.any(AbortSignal));
    expect(screen.getByTestId('trace-tab-highlight')).toHaveAttribute('aria-selected', 'true');
    await waitFor(() => {
      expect(lineageSpy).toHaveBeenCalledWith(
        sessionId,
        pendingClipId,
        { segment_offset: 0, segment_limit: 10 },
        expect.any(AbortSignal),
      );
    });

    const inspector = await screen.findByTestId('trace-span-inspector');
    expect(within(inspector).getByTestId('inspector-business-card')).toBeInTheDocument();
    expect(within(inspector).getByTestId('inspector-technical-card')).toBeInTheDocument();
    expect(inspector).toHaveTextContent('VLM provider request timed out after 3000ms');
    expect(within(inspector).getByRole('link', { name: /Open Session in User Workspace/i })).toHaveAttribute(
      'href',
      `/sessions/${sessionId}`,
    );

    await user.click(screen.getByTestId('trace-span-retry-btn'));
    expect(retrySpy).toHaveBeenCalledWith({
      target_type: 'clip_vlm',
      target_id: pendingClipId,
      session_id: sessionId,
    });

    // Switch to highlight #1, expand grouped step 1, and load more segments
    const hlItems = screen.getAllByTestId('lineage-highlight-item');
    await user.click(hlItems[0]);
    expect(await screen.findByText(/12 segments · avg 140 ms/i)).toBeInTheDocument();

    await user.click(screen.getByTestId('lineage-step-expand-1'));
    expect(screen.getAllByTestId('lineage-segment-span')).toHaveLength(10);
    await user.click(screen.getByTestId('load-more-segments'));
    expect(await screen.findAllByTestId('lineage-segment-span')).toHaveLength(12);

    // Click funnel stage -> switches to By Stage tab & lazily fetches stage spans + Load more
    await user.click(screen.getByTestId('funnel-stage-vlm_enrich'));
    expect(screen.getByTestId('trace-tab-stage')).toHaveAttribute('aria-selected', 'true');
    expect(await screen.findByTestId('load-more-stage-vlm_enrich')).toBeInTheDocument();
    await user.click(screen.getByTestId('load-more-stage-vlm_enrich'));
    expect(await screen.findAllByTestId('stage-accordion-span-row')).toHaveLength(2);

    // Switch to All Spans tab -> fetches batch 30 + Load more
    await user.click(screen.getByTestId('trace-tab-all'));
    expect(await screen.findByTestId('load-more-trace-spans')).toBeInTheDocument();
    await user.click(screen.getByTestId('load-more-trace-spans'));
    expect(await screen.findAllByTestId('trace-span-row')).toHaveLength(4);
    expect(traceSpy).toHaveBeenCalled();

    // Honest missing-trace state removes synthesized banner & pills
    summarySpy.mockResolvedValueOnce(noTraceSessionSummary);
    await user.click(screen.getByRole('button', { name: 'Refresh' }));
    const noDataCard = await screen.findByTestId('trace-no-data-card');
    expect(noDataCard).toHaveTextContent('before fine-grained trace instrumentation was enabled');
    expect(screen.queryByTestId('trace-synthesized-banner')).not.toBeInTheDocument();
    expect(screen.getByTestId('operator-trace-page')).not.toHaveTextContent(/synthesized/i);
  });

  it('syncs active tab, stage, and filters when searchParams change externally while SessionTracePage is mounted', async () => {
    const user = userEvent.setup();
    vi.spyOn(api, 'sessions').mockResolvedValue([sessionDetail]);
    vi.spyOn(api, 'getOperatorSessionTraceSummary').mockResolvedValue(sessionTraceSummary);
    vi.spyOn(api, 'getOperatorHighlightLineage').mockResolvedValue(highlightLineage);
    const traceSpy = vi.spyOn(api, 'getOperatorSessionTrace').mockResolvedValue(operatorSessionTrace);

    function Harness() {
      return (
        <div>
          <Link to={`/operator/sessions/${sessionId}/trace?view=all&status=FAILED&only_slow_or_failed=true`}>
            External Link To Failed
          </Link>
          <SessionTracePage />
        </div>
      );
    }

    render(
      <MemoryRouter initialEntries={[`/operator/sessions/${sessionId}/trace?view=highlight&clip_id=${libraryClips[0].clip_id}`]}>
        <Routes>
          <Route path="/operator/sessions/:sessionId/trace" element={<Harness />} />
        </Routes>
      </MemoryRouter>,
    );

    await screen.findByTestId('session-funnel-bar');
    expect(screen.getByTestId('trace-tab-highlight')).toHaveAttribute('aria-selected', 'true');

    await user.click(screen.getByRole('link', { name: 'External Link To Failed' }));
    expect(screen.getByTestId('trace-tab-all')).toHaveAttribute('aria-selected', 'true');
    await waitFor(() => {
      expect(traceSpy).toHaveBeenLastCalledWith(
        sessionId,
        expect.objectContaining({ status: 'FAILED', only_slow_or_failed: true, limit: 30, offset: 0 }),
        expect.any(AbortSignal),
      );
    });
  });

  it('renders KafkaBrokersPage 7 topics, partition expansion, Spark checkpoint card, DLQ retry, and unavailable banner', async () => {
    const user = userEvent.setup();
    const kafkaSpy = vi
      .spyOn(api, 'getOperatorKafka')
      .mockResolvedValueOnce(operatorKafka)
      .mockResolvedValueOnce(operatorKafkaUnavailable);
    const retrySpy = vi.spyOn(api, 'retryOperatorTarget').mockResolvedValue({
      accepted: true,
      target_type: 'clip_vlm',
      target_id: sessionDetail.highlights[1].clip!.clip_id,
      retry_queued_at: '2026-12-30T10:05:00Z',
    });

    render(
      <MemoryRouter initialEntries={['/operator/kafka']}>
        <Routes>
          <Route path="/operator/kafka" element={<KafkaBrokersPage />} />
        </Routes>
      </MemoryRouter>,
    );

    const topicRows = await screen.findAllByTestId('kafka-topic-row');
    expect(topicRows).toHaveLength(7);
    expect(screen.getByTestId('spark-checkpoint-card')).toHaveTextContent('livestream.frames.ready');
    expect(screen.getByTestId('spark-checkpoint-card')).toHaveTextContent('#42');

    await user.click(within(topicRows[0]).getByRole('button', { name: /2 part\./i }));
    expect(screen.getByText('Low Offset')).toBeInTheDocument();

    const dlqPanel = screen.getByTestId('dlq-preview-panel');
    expect(dlqPanel).toHaveTextContent('VLM_TIMEOUT');
    await user.click(within(dlqPanel).getByRole('button', { name: 'Retry' }));
    expect(retrySpy).toHaveBeenCalledWith({
      target_type: 'clip_vlm',
      target_id: sessionDetail.highlights[1].clip!.clip_id,
      session_id: sessionId,
    });

    await user.click(screen.getByRole('button', { name: 'Refresh' }));
    expect(kafkaSpy).toHaveBeenCalledTimes(2);
    const banner = await screen.findByTestId('kafka-probe-banner');
    expect(banner).toHaveTextContent('unavailable (broker_unreachable)');
    expect(screen.getByTestId('operator-kafka-page')).not.toHaveTextContent(/\bN\/A\b/);
  });

  it('renders ServicesModelsPage 7 service cards and Loaded Model Versions table', async () => {
    vi.spyOn(api, 'getOperatorServices').mockResolvedValue(operatorServices);
    vi.spyOn(api, 'health').mockResolvedValue(health);

    render(
      <MemoryRouter initialEntries={['/operator/services']}>
        <Routes>
          <Route path="/operator/services" element={<ServicesModelsPage />} />
        </Routes>
      </MemoryRouter>,
    );

    for (const svc of ['api', 'collector', 'stt', 'model-service', 'spark', 'cutter', 'vlm-worker']) {
      expect(await screen.findByTestId(`service-card-${svc}`)).toBeInTheDocument();
    }
    const modelsTable = screen.getByTestId('loaded-models-table');
    expect(modelsTable).toHaveTextContent('siglip-v1');
    expect(modelsTable).toHaveTextContent('model2-v1');
    expect(modelsTable).toHaveTextContent('head-v1');
    expect(modelsTable).toHaveTextContent('gemini-2.5-flash');
  });

  it('renders OperatorLogsPage with filters, Load more pagination, SSE pause/resume buffering, Apply updates, and one-click retry', async () => {
    const user = userEvent.setup();
    const logsSpy = vi
      .spyOn(api, 'getOperatorLogs')
      .mockResolvedValueOnce({ ...operatorLogs, total: 3, has_more: true })
      .mockResolvedValueOnce({
        total: 3,
        has_more: false,
        items: [
          {
            ...operatorLogs.items[1],
            id: 'trace-100',
            message: 'collect_segment succeeded for segment 0',
          },
        ],
      });
    const retrySpy = vi.spyOn(api, 'retryOperatorTarget').mockResolvedValue({
      accepted: true,
      target_type: 'clip_vlm',
      target_id: sessionDetail.highlights[1].clip!.clip_id,
      retry_queued_at: '2026-12-30T10:05:00Z',
    });

    render(
      <MemoryRouter initialEntries={['/operator/logs']}>
        <Routes>
          <Route path="/operator/logs" element={<OperatorLogsPage />} />
        </Routes>
      </MemoryRouter>,
    );

    const rows = await screen.findAllByTestId('operator-log-row');
    expect(rows).toHaveLength(2);
    expect(screen.getByText('Showing 2 of 3 events')).toBeInTheDocument();

    await user.click(screen.getByTestId('load-more-logs'));
    expect(logsSpy).toHaveBeenLastCalledWith(expect.objectContaining({ limit: 30, offset: 2 }));
    expect(await screen.findAllByTestId('operator-log-row')).toHaveLength(3);

    // Pause SSE, push alert, verify buffered count, then Apply updates
    await user.click(screen.getByTestId('operator-stream-toggle'));
    const source = MockEventSource.instances[0];
    act(() => {
      source.dispatchEvent(
        new MessageEvent('alert.raised', {
          data: JSON.stringify({
            severity: 'error',
            service_name: 'cutter',
            stage: 'clip_cut',
            session_id: sessionId,
            entity_type: 'clip',
            entity_id: 'clip-99',
            message: 'Buffered live cutter alert',
            timestamp: '2026-12-30T10:12:00Z',
          }),
        }),
      );
    });
    expect(screen.getByTestId('operator-stream-buffered')).toHaveTextContent('1 buffered');
    expect(screen.queryByText('Buffered live cutter alert')).not.toBeInTheDocument();

    await user.click(screen.getByTestId('operator-stream-apply'));
    expect(screen.getByText('Buffered live cutter alert')).toBeInTheDocument();

    await user.click(screen.getAllByTestId('operator-retry-btn')[0]);
    expect(retrySpy).toHaveBeenCalled();
  });

  it('includes Inspect in Operator Trace highlight lineage deep link in ClipPreviewModal', () => {
    render(
      <MemoryRouter>
        <ClipPreviewModal clip={libraryClips[0]} onClose={vi.fn()} onQuickReview={vi.fn()} busy={false} />
      </MemoryRouter>,
    );

    expect(screen.getByTestId('clip-inspect-trace-link')).toHaveAttribute(
      'href',
      `/operator/sessions/${libraryClips[0].session_id}/trace?view=highlight&clip_id=${libraryClips[0].clip_id}`,
    );
  });

  it('resolves clip_cut trace log retries via dlq_item and gates non-numeric DLQ fallback IDs', () => {
    const clipUuid = sessionDetail.highlights[0].clip!.clip_id;

    expect(
      resolveLogRetryTarget({
        id: 'trace-1042',
        timestamp: '2026-12-30T10:15:00Z',
        level: 'error',
        service: 'cutter',
        stage: 'clip_cut',
        session_id: sessionId,
        entity_type: 'clip',
        entity_id: clipUuid,
        status: 'FAILED',
        message: 'ffmpeg cut failed',
      }),
    ).toEqual({
      target_type: 'dlq_item',
      target_id: '1042',
      session_id: sessionId,
    });

    expect(
      resolveLogRetryTarget({
        id: 'alert-non-numeric',
        timestamp: '2026-12-30T10:15:00Z',
        level: 'error',
        service: 'cutter',
        stage: 'clip_cut',
        session_id: sessionId,
        entity_type: 'clip',
        entity_id: clipUuid,
        status: 'FAILED',
        message: 'ffmpeg cut failed',
      }),
    ).toBeNull();

    expect(
      resolveLogRetryTarget({
        id: 'trace-1043',
        timestamp: '2026-12-30T10:15:00Z',
        level: 'error',
        service: 'cutter',
        stage: 'clip_cut',
        session_id: sessionId,
        entity_type: 'seed',
        entity_id: 'seed-uuid-1',
        status: 'FAILED',
        message: 'ffmpeg cut failed',
      }),
    ).toBeNull();

    expect(
      resolveLogRetryTarget({
        id: 'trace-1044',
        timestamp: '2026-12-30T10:15:00Z',
        level: 'error',
        service: 'cutter',
        stage: 'clip_cut',
        session_id: sessionId,
        entity_type: 'highlight',
        entity_id: 'highlight-uuid-1',
        status: 'FAILED',
        message: 'ffmpeg cut failed',
      }),
    ).toEqual({
      target_type: 'clip_cut',
      target_id: 'highlight-uuid-1',
      session_id: sessionId,
    });

    expect(
      resolveDlqRetryTarget({
        topic: 'livestream.pipeline.dlq',
        partition: 0,
        offset: 12,
        timestamp: '2026-12-30T10:15:00Z',
        source_stage: 'expand_clip',
        error_code: 'EXPAND_FAIL',
        error_message: 'invalid window',
        session_id: sessionId,
        entity_id: 'seed-not-numeric',
      }),
    ).toBeNull();

    expect(
      resolveDlqRetryTarget({
        topic: 'livestream.pipeline.dlq',
        partition: 0,
        offset: 13,
        timestamp: '2026-12-30T10:15:00Z',
        source_stage: 'expand_clip',
        error_code: 'EXPAND_FAIL',
        error_message: 'invalid window',
        session_id: sessionId,
        entity_id: '789',
      }),
    ).toEqual({
      target_type: 'dlq_item',
      target_id: '789',
      session_id: sessionId,
    });
  });

  it('renders skeletons while Trace and Logs load, opens /operator/trace with no-trace card, and handles ?view=stage&stage=vlm_enrich and empty highlights', async () => {
    let resolveSummary!: (val: typeof noTraceSessionSummary) => void;
    const pendingSummary = new Promise<typeof noTraceSessionSummary>(resolve => {
      resolveSummary = resolve;
    });
    vi.spyOn(api, 'sessions').mockResolvedValue([sessionDetail]);
    vi.spyOn(api, 'getOperatorSessionTraceSummary').mockReturnValueOnce(pendingSummary);

    const { unmount } = render(
      <MemoryRouter initialEntries={['/operator/trace']}>
        <Routes>
          <Route path="/operator/trace" element={<SessionTracePage />} />
        </Routes>
      </MemoryRouter>,
    );

    expect(await screen.findAllByRole('status')).not.toHaveLength(0);
    expect(screen.queryByText('Loading...')).not.toBeInTheDocument();

    resolveSummary(noTraceSessionSummary);
    expect(await screen.findByTestId('trace-no-data-card')).toBeInTheDocument();
    expect(screen.getByTestId('operator-trace-page')).not.toHaveTextContent(/synthesized/i);
    unmount();

    // Entrypoint parity: ?view=stage&stage=vlm_enrich + empty highlights list
    vi.spyOn(api, 'getOperatorSessionTraceSummary').mockResolvedValueOnce({
      ...sessionTraceSummary,
      highlights: [],
    });
    const traceSpy = vi.spyOn(api, 'getOperatorSessionTrace').mockResolvedValueOnce({
      ...operatorSessionTrace,
      spans: [operatorSessionTrace.spans[2]],
      total: 1,
      has_more: false,
      limit: 30,
      offset: 0,
    });

    render(
      <MemoryRouter initialEntries={[`/operator/sessions/${sessionId}/trace?view=stage&stage=vlm_enrich`]}>
        <Routes>
          <Route path="/operator/sessions/:sessionId/trace" element={<SessionTracePage />} />
        </Routes>
      </MemoryRouter>,
    );

    expect(await screen.findByTestId('trace-tab-stage')).toHaveAttribute('aria-selected', 'true');
    expect(screen.getByTestId('stage-accordion-btn-vlm_enrich')).toHaveAttribute('aria-expanded', 'true');
    expect(traceSpy).toHaveBeenCalledWith(
      sessionId,
      expect.objectContaining({ stage: 'vlm_enrich', limit: 30, offset: 0 }),
      expect.any(AbortSignal),
    );
    expect(await screen.findByText('Showing 1 of 1 spans')).toBeInTheDocument();
  });

  it('renders TableRowsSkeleton while OperatorLogsPage is loading initially', async () => {
    let resolveLogs!: (val: typeof operatorLogs) => void;
    const pendingLogs = new Promise<typeof operatorLogs>(resolve => {
      resolveLogs = resolve;
    });
    vi.spyOn(api, 'getOperatorLogs').mockReturnValueOnce(pendingLogs);

    render(
      <MemoryRouter initialEntries={['/operator/logs']}>
        <Routes>
          <Route path="/operator/logs" element={<OperatorLogsPage />} />
        </Routes>
      </MemoryRouter>,
    );

    expect(screen.getByRole('status', { name: /Loading.*logs/i })).toBeInTheDocument();
    expect(screen.queryByText('Loading...')).not.toBeInTheDocument();

    resolveLogs(operatorLogs);
    expect(await screen.findAllByTestId('operator-log-row')).toHaveLength(2);
  });
});
