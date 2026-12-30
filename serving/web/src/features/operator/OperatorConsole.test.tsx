import { act, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import {
  health,
  libraryClips,
  operatorDataflow,
  operatorKafka,
  operatorKafkaUnavailable,
  operatorLogs,
  operatorServices,
  operatorSessionTrace,
  sessionDetail,
  sessionId,
  synthesizedSessionTrace,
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

  it('renders SessionTracePage waterfall, synthesized badge, deep-link entity selection, and Retry action', async () => {
    const user = userEvent.setup();
    const pendingClipId = sessionDetail.highlights[1].clip!.clip_id;
    vi.spyOn(api, 'sessions').mockResolvedValue([sessionDetail]);
    const traceSpy = vi
      .spyOn(api, 'getOperatorSessionTrace')
      .mockResolvedValueOnce(operatorSessionTrace)
      .mockResolvedValueOnce(synthesizedSessionTrace);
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

    const rows = await screen.findAllByTestId('trace-span-row');
    expect(rows).toHaveLength(3);
    expect(traceSpy).toHaveBeenCalledWith(
      sessionId,
      expect.objectContaining({ entity_id: pendingClipId, entity_type: 'clip' }),
      expect.any(AbortSignal),
    );

    const inspector = screen.getByTestId('trace-span-inspector');
    expect(inspector).toHaveTextContent('VLM provider request timed out after 3000ms');
    expect(inspector).toHaveTextContent('vlm-worker-1');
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
    expect(await screen.findByText(/Historical synthesized spans/i)).toBeInTheDocument();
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

  it('renders OperatorLogsPage with filters, SSE pause/resume buffering, Apply updates, and one-click retry', async () => {
    const user = userEvent.setup();
    vi.spyOn(api, 'getOperatorLogs').mockResolvedValue(operatorLogs);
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

  it('includes Inspect in Operator Trace clip deep link in ClipPreviewModal', () => {
    render(
      <MemoryRouter>
        <ClipPreviewModal clip={libraryClips[0]} onClose={vi.fn()} onQuickReview={vi.fn()} busy={false} />
      </MemoryRouter>,
    );

    expect(screen.getByTestId('clip-inspect-trace-link')).toHaveAttribute(
      'href',
      `/operator/sessions/${libraryClips[0].session_id}/trace?entity_id=${libraryClips[0].clip_id}&entity_type=clip`,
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
});
