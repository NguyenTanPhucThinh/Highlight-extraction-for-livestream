import { expect, test } from '@playwright/test';
import type { Page } from '@playwright/test';
import {
  health,
  highlightLineage,
  highlightLineageNextSegments,
  libraryChannels,
  libraryClips,
  librarySessions,
  noTraceSessionSummary,
  operatorDataflow,
  operatorKafka,
  operatorKafkaUnavailable,
  operatorLogs,
  operatorServices,
  operatorSessionTrace,
  sessionDetail,
  sessionId,
  sessionProgress,
  sessionTraceSummary,
  telemetry,
} from '../src/test/fixtures';
import { captureScreenshot, mockClipMedia, verifyLayout } from './helpers';

async function installOperatorFakeEventSource(page: Page) {
  await page.addInitScript(() => {
    const sources: FakeEventSource[] = [];
    class FakeEventSource extends EventTarget {
      onopen: (() => void) | null = null;
      onerror: (() => void) | null = null;
      constructor(readonly url: string) {
        super();
        sources.push(this);
        queueMicrotask(() => this.onopen?.());
      }
      close() {
        const index = sources.indexOf(this);
        if (index >= 0) sources.splice(index, 1);
      }
    }
    const scope = window as unknown as {
      EventSource: typeof EventSource;
      __emitOperator: (type: string, data: object) => void;
    };
    scope.EventSource = FakeEventSource as unknown as typeof EventSource;
    scope.__emitOperator = (type, data) => {
      for (const source of sources) {
        if (source.url.includes('/api/v1/operator/stream')) {
          source.dispatchEvent(new MessageEvent(type, { data: JSON.stringify(data) }));
        }
      }
    };
  });
}

test('Operator Console all 7 screens, SSE pause/resume, targeted retry, split telemetry, and bidirectional cross-links', async ({
  page,
}) => {
  const errors: string[] = [];
  page.on('pageerror', error => errors.push(error.message));
  await installOperatorFakeEventSource(page);

  let kafkaUnavailableMode = false;
  let unavailableLagMode = false;
  let noTraceMode = false;
  const retryRequests: Array<{ target_type: string; target_id: string; session_id?: string | null }> = [];
  const replayRequests: Array<{ source_path: string; events_path?: string; speed: string }> = [];
  const dataflowRequests: Array<{ session_id: string | null; window_minutes: number }> = [];
  const traceRequests: Array<Record<string, string | null>> = [];
  const logRequests: Array<Record<string, string | null>> = [];
  const pendingClipId = sessionDetail.highlights[1].clip!.clip_id;

  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route(/\/api\/v1\/sessions(\?.*)?$/, route => route.fulfill({ json: [sessionDetail] }));
  await page.route(`**/api/v1/sessions/${sessionId}`, route => route.fulfill({ json: sessionDetail }));
  await page.route(`**/api/v1/sessions/${sessionId}/progress`, route => route.fulfill({ json: sessionProgress }));
  await page.route('**/api/v1/sessions/replay', async route => {
    const body = route.request().postDataJSON() as { source_path: string; events_path?: string; speed: string };
    replayRequests.push(body);
    await route.fulfill({
      status: 202,
      json: {
        session_id: 'replay-e2e-1',
        channel_id: null,
        source_mode: 'replay',
        replay_source_ref: body.source_path,
        replay_speed: 4,
        status: 'STREAMING',
        ws_status: 'REPLAY',
        started_at: '2026-12-30T10:30:00Z',
      },
    });
  });

  await page.route('**/api/v1/library/channels', route => route.fulfill({ json: libraryChannels }));
  await page.route('**/api/v1/library/channels/*/sessions*', route => route.fulfill({ json: librarySessions }));
  await page.route('**/api/v1/library/clips*', route =>
    route.fulfill({ json: { items: libraryClips, total: libraryClips.length, limit: 60, offset: 0 } }),
  );

  await page.route('**/api/v1/telemetry/summary?*', route => {
    const win = Number(new URL(route.request().url()).searchParams.get('window_minutes') || '60');
    return route.fulfill({
      json: unavailableLagMode
        ? {
            ...telemetry,
            window_minutes: win,
            kafka_consumer_lag: null,
            kafka_lag_source: 'unavailable',
            kafka_lag_reason: 'Broker probe unavailable and no recent Spark checkpoint or microbatch lag recorded.',
          }
        : { ...telemetry, window_minutes: win },
    });
  });

  await page.route('**/api/v1/operator/dataflow*', route => {
    const url = new URL(route.request().url());
    const sid = url.searchParams.get('session_id');
    const win = Number(url.searchParams.get('window_minutes') || '60');
    dataflowRequests.push({ session_id: sid, window_minutes: win });
    return route.fulfill({
      json: {
        ...operatorDataflow,
        scope: sid ? 'session' : 'global',
        session_id: sid,
        window_minutes: win,
      },
    });
  });

  await page.route(`**/api/v1/operator/sessions/${sessionId}/trace/summary`, route =>
    route.fulfill({ json: noTraceMode ? noTraceSessionSummary : sessionTraceSummary }),
  );

  await page.route(`**/api/v1/operator/sessions/${sessionId}/highlights/*/lineage*`, route => {
    const url = new URL(route.request().url());
    const offset = Number(url.searchParams.get('segment_offset') || '0');
    const isFailedClip = url.pathname.includes(pendingClipId);
    if (offset >= 10) {
      return route.fulfill({ json: highlightLineageNextSegments });
    }
    if (isFailedClip) {
      return route.fulfill({
        json: {
          ...highlightLineage,
          clip_id: pendingClipId,
          highlight_id: 'second',
          highlight_summary: {
            ...highlightLineage.highlight_summary,
            clip_id: pendingClipId,
            highlight_id: 'second',
            rank: 2,
            vlm_status: 'FAILED',
            product_name: null,
            price_text: null,
            promo_text: null,
          },
          steps: highlightLineage.steps.map(step =>
            step.step_number === 7
              ? {
                  ...step,
                  status: 'FAILED',
                  failed_count: 1,
                  succeeded_count: 0,
                  error_message: 'VLM provider request timed out after 3000ms',
                  spans: [operatorSessionTrace.spans[2]],
                }
              : step,
          ),
        },
      });
    }
    return route.fulfill({ json: highlightLineage });
  });

  await page.route(`**/api/v1/operator/sessions/${sessionId}/trace*`, route => {
    const url = new URL(route.request().url());
    if (url.pathname.endsWith('/trace/summary')) {
      return route.fallback();
    }
    const stage = url.searchParams.get('stage');
    const status = url.searchParams.get('status');
    const onlySlow = url.searchParams.get('only_slow_or_failed');
    const q = url.searchParams.get('q');
    const offset = Number(url.searchParams.get('offset') || '0');

    traceRequests.push({
      entity_type: url.searchParams.get('entity_type'),
      entity_id: url.searchParams.get('entity_id'),
      stage,
      status,
      only_slow_or_failed: onlySlow,
      q,
    });

    if (stage === 'vlm_enrich' && !onlySlow && !q) {
      if (offset >= 1) {
        return route.fulfill({
          json: {
            ...operatorSessionTrace,
            spans: [{ ...operatorSessionTrace.spans[2], trace_id: 104, worker_id: 'vlm-worker-2' }],
            total: 2,
            has_more: false,
            limit: 30,
            offset: 1,
          },
        });
      }
      return route.fulfill({
        json: {
          ...operatorSessionTrace,
          spans: [operatorSessionTrace.spans[2]],
          total: 2,
          has_more: true,
          limit: 30,
          offset: 0,
        },
      });
    }

    if (!stage && !status && !onlySlow && !q) {
      if (offset >= 3) {
        return route.fulfill({
          json: {
            ...operatorSessionTrace,
            spans: [{ ...operatorSessionTrace.spans[0], trace_id: 105, entity_id: '1' }],
            total: 4,
            has_more: false,
            limit: 30,
            offset: 3,
          },
        });
      }
      return route.fulfill({
        json: {
          ...operatorSessionTrace,
          total: 4,
          has_more: true,
          limit: 30,
          offset: 0,
        },
      });
    }

    return route.fulfill({ json: operatorSessionTrace });
  });

  await page.route('**/api/v1/operator/kafka', route =>
    route.fulfill({ json: kafkaUnavailableMode ? operatorKafkaUnavailable : operatorKafka }),
  );
  await page.route('**/api/v1/operator/services', route => route.fulfill({ json: operatorServices }));
  await page.route('**/api/v1/operator/logs*', route => {
    const url = new URL(route.request().url());
    const level = url.searchParams.get('level');
    const service = url.searchParams.get('service');
    const q = url.searchParams.get('q');
    const offset = Number(url.searchParams.get('offset') || '0');
    logRequests.push({
      level,
      service,
      session_id: url.searchParams.get('session_id'),
      q,
    });
    if (!level && !service && !q) {
      if (offset >= 2) {
        return route.fulfill({
          json: {
            total: 3,
            has_more: false,
            items: [
              {
                ...operatorLogs.items[1],
                id: 'trace-100',
                message: 'collect_segment succeeded for segment 0',
              },
            ],
          },
        });
      }
      return route.fulfill({ json: { ...operatorLogs, total: 3, has_more: true } });
    }
    return route.fulfill({ json: operatorLogs });
  });
  await page.route('**/api/v1/operator/retry', async route => {
    const body = route.request().postDataJSON() as {
      target_type: string;
      target_id: string;
      session_id?: string | null;
    };
    retryRequests.push(body);
    await route.fulfill({
      status: 202,
      json: {
        accepted: true,
        target_type: body.target_type,
        target_id: body.target_id,
        retry_queued_at: '2026-12-30T10:30:00Z',
      },
    });
  });

  await mockClipMedia(page, [
    sessionDetail.highlights[0].clip!.stream_url!,
    sessionDetail.highlights[1].clip!.stream_url!,
  ]);

  // 1A. User Session Detail header + clip-level Inspect in Operator Trace cross-links
  await page.goto(`/sessions/${sessionId}`);
  const headerTraceLink = page.getByRole('link', { name: /Inspect in Operator Trace/i }).first();
  await expect(headerTraceLink).toHaveAttribute('href', `/operator/sessions/${sessionId}/trace`);

  const clipTraceLink = page.getByTestId('clip-inspect-trace-link');
  await expect(clipTraceLink).toBeVisible();
  await clipTraceLink.click();

  await expect(page).toHaveURL(
    new RegExp(`/operator/sessions/${sessionId}/trace\\?view=highlight&clip_id=${sessionDetail.highlights[0].clip!.clip_id}`),
  );
  await expect(page.getByTestId('operator-mode-toggle')).toHaveAttribute('aria-checked', 'true');

  // 1B. Library Preview Modal clip-level cross-link
  await page.goto('/library');
  await page.getByTestId(`channel-folder-${libraryChannels[0].channel_id}`).click();
  await page.getByTestId('library-session-list').getByTestId(`session-folder-${librarySessions[0].session_id}`).click();
  await page.getByTestId('library-clip-list').getByRole('button', { name: 'Preview' }).click();
  const modalTraceLink = page.getByTestId('clip-preview-modal').getByTestId('clip-inspect-trace-link');
  await expect(modalTraceLink).toHaveAttribute(
    'href',
    `/operator/sessions/${libraryClips[0].session_id}/trace?view=highlight&clip_id=${libraryClips[0].clip_id}`,
  );
  await modalTraceLink.click();

  // 2. 2-Level Session Trace (/operator/sessions/:sessionId/trace and /operator/trace)
  await expect(page).toHaveURL(
    new RegExp(`/operator/sessions/${sessionId}/trace\\?view=highlight&clip_id=${libraryClips[0].clip_id}`),
  );
  await expect(page.getByTestId('operator-trace-page')).toBeVisible();
  const funnel = page.getByTestId('session-funnel-bar');
  await expect(funnel).toBeVisible();
  for (const label of ['Capture', 'STT', 'Encode', 'Model2', 'Expand', 'Cut', 'VLM']) {
    await expect(funnel).toContainText(label);
  }
  await expect(page.getByTestId('trace-tab-highlight')).toHaveAttribute('aria-selected', 'true');
  await expect(page.getByTestId('lineage-step-row')).toHaveCount(7);
  await page.getByTestId('lineage-step-expand-1').click();
  await expect(page.getByTestId('lineage-segment-span')).toHaveCount(10);
  await page.getByTestId('load-more-segments').click();
  await expect(page.getByTestId('lineage-segment-span')).toHaveCount(12);
  await expect(page.getByTestId('inspector-business-card')).toBeVisible();
  await expect(page.getByTestId('inspector-technical-card')).toBeVisible();
  await expect(
    page.getByTestId('trace-span-inspector').getByRole('link', { name: /Open Session in User Workspace/i }),
  ).toHaveAttribute('href', `/sessions/${sessionId}`);

  await captureScreenshot(page, 'trace-funnel-lineage-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'trace-lineage-mobile.png');
  await page.setViewportSize({ width: 1440, height: 900 });

  // Funnel stage click -> By Stage tab with stage expanded + Showing X of Y + Load more
  await page.getByTestId('funnel-stage-vlm_enrich').click();
  await expect(page.getByTestId('trace-tab-stage')).toHaveAttribute('aria-selected', 'true');
  await expect(page.getByTestId('stage-accordion-btn-vlm_enrich')).toHaveAttribute('aria-expanded', 'true');
  await expect(page.getByTestId('stage-accordion-panel')).toContainText('Showing 1 of 2 spans');
  await expect(page.getByTestId('load-more-stage-vlm_enrich')).toBeVisible();
  await captureScreenshot(page, 'trace-by-stage-desktop.png');
  await page.getByTestId('load-more-stage-vlm_enrich').click();
  await expect(page.getByTestId('stage-accordion-span-row')).toHaveCount(2);
  await expect(page.getByTestId('stage-accordion-panel')).toContainText('Showing 2 of 2 spans');

  // All Spans tab + clear stage filter + Showing X of Y + Load more + Filters + Retry
  await page.getByTestId('trace-tab-all').click();
  await page.getByRole('combobox', { name: 'Stage' }).selectOption('');
  await expect(page.getByTestId('trace-span-row')).toHaveCount(3);
  await expect(page.getByTestId('operator-trace-page')).toContainText('Showing 3 of 4 spans');
  await page.getByTestId('load-more-trace-spans').click();
  await expect(page.getByTestId('trace-span-row')).toHaveCount(4);
  await expect(page.getByTestId('operator-trace-page')).toContainText('Showing 4 of 4 spans');
  await page.getByRole('checkbox', { name: /Errors & Slow Only/i }).check();
  await page.getByPlaceholder(/Worker ID, error, metadata/i).fill('vlm');
  await expect.poll(() => traceRequests.some(r => r.only_slow_or_failed === 'true' && r.q === 'vlm')).toBe(true);

  await page.getByTestId('trace-span-row').nth(2).click();
  await expect(page.getByTestId('trace-span-inspector')).toContainText('VLM provider request timed out');
  await page.getByTestId('trace-span-retry-btn').click();
  await expect(page.getByTestId('trace-span-inspector')).toContainText('Queued clip_vlm retry');

  // Legacy deep link ?entity_type=clip&entity_id=<clipId> automatically opens Highlights tab for that clip
  await page.goto(`/operator/sessions/${sessionId}/trace?entity_type=clip&entity_id=${pendingClipId}`);
  await expect(page.getByTestId('trace-tab-highlight')).toHaveAttribute('aria-selected', 'true');
  await expect(page.getByTestId('trace-span-inspector')).toContainText('VLM provider request timed out after 3000ms');

  // Visit /operator/trace with no trace data -> honest missing-trace card, zero synthesized UI
  noTraceMode = true;
  await page.goto('/operator/trace');
  await expect(page.getByTestId('operator-trace-page')).toBeVisible();
  await expect(page.getByTestId('trace-no-data-card')).toContainText('before fine-grained trace instrumentation was enabled');
  await expect(page.getByTestId('trace-synthesized-banner')).toHaveCount(0);
  await expect(page.getByTestId('operator-trace-page')).not.toContainText(/synthesized/i);
  await captureScreenshot(page, 'trace-no-data-desktop.png');
  noTraceMode = false;

  // 3. Operator Overview (/operator)
  await page.goto('/operator');
  const overview = page.getByTestId('operator-overview-page');
  await expect(overview).toBeVisible();
  const healthGrid = page.getByTestId('service-health-grid');
  for (const label of ['PostgreSQL', 'MinIO', 'Kafka', 'Model service', 'Encoder', 'Model2', 'Expansion']) {
    await expect(healthGrid).toContainText(label);
  }
  await expect(overview).toContainText('1 active');
  await expect(overview).toContainText('3 completed');
  await expect(overview).toContainText('4 msgs');
  await expect(overview).toContainText('Broker lag unavailable; using latest Spark microbatch metric lag.');
  await expect(overview).toContainText('4.50 live min / wall min');
  await expect(overview).not.toContainText(/\bN\/A\b/);
  await expect(page.getByTestId('operator-alert-banner')).toContainText('1 DLQ message(s)');

  for (const href of [
    '/operator/dataflow',
    '/operator/trace',
    '/operator/kafka',
    '/operator/services',
    '/operator/telemetry',
    '/operator/logs',
  ]) {
    await expect(overview.locator(`a[href="${href}"]`).first()).toBeVisible();
  }

  await captureScreenshot(page, 'operator-overview-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'operator-overview-mobile.png');
  await page.setViewportSize({ width: 1440, height: 900 });

  // Developer Fixture Replay submission
  const replaySection = page.getByTestId('dev-replay-section');
  await replaySection.getByText(/Developer Fixture Replay/i).click();
  await replaySection.getByLabel(/Source path/i).fill('demo_fixture');
  await replaySection.getByRole('button', { name: /Launch replay/i }).click();
  await expect.poll(() => replayRequests.length).toBe(1);
  expect(replayRequests[0]).toEqual({ source_path: 'demo_fixture', events_path: undefined, speed: '4x' });
  await expect(replaySection.getByRole('link', { name: 'Open launched session' })).toHaveAttribute(
    'href',
    '/sessions/replay-e2e-1',
  );

  // Alert banner -> /operator/logs
  await page.getByTestId('operator-alert-banner').getByRole('link', { name: /Open Logs & Alerts/i }).click();
  await expect(page).toHaveURL(/\/operator\/logs$/);

  // 4. Data Flow DAG (/operator/dataflow)
  await page.goto('/operator/dataflow');
  const dfPage = page.getByTestId('operator-dataflow-page');
  await expect(dfPage).toBeVisible();
  for (const nodeId of ['collector', 'stt', 'encoder', 'spark_p1', 'spark_p2', 'cutter', 'vlm_worker']) {
    await expect(page.getByTestId(`dag-node-${nodeId}`)).toBeVisible();
  }
  for (const topic of [
    'livestream.media.segments',
    'livestream.frames.ready',
    'livestream.highlights.seeds',
    'livestream.highlights.ready',
    'livestream.clips.cut',
    'livestream.clips.ready',
    'livestream.pipeline.dlq',
  ]) {
    await expect(dfPage).toContainText(topic);
  }
  await expect(dfPage).toContainText('ms');

  // Window and Scope selectors
  await page.getByRole('combobox', { name: 'Window' }).selectOption('15');
  await expect.poll(() => dataflowRequests.some(r => r.window_minutes === 15)).toBe(true);
  await page.getByRole('combobox', { name: 'Scope' }).selectOption(sessionId);
  await expect.poll(() => dataflowRequests.some(r => r.session_id === sessionId)).toBe(true);

  await page.getByTestId('dag-node-vlm_worker').click();
  await expect(page.getByTestId('dag-node-detail')).toContainText('Async VLM Worker');
  await expect(page.getByTestId('dag-node-detail')).toContainText('vlm-worker-1');
  await expect(page.getByTestId('dag-node-detail').getByRole('link', { name: /Open Session/i })).toHaveAttribute(
    'href',
    `/sessions/${sessionId}`,
  );

  // Switch back to Global 60m and verify SSE Pause / Resume buffering without mutating until Apply updates
  await page.getByRole('combobox', { name: 'Scope' }).selectOption('');
  await page.getByRole('combobox', { name: 'Window' }).selectOption('60');
  await expect(dfPage).toContainText('Scope: global (60m)');

  await page.getByTestId('operator-stream-toggle').click();
  await expect(page.getByTestId('operator-stream-toggle')).toContainText('Resume Live Stream');
  await page.evaluate(
    updated => {
      const scope = window as unknown as { __emitOperator: (type: string, data: object) => void };
      scope.__emitOperator('dataflow.snapshot', updated);
    },
    {
      ...operatorDataflow,
      nodes: operatorDataflow.nodes.map(n =>
        n.node_id === 'vlm_worker' ? { ...n, in_count: 99, queue_depth: 9 } : n,
      ),
    },
  );
  await expect(page.getByTestId('operator-stream-buffered')).toContainText('1 buffered');
  await expect(page.getByTestId('dag-node-vlm_worker')).not.toContainText('99 / 1');
  await page.getByTestId('operator-stream-apply').click();
  await expect(page.getByTestId('dag-node-vlm_worker')).toContainText('99 / 1');
  await page.getByTestId('operator-stream-toggle').click();

  await captureScreenshot(page, 'operator-dataflow-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'operator-dataflow-mobile.png');
  await page.setViewportSize({ width: 1440, height: 900 });

  // 5. Brokers & Queues (/operator/kafka) - 7 topics, partition expand, DLQ retry, unavailable banner
  await page.goto('/operator/kafka');
  await expect(page.getByTestId('operator-kafka-page')).toBeVisible();
  await expect(page.getByTestId('kafka-topic-row')).toHaveCount(7);
  await page.getByTestId('kafka-topic-row').first().getByRole('button', { name: /2 part\./i }).click();
  await expect(page.getByText('Low Offset')).toBeVisible();
  await expect(page.getByText('High Offset')).toBeVisible();
  await expect(page.getByText('Message Count')).toBeVisible();
  await expect(page.getByTestId('spark-checkpoint-card')).toContainText('livestream.frames.ready');
  await expect(page.getByTestId('spark-checkpoint-card')).toContainText('#42');
  await page.getByTestId('dlq-preview-panel').getByRole('button', { name: 'Retry' }).click();
  await expect(page.getByTestId('dlq-preview-panel')).toContainText('Queued clip_vlm retry');
  await expect(page.getByTestId('dlq-preview-panel').getByRole('link', { name: 'Session' })).toHaveAttribute(
    'href',
    `/sessions/${sessionId}`,
  );
  await captureScreenshot(page, 'operator-kafka-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'operator-kafka-mobile.png');
  const kafkaPartitionsBtnBox = await page
    .getByTestId('kafka-topic-row')
    .first()
    .getByRole('button', { name: /2 part\./i })
    .boundingBox();
  expect(kafkaPartitionsBtnBox, 'Kafka partitions button should be within 390px mobile viewport').not.toBeNull();
  expect(
    kafkaPartitionsBtnBox!.x + kafkaPartitionsBtnBox!.width,
    'Kafka topic row controls must not clip past 390px mobile viewport',
  ).toBeLessThanOrEqual(390);
  await page.setViewportSize({ width: 1440, height: 900 });

  kafkaUnavailableMode = true;
  await page.getByRole('button', { name: 'Refresh' }).click();
  await expect(page.getByTestId('kafka-probe-banner')).toContainText('unavailable (broker_unreachable)');
  await expect(page.getByTestId('operator-kafka-page')).not.toContainText(/\bN\/A\b/);
  await captureScreenshot(page, 'operator-kafka-unavailable-desktop.png');

  // 6. Services & Models (/operator/services)
  await page.goto('/operator/services');
  await expect(page.getByTestId('operator-services-page')).toBeVisible();
  for (const svc of ['api', 'collector', 'stt', 'model-service', 'spark', 'cutter', 'vlm-worker']) {
    await expect(page.getByTestId(`service-card-${svc}`)).toBeVisible();
  }
  await expect(page.getByTestId('service-card-api')).toContainText('api_port');
  await expect(page.getByTestId('loaded-models-table')).toContainText('siglip-v1');
  await expect(page.getByTestId('loaded-models-table')).toContainText('model2-v1');
  await expect(page.getByTestId('loaded-models-table')).toContainText('head-v1');
  await expect(page.getByTestId('loaded-models-table')).toContainText('gemini-2.5-flash');
  await captureScreenshot(page, 'operator-services-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'operator-services-mobile.png');
  const modelStatusCellBox = await page
    .getByTestId('loaded-models-table')
    .getByText('4 ms')
    .first()
    .boundingBox();
  expect(modelStatusCellBox, 'Loaded model latency should be within 390px mobile viewport').not.toBeNull();
  expect(
    modelStatusCellBox!.x + modelStatusCellBox!.width,
    'Loaded Model Versions columns must not clip past 390px mobile viewport',
  ).toBeLessThanOrEqual(390);
  await page.setViewportSize({ width: 1440, height: 900 });

  // 7. Split System Telemetry (/operator/telemetry & /telemetry alias + unavailable lag reason)
  await page.goto('/operator/telemetry');
  await expect(page.getByTestId('per-stage-latency-chart')).toBeVisible();
  await expect(page.getByTestId('e2e-latency-chart')).toBeVisible();
  await expect(page.getByTestId('per-stage-latency-chart')).toContainText('p50 (ms)');
  await expect(page.getByTestId('per-stage-latency-chart')).toContainText('p95 (ms)');
  await expect(page.getByTestId('per-stage-latency-chart')).toContainText('avg (ms)');
  await expect(page.getByTestId('e2e-latency-chart')).toContainText('p50 (s)');
  await expect(page.getByTestId('e2e-latency-chart')).toContainText('p95 (s)');
  await expect(page.getByTestId('e2e-latency-chart')).toContainText('avg (s)');
  await expect(page.getByTestId('throughput-explanation-card')).toContainText('4.50 live min / wall min');
  await expect(page.getByTestId('deployment-mode-chart')).toBeVisible();
  await expect(page.getByTestId('deployment-mode-chart')).toContainText('Served AI');
  await expect(page.getByTestId('deployment-mode-chart')).toContainText('Embedded AI');
  await captureScreenshot(page, 'operator-telemetry-desktop.png');

  // Fresh mobile viewport load for telemetry charts to verify real mobile layout (not mid-resize animation)
  await page.setViewportSize({ width: 390, height: 844 });
  unavailableLagMode = true;
  await page.goto('/telemetry');
  await expect(page.getByTestId('kafka-lag-gauge')).toContainText('Unavailable');
  await expect(page.getByTestId('kafka-lag-gauge')).toContainText(
    'Broker probe unavailable and no recent Spark checkpoint or microbatch lag recorded.',
  );
  await expect(page.getByTestId('kafka-lag-gauge')).not.toContainText(/\bN\/A\b/);
  await page.waitForTimeout(800);
  await captureScreenshot(page, 'operator-telemetry-mobile.png');
  await page.setViewportSize({ width: 1440, height: 900 });
  unavailableLagMode = false;

  // 8. Logs & Alerts (/operator/logs) + Load more + filters + Pause/Resume SSE + retry + cross-link to /sessions/:sessionId
  await page.goto('/operator/logs');
  await expect(page.getByTestId('operator-logs-page')).toBeVisible();
  await expect(page.getByTestId('operator-log-row')).toHaveCount(2);
  await expect(page.getByTestId('operator-logs-page')).toContainText('Showing 2 of 3 events');
  await page.getByTestId('load-more-logs').click();
  await expect(page.getByTestId('operator-log-row')).toHaveCount(3);
  await expect(page.getByTestId('operator-logs-page')).toContainText('Showing 3 of 3 events');
  await expect(page.getByTestId('load-more-logs')).toHaveCount(0);

  await page.getByLabel('Level').selectOption('error');
  await page.getByLabel('Service').selectOption('vlm-worker');
  await expect.poll(() => logRequests.some(r => r.level === 'error' && r.service === 'vlm-worker')).toBe(true);

  await expect(page.getByTestId('operator-stream-toggle')).toContainText('Pause Live Stream');
  await page.getByTestId('operator-stream-toggle').click();
  await expect(page.getByTestId('operator-stream-toggle')).toContainText('Resume Live Stream');
  await page.evaluate(
    ([sid, cid]) => {
      const scope = window as unknown as { __emitOperator: (type: string, data: object) => void };
      scope.__emitOperator('alert.raised', {
        severity: 'error',
        session_id: sid,
        stage: 'vlm_enrich',
        service_name: 'vlm-worker',
        entity_type: 'clip',
        entity_id: cid,
        message: 'Live SSE VLM rate-limit alert',
        timestamp: '2026-12-30T10:25:00Z',
      });
    },
    [sessionId, pendingClipId],
  );
  await expect(page.getByTestId('operator-stream-buffered')).toContainText('1 buffered');
  await expect(page.getByTestId('operator-logs-page')).not.toContainText('Live SSE VLM rate-limit alert');
  await page.getByTestId('operator-stream-apply').click();
  await expect(page.getByTestId('operator-logs-page')).toContainText('Live SSE VLM rate-limit alert');
  await expect(page.getByTestId('operator-log-row')).toHaveCount(3);

  await page.getByTestId('operator-retry-btn').first().click();
  await expect(page.getByTestId('operator-logs-page')).toContainText('Retry queued');
  await captureScreenshot(page, 'operator-logs-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'operator-logs-mobile.png');
  await page.setViewportSize({ width: 1440, height: 900 });

  await expect(page.getByTestId('operator-log-row').first().getByRole('link', { name: 'Trace' })).toHaveAttribute(
    'href',
    new RegExp(`/operator/sessions/${sessionId}/trace`),
  );
  await page.getByTestId('operator-log-row').first().getByRole('link', { name: 'Session' }).click();
  await expect(page).toHaveURL(new RegExp(`/sessions/${sessionId}$`));
  await verifyLayout(page);

  expect(retryRequests.length).toBeGreaterThanOrEqual(3);
  expect(errors).toEqual([]);
});

test('delayed Operator Trace and Logs responses render role=status skeletons cleanly', async ({ page }) => {
  let releaseSummary!: () => void;
  const summaryGate = new Promise<void>(resolve => {
    releaseSummary = resolve;
  });
  let releaseLogs!: () => void;
  const logsGate = new Promise<void>(resolve => {
    releaseLogs = resolve;
  });

  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route('**/api/v1/operator/stream', route => route.fulfill({ status: 204 }));
  await page.route(/\/api\/v1\/sessions(\?.*)?$/, route => route.fulfill({ json: [sessionDetail] }));
  await page.route(`**/api/v1/operator/sessions/${sessionId}/trace/summary`, async route => {
    await summaryGate;
    await route.fulfill({ json: sessionTraceSummary });
  });
  await page.route(`**/api/v1/operator/sessions/${sessionId}/highlights/*/lineage*`, route =>
    route.fulfill({ json: highlightLineage }),
  );
  await page.route('**/api/v1/operator/logs*', async route => {
    await logsGate;
    await route.fulfill({ json: operatorLogs });
  });

  await page.goto(`/operator/sessions/${sessionId}/trace`);
  await expect(page.getByRole('status').first()).toBeVisible();
  await expect(page.getByText('Loading...')).toHaveCount(0);
  releaseSummary();
  await expect(page.getByTestId('session-funnel-bar')).toBeVisible();

  await page.goto('/operator/logs');
  await expect(page.getByRole('status', { name: /Loading.*logs/i })).toBeVisible();
  await expect(page.getByText('Loading...')).toHaveCount(0);
  releaseLogs();
  await expect(page.getByTestId('operator-log-row')).toHaveCount(2);
});
