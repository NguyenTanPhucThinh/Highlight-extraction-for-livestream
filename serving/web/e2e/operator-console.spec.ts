import { expect, test } from '@playwright/test';
import {
  health,
  operatorDataflow,
  operatorKafka,
  operatorKafkaUnavailable,
  operatorLogs,
  operatorServices,
  operatorSessionTrace,
  sessionDetail,
  sessionId,
  sessionProgress,
  telemetry,
} from '../src/test/fixtures';
import { captureScreenshot, mockClipMedia, verifyLayout } from './helpers';

test('Operator Console all 7 screens, SSE pause/resume, targeted retry, split telemetry, and bidirectional cross-links', async ({
  page,
}) => {
  const errors: string[] = [];
  page.on('pageerror', error => errors.push(error.message));

  let kafkaUnavailableMode = false;
  const retryRequests: Array<{ target_type: string; target_id: string; session_id?: string | null }> = [];
  const pendingClipId = sessionDetail.highlights[1].clip!.clip_id;

  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route('**/api/v1/sessions/stream', route => route.fulfill({ status: 204 }));
  await page.route('**/api/v1/operator/stream', route =>
    route.fulfill({
      contentType: 'text/event-stream',
      body: [
        `id: 1\nevent: alert.raised\ndata: ${JSON.stringify({
          severity: 'error',
          session_id: sessionId,
          stage: 'vlm_enrich',
          service_name: 'vlm-worker',
          entity_type: 'clip',
          entity_id: pendingClipId,
          message: 'Live SSE VLM rate-limit alert',
          timestamp: '2026-12-30T10:25:00Z',
        })}`,
        '',
        '',
      ].join('\n'),
    }),
  );

  await page.route('**/api/v1/sessions', route => route.fulfill({ json: [sessionDetail] }));
  await page.route(`**/api/v1/sessions/${sessionId}`, route => route.fulfill({ json: sessionDetail }));
  await page.route(`**/api/v1/sessions/${sessionId}/progress`, route => route.fulfill({ json: sessionProgress }));
  await page.route('**/api/v1/telemetry/summary?*', route =>
    route.fulfill({
      json: {
        ...telemetry,
        window_minutes: Number(new URL(route.request().url()).searchParams.get('window_minutes') || '60'),
      },
    }),
  );
  await page.route('**/api/v1/operator/dataflow*', route => {
    const url = new URL(route.request().url());
    const sid = url.searchParams.get('session_id');
    const win = Number(url.searchParams.get('window_minutes') || '60');
    return route.fulfill({
      json: {
        ...operatorDataflow,
        scope: sid ? 'session' : 'global',
        session_id: sid,
        window_minutes: win,
      },
    });
  });
  await page.route(`**/api/v1/operator/sessions/${sessionId}/trace*`, route =>
    route.fulfill({ json: operatorSessionTrace }),
  );
  await page.route('**/api/v1/operator/kafka', route =>
    route.fulfill({ json: kafkaUnavailableMode ? operatorKafkaUnavailable : operatorKafka }),
  );
  await page.route('**/api/v1/operator/services', route => route.fulfill({ json: operatorServices }));
  await page.route('**/api/v1/operator/logs*', route => route.fulfill({ json: operatorLogs }));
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

  // 1. User Session Detail -> clip-level Inspect in Operator Trace deep link
  await page.goto(`/sessions/${sessionId}`);
  const clipTraceLink = page.getByTestId('clip-inspect-trace-link');
  await expect(clipTraceLink).toBeVisible();
  await clipTraceLink.click();

  await expect(page).toHaveURL(
    new RegExp(`/operator/sessions/${sessionId}/trace\\?entity_id=${sessionDetail.highlights[0].clip!.clip_id}&entity_type=clip`),
  );
  await expect(page.getByTestId('operator-mode-toggle')).toHaveAttribute('aria-checked', 'true');
  await expect(page.getByTestId('operator-trace-page')).toBeVisible();
  await expect(page.getByTestId('trace-span-row')).toHaveCount(3);
  await expect(page.getByTestId('trace-span-inspector')).toContainText('clip_cut');
  await captureScreenshot(page, 'operator-trace-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'operator-trace-mobile.png');
  await page.setViewportSize({ width: 1440, height: 900 });

  // Select failed VLM span and trigger Retry
  await page.getByTestId('trace-span-row').nth(2).click();
  await expect(page.getByTestId('trace-span-inspector')).toContainText('VLM provider request timed out');
  await page.getByTestId('trace-span-retry-btn').click();
  await expect(page.getByTestId('trace-span-inspector')).toContainText('Queued clip_vlm retry');

  // 2. Operator Overview (/operator)
  await page.goto('/operator');
  await expect(page.getByTestId('operator-overview-page')).toBeVisible();
  await expect(page.getByTestId('operator-alert-banner')).toContainText('1 DLQ message(s)');
  await expect(page.getByText('4.50 live min / wall min')).toBeVisible();
  await captureScreenshot(page, 'operator-overview-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'operator-overview-mobile.png');
  await page.setViewportSize({ width: 1440, height: 900 });

  // 3. Data Flow DAG (/operator/dataflow)
  await page.goto('/operator/dataflow');
  await expect(page.getByTestId('operator-dataflow-page')).toBeVisible();
  await page.getByTestId('dag-node-vlm_worker').click();
  await expect(page.getByTestId('dag-node-detail')).toContainText('Async VLM Worker');
  await expect(page.getByTestId('dag-node-detail')).toContainText('vlm-worker-1');
  await captureScreenshot(page, 'operator-dataflow-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'operator-dataflow-mobile.png');
  await page.setViewportSize({ width: 1440, height: 900 });

  // 4. Brokers & Queues (/operator/kafka) - 7 topics, partition expand, DLQ retry, unavailable banner
  await page.goto('/operator/kafka');
  await expect(page.getByTestId('operator-kafka-page')).toBeVisible();
  await expect(page.getByTestId('kafka-topic-row')).toHaveCount(7);
  await page.getByTestId('kafka-topic-row').first().getByRole('button', { name: /2 part\./i }).click();
  await expect(page.getByText('Low Offset')).toBeVisible();
  await expect(page.getByTestId('spark-checkpoint-card')).toContainText('livestream.frames.ready');
  await page.getByTestId('dlq-preview-panel').getByRole('button', { name: 'Retry' }).click();
  await expect(page.getByTestId('dlq-preview-panel')).toContainText('Queued clip_vlm retry');
  await captureScreenshot(page, 'operator-kafka-desktop.png');

  kafkaUnavailableMode = true;
  await page.getByRole('button', { name: 'Refresh' }).click();
  await expect(page.getByTestId('kafka-probe-banner')).toContainText('unavailable (broker_unreachable)');
  await captureScreenshot(page, 'operator-kafka-unavailable-desktop.png');

  // 5. Services & Models (/operator/services)
  await page.goto('/operator/services');
  await expect(page.getByTestId('operator-services-page')).toBeVisible();
  for (const svc of ['api', 'collector', 'stt', 'model-service', 'spark', 'cutter', 'vlm-worker']) {
    await expect(page.getByTestId(`service-card-${svc}`)).toBeVisible();
  }
  await expect(page.getByTestId('loaded-models-table')).toContainText('siglip-v1');
  await expect(page.getByTestId('loaded-models-table')).toContainText('gemini-2.5-flash');
  await captureScreenshot(page, 'operator-services-desktop.png');

  // 6. Split System Telemetry (/operator/telemetry)
  await page.goto('/operator/telemetry');
  await expect(page.getByTestId('per-stage-latency-chart')).toBeVisible();
  await expect(page.getByTestId('e2e-latency-chart')).toBeVisible();
  await expect(page.getByTestId('throughput-explanation-card')).toContainText('4.50 live min / wall min');
  await expect(page.getByTestId('deployment-mode-chart')).toBeVisible();
  await captureScreenshot(page, 'operator-telemetry-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'operator-telemetry-mobile.png');
  await page.setViewportSize({ width: 1440, height: 900 });

  // 7. Logs & Alerts (/operator/logs) + Pause/Resume SSE + cross-link back to /sessions/:sessionId
  await page.goto('/operator/logs');
  await expect(page.getByTestId('operator-logs-page')).toBeVisible();
  await expect(page.getByTestId('operator-stream-toggle')).toContainText('Pause Live Stream');
  await page.getByTestId('operator-stream-toggle').click();
  await expect(page.getByTestId('operator-stream-toggle')).toContainText('Resume Live Stream');
  await page.getByTestId('operator-retry-btn').first().click();
  await expect(page.getByTestId('operator-logs-page')).toContainText('Retry queued');
  await captureScreenshot(page, 'operator-logs-desktop.png');

  await page.getByTestId('operator-log-row').first().getByRole('link', { name: 'Session' }).click();
  await expect(page).toHaveURL(new RegExp(`/sessions/${sessionId}$`));
  await verifyLayout(page);

  expect(retryRequests.length).toBeGreaterThanOrEqual(3);
  expect(errors).toEqual([]);
});
