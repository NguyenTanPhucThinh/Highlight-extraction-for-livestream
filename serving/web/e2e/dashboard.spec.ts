import { expect, test } from '@playwright/test';
import type { Page } from '@playwright/test';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { channels, health, sessionDetail, sessionId, telemetry } from '../src/test/fixtures';

const ONE_PIXEL_PNG = Buffer.from(
  'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==',
  'base64',
);

async function verifyLayout(page: Page) {
  expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBe(0);
  expect(await page.locator('body').innerText()).not.toMatch(/\b(?:undefined|null|NaN)\b|\[object Object\]/);
  expect(
    await page.locator('img').evaluateAll(
      images =>
        images.filter(image => !(image as HTMLImageElement).complete || !(image as HTMLImageElement).naturalWidth).length,
    ),
  ).toBe(0);
}

async function capture(page: Page, filename: string) {
  await page.evaluate(() => document.fonts.ready);
  await verifyLayout(page);
  const directory = process.env.DASHBOARD_SCREENSHOT_DIR;
  if (directory) {
    await mkdir(directory, { recursive: true });
    await page.screenshot({ path: join(directory, filename), fullPage: true, animations: 'disabled' });
  }
}

test('manages watchlist, launches Live Replay, reconciles SSE, inspects 2-phase clips, and checks 10-stage telemetry', async ({
  page,
}) => {
  const errors: string[] = [];
  page.on('pageerror', error => errors.push(error.message));

  let channelRows = [...channels];
  let processedSegments = 6;
  let processedMinutes = 1.0;
  let sessionStatus: typeof sessionDetail.status = 'STREAMING';
  let deleted = false;
  let publishUpdate!: () => void;
  const update = new Promise<void>(resolve => {
    publishUpdate = resolve;
  });

  const clip = sessionDetail.highlights[0].clip!;
  const replayId = '44444444-5555-4666-8777-888888888888';

  await page.route('**/api/v1/sessions/stream', async route => {
    await update;
    await route.fulfill({
      contentType: 'text/event-stream',
      body: `retry: 60000\nevent: session.progress\ndata: ${JSON.stringify({
        session_id: sessionId,
        status: sessionStatus,
        processed_segments: processedSegments,
        processed_minutes: processedMinutes,
      })}\n\n`,
    });
  });

  await page.route('**/api/v1/channels', async route => {
    if (route.request().method() === 'POST') {
      const payload = route.request().postDataJSON() as {
        unique_id: string;
        display_name?: string;
        poll_interval_sec?: number;
      };
      const normalized = payload.unique_id.replace(/^@/, '').toLowerCase();
      const created = {
        ...channels[0],
        channel_id: '33333333-4444-4555-8666-777777777777',
        unique_id: normalized,
        display_name: payload.display_name ?? null,
        poll_interval_sec: payload.poll_interval_sec ?? 30,
        live_status: 'OFFLINE' as const,
        active_session_id: null,
      };
      channelRows = [created, ...channelRows];
      await route.fulfill({ status: 201, json: created });
      return;
    }
    await route.fulfill({ json: channelRows });
  });

  await page.route('**/api/v1/channels/*', async route => {
    const id = route.request().url().split('/').at(-1)!;
    if (route.request().method() === 'PATCH') {
      const patch = route.request().postDataJSON() as { enabled?: boolean };
      channelRows = channelRows.map(item =>
        item.channel_id === id ? { ...item, enabled: patch.enabled ?? item.enabled } : item,
      );
      const updated = channelRows.find(item => item.channel_id === id);
      await route.fulfill({ json: updated });
      return;
    }
    if (route.request().method() === 'DELETE') {
      channelRows = channelRows.filter(item => item.channel_id !== id);
      await route.fulfill({ json: { channel_id: id, deleted: true } });
    }
  });

  await page.route('**/api/v1/sessions', route =>
    route.fulfill({
      json: deleted
        ? []
        : [{ ...sessionDetail, processed_segments: processedSegments, processed_minutes: processedMinutes, status: sessionStatus }],
    }),
  );

  await page.route('**/api/v1/sessions/replay', async route => {
    const body = route.request().postDataJSON() as { source_path: string; speed: string };
    await route.fulfill({
      status: 202,
      json: {
        session_id: replayId,
        channel_id: null,
        source_mode: 'replay',
        replay_source_ref: body.source_path,
        replay_speed: body.speed === '4x' ? 4 : 1,
        status: 'RECORDING',
        ws_status: 'REPLAY',
        started_at: sessionDetail.started_at,
      },
    });
  });

  await page.route(`**/api/v1/sessions/${sessionId}/stop`, async route => {
    sessionStatus = 'READY';
    await route.fulfill({ json: { session_id: sessionId, status: 'FINALIZING', stopped: true } });
  });

  await page.route(`**/api/v1/sessions/${sessionId}`, async route => {
    if (route.request().method() === 'DELETE') {
      deleted = true;
      await route.fulfill({ json: { session_id: sessionId, deleted: true, deleted_objects: 3 } });
      return;
    }
    await route.fulfill({
      json: { ...sessionDetail, processed_segments: processedSegments, processed_minutes: processedMinutes, status: sessionStatus },
    });
  });

  await page.route('**/api/v1/telemetry/summary?*', route =>
    route.fulfill({
      json: {
        ...telemetry,
        window_minutes: Number(new URL(route.request().url()).searchParams.get('window_minutes')),
      },
    }),
  );
  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route(`**${clip.stream_url}`, route =>
    route.fulfill({
      status: 206,
      contentType: 'video/mp4',
      headers: { 'Content-Range': 'bytes 0-0/1', 'Accept-Ranges': 'bytes' },
      body: Buffer.from([0]),
    }),
  );
  await page.route(`**${sessionDetail.highlights[1].clip!.stream_url}`, route =>
    route.fulfill({
      status: 206,
      contentType: 'video/mp4',
      headers: { 'Content-Range': 'bytes 0-0/1', 'Accept-Ranges': 'bytes' },
      body: Buffer.from([0]),
    }),
  );
  await page.route('**/api/v1/clips/*/product-image', route =>
    route.fulfill({ status: 200, contentType: 'image/png', body: ONE_PIXEL_PNG }),
  );

  try {
    await page.goto('/');
    const queue = page.getByTestId('session-queue-table');
    await expect(queue.getByRole('row').filter({ hasText: '@shop_live' })).toBeVisible();
    await expect(page.getByText('API degraded')).toBeVisible();

    const addForm = page.getByTestId('add-channel-form');
    await addForm.getByLabel('TikTok @handle or LIVE URL').fill('@beauty_vn');
    await addForm.getByRole('button', { name: 'Add channel' }).click();
    await expect(page.getByTestId('channel-row').filter({ hasText: '@beauty_vn' })).toBeVisible();
    await page.getByRole('button', { name: 'Pause @beauty_vn' }).click();
    await expect(page.getByTestId('channel-row').filter({ hasText: '@beauty_vn' })).toContainText('paused');

    const replayForm = page.getByTestId('replay-launcher-form');
    await replayForm.getByLabel('Source path').fill('demo_fixture');
    await replayForm.getByLabel('Speed').selectOption('4x');
    await replayForm.getByRole('button', { name: 'Launch replay' }).click();
    await expect(page.getByText('Replay started (demo_fixture)')).toBeVisible();

    await capture(page, '01-workspace-desktop.png');
    await page.setViewportSize({ width: 390, height: 844 });
    await capture(page, '02-workspace-mobile.png');
    await page.setViewportSize({ width: 1440, height: 900 });

    processedSegments = 12;
    processedMinutes = 2.0;
    publishUpdate();
    await expect(queue.getByRole('row').filter({ hasText: '@shop_live' })).toContainText('2.0 min');

    const [media] = await Promise.all([
      page.waitForRequest(request => new URL(request.url()).pathname === clip.stream_url),
      queue.getByRole('link', { name: '@shop_live', exact: true }).click(),
    ]);
    await expect(page.getByTestId('short-clip-video')).toHaveAttribute('src', clip.stream_url!);
    expect(media.headers().range).toMatch(/^bytes=/);
    await expect(page.getByTestId('clip-download-link')).toHaveAttribute('href', clip.download_url!);
    await expect(page.getByTestId('five-second-timeline')).toBeVisible();
    await expect(page.getByTestId('probe-window-overlay')).toBeVisible();
    await expect(page.getByTestId('clip-vlm-card')).toContainText('Ao thun cotton form rong');
    await expect(page.getByTestId('clip-vlm-card')).toContainText('99.000d');
    await capture(page, '03-session-detail-desktop.png');

    await page.getByRole('button', { name: 'Select highlight #2' }).click();
    await expect(page.getByTestId('clip-vlm-card')).toContainText(/Enriching product name, price, and promo/i);

    await page.getByRole('link', { name: 'Telemetry' }).click();
    await expect(page.getByTestId('service-health-grid')).toContainText('Degraded');
    await expect(page.getByTestId('service-health-grid')).toContainText('Encoder');
    await expect(page.getByTestId('service-health-grid')).toContainText('Model2');
    await expect(page.getByTestId('service-health-grid')).toContainText('Expansion');
    await expect(page.getByTestId('latency-percentile-chart')).toContainText('p95');
    await expect(page.getByRole('region', { name: 'Deployment mode comparison' })).toContainText('Served AI');
    await capture(page, '04-telemetry-desktop.png');

    const windowChange = page.waitForResponse('**/api/v1/telemetry/summary?window_minutes=15');
    await page.getByRole('combobox', { name: 'Window' }).selectOption('15');
    expect((await windowChange).ok()).toBe(true);

    await page.getByRole('link', { name: 'Workspace', exact: true }).click();
    await queue.getByTestId('stop-session-btn').click();
    await expect(queue.getByTestId('delete-session-btn')).toBeEnabled();
    page.once('dialog', dialog => dialog.accept());
    await queue.getByTestId('delete-session-btn').click();
    await expect(page.getByText(/No sessions yet/)).toBeVisible();
    expect(errors).toEqual([]);
  } finally {
    publishUpdate();
  }
});
