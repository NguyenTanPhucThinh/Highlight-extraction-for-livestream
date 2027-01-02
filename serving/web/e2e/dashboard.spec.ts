import { expect, test } from '@playwright/test';
import {
  channels,
  collectorSettings,
  exportJobs,
  health,
  libraryChannels,
  libraryClips,
  librarySessions,
  operatorDataflow,
  sessionDetail,
  sessionId,
  sessionProgress,
  telemetry,
} from '../src/test/fixtures';
import { captureScreenshot, mockClipMedia, verifyLayout } from './helpers';

test('sidebar navigation, Operator Mode persistence, Live Overview, Channels, Sessions, and Chunked Upload Drawer', async ({
  page,
}) => {
  const errors: string[] = [];
  page.on('pageerror', error => errors.push(error.message));

  let channelRows = [...channels];
  let collectorCap = collectorSettings;
  let sessionRows = [
    sessionDetail,
    {
      ...sessionDetail,
      session_id: '77777777-8888-4999-8aaa-bbbbbbbbbbbb',
      channel_id: null,
      unique_id: 'uploaded_demo',
      source_mode: 'replay' as const,
      room_title: 'Uploaded skincare demo',
      replay_source_ref: 's3://highlights/uploads/demo/',
      status: 'READY' as const,
      ws_status: 'REPLAY' as const,
      highlights_finalized: true,
      clip_count: 1,
    },
  ];
  const uploadedSessionId = '99999999-aaaa-4bbb-8ccc-dddddddddddd';
  let uploadAborted = false;

  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route('**/api/v1/operator/stream', route => route.fulfill({ status: 204 }));
  await page.route('**/api/v1/operator/dataflow*', route => route.fulfill({ json: operatorDataflow }));
  await page.route('**/api/v1/sessions/stream', route =>
    route.fulfill({
      contentType: 'text/event-stream',
      body: `retry: 60000\nevent: session.progress\ndata: ${JSON.stringify({
        session_id: sessionId,
        status: 'STREAMING',
        processed_segments: 8,
        processed_minutes: 1.5,
      })}\n\n`,
    }),
  );

  await page.route('**/api/v1/channels', async route => {
    if (route.request().method() === 'POST') {
      const payload = route.request().postDataJSON() as {
        unique_id: string;
        display_name?: string;
        priority?: 'high' | 'normal' | 'low';
        group_name?: string | null;
        poll_interval_sec?: number;
      };
      const normalized = payload.unique_id.replace(/^@/, '').toLowerCase();
      const created = {
        ...channels[1],
        channel_id: '33333333-4444-4555-8666-777777777777',
        unique_id: normalized,
        display_name: payload.display_name ?? null,
        priority: payload.priority ?? 'normal',
        group_name: payload.group_name ?? null,
        poll_interval_sec: payload.poll_interval_sec ?? 30,
        skip_reason: null,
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
    if (id === 'bulk') {
      await route.fallback();
      return;
    }
    if (route.request().method() === 'PATCH') {
      const patch = route.request().postDataJSON() as Record<string, unknown>;
      channelRows = channelRows.map(item => (item.channel_id === id ? { ...item, ...patch } : item));
      await route.fulfill({ json: channelRows.find(item => item.channel_id === id) });
      return;
    }
    if (route.request().method() === 'DELETE') {
      channelRows = channelRows.filter(item => item.channel_id !== id);
      await route.fulfill({ json: { channel_id: id, deleted: true } });
    }
  });

  await page.route('**/api/v1/channels/bulk', async route => {
    const body = route.request().postDataJSON() as { items: Array<{ unique_id: string }> };
    const bulkChannel = {
      ...channels[1],
      channel_id: '44444444-5555-4666-8777-888888888888',
      unique_id: 'bulk_beauty',
      display_name: 'Bulk Beauty',
      priority: 'high' as const,
      group_name: 'beauty',
      skip_reason: null,
    };
    channelRows = [bulkChannel, ...channelRows];
    await route.fulfill({
      json: {
        created_count: 1,
        updated_count: 0,
        skipped_count: 1,
        invalid_count: 1,
        results: [
          { input: body.items[0]?.unique_id ?? '@bulk_beauty', unique_id: 'bulk_beauty', status: 'created', channel: bulkChannel, error: null },
          { input: '@shop_live', unique_id: 'shop_live', status: 'skipped', channel: null, error: 'Already watched' },
          { input: 'https://example.com/@invalid', unique_id: null, status: 'invalid', channel: null, error: 'Invalid TikTok URL' },
        ],
      },
    });
  });

  await page.route('**/api/v1/settings/collector', async route => {
    if (route.request().method() === 'PATCH') {
      const patch = route.request().postDataJSON() as { max_concurrent_recordings: number };
      collectorCap = {
        max_concurrent_recordings: patch.max_concurrent_recordings,
        source: 'database',
        updated_at: '2026-12-30T10:00:00Z',
      };
    }
    await route.fulfill({ json: collectorCap });
  });

  await page.route(/\/api\/v1\/sessions(\?.*)?$/, route => route.fulfill({ json: sessionRows }));
  await page.route(`**/api/v1/sessions/${sessionId}`, route => route.fulfill({ json: sessionDetail }));
  await page.route(`**/api/v1/sessions/${sessionId}/progress`, route => route.fulfill({ json: sessionProgress }));
  await page.route(`**/api/v1/sessions/${uploadedSessionId}`, route =>
    route.fulfill({
      json: {
        ...sessionDetail,
        session_id: uploadedSessionId,
        source_mode: 'replay',
        room_title: 'Uploaded live_demo.mp4',
        status: 'STREAMING',
      },
    }),
  );
  await page.route(`**/api/v1/sessions/${uploadedSessionId}/progress`, route =>
    route.fulfill({ json: { ...sessionProgress, session_id: uploadedSessionId } }),
  );

  await page.route('**/api/v1/library/channels', route => route.fulfill({ json: libraryChannels }));
  await page.route('**/api/v1/library/channels/*/sessions*', route => route.fulfill({ json: librarySessions }));
  await page.route('**/api/v1/library/clips*', route =>
    route.fulfill({ json: { items: libraryClips, total: libraryClips.length, limit: 50, offset: 0 } }),
  );
  await page.route('**/api/v1/exports*', route => route.fulfill({ json: exportJobs }));
  await page.route('**/api/v1/telemetry/summary?*', route =>
    route.fulfill({
      json: {
        ...telemetry,
        window_minutes: Number(new URL(route.request().url()).searchParams.get('window_minutes')),
      },
    }),
  );

  await page.route('**/api/v1/uploads/init', async route => {
    const body = route.request().postDataJSON() as { total_bytes: number; chunk_size_bytes: number; channel_id: string | null };
    await route.fulfill({
      status: 201,
      json: {
        upload_id: 'up-e2e-1',
        channel_id: body.channel_id,
        status: 'INITIATED',
        chunk_size_bytes: body.chunk_size_bytes,
        total_parts: 1,
        total_bytes: body.total_bytes,
        bytes_received: 0,
        minio_prefix: 'uploads/up-e2e-1/',
        expires_at: '2027-01-01T00:00:00Z',
      },
    });
  });
  await page.route('**/api/v1/uploads/up-e2e-1/parts/*', async route => {
    const url = new URL(route.request().url());
    const fileRole = url.searchParams.get('file_role');
    expect(fileRole).toBe('video');
    await route.fulfill({
      json: {
        upload_id: 'up-e2e-1',
        file_role: fileRole,
        part_number: 1,
        part_bytes: 8,
        etag: 'etag-1',
        bytes_received: 8,
        total_bytes: 8,
        status: 'UPLOADING',
      },
    });
  });
  await page.route('**/api/v1/uploads/up-e2e-1/complete', async route => {
    sessionRows = [
      {
        ...sessionDetail,
        session_id: uploadedSessionId,
        source_mode: 'replay',
        room_title: 'Uploaded live_demo.mp4',
        status: 'STREAMING',
      },
      ...sessionRows,
    ];
    await route.fulfill({
      status: 202,
      json: { upload_id: 'up-e2e-1', status: 'COMPLETED', session_id: uploadedSessionId },
    });
  });
  await page.route('**/api/v1/uploads/up-e2e-1', async route => {
    if (route.request().method() === 'DELETE') {
      uploadAborted = true;
      await route.fulfill({ json: { upload_id: 'up-e2e-1', status: 'ABORTED', deleted_objects: 1 } });
      return;
    }
    await route.fulfill({
      json: {
        upload_id: 'up-e2e-1',
        channel_id: channels[0].channel_id,
        status: uploadAborted ? 'ABORTED' : 'UPLOADING',
        bytes_received: 8,
        total_bytes: 8,
        received_parts: [1],
        sidecars_received: [],
        session_id: null,
        error_message: null,
        expires_at: '2027-01-01T00:00:00Z',
        created_at: '2026-12-30T10:00:00Z',
        updated_at: '2026-12-30T10:00:00Z',
      },
    });
  });

  await mockClipMedia(page, [
    sessionDetail.highlights[0].clip!.stream_url!,
    sessionDetail.highlights[1].clip!.stream_url!,
  ]);

  // 1. Live Overview (/) & Two-Section Sidebar
  await page.goto('/');
  await expect(page).toHaveTitle('LiveCut - Livestream Highlight Studio');
  await expect(page.locator('head meta[name="theme-color"]')).toHaveAttribute('content', '#0f172a');
  await expect(page.locator('head link[rel="icon"][type="image/svg+xml"]')).toHaveAttribute('href', /^\/favicon\.svg(\?.*)?$/);
  const faviconResponse = await page.request.get('/favicon.svg?v=2');
  expect(faviconResponse.status()).toBe(200);
  expect(faviconResponse.headers()['content-type']).toContain('image/svg+xml');
  const pngFaviconResponse = await page.request.get('/favicon-32x32.png?v=2');
  expect(pngFaviconResponse.status()).toBe(200);
  expect(pngFaviconResponse.headers()['content-type']).toContain('image/png');

  const sidebar = page.getByTestId('app-sidebar');
  await expect(page.locator('header')).toBeHidden();
  await expect(page.getByTestId('mobile-upload-drawer-btn')).toBeHidden();
  await expect(sidebar).toContainText('LiveCut');
  await expect(sidebar).toContainText('STUDIO');
  await expect(sidebar).toContainText('LIVESTREAM EXTRACTION');
  await expect(sidebar.getByRole('link', { name: 'Live Overview' })).toBeVisible();
  await expect(sidebar.getByRole('link', { name: 'Watched Channels' })).toBeVisible();
  await expect(sidebar.getByRole('link', { name: 'Livestream Sessions' })).toBeVisible();
  await expect(sidebar.getByRole('link', { name: 'Shorts Library' })).toBeVisible();
  await expect(sidebar.getByRole('link', { name: 'Downloads' })).toHaveCount(0);
  await expect(sidebar.getByRole('link', { name: 'Operator Overview' })).toHaveCount(0);

  const statusFooter = sidebar.getByTestId('sidebar-status-footer');
  await expect(statusFooter).toBeVisible();
  await expect(statusFooter).toContainText(/Live SSE|Polling/);
  await expect(statusFooter).toContainText('API degraded');

  // Verify fixed sticky desktop sidebar + collapsible expand button geometry & non-overlap
  await captureScreenshot(page, 'shell-desktop-expanded.png');

  await page.evaluate(() => window.scrollTo(0, 700));
  const scrollInfo = await page.evaluate(() => ({
    scrollY: window.scrollY,
    scrollHeight: document.documentElement.scrollHeight,
    clientHeight: document.documentElement.clientHeight,
  }));
  expect(scrollInfo.scrollHeight).toBeGreaterThan(scrollInfo.clientHeight);
  expect(scrollInfo.scrollY).toBeGreaterThan(0);
  const scrolledAsideBox = await sidebar.boundingBox();
  expect(scrolledAsideBox).not.toBeNull();
  expect(Math.abs(scrolledAsideBox!.y)).toBeLessThanOrEqual(1);
  await captureScreenshot(page, 'shell-desktop-scrolled.png', { fullPage: false });
  await page.evaluate(() => window.scrollTo(0, 0));

  const liveOverviewLink = sidebar.getByRole('link', { name: 'Live Overview' });
  const expandedNavY = (await liveOverviewLink.boundingBox())?.y ?? 0;

  await sidebar.getByTestId('sidebar-collapse-toggle').click();
  await expect(sidebar).toBeVisible();
  const expandButton = sidebar.getByTestId('sidebar-collapse-toggle');
  await expect(expandButton).toHaveAccessibleName('Expand sidebar');
  await expect(expandButton).toBeVisible();
  await expect.poll(async () => (await sidebar.boundingBox())?.width ?? 0).toBeLessThanOrEqual(78);
  const collapsedNavY = (await liveOverviewLink.boundingBox())?.y ?? 0;
  expect(Math.abs(collapsedNavY - expandedNavY), 'Live Overview nav Y shift <= 2px').toBeLessThanOrEqual(2);
  const collapsedAsideBox = await sidebar.boundingBox();
  const brandBarBox = await sidebar.getByTestId('sidebar-brand-bar').boundingBox();
  const brandLinkBox = await sidebar.getByTestId('sidebar-brand-link').boundingBox();
  const navBox = await sidebar.getByRole('navigation', { name: 'Main navigation' }).boundingBox();
  const expandButtonBox = await expandButton.boundingBox();
  const statusFooterBox = await statusFooter.boundingBox();
  expect(collapsedAsideBox).not.toBeNull();
  expect(brandBarBox).not.toBeNull();
  expect(brandLinkBox).not.toBeNull();
  expect(navBox).not.toBeNull();
  expect(expandButtonBox).not.toBeNull();
  expect(statusFooterBox).not.toBeNull();
  expect(brandBarBox!.height).toBe(64);
  expect(collapsedAsideBox!.width).toBeGreaterThanOrEqual(74);
  expect(collapsedAsideBox!.width).toBeLessThanOrEqual(76);
  expect(expandButtonBox!.x).toBeGreaterThanOrEqual(collapsedAsideBox!.x);
  expect(expandButtonBox!.x + expandButtonBox!.width).toBeLessThanOrEqual(
    collapsedAsideBox!.x + collapsedAsideBox!.width,
  );
  expect(navBox!.y + navBox!.height).toBeLessThanOrEqual(expandButtonBox!.y + 1);
  expect(brandLinkBox!.y + brandLinkBox!.height).toBeLessThanOrEqual(expandButtonBox!.y);
  expect(expandButtonBox!.y + expandButtonBox!.height).toBeLessThanOrEqual(statusFooterBox!.y + 2);
  await expect(statusFooter).toHaveAttribute('role', 'status');
  await expect(statusFooter.locator('[title][aria-label]')).toHaveCount(2);
  for (const controlLocator of [
    sidebar.getByTestId('open-upload-drawer-btn'),
    sidebar.getByTestId('operator-mode-toggle'),
    statusFooter,
  ]) {
    const box = await controlLocator.boundingBox();
    expect(box).not.toBeNull();
    expect(box!.x).toBeGreaterThanOrEqual(collapsedAsideBox!.x);
    expect(box!.x + box!.width).toBeLessThanOrEqual(collapsedAsideBox!.x + collapsedAsideBox!.width);
  }
  await captureScreenshot(page, 'sidebar-collapsed-bottom-toggle.png', { fullPage: false });

  await expandButton.click();
  await expect.poll(async () => (await sidebar.boundingBox())?.width ?? 0).toBeGreaterThanOrEqual(250);

  // Live Overview sections & no legacy ReplayLauncherCard
  await expect(page.getByTestId('replay-launcher-form')).toHaveCount(0);
  await expect(page.getByTestId('live-hero-strip')).toContainText('@shop_live');
  await expect(page.getByTestId('latest-shorts-strip')).toContainText('Ao thun cotton form rong');
  await expect(page.getByText('Processing speed')).toBeVisible();
  await expect(page.getByText('4.5x live speed')).toBeVisible();
  await expect(page.getByTestId('session-queue-table')).toContainText('@shop_live');

  await captureScreenshot(page, 'overview-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  const mobileHeader = page.locator('header');
  await expect(mobileHeader).toBeVisible();
  await expect(mobileHeader).toContainText('LiveCut');
  const mobileHeaderBox = await mobileHeader.boundingBox();
  expect(mobileHeaderBox).not.toBeNull();
  expect(mobileHeaderBox!.height).toBeLessThanOrEqual(52);
  await captureScreenshot(page, 'shell-mobile.png');
  await captureScreenshot(page, 'overview-mobile.png');
  await page.setViewportSize({ width: 1440, height: 900 });

  // 2. Operator Mode Toggle & Persistence across reload + /telemetry & /operator/* auto-reveal + /downloads redirect
  const operatorToggle = page.getByTestId('operator-mode-toggle');
  await operatorToggle.click();
  await expect(operatorToggle).toHaveAttribute('aria-checked', 'true');
  await expect(sidebar.getByRole('link', { name: 'Operator Overview' })).toBeVisible();
  await page.reload();
  await expect(page.getByTestId('operator-mode-toggle')).toHaveAttribute('aria-checked', 'true');
  await expect(page.getByTestId('app-sidebar').getByRole('link', { name: 'Telemetry' })).toBeVisible();

  await page.getByTestId('app-sidebar').getByRole('link', { name: 'Telemetry' }).click();
  await expect(page).toHaveURL(/\/operator\/telemetry$/);
  await expect(page.getByTestId('service-health-grid')).toContainText('Degraded');
  const windowChange = page.waitForResponse('**/api/v1/telemetry/summary?window_minutes=15');
  await page.getByRole('combobox', { name: 'Window' }).selectOption('15');
  expect((await windowChange).ok()).toBe(true);

  await page.goto('/operator/dataflow');
  await expect(page.getByTestId('operator-mode-toggle')).toHaveAttribute('aria-checked', 'true');
  await verifyLayout(page);

  await page.goto('/downloads');
  await expect(page).toHaveURL(/\/library$/);
  await expect(page.getByTestId('library-explorer')).toBeVisible();

  await page.goto('/exports');
  await expect(page).toHaveURL(/\/library$/);
  await expect(page.getByTestId('library-explorer')).toBeVisible();

  // Turn Operator Mode back off for clean user screenshots
  await page.getByTestId('operator-mode-toggle').click();
  await expect(page.getByTestId('operator-mode-toggle')).toHaveAttribute('aria-checked', 'false');

  // 3. Watched Channels (/channels)
  await page.getByTestId('app-sidebar').getByRole('link', { name: 'Watched Channels' }).click();
  await expect(page).toHaveURL(/\/channels$/);
  await expect(page.getByText('Concurrency cap')).toBeVisible();

  const capInput = page.getByTestId('collector-concurrency-control');
  await capInput.fill('4');
  await page.getByRole('button', { name: 'Save Limit' }).click();
  await expect(page.getByText('Custom override')).toBeVisible();

  const addForm = page.getByTestId('add-channel-form');
  await addForm.getByLabel('TikTok @handle or LIVE URL').fill('@beauty_vn');
  await addForm.getByLabel('Display name').fill('Beauty VN');
  await addForm.getByLabel('Priority').selectOption('high');
  await addForm.getByLabel('Group').fill('beauty');
  await addForm.getByRole('button', { name: 'Add channel' }).click();
  await expect(page.getByTestId('channel-row').filter({ hasText: '@beauty_vn' })).toBeVisible();

  await page.getByTestId('open-bulk-channels-btn').click();
  const bulkModal = page.getByTestId('bulk-channels-modal');
  await bulkModal.getByLabel(/Channel handles or LIVE URLs/i).fill('@bulk_beauty\n@shop_live\nhttps://example.com/@invalid');
  await bulkModal.getByRole('button', { name: 'Import Channels' }).click();
  await expect(bulkModal.getByTestId('bulk-channels-results')).toContainText('Created: 1');
  await expect(bulkModal.getByTestId('bulk-channels-results')).toContainText('Skipped: 1');
  await expect(bulkModal.getByTestId('bulk-channels-results')).toContainText('Invalid: 1');
  await bulkModal.getByRole('button', { name: 'Close' }).last().click();

  await page.getByLabel('Filter by group').selectOption('beauty');
  await expect(page.getByTestId('channel-row').filter({ hasText: '@fashion_corner' })).toHaveCount(0);
  await page.getByLabel('Filter by group').selectOption('all');

  await captureScreenshot(page, 'channels-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'channels-mobile.png');
  await page.setViewportSize({ width: 1440, height: 900 });

  // 4. Sessions (/sessions) & Chunked Upload Drawer
  await page.getByTestId('app-sidebar').getByRole('link', { name: 'Livestream Sessions' }).click();
  await expect(page).toHaveURL(/\/sessions$/);
  await expect(page.getByTestId('session-queue-table')).toContainText('@shop_live');
  await expect(page.getByTestId('session-queue-table')).toContainText('Uploaded skincare demo');

  await page.getByLabel('Source mode').selectOption('replay');
  await expect(page.getByTestId('session-queue-table')).toContainText('Uploaded skincare demo');
  await expect(page.getByTestId('session-queue-table')).not.toContainText('@shop_live');
  await page.getByLabel('Source mode').selectOption('all');

  await page.getByRole('button', { name: 'Import Existing Video' }).last().click();
  const drawer = page.getByTestId('chunked-upload-drawer');
  await expect(drawer).toBeVisible();
  expect(await drawer.locator('input[placeholder*="path" i]').count()).toBe(0);
  await expect(drawer).not.toContainText('REPLAY_DATA_DIR');

  // Client validation on invalid extension
  await drawer.getByLabel('Primary MP4 video file').setInputFiles({
    name: 'bad.mov',
    mimeType: 'video/quicktime',
    buffer: Buffer.from('not-mp4'),
  });
  await expect(drawer.getByRole('alert')).toContainText('.mp4');

  // Valid MP4 + screenshot capture before upload completes
  await drawer.getByLabel('Primary MP4 video file').setInputFiles({
    name: 'live_demo.mp4',
    mimeType: 'video/mp4',
    buffer: Buffer.from([1, 2, 3, 4, 5, 6, 7, 8]),
  });
  await expect(drawer).toContainText('live_demo.mp4');

  await captureScreenshot(page, 'upload-drawer-desktop.png', { fullPage: false });
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(drawer.getByRole('button', { name: 'Start Upload' })).toBeAttached();
  await drawer.getByRole('button', { name: 'Start Upload' }).scrollIntoViewIfNeeded();
  await expect(drawer.getByRole('button', { name: 'Start Upload' })).toBeVisible();
  await captureScreenshot(page, 'upload-drawer-mobile.png', { fullPage: false });
  await page.setViewportSize({ width: 1440, height: 900 });

  await drawer.getByRole('button', { name: 'Start Upload' }).click();
  await expect(page).toHaveURL(new RegExp(`/sessions/${uploadedSessionId}$`));
  expect(errors).toEqual([]);
});

test('delayed /sessions responses render role=status skeletons and Load more pagination appends items cleanly', async ({
  page,
}) => {
  const allSessions = Array.from({ length: 21 }, (_, idx) => ({
    ...sessionDetail,
    session_id: `00000000-0000-4000-8000-${String(idx + 1).padStart(12, '0')}`,
    room_title: `Paginated Session #${idx + 1}`,
    unique_id: `shop_${idx + 1}`,
  }));

  let releaseInitial!: () => void;
  const initialGate = new Promise<void>(resolve => {
    releaseInitial = resolve;
  });
  let releaseNextPage!: () => void;
  const nextPageGate = new Promise<void>(resolve => {
    releaseNextPage = resolve;
  });

  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route('**/api/v1/sessions/stream', route => route.fulfill({ status: 204 }));
  await page.route(/\/api\/v1\/sessions(\?.*)?$/, async route => {
    const url = new URL(route.request().url());
    const offset = Number(url.searchParams.get('offset') || '0');
    const limit = Number(url.searchParams.get('limit') || '21');
    if (offset === 0) {
      await initialGate;
      await route.fulfill({ json: allSessions.slice(0, limit) });
      return;
    }
    await nextPageGate;
    await route.fulfill({ json: allSessions.slice(offset, offset + limit) });
  });

  await page.goto('/sessions');
  const skeleton = page.getByRole('status', { name: /Loading sessions/i });
  await expect(skeleton).toBeVisible();
  await expect(page.getByText('Loading...')).toHaveCount(0);

  releaseInitial();
  await expect(page.getByText('Showing 20 sessions')).toBeVisible();
  await expect(page.getByTestId('session-queue-table').locator('tbody tr')).toHaveCount(20);

  const loadMoreBtn = page.getByTestId('load-more-sessions');
  await expect(loadMoreBtn).toBeVisible();
  await loadMoreBtn.click();

  await expect(page.getByRole('status', { name: /Loading more sessions/i })).toBeVisible();
  releaseNextPage();

  await expect(page.getByText('Showing 21 sessions')).toBeVisible();
  await expect(page.getByTestId('session-queue-table').locator('tbody tr')).toHaveCount(21);
  await expect(page.getByText('@shop_21')).toBeVisible();
  await expect(loadMoreBtn).toHaveCount(0);
  await verifyLayout(page);
});
