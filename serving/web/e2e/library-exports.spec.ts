import { expect, test } from '@playwright/test';
import {
  exportJobs,
  health,
  highlightLineage,
  libraryChannels,
  libraryClips,
  librarySessions,
  sessionDetail,
  sessionId,
  sessionTraceSummary,
} from '../src/test/fixtures';
import { captureScreenshot, mockClipMedia, verifyLayout, verifyTouchTarget } from './helpers';

test('Google Drive Shorts Library, List|Grid toggle, Unassigned ZIP, Selection Bar, and Floating DownloadTray', async ({
  context,
  page,
}) => {
  const channelsWithUnassigned = [
    ...libraryChannels,
    {
      channel_id: 'unassigned',
      unique_id: 'unassigned',
      display_name: null,
      priority: 'normal' as const,
      group_name: null,
      live_status: 'OFFLINE' as const,
      session_count: 1,
      clip_count: 1,
      approved_count: 0,
      latest_session_id: 'upload-session-1',
      latest_session_at: '2026-12-29T11:00:00Z',
    },
  ];

  const createdJobs: Record<string, { polls: number; payload: Record<string, unknown> }> = {};
  let jobCounter = 0;
  let releaseReadyPoll = false;
  const downloadUrls: string[] = [];

  page.on('download', download => {
    downloadUrls.push(download.url());
  });

  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route('**/api/v1/sessions/stream', route => route.fulfill({ status: 204 }));
  await page.route('**/api/v1/library/channels', route => route.fulfill({ json: channelsWithUnassigned }));
  await page.route(`**/api/v1/library/channels/${libraryChannels[0].channel_id}/sessions*`, route =>
    route.fulfill({ json: librarySessions }),
  );
  await page.route('**/api/v1/library/clips*', route =>
    route.fulfill({ json: { items: libraryClips, total: libraryClips.length, limit: 60, offset: 0 } }),
  );
  await page.route(`**/api/v1/clips/${libraryClips[0].clip_id}/review`, async route => {
    const body = route.request().postDataJSON() as { review_status: string; review_note?: string };
    await route.fulfill({
      json: {
        clip_id: libraryClips[0].clip_id,
        review_status: body.review_status,
        review_note: body.review_note ?? null,
        reviewed_at: '2026-12-30T10:30:00Z',
      },
    });
  });

  await page.route('**/api/v1/exports', async route => {
    if (route.request().method() === 'POST') {
      const payload = route.request().postDataJSON() as Record<string, unknown>;
      jobCounter += 1;
      const jobId = `e2e-export-${jobCounter}`;
      createdJobs[jobId] = { polls: 0, payload };
      await route.fulfill({
        status: 202,
        json: {
          ...exportJobs[0],
          job_id: jobId,
          scope: payload.scope ?? 'channel',
          status: 'BUILDING',
          total_clips: 4,
          processed_clips: 2,
          file_size_bytes: null,
          download_url: null,
        },
      });
      return;
    }
    await route.fulfill({ json: [] });
  });

  await context.route('**/api/v1/exports/*/download', route =>
    route.fulfill({
      status: 200,
      contentType: 'application/zip',
      headers: { 'Content-Disposition': 'attachment; filename="highlights.zip"' },
      body: Buffer.from('PK\x05\x06' + '\x00'.repeat(18)),
    }),
  );

  await page.route('**/api/v1/exports/*', async route => {
    const url = route.request().url();
    if (url.endsWith('/download')) {
      await route.fallback();
      return;
    }
    const id = url.split('/').at(-1)!;
    const entry = createdJobs[id];
    if (!entry) {
      await route.fulfill({ status: 404, json: { detail: 'Not found' } });
      return;
    }
    entry.polls += 1;
    if (releaseReadyPoll && entry.polls >= 2) {
      await route.fulfill({
        json: {
          ...exportJobs[0],
          job_id: id,
          scope: entry.payload.scope ?? 'channel',
          status: 'READY',
          total_clips: 4,
          processed_clips: 4,
          file_size_bytes: 560_000,
          download_url: `/api/v1/exports/${id}/download`,
        },
      });
      return;
    }
    await route.fulfill({
      json: {
        ...exportJobs[0],
        job_id: id,
        scope: entry.payload.scope ?? 'channel',
        status: 'BUILDING',
        total_clips: 4,
        processed_clips: 2,
        file_size_bytes: null,
        download_url: null,
      },
    });
  });

  await context.route(`**/api/v1/clips/${libraryClips[0].clip_id}/download`, route =>
    route.fulfill({
      status: 200,
      contentType: 'video/mp4',
      headers: { 'Content-Disposition': 'attachment; filename="short.mp4"' },
      body: Buffer.from([0]),
    }),
  );

  await mockClipMedia(page, [libraryClips[0].stream_url!]);

  // 1. Level 1: Drive Table List View (default)
  await page.goto('/library');
  const viewToggle = page.getByTestId('library-view-toggle');
  await expect(viewToggle.getByRole('button', { name: 'List' })).toHaveAttribute('aria-pressed', 'true');

  const channelList = page.getByTestId('library-channel-list');
  await expect(channelList).toContainText('Main Shop Live');
  await expect(channelList).toContainText('Unassigned Uploads');
  await expect(channelList.getByText(/^(Recording|Live|Offline|Error)$/i)).toHaveCount(0);
  for (const header of ['Name', 'Group', 'Contents', 'Last Modified', 'Actions']) {
    await expect(channelList.getByRole('columnheader', { name: header })).toBeVisible();
  }
  await expect(channelList.getByRole('button', { name: 'Download Main Shop Live ZIP' })).toBeVisible();
  await expect(channelList.getByRole('button', { name: 'Download Unassigned Uploads ZIP' })).toBeVisible();
  await expect(channelList.getByRole('button', { name: 'Export options for Main Shop Live' })).toBeVisible();
  await expect(channelList.getByRole('button', { name: 'Export options for Unassigned Uploads' })).toBeVisible();

  await captureScreenshot(page, 'drive-library-channels-desktop.png');

  // Options button on Level 1 opens ExportConfigModal WITHOUT drilling into Level 2
  await channelList.getByRole('button', { name: 'Export options for Main Shop Live' }).click();
  await expect(page.getByTestId('export-config-modal')).toBeVisible();
  await expect(page.getByTestId('library-session-list')).toHaveCount(0);
  await page.getByTestId('export-config-modal').getByRole('button', { name: 'Cancel' }).click();
  await expect(page.getByTestId('export-config-modal')).toHaveCount(0);

  // 1-click Unassigned Uploads ZIP download without drilling into Level 2
  const unassignedReq = page.waitForRequest(
    req => req.url().endsWith('/api/v1/exports') && req.method() === 'POST',
  );
  await channelList.getByRole('button', { name: 'Download Unassigned Uploads ZIP' }).click();
  const reqBody = (await unassignedReq).postDataJSON() as Record<string, unknown>;
  expect(reqBody).toEqual({
    scope: 'channel',
    channel_id: 'unassigned',
    include_rejected: false,
    include_thumbnails: false,
  });
  await expect(page.getByTestId('library-session-list')).toHaveCount(0);

  const tray = page.getByTestId('download-tray');
  await expect(tray).toBeVisible();
  await expect(tray).toContainText('Unassigned Uploads');
  await expect(tray).toContainText('Zipping 2 of 4 clips...');
  await expect(tray.getByRole('progressbar')).toHaveAttribute('value', '50');

  // Level 1 Grid mode check
  await viewToggle.getByRole('button', { name: 'Grid' }).click();
  const channelGrid = page.getByTestId('library-channel-grid');
  await expect(channelGrid).toBeVisible();
  await expect(channelGrid.getByText(/^(Recording|Live|Offline|Error)$/i)).toHaveCount(0);
  await expect(channelGrid.getByRole('button', { name: 'Download Main Shop Live ZIP' })).toBeVisible();
  await expect(channelGrid.getByRole('button', { name: 'Download Unassigned Uploads ZIP' })).toBeVisible();
  await viewToggle.getByRole('button', { name: 'List' }).click();
  await expect(channelList).toBeVisible();

  // 2. Level 2: Sessions inside Main Shop Live
  await page.getByTestId(`channel-folder-${libraryChannels[0].channel_id}`).click();
  await expect(page).toHaveURL(new RegExp(`/library/channels/${libraryChannels[0].channel_id}$`));
  const sessionList = page.getByTestId('library-session-list');
  await expect(sessionList).toContainText('Flash sale cotton tees');
  await expect(sessionList).toContainText('Ao thun cotton form rong');
  await expect(
    sessionList.getByText(/^(Recording Live|Processing Stream|Finalizing Shorts|Ready|Partially Ready|Failed|Streaming)$/i),
  ).toHaveCount(0);
  for (const header of ['Name', 'Duration', 'Contents', 'Top Product', 'Last Modified', 'Actions']) {
    await expect(sessionList.getByRole('columnheader', { name: header })).toBeVisible();
  }
  await expect(sessionList.getByRole('button', { name: /Download Flash sale cotton tees ZIP/i })).toBeVisible();
  await expect(sessionList.getByRole('button', { name: /Export options for Flash sale cotton tees/i })).toBeVisible();
  await expect(sessionList.getByRole('link', { name: /Open Session/i })).toHaveAttribute(
    'href',
    `/sessions/${librarySessions[0].session_id}`,
  );
  await expect(page.getByTestId('library-export-bar')).toContainText('Download Channel (.zip)');
  await captureScreenshot(page, 'drive-library-sessions-desktop.png');

  // 3. Level 3: Shorts Drive Table + Floating Tray Expanded Screenshot (showing progress bar)
  await sessionList.getByTestId(`session-folder-${librarySessions[0].session_id}`).click();
  await expect(page).toHaveURL(
    new RegExp(`/library/channels/${libraryChannels[0].channel_id}/sessions/${librarySessions[0].session_id}$`),
  );
  // Verify Browser Back steps folder-by-folder (Level 3 -> Level 2 -> Level 1) then return to Level 3
  await page.goBack();
  await expect(page).toHaveURL(new RegExp(`/library/channels/${libraryChannels[0].channel_id}$`));
  await expect(page.getByTestId('library-session-list')).toBeVisible();
  await page.goBack();
  await expect(page).toHaveURL(/\/library$/);
  await expect(page.getByTestId('library-channel-list')).toBeVisible();
  await page.goForward();
  await expect(page).toHaveURL(new RegExp(`/library/channels/${libraryChannels[0].channel_id}$`));
  await page.goForward();
  await expect(page).toHaveURL(
    new RegExp(`/library/channels/${libraryChannels[0].channel_id}/sessions/${librarySessions[0].session_id}$`),
  );
  const clipList = page.getByTestId('library-clip-list');
  await expect(clipList).toContainText('Ao thun cotton form rong');
  await expect(clipList).toContainText('00:10 - 01:00');
  await expect(clipList).toContainText('93%');
  await expect(clipList.getByRole('columnheader', { name: 'Status' })).toHaveCount(0);
  await expect(clipList.getByText(/^AI\s+(Ready|Pending|Failed)$/i)).toHaveCount(0);
  await expect(clipList.getByText('Approved')).toBeVisible();
  for (const header of ['Name', 'Duration', 'Confidence', 'Review', 'Actions']) {
    await expect(clipList.getByRole('columnheader', { name: header })).toBeVisible();
  }

  // Direct MP4 download records in DownloadTray + fires 1 download event
  await clipList.getByRole('button', { name: 'Download Ao thun cotton form rong MP4' }).click();
  await expect(tray).toContainText('Ao thun cotton form rong.mp4');
  await expect.poll(() => downloadUrls.filter(url => url.includes('/clips/') && url.endsWith('/download')).length).toBe(1);

  // Capture expanded tray with active ZIP progress bar + MP4 item
  await expect(tray).toContainText('Zipping 2 of 4 clips...');
  await captureScreenshot(page, 'drive-library-clips-with-tray-desktop.png', { fullPage: false });

  // Allow ZIP job to transition to READY -> single auto-download only
  releaseReadyPoll = true;
  await expect(tray).toContainText('Ready - Downloaded', { timeout: 6000 });
  await expect.poll(() => downloadUrls.filter(url => url.includes('/exports/e2e-export-1/download')).length).toBe(1);
  // Wait through another poll cycle to prove auto-download never fires twice
  await page.waitForTimeout(1800);
  expect(downloadUrls.filter(url => url.includes('/exports/e2e-export-1/download')).length).toBe(1);

  // Collapse, expand, and dismiss item
  await tray.getByRole('button', { name: 'Collapse downloads' }).click();
  await expect(tray.getByTestId('download-tray-item')).toHaveCount(0);
  await tray.getByRole('button', { name: 'Expand downloads' }).click();
  await expect(tray.getByTestId('download-tray-item')).toHaveCount(2);

  // Level 3 Quick Approve/Reject + Preview modal
  const reviewReq = page.waitForRequest(
    req => req.url().includes(`/api/v1/clips/${libraryClips[0].clip_id}/review`) && req.method() === 'PATCH',
  );
  await clipList.getByRole('button', { name: /Reject Ao thun cotton form rong/i }).click();
  expect((await reviewReq).postDataJSON()).toEqual({
    review_status: 'REJECTED',
    review_note: 'Strong flash deal hook',
  });

  // Level 3 Selection Bar non-overlap + Download Selected (.zip) + Download with options... + Clear Selection
  await clipList.getByRole('checkbox', { name: /Select Ao thun cotton form rong/i }).check();
  const exportBar = page.getByTestId('library-export-bar');
  await expect(exportBar).toContainText('1 short selected');
  await expect(exportBar.getByRole('button', { name: 'Download Selected (.zip)' })).toBeVisible();
  await expect(exportBar.getByRole('button', { name: 'Download with options...' })).toBeVisible();
  await expect(exportBar.getByRole('button', { name: 'Clear Selection' })).toBeVisible();

  const breadcrumbBox = await page.getByRole('navigation', { name: 'Library breadcrumb' }).boundingBox();
  const exportBarBox = await exportBar.boundingBox();
  const trayDesktopBox = await tray.boundingBox();
  expect(breadcrumbBox).not.toBeNull();
  expect(exportBarBox).not.toBeNull();
  expect(trayDesktopBox).not.toBeNull();
  expect(breadcrumbBox!.y + breadcrumbBox!.height).toBeLessThanOrEqual(exportBarBox!.y + 1);
  expect(
    exportBarBox!.y + exportBarBox!.height <= trayDesktopBox!.y ||
      exportBarBox!.x + exportBarBox!.width <= trayDesktopBox!.x,
  ).toBe(true);

  await exportBar.getByRole('button', { name: 'Download with options...' }).click();
  const selectedModal = page.getByTestId('export-config-modal');
  await expect(selectedModal).toBeVisible();
  await selectedModal.getByRole('button', { name: 'Cancel' }).click();

  const selectedZipReq = page.waitForRequest(
    req => req.url().endsWith('/api/v1/exports') && req.method() === 'POST',
  );
  await exportBar.getByRole('button', { name: 'Download Selected (.zip)' }).click();
  expect((await selectedZipReq).postDataJSON()).toEqual({
    scope: 'selected',
    clip_ids: [libraryClips[0].clip_id],
    include_rejected: false,
    include_thumbnails: false,
  });

  await exportBar.getByRole('button', { name: 'Clear Selection' }).click();
  await expect(exportBar).not.toContainText('1 short selected');

  // Dismiss one row from DownloadTray
  await tray.getByRole('button', { name: /Dismiss/i }).first().click();
  await expect(tray.getByTestId('download-tray-item')).toHaveCount(2);

  // 4. Toggle Grid View + localStorage persistence across reload
  await viewToggle.getByRole('button', { name: 'Grid' }).click();
  const clipGrid = page.getByTestId('library-clip-grid');
  await expect(clipGrid).toBeVisible();
  await expect(clipGrid.getByText(/^AI\s+(Ready|Pending|Failed)$/i)).toHaveCount(0);
  await expect(clipGrid.getByRole('button', { name: 'Download Ao thun cotton form rong MP4' })).toBeVisible();
  expect(await page.evaluate(() => window.localStorage.getItem('library.viewMode'))).toBe('grid');
  await captureScreenshot(page, 'drive-library-grid-desktop.png');

  // Reload preserves Grid mode in localStorage
  await page.reload();
  await expect(page.getByTestId('library-view-toggle').getByRole('button', { name: 'Grid' })).toHaveAttribute(
    'aria-pressed',
    'true',
  );
  await expect(page.getByTestId('library-channel-grid')).toBeVisible();

  // Switch back to List and re-open Level 3 for Mobile 390x844 verification
  await page.getByTestId('library-view-toggle').getByRole('button', { name: 'List' }).click();
  await page.getByTestId(`channel-folder-${libraryChannels[0].channel_id}`).click();
  await page.getByTestId('library-session-list').getByTestId(`session-folder-${librarySessions[0].session_id}`).click();
  await expect(clipList).toBeVisible();

  // Trigger a fresh ZIP download so DownloadTray is visible in the mobile screenshot
  releaseReadyPoll = false;
  await page.getByTestId('library-export-bar').getByRole('button', { name: 'Download Session (.zip)' }).click();
  await expect(tray).toBeVisible();

  // 5. Mobile viewport 390x844 layout & touch targets across Levels 1/2/3 + tray fitting cleanly
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByRole('navigation', { name: 'Library breadcrumb' }).getByRole('button', { name: 'All Channels' }).click();
  await expect(channelList).toBeVisible();
  await verifyLayout(page);
  await verifyTouchTarget(
    channelList.getByRole('button', { name: 'Download Unassigned Uploads ZIP' }),
    'Mobile Level 1 Unassigned ZIP button',
  );

  await page.getByTestId(`channel-folder-${libraryChannels[0].channel_id}`).click();
  await expect(sessionList).toBeVisible();
  await verifyLayout(page);
  await verifyTouchTarget(
    sessionList.getByRole('button', { name: /Download Flash sale cotton tees ZIP/i }),
    'Mobile Level 2 Session ZIP button',
  );

  await sessionList.getByTestId(`session-folder-${librarySessions[0].session_id}`).click();
  await expect(clipList).toBeVisible();
  await verifyLayout(page);
  await verifyTouchTarget(
    clipList.getByRole('button', { name: 'Download Ao thun cotton form rong MP4' }),
    'Mobile Level 3 MP4 download button',
  );
  const trayBox = await tray.boundingBox();
  expect(trayBox).not.toBeNull();
  expect(trayBox!.x).toBeGreaterThanOrEqual(0);
  expect(trayBox!.x + trayBox!.width).toBeLessThanOrEqual(390);
  await page.evaluate(() => window.scrollTo(0, 0));
  await captureScreenshot(page, 'drive-library-mobile.png', { fullPage: false });
  await page.setViewportSize({ width: 1440, height: 900 });

  // Close tray cleanly
  await tray.getByRole('button', { name: 'Close downloads' }).click();
  await expect(tray).toHaveCount(0);

  // Preview Modal & Redirect check (/exports & /downloads -> /library)
  await clipList.getByRole('button', { name: 'Preview' }).click();
  const previewModal = page.getByTestId('clip-preview-modal');
  await expect(previewModal.getByTestId('preview-modal-video')).toBeVisible();
  await expect(
    previewModal.getByText(/^(AI Ready|AI Pending|AI Failed|Cut Ready|Recording|Streaming)$/i),
  ).toHaveCount(0);
  await previewModal.getByRole('button', { name: 'Close' }).click();

  const filterBar = page.getByTestId('cross-library-filter-bar');
  await expect(filterBar.getByLabel('Review status')).toBeVisible();
  await expect(filterBar.getByLabel(/AI Details/i)).toHaveCount(0);

  await page.goto('/exports');
  await expect(page).toHaveURL(/\/library$/);
  await expect(page.getByTestId('library-explorer')).toBeVisible();
  await page.goto('/downloads');
  await expect(page).toHaveURL(/\/library$/);
  await expect(page.getByTestId('library-explorer')).toBeVisible();
  await verifyLayout(page);
});

test('delayed Library responses render skeletons, Level 2 & Level 3/Search Load more append items, and Preview Inspect opens Highlight Lineage', async ({
  page,
}) => {
  const twentyOneSessions = Array.from({ length: 21 }, (_, idx) => ({
    ...librarySessions[0],
    session_id: idx === 0 ? sessionId : `lib-sess-${idx + 1}`,
    room_title: `Library Session #${idx + 1}`,
  }));
  const twentyFiveClips = Array.from({ length: 25 }, (_, idx) => ({
    ...libraryClips[0],
    clip_id: idx === 0 ? libraryClips[0].clip_id : `lib-clip-${idx + 1}`,
    rank: idx + 1,
    product: {
      ...libraryClips[0].product!,
      product_name: `Short Product #${idx + 1}`,
    },
  }));

  let releaseChannels!: () => void;
  const channelsGate = new Promise<void>(resolve => {
    releaseChannels = resolve;
  });
  let releaseSessions!: () => void;
  const sessionsGate = new Promise<void>(resolve => {
    releaseSessions = resolve;
  });

  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route('**/api/v1/sessions/stream', route => route.fulfill({ status: 204 }));
  await page.route('**/api/v1/operator/stream', route => route.fulfill({ status: 204 }));
  await page.route(/\/api\/v1\/sessions(\?.*)?$/, route => route.fulfill({ json: [sessionDetail] }));
  await page.route('**/api/v1/library/channels', async route => {
    await channelsGate;
    await route.fulfill({ json: libraryChannels });
  });
  await page.route(`**/api/v1/library/channels/${libraryChannels[0].channel_id}/sessions*`, async route => {
    const url = new URL(route.request().url());
    const offset = Number(url.searchParams.get('offset') || '0');
    const limit = Number(url.searchParams.get('limit') || '21');
    if (offset === 0) {
      await sessionsGate;
    }
    await route.fulfill({ json: twentyOneSessions.slice(offset, offset + limit) });
  });
  await page.route('**/api/v1/library/clips*', async route => {
    const url = new URL(route.request().url());
    const offset = Number(url.searchParams.get('offset') || '0');
    const limit = Number(url.searchParams.get('limit') || '24');
    await route.fulfill({
      json: {
        items: twentyFiveClips.slice(offset, offset + limit),
        total: twentyFiveClips.length,
        limit,
        offset,
      },
    });
  });
  await page.route(`**/api/v1/operator/sessions/${sessionId}/trace/summary`, route =>
    route.fulfill({ json: sessionTraceSummary }),
  );
  await page.route(`**/api/v1/operator/sessions/${sessionId}/highlights/*/lineage*`, route =>
    route.fulfill({ json: highlightLineage }),
  );
  await mockClipMedia(page, [libraryClips[0].stream_url!]);

  // 1. Delayed Level 1 renders skeleton instead of plain "Loading..."
  await page.goto('/library');
  await expect(page.getByRole('status', { name: /Loading channels/i })).toBeVisible();
  await expect(page.getByText('Loading...')).toHaveCount(0);
  releaseChannels();

  // 2. Delayed Level 2 renders skeleton + Load more batch 20 appends cleanly
  await page.getByTestId(`channel-folder-${libraryChannels[0].channel_id}`).click();
  await expect(page.getByRole('status', { name: /Loading sessions/i })).toBeVisible();
  releaseSessions();

  await expect(page.getByText('Showing 20 sessions')).toBeVisible();
  await page.getByTestId('load-more-library-sessions').click();
  await expect(page.getByText('Showing 21 sessions')).toBeVisible();
  await expect(page.getByText('Library Session #21')).toBeVisible();
  await expect(page.getByTestId('load-more-library-sessions')).toHaveCount(0);

  // 3. Level 3 Shorts Load more (batch 24) appends items and updates counts
  await page.getByTestId(`session-folder-${sessionId}`).click();
  await expect(page.getByText('Showing 24 of 25 shorts')).toBeVisible();
  await page.getByTestId('load-more-library-clips').click();
  await expect(page.getByText('Showing 25 of 25 shorts')).toBeVisible();
  await expect(page.getByText('Short Product #25')).toBeVisible();
  await expect(page.getByTestId('load-more-library-clips')).toHaveCount(0);

  // 4. Cross-library Search Shorts Load more (batch 24)
  await page.getByRole('navigation', { name: 'Library breadcrumb' }).getByRole('button', { name: 'All Channels' }).click();
  const filterBar = page.getByTestId('cross-library-filter-bar');
  await filterBar.getByLabel('Search shorts').fill('Product');
  await expect(page.getByText('Showing 24 of 25 shorts')).toBeVisible();
  await page.getByTestId('load-more-library-clips').click();
  await expect(page.getByText('Showing 25 of 25 shorts')).toBeVisible();
  await expect(page.getByText('Short Product #25')).toBeVisible();

  // 5. Preview Modal -> "Inspect in Operator Trace" navigates directly to 7-step Highlight Lineage
  await page.getByTestId('library-clip-list').getByRole('button', { name: 'Preview' }).first().click();
  const inspectLink = page.getByTestId('clip-preview-modal').getByTestId('clip-inspect-trace-link');
  await expect(inspectLink).toHaveAttribute(
    'href',
    `/operator/sessions/${sessionId}/trace?view=highlight&clip_id=${libraryClips[0].clip_id}`,
  );
  await inspectLink.click();

  await expect(page).toHaveURL(
    new RegExp(`/operator/sessions/${sessionId}/trace\\?view=highlight&clip_id=${libraryClips[0].clip_id}`),
  );
  await expect(page.getByTestId('trace-tab-highlight')).toHaveAttribute('aria-selected', 'true');
  await expect(page.getByTestId('lineage-step-row')).toHaveCount(7);
});
