import { expect, test } from '@playwright/test';
import { exportJobs, health, libraryChannels, libraryClips, librarySessions } from '../src/test/fixtures';
import { captureScreenshot, mockClipMedia, verifyLayout, verifyTouchTarget } from './helpers';

test('Google Drive Shorts Library, List|Grid toggle, Unassigned ZIP, and Floating DownloadTray', async ({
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

  await page.route('**/api/v1/exports/*/download', route =>
    route.fulfill({
      status: 200,
      contentType: 'application/zip',
      headers: { 'Content-Disposition': 'attachment; filename="highlights.zip"' },
      body: Buffer.from('PK\x05\x06' + '\x00'.repeat(18)),
    }),
  );

  await page.route('**/api/v1/exports/*', async route => {
    const url = route.request().url();
    if (url.endsWith('/download')) return;
    const id = url.split('/').at(-1)!;
    const entry = createdJobs[id];
    if (!entry) {
      await route.fulfill({ status: 404, json: { detail: 'Not found' } });
      return;
    }
    entry.polls += 1;
    if (entry.polls >= 2) {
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
        processed_clips: 3,
        file_size_bytes: null,
        download_url: null,
      },
    });
  });

  await page.route(`**/api/v1/clips/${libraryClips[0].clip_id}/download`, route =>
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
  const channelList = page.getByTestId('library-channel-list');
  await expect(channelList).toContainText('Main Shop Live');
  await expect(channelList).toContainText('Unassigned Uploads');
  await captureScreenshot(page, 'drive-library-channels-desktop.png');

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

  const tray = page.getByTestId('download-tray');
  await expect(tray).toBeVisible();
  await expect(tray).toContainText('Unassigned Uploads');
  await expect(tray).toContainText('Zipping 2 of 4 clips...');

  // 2. Level 2: Sessions inside Main Shop Live
  await page.getByTestId(`channel-folder-${libraryChannels[0].channel_id}`).click();
  const sessionList = page.getByTestId('library-session-list');
  await expect(sessionList).toContainText('Flash sale cotton tees');
  await expect(page.getByTestId('library-export-bar')).toContainText('Download Channel (.zip)');
  await captureScreenshot(page, 'drive-library-sessions-desktop.png');

  // 3. Level 3: Shorts Drive Table + Floating Tray Expanded Screenshot
  await sessionList.getByTestId(`session-folder-${librarySessions[0].session_id}`).click();
  const clipList = page.getByTestId('library-clip-list');
  await expect(clipList).toContainText('Ao thun cotton form rong');

  // Direct MP4 download records in DownloadTray
  await clipList.getByRole('button', { name: 'Download Ao thun cotton form rong MP4' }).click();
  await expect(tray).toContainText('Ao thun cotton form rong.mp4');
  await captureScreenshot(page, 'drive-library-clips-with-tray-desktop.png', { fullPage: false });

  // Wait for ZIP polling completion -> Ready - Downloaded
  await expect(tray).toContainText('Ready - Downloaded', { timeout: 6000 });

  // Collapse, expand, and close tray
  await tray.getByRole('button', { name: 'Collapse downloads' }).click();
  await expect(tray.getByTestId('download-tray-item')).toHaveCount(0);
  await tray.getByRole('button', { name: 'Expand downloads' }).click();
  await expect(tray.getByTestId('download-tray-item')).toHaveCount(2);

  // 4. Toggle Grid View + localStorage persistence
  const viewToggle = page.getByTestId('library-view-toggle');
  await viewToggle.getByRole('button', { name: 'Grid' }).click();
  await expect(page.getByTestId('library-clip-grid')).toBeVisible();
  await captureScreenshot(page, 'drive-library-grid-desktop.png');

  // 5. Mobile viewport 390x844 layout & touch targets + tray fitting cleanly
  await page.setViewportSize({ width: 390, height: 844 });
  await viewToggle.getByRole('button', { name: 'List' }).click();
  await expect(page.getByTestId('library-clip-list')).toBeVisible();
  await verifyLayout(page);
  await verifyTouchTarget(
    clipList.getByRole('button', { name: 'Download Ao thun cotton form rong MP4' }),
    'Mobile MP4 download button',
  );
  const trayBox = await tray.boundingBox();
  expect(trayBox).not.toBeNull();
  expect(trayBox!.x + trayBox!.width).toBeLessThanOrEqual(390);
  await captureScreenshot(page, 'drive-library-mobile.png', { fullPage: false });
  await page.setViewportSize({ width: 1440, height: 900 });

  // Preview Modal & Redirect check (/exports & /downloads -> /library)
  await clipList.getByRole('button', { name: 'Preview' }).click();
  const previewModal = page.getByTestId('clip-preview-modal');
  await expect(previewModal.getByTestId('preview-modal-video')).toBeVisible();
  await previewModal.getByRole('button', { name: 'Close' }).click();

  await page.goto('/exports');
  await expect(page).toHaveURL(/\/library$/);
  await page.goto('/downloads');
  await expect(page).toHaveURL(/\/library$/);
  await verifyLayout(page);
});
