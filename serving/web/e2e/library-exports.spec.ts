import { expect, test } from '@playwright/test';
import { exportJobs, health, libraryChannels, libraryClips, librarySessions } from '../src/test/fixtures';
import { captureScreenshot, mockClipMedia, verifyLayout } from './helpers';

test('3-level Shorts Library drill-down, cross-library filters, inline preview, export bar, and Downloads queue', async ({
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

  let jobs = [
    exportJobs[0],
    {
      ...exportJobs[0],
      job_id: 'f1234567-89ab-4cde-8012-112233445577',
      scope: 'selected' as const,
      status: 'BUILDING' as const,
      total_clips: 4,
      processed_clips: 2,
      file_size_bytes: null,
      include_thumbnails: false,
      include_rejected: true,
      download_url: null,
    },
    {
      ...exportJobs[0],
      job_id: 'a1234567-89ab-4cde-8012-112233445588',
      scope: 'channel' as const,
      status: 'FAILED' as const,
      total_clips: 3,
      processed_clips: 1,
      file_size_bytes: null,
      download_url: null,
      error_message: 'MinIO archive upload failed.',
    },
  ];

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
      const created = {
        ...exportJobs[0],
        job_id: 'new-export-job-1',
        scope: 'selected' as const,
        status: 'PENDING' as const,
        total_clips: 1,
        processed_clips: 0,
        download_url: null,
      };
      jobs = [created, ...jobs];
      await route.fulfill({ status: 202, json: created });
      return;
    }
    await route.fulfill({ json: jobs });
  });
  await page.route('**/api/v1/exports/*', async route => {
    const id = route.request().url().split('/').at(-1)!;
    if (route.request().method() === 'DELETE') {
      jobs = jobs.filter(job => job.job_id !== id);
      await route.fulfill({ json: { job_id: id, deleted: true } });
    }
  });

  await mockClipMedia(page, [libraryClips[0].stream_url!]);

  // 1. Level 1: Channel Folders
  await page.goto('/library');
  const channelGrid = page.getByTestId('library-channel-grid');
  await expect(channelGrid).toContainText('Main Shop Live');
  await expect(channelGrid).toContainText('Unassigned Uploads');

  // 2. Level 2: Sessions inside Main Shop Live
  await page.getByTestId(`channel-folder-${libraryChannels[0].channel_id}`).click();
  const sessionList = page.getByTestId('library-session-list');
  await expect(sessionList).toContainText('Flash sale cotton tees');
  await expect(page.getByTestId('library-export-bar')).toContainText('Export Channel (.zip)');

  // 3. Level 3: Shorts Grid + Screenshot + Preview Modal + Quick Review + Export Selected
  await sessionList.getByRole('button', { name: /Open Shorts/i }).click();
  const clipGrid = page.getByTestId('library-clip-grid');
  await expect(clipGrid).toContainText('Ao thun cotton form rong');

  await captureScreenshot(page, 'library-desktop.png');
  await page.setViewportSize({ width: 390, height: 844 });
  await captureScreenshot(page, 'library-mobile.png');
  const filterToggle = page.getByTestId('cross-library-filter-bar').getByRole('button', { name: /Filters/i });
  await expect(filterToggle).toBeVisible();
  await expect(filterToggle).toHaveAttribute('aria-expanded', 'false');
  const breadcrumbRect = await page.getByRole('navigation', { name: 'Library breadcrumb' }).boundingBox();
  const exportBarRect = await page.getByTestId('library-export-bar').boundingBox();
  expect(breadcrumbRect, 'Library breadcrumb boundingBox should exist on mobile').not.toBeNull();
  expect(exportBarRect, 'library-export-bar boundingBox should exist on mobile').not.toBeNull();
  expect(
    breadcrumbRect!.y + breadcrumbRect!.height <= exportBarRect!.y ||
      exportBarRect!.y + exportBarRect!.height <= breadcrumbRect!.y,
    'Library breadcrumb and library-export-bar must not overlap on 390x844',
  ).toBe(true);
  await page.setViewportSize({ width: 1440, height: 900 });

  await clipGrid.getByRole('button', { name: 'Preview' }).click();
  const previewModal = page.getByTestId('clip-preview-modal');
  await expect(previewModal.getByTestId('preview-modal-video')).toBeVisible();
  await previewModal.getByRole('button', { name: 'Close' }).click();

  await clipGrid.getByRole('checkbox', { name: /Select Ao thun cotton form rong/i }).check();
  await page.getByTestId('library-export-bar').getByRole('button', { name: 'Export Selected (.zip)' }).click();
  const exportModal = page.getByTestId('export-config-modal');
  await expect(exportModal.getByLabel(/Include rejected shorts/i)).not.toBeChecked();
  await exportModal.getByRole('button', { name: 'Start ZIP Export' }).click();
  await exportModal.getByRole('link', { name: /Go to Downloads/i }).click();

  // 4. Downloads (/exports)
  await expect(page).toHaveURL(/\/exports$/);
  const exportsList = page.getByTestId('exports-list');
  await expect(exportsList).toContainText('Building ZIP');
  await expect(exportsList).toContainText('Ready');
  await exportsList.getByText('View error details').click();
  await expect(exportsList).toContainText('MinIO archive upload failed.');
  await exportsList.getByRole('button', { name: 'Delete export a1234567-89ab-4cde-8012-112233445588' }).click();
  await verifyLayout(page);
});
