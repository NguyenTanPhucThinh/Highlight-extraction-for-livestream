import { expect, test } from '@playwright/test';
import {
  channels,
  collectorSettings,
  exportJobs,
  health,
  libraryChannels,
  libraryClips,
  sessionDetail,
  sessionProgress,
  telemetry,
} from '../src/test/fixtures';
import { mockClipMedia, verifyLayout, verifyTouchTarget } from './helpers';

const ready = { ...sessionDetail, status: 'READY' as const, highlights_finalized: true };
const active = {
  ...sessionDetail,
  session_id: '11111111-2222-4333-8444-555555555555',
  unique_id: null,
  source_mode: 'replay' as const,
  replay_source_ref: 'active_fixture.mp4',
  status: 'STREAMING' as const,
  ws_status: 'REPLAY' as const,
  highlights_finalized: false,
};

for (const [layout, width, height, isMobile] of [
  ['mobile', 390, 844, true],
  ['desktop', 1440, 900, false],
] as const) {
  test.describe(layout, () => {
    test.use({ viewport: { width, height }, hasTouch: isMobile, isMobile });

    test('sidebar/drawer navigation, queue actions, and primary controls satisfy layout and 44px hit targets', async ({
      page,
    }) => {
      await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
      await page.route('**/api/v1/sessions/stream', route => route.fulfill({ status: 204 }));
      await page.route('**/api/v1/channels', route => route.fulfill({ json: channels }));
      await page.route('**/api/v1/settings/collector', route => route.fulfill({ json: collectorSettings }));
      await page.route(/\/api\/v1\/sessions(\?.*)?$/, route => route.fulfill({ json: [ready, active] }));
      await page.route(`**/api/v1/sessions/${sessionDetail.session_id}`, route => route.fulfill({ json: ready }));
      await page.route(`**/api/v1/sessions/${sessionDetail.session_id}/progress`, route =>
        route.fulfill({ json: sessionProgress }),
      );
      await page.route('**/api/v1/library/channels', route => route.fulfill({ json: libraryChannels }));
      await page.route('**/api/v1/library/clips*', route =>
        route.fulfill({ json: { items: libraryClips, total: libraryClips.length, limit: 6, offset: 0 } }),
      );
      await page.route('**/api/v1/exports*', route => route.fulfill({ json: exportJobs }));
      await page.route('**/api/v1/telemetry/summary?*', route => route.fulfill({ json: telemetry }));
      await mockClipMedia(page, [
        sessionDetail.highlights[0].clip!.stream_url!,
        sessionDetail.highlights[1].clip!.stream_url!,
      ]);

      await page.goto('/');

      if (isMobile) {
        const menuButton = page.getByRole('button', { name: 'Open navigation menu' });
        await expect(menuButton).toBeVisible();
        await verifyTouchTarget(menuButton, 'Open navigation menu');

        const mobileUploadButton = page.getByTestId('mobile-upload-drawer-btn');
        await expect(mobileUploadButton).toBeVisible();
        await verifyTouchTarget(mobileUploadButton, 'Mobile Import Existing Video button');

        await menuButton.click();
      } else {
        await expect(page.locator('header')).toBeHidden();
      }

      const sidebar = page.getByTestId('app-sidebar');
      for (const name of ['Live Overview', 'Watched Channels', 'Livestream Sessions', 'Shorts Library']) {
        const link = sidebar.getByRole('link', { name, exact: true });
        await expect(link).toBeVisible();
        await verifyTouchTarget(link, `${name} link`);
      }
      await expect(sidebar.getByRole('link', { name: 'Downloads' })).toHaveCount(0);
      await verifyTouchTarget(page.getByTestId('open-upload-drawer-btn'), 'Import Existing Video button');
      if (!isMobile) {
        await verifyTouchTarget(sidebar.getByTestId('sidebar-collapse-toggle'), 'Collapse sidebar toggle');
        await sidebar.getByTestId('sidebar-collapse-toggle').click();
        await verifyTouchTarget(sidebar.getByTestId('sidebar-collapse-toggle'), 'Expand sidebar toggle');
        await sidebar.getByTestId('sidebar-collapse-toggle').click();
      }

      if (isMobile) {
        await page.getByRole('button', { name: 'Close navigation menu' }).click();
      }

      const queue = page.getByTestId('session-queue-table');
      const activeRow = queue.locator('tr').filter({ hasText: 'Unassigned Upload' });
      await expect(activeRow.getByTestId('stop-session-btn')).toBeEnabled();
      await expect(activeRow.getByTestId('delete-session-btn')).toBeDisabled();

      const row = queue.locator('tr').filter({ hasText: '@shop_live' });
      const open = row.getByRole('link', { name: 'Open @shop_live', exact: true });
      const remove = row.getByTestId('delete-session-btn');
      await expect(remove).toBeEnabled();
      await verifyTouchTarget(open, 'Open session');
      await verifyTouchTarget(remove, 'Delete session');

      await verifyLayout(page);

      for (const routePath of ['/channels', '/sessions', `/sessions/${sessionDetail.session_id}`, '/library']) {
        await page.goto(routePath);
        await verifyLayout(page);
      }

      for (const legacyPath of ['/downloads', '/exports']) {
        await page.goto(legacyPath);
        await expect(page).toHaveURL(/\/library$/);
        await expect(page.getByTestId('library-explorer')).toBeVisible();
        await verifyLayout(page);
      }
    });
  });
}
