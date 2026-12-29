import { expect, test } from '@playwright/test';
import { channels, health, sessionDetail, telemetry } from '../src/test/fixtures';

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
  ['desktop', 1024, 900, false],
] as const) {
  test.describe(layout, () => {
    test.use({ viewport: { width, height }, hasTouch: isMobile, isMobile });

    test('workspace header and queue actions have accessible hit targets', async ({ page }) => {
      await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
      await page.route('**/api/v1/sessions/stream', route => route.fulfill({ status: 204 }));
      await page.route('**/api/v1/channels', route => route.fulfill({ json: channels }));
      await page.route('**/api/v1/sessions', route => route.fulfill({ json: [ready, active] }));
      await page.route('**/api/v1/telemetry/summary?*', route => route.fulfill({ json: telemetry }));
      await page.goto('/');

      const header = page.getByRole('banner');
      for (const name of ['Highlight Workspace', 'Workspace', 'Telemetry']) {
        const link = header.getByRole('link', { name, exact: true });
        await expect(link).toBeVisible();
        const bounds = (await link.boundingBox())!;
        expect(bounds.width, `${name} link width`).toBeGreaterThanOrEqual(44);
        expect(bounds.height, `${name} link height`).toBeGreaterThanOrEqual(44);
      }

      const queue = page.getByTestId('session-queue-table');
      const activeRow = queue.locator('tr').filter({ hasText: active.replay_source_ref! });
      await expect(activeRow.getByTestId('stop-session-btn')).toBeEnabled();
      await expect(activeRow.getByTestId('delete-session-btn')).toBeDisabled();

      const row = queue.locator('tr').filter({ hasText: '@shop_live' });
      const open = row.getByRole('link', { name: 'Open @shop_live', exact: true });
      const remove = row.getByTestId('delete-session-btn');
      await expect(remove).toBeEnabled();
      await remove.scrollIntoViewIfNeeded();

      const targets = [
        ['Open', open],
        ['Delete', remove],
      ] as const;
      const [openBounds, removeBounds] = await Promise.all(
        targets.map(async ([name, target]) => {
          const bounds = await target.evaluate(element => {
            const { left, right, top, bottom, width, height } = element.getBoundingClientRect();
            const centerX = left + width / 2;
            const centerY = top + height / 2;
            const edgePoints = [
              [left + 1, centerY],
              [right - 1, centerY],
              [centerX, top + 1],
              [centerX, bottom - 1],
            ];
            const hits = edgePoints.map(([x, y]) => element.contains(document.elementFromPoint(x, y)));
            return { left, right, width, height, hits };
          });
          expect(bounds.width, `${name} target width`).toBeGreaterThanOrEqual(44);
          expect(bounds.height, `${name} target height`).toBeGreaterThanOrEqual(44);
          expect(bounds.hits, `${name} receives pointer input just inside all four edges`).toEqual([
            true,
            true,
            true,
            true,
          ]);
          return bounds;
        }),
      );
      expect(openBounds.right, 'Open and Delete do not overlap').toBeLessThanOrEqual(removeBounds.left);

      expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(width);
      expect(await queue.evaluate(element => element.scrollWidth - element.clientWidth)).toBe(0);
    });
  });
}
