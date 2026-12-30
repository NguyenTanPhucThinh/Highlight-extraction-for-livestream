import { expect, test } from '@playwright/test';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { health, sessionDetail, sessionProgress } from '../src/test/fixtures';
import { mockClipMedia } from './helpers';

test.use({ viewport: { width: 390, height: 844 }, hasTouch: true, isMobile: true });

test('mobile 5s timeline markers and seeds are independently tappable without overlap', async ({ page }) => {
  const shortClips = [
    [10, 10.1],
    [23, 23.1],
    [238, 238.1],
    [239.8, 240],
  ];
  const detail = {
    ...sessionDetail,
    duration_sec: 240,
    highlights: shortClips.map(([start_sec, end_sec], index) => ({
      ...sessionDetail.highlights[1],
      start_sec,
      end_sec,
      rank: index + 1,
      highlight_id: `short-${index}`,
      clip: null,
    })),
  };
  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route('**/api/v1/sessions/stream', route => route.fulfill({ status: 204 }));
  await page.route(`**/api/v1/sessions/${sessionDetail.session_id}`, route => route.fulfill({ json: detail }));
  await page.route(`**/api/v1/sessions/${sessionDetail.session_id}/progress`, route =>
    route.fulfill({ json: sessionProgress }),
  );
  await mockClipMedia(page, []);

  await page.goto(`/sessions/${sessionDetail.session_id}`);

  const timeline = page.getByTestId('five-second-timeline');
  const markers = timeline.getByTestId('timeline-marker');
  const seedMarkers = timeline.getByTestId('seed-marker');
  await expect(markers).toHaveCount(shortClips.length);
  await expect(seedMarkers).toHaveCount(detail.seeds.length);

  // Human-readable duration / clock labels (no raw "0.0 -> 240.0s")
  await expect(timeline).toContainText('04:00');

  const dimensions = (locator: typeof markers) =>
    locator.evaluateAll(elements =>
      elements.map(element => {
        const { x, y, width, height, right, bottom } = element.getBoundingClientRect();
        const track = element.parentElement!.getBoundingClientRect();
        return { x, y, width, height, right, bottom, inBounds: x >= track.left && right <= track.right + 0.02 };
      }),
    );

  const mobile = await dimensions(markers);
  expect(mobile[0].y).not.toBe(mobile[1].y);
  expect(mobile[2].y).not.toBe(mobile[3].y);
  for (const [index, marker] of mobile.entries()) {
    expect(marker.width).toBeGreaterThanOrEqual(44);
    expect(marker.height).toBeGreaterThanOrEqual(44);
    expect(marker.inBounds).toBe(true);
    for (const next of mobile.slice(index + 1)) {
      expect(
        marker.right <= next.x || next.right <= marker.x || marker.bottom <= next.y || next.bottom <= marker.y,
      ).toBe(true);
    }
    await markers.nth(index).tap();
    await expect(markers.nth(index)).toHaveAttribute('aria-pressed', 'true');
    await expect(page.getByRole('heading', { name: `Highlight #${index + 1}`, exact: true })).toBeVisible();
  }

  await seedMarkers.nth(1).tap();
  await expect(seedMarkers.nth(1)).toHaveAttribute('aria-pressed', 'true');
  await expect(page.getByTestId('probe-window-overlay')).toBeVisible();

  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(390);
  const directory = process.env.DASHBOARD_SCREENSHOT_DIR;
  if (directory) {
    await mkdir(directory, { recursive: true });
    await page.evaluate(() => window.scrollTo(0, 0));
    await page.evaluate(() => document.fonts.ready);
    await page.screenshot({ path: join(directory, 'fix1-mobile-timeline.png'), fullPage: true, animations: 'disabled' });
  }

  await page.setViewportSize({ width: 1440, height: 900 });
  await expect
    .poll(async () => {
      const [first, second] = await dimensions(markers);
      return first.y === second.y && first.right <= second.x;
    })
    .toBe(true);
});
