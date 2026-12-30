import { expect } from '@playwright/test';
import type { Locator, Page } from '@playwright/test';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';

export const ONE_PIXEL_PNG = Buffer.from(
  'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==',
  'base64',
);

export async function verifyLayout(page: Page) {
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
  );
  expect(overflow, 'Unintended horizontal scroll overflow').toBeLessThanOrEqual(0);

  const bodyText = await page.locator('body').innerText();
  expect(bodyText, 'Raw state leak in rendered text').not.toMatch(/\b(?:undefined|null|NaN)\b|\[object Object\]/);

  const brokenImages = await page.locator('img').evaluateAll(images =>
    images
      .filter(image => !(image as HTMLImageElement).complete || (image as HTMLImageElement).naturalWidth === 0)
      .map(image => (image as HTMLImageElement).src),
  );
  expect(brokenImages, 'Broken images detected').toEqual([]);
}

export async function verifyTouchTarget(locator: Locator, label: string, minSize = 44) {
  await locator.scrollIntoViewIfNeeded();
  const bounds = await locator.boundingBox();
  expect(bounds, `${label} boundingBox should exist`).not.toBeNull();
  expect(bounds!.width, `${label} width >= ${minSize}px`).toBeGreaterThanOrEqual(minSize);
  expect(bounds!.height, `${label} height >= ${minSize}px`).toBeGreaterThanOrEqual(minSize);
}

export async function captureScreenshot(page: Page, filename: string, opts?: { fullPage?: boolean }) {
  if (opts?.fullPage ?? true) {
    await page.evaluate(() => window.scrollTo(0, 0));
  }
  await page.evaluate(() => document.fonts.ready);
  await verifyLayout(page);
  const directory = process.env.DASHBOARD_SCREENSHOT_DIR;
  if (directory) {
    await mkdir(directory, { recursive: true });
    await page.screenshot({
      path: join(directory, filename),
      fullPage: opts?.fullPage ?? true,
      animations: 'disabled',
    });
  }
}

export async function mockClipMedia(page: Page, streamPaths: string[]) {
  for (const path of streamPaths) {
    await page.route(`**${path}`, route =>
      route.fulfill({
        status: 206,
        contentType: 'video/mp4',
        headers: { 'Content-Range': 'bytes 0-0/1', 'Accept-Ranges': 'bytes' },
        body: Buffer.from([0]),
      }),
    );
  }
  await page.route('**/api/v1/clips/*/product-image', route =>
    route.fulfill({ status: 200, contentType: 'image/png', body: ONE_PIXEL_PNG }),
  );
}
