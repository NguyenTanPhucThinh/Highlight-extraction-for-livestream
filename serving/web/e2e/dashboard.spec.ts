import { expect, test } from '@playwright/test';
import type { Page } from '@playwright/test';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { health, job, jobId, telemetry } from '../src/test/fixtures';

async function verifyLayout(page: Page) {
  expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBe(0);
  expect(await page.locator('body').innerText()).not.toMatch(/\b(?:undefined|null|NaN)\b|\[object Object\]/);
  expect(await page.locator('img').evaluateAll(images => images.filter(image =>
    !(image as HTMLImageElement).complete || !(image as HTMLImageElement).naturalWidth).length)).toBe(0);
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

test('uploads in parallel, reconciles SSE, selects clips, views metrics and removes a job', async ({ page }) => {
  const errors: string[] = [];
  page.on('pageerror', error => errors.push(error.message));
  let processedChunks = 2;
  let deleted = false;
  let jobStatus: typeof job.status = 'STREAMING';
  let publishUpdate!: () => void;
  const update = new Promise<void>(resolve => { publishUpdate = resolve; });
  const uploads: string[] = [];
  const confirmations: string[] = [];
  let finishUploads!: () => void;
  const uploadGate = new Promise<void>(resolve => { finishUploads = resolve; });
  const clip = job.highlights[0].clip!;

  await page.route('**/api/v1/jobs/stream', async route => {
    await update;
    await route.fulfill({ contentType: 'text/event-stream', body: `retry: 60000\nevent: job.progress\ndata: ${JSON.stringify({
      job_id: jobId, status: jobStatus, processed_chunks: processedChunks,
    })}\n\n` });
  });
  await page.route('**/api/v1/jobs', route => route.fulfill({ json: deleted ? [] : [{ ...job, processed_chunks: processedChunks, status: jobStatus }] }));
  await page.route(`**/api/v1/jobs/${jobId}`, async route => {
    if (route.request().method() === 'DELETE') {
      deleted = true;
      await route.fulfill({ json: { deleted: true, job_id: jobId } });
    } else await route.fulfill({ json: { ...job, processed_chunks: processedChunks, status: jobStatus } });
  });
  await page.route('**/api/v1/telemetry/summary?*', route => route.fulfill({ json: {
    ...telemetry, window_minutes: Number(new URL(route.request().url()).searchParams.get('window_minutes')),
  } }));
  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route(`**${clip.stream_url}`, route => route.fulfill({ status: 206, contentType: 'video/mp4',
    headers: { 'Content-Range': 'bytes 0-0/1', 'Accept-Ranges': 'bytes' }, body: Buffer.from([0]),
  }));
  await page.route('**/api/v1/uploads/init', async route => {
    const filename = route.request().postDataJSON().source_filename;
    await route.fulfill({ json: { job_id: filename, method: 'PUT', upload_url: `/mock-storage/${filename}`,
      required_headers: { 'Content-Type': 'video/mp4', 'If-None-Match': '*' },
    } });
  });
  await page.route('**/mock-storage/*', async route => {
    expect(route.request().method()).toBe('PUT');
    expect(route.request().headers()['if-none-match']).toBe('*');
    expect(route.request().headers()['content-type']).toBe('video/mp4');
    uploads.push(route.request().url().split('/').at(-1)!);
    await uploadGate;
    await route.fulfill({ status: 200 });
  });
  await page.route('**/api/v1/uploads/*/complete', async route => {
    confirmations.push(route.request().postDataJSON().source_filename);
    await route.fulfill({ json: { accepted: true } });
  });

  try {
    await page.goto('/');
    const queue = page.getByRole('table', { name: 'Live jobs queue' });
    await expect(queue.getByRole('row').filter({ hasText: job.source_filename })).toBeVisible();
    const progress = queue.getByRole('progressbar', { name: `Chunks for ${job.source_filename}` });
    await expect(progress).toHaveAttribute('value', '40');
    await page.getByTestId('upload-file-input').setInputFiles(['first.mp4', 'second.mp4'].map(name => ({
      name, mimeType: 'video/mp4', buffer: Buffer.from('video'),
    })));
    await expect.poll(() => [...uploads].sort()).toEqual(['first.mp4', 'second.mp4']);
    expect(confirmations).toEqual([]);
    await expect(page.getByText('API degraded')).toBeVisible();
    await capture(page, '01-workspace-desktop.png');
    await page.setViewportSize({ width: 390, height: 844 });
    await capture(page, '02-workspace-mobile.png');
    await page.setViewportSize({ width: 1440, height: 900 });
    processedChunks = 4;
    publishUpdate();
    await expect(progress).toHaveAttribute('value', '80');
    finishUploads();
    await expect.poll(() => [...confirmations].sort()).toEqual(['first.mp4', 'second.mp4']);
    await expect(page.getByRole('button', { name: 'Clear finished' })).toBeVisible();

    const [media] = await Promise.all([
      page.waitForRequest(request => new URL(request.url()).pathname === clip.stream_url),
      queue.getByRole('link', { name: job.source_filename, exact: true }).click(),
    ]);
    await expect(page.getByTestId('short-clip-player')).toHaveAttribute('src', clip.stream_url);
    expect(media.headers().range).toMatch(/^bytes=/);
    await expect(page.getByTestId('clip-download-link')).toHaveAttribute('href', clip.download_url);
    await expect(page.getByText(job.transcript_segments[0].text)).toBeVisible();
    await capture(page, '03-job-detail-desktop.png');
    const pending = page.getByRole('button', { name: /Highlight #2 at/ });
    await pending.click();
    await expect(pending).toHaveAttribute('aria-pressed', 'true');
    await expect(page.getByText('The clip is still being cut.')).toBeVisible();

    await page.getByRole('link', { name: 'Telemetry' }).click();
    await expect(page.getByRole('region', { name: 'Service health' }).getByText('Degraded')).toBeVisible();
    await expect(page.getByText(/Last recorded sample/)).toBeVisible();
    await expect(page.getByRole('region', { name: 'Stage latency percentiles' }).getByText('p95')).toBeVisible();
    await expect(page.getByRole('region', { name: 'Deployment mode comparison' }).getByText('Served AI')).toBeVisible();
    await capture(page, '04-telemetry-desktop.png');
    const windowChange = page.waitForResponse('**/api/v1/telemetry/summary?window_minutes=15');
    await page.getByRole('combobox', { name: 'Window' }).selectOption('15');
    expect((await windowChange).ok()).toBe(true);

    jobStatus = 'READY';
    await page.getByRole('link', { name: 'Workspace', exact: true }).click();
    page.once('dialog', dialog => dialog.accept());
    await queue.getByRole('button', { name: 'Delete job' }).click();
    await expect(page.getByText('No jobs to display.')).toBeVisible();
    expect(errors).toEqual([]);
  } finally {
    finishUploads();
    publishUpdate();
  }
});
