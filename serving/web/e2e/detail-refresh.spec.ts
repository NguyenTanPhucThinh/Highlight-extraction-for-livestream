import { expect, test } from '@playwright/test';
import type { Page } from '@playwright/test';
import { health, job } from '../src/test/fixtures';

const clip = job.highlights[0].clip!;
const withoutClip = {
  ...job, clip_count: 0, highlights: job.highlights.map(item => ({ ...item, clip: null })),
};

async function installFakeEventSource(page: Page) {
  await page.addInitScript(() => {
    const sources: FakeEventSource[] = [];
    class FakeEventSource extends EventTarget {
      onopen: (() => void) | null = null;
      onerror: (() => void) | null = null;
      constructor(readonly url: string) { super(); sources.push(this); }
      close() {
        const index = sources.indexOf(this);
        if (index >= 0) sources.splice(index, 1);
      }
    }
    const scope = window as unknown as {
      EventSource: typeof EventSource;
      __emit: (type: string, data: object) => void;
      __open: () => void;
      __error: () => void;
    };
    scope.EventSource = FakeEventSource as unknown as typeof EventSource;
    scope.__emit = (type, data) => {
      for (const source of sources) source.dispatchEvent(new MessageEvent(type, { data: JSON.stringify(data) }));
    };
    scope.__open = () => { for (const source of sources) source.onopen?.(); };
    scope.__error = () => { for (const source of sources) source.onerror?.(); };
  });
}

test('selected job keeps refreshing when unrelated SSE events outpace the detail request', async ({ page }) => {
  await installFakeEventSource(page);
  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route(`**${clip.stream_url}`, route => route.fulfill({ status: 206, contentType: 'video/mp4',
    headers: { 'Content-Range': 'bytes 0-0/1', 'Accept-Ranges': 'bytes' }, body: Buffer.from([0]),
  }));

  let releaseClip = false;
  let detailRequests = 0;
  await page.route(`**/api/v1/jobs/${job.job_id}`, async route => {
    detailRequests += 1;
    const body = releaseClip ? job : withoutClip;
    await new Promise(resolve => setTimeout(resolve, 500));
    try { await route.fulfill({ json: body }); } catch { /* the request was aborted by a dev remount */ }
  });

  await page.goto(`/jobs/${job.job_id}`);

  let storming = true;
  const storm = (async () => {
    let index = 0;
    while (storming) {
      await page.evaluate(index => {
        const scope = window as unknown as { __emit: (type: string, data: object) => void };
        scope.__emit('job.clips_updated', {
          job_id: 'another-job', batch_seq: index, status: 'STREAMING', clip_count: index, new_clip_ids: [],
        });
      }, index);
      index += 1;
      await page.waitForTimeout(50);
    }
  })();

  await expect(page.getByRole('heading', { name: job.source_filename })).toBeVisible({ timeout: 3000 });
  storming = false;
  await storm;

  expect(detailRequests, 'unrelated events must not refetch the detail').toBeLessThanOrEqual(4);
  await expect(page.getByText('The clip is still being cut.')).toBeVisible();

  releaseClip = true;
  await page.evaluate(([targetJobId, targetClipId]) => {
    const scope = window as unknown as { __emit: (type: string, data: object) => void };
    scope.__emit('job.clips_updated', {
      job_id: targetJobId, batch_seq: 3, status: 'STREAMING', clip_count: 1, new_clip_ids: [targetClipId],
    });
  }, [job.job_id, clip.clip_id]);
  await expect(page.getByTestId('short-clip-player')).toBeVisible();
});

test('selected job refreshes on SSE reconnect even when batched with an unrelated job event', async ({ page }) => {
  await installFakeEventSource(page);
  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route(`**${clip.stream_url}`, route => route.fulfill({ status: 206, contentType: 'video/mp4',
    headers: { 'Content-Range': 'bytes 0-0/1', 'Accept-Ranges': 'bytes' }, body: Buffer.from([0]),
  }));

  let releaseClip = false;
  await page.route(`**/api/v1/jobs/${job.job_id}`, route => route.fulfill({ json: releaseClip ? job : withoutClip }));

  await page.goto(`/jobs/${job.job_id}`);
  await expect(page.getByText('The clip is still being cut.')).toBeVisible();

  await page.evaluate(() => {
    const scope = window as unknown as { __error: () => void };
    scope.__error();
  });
  await expect(page.getByText('Polling')).toBeVisible();

  releaseClip = true;
  await page.evaluate(() => {
    const scope = window as unknown as {
      __open: () => void;
      __emit: (type: string, data: object) => void;
    };
    scope.__open();
    scope.__emit('job.clips_updated', {
      job_id: 'another-job', batch_seq: 1, status: 'STREAMING', clip_count: 1, new_clip_ids: [],
    });
  });

  await expect(page.getByText('Live SSE')).toBeVisible();
  await expect(page.getByTestId('short-clip-player')).toBeVisible();
});

test('selected job drains queued invalidation after an in-flight detail failure', async ({ page }) => {
  await installFakeEventSource(page);
  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route(`**${clip.stream_url}`, route => route.fulfill({ status: 206, contentType: 'video/mp4',
    headers: { 'Content-Range': 'bytes 0-0/1', 'Accept-Ranges': 'bytes' }, body: Buffer.from([0]),
  }));

  let phase: 'init' | 'fail_slow' | 'succeed' = 'init';
  let slowAttemptCount = 0;
  let releaseFirstFailure!: () => void;
  const firstFailureGate = new Promise<void>(resolve => { releaseFirstFailure = resolve; });
  let notifyInFlight!: () => void;
  const inFlightStarted = new Promise<void>(resolve => { notifyInFlight = resolve; });

  await page.route(`**/api/v1/jobs/${job.job_id}`, async route => {
    if (phase === 'init') {
      await route.fulfill({ json: withoutClip });
      return;
    }
    slowAttemptCount += 1;
    if (phase === 'fail_slow') {
      phase = 'succeed';
      notifyInFlight();
      await firstFailureGate;
      await route.fulfill({
        status: 503,
        contentType: 'application/problem+json',
        body: JSON.stringify({
          type: 'https://highlight-system.local/errors/database-unavailable',
          title: 'Service Unavailable',
          status: 503,
          detail: 'Transient failure',
          error_code: 'DATABASE_UNAVAILABLE',
        }),
      });
      return;
    }
    await route.fulfill({ json: job });
  });

  await page.goto(`/jobs/${job.job_id}`);
  const detailView = page.getByTestId('job-detail-view');
  await expect(page.getByText('The clip is still being cut.')).toBeVisible();
  const initialRevision = Number(await detailView.getAttribute('data-revision'));

  phase = 'fail_slow';
  await page.evaluate(targetJobId => {
    const scope = window as unknown as { __emit: (type: string, data: object) => void };
    scope.__emit('job.progress', { job_id: targetJobId, status: 'STREAMING', processed_chunks: 3, clip_count: 0 });
  }, job.job_id);
  await inFlightStarted;
  await expect(detailView).toHaveAttribute('data-revision', String(initialRevision + 1));
  expect(slowAttemptCount).toBe(1);

  await page.evaluate(([targetJobId, targetClipId]) => {
    const scope = window as unknown as { __emit: (type: string, data: object) => void };
    scope.__emit('job.clips_updated', {
      job_id: targetJobId, batch_seq: 1, status: 'STREAMING', clip_count: 1, new_clip_ids: [targetClipId],
    });
  }, [job.job_id, clip.clip_id]);
  await expect(detailView).toHaveAttribute('data-revision', String(initialRevision + 2));
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => setTimeout(resolve, 0))));
  expect(slowAttemptCount, 'second revision must queue while the failing request is still pending').toBe(1);

  releaseFirstFailure();
  await expect.poll(() => slowAttemptCount).toBe(2);
  await expect(page.getByTestId('short-clip-player')).toBeVisible();
  await expect(page.getByRole('alert')).toHaveCount(0);
});
