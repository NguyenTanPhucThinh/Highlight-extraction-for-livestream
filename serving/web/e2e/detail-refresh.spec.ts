import { expect, test } from '@playwright/test';
import { health, job } from '../src/test/fixtures';

const clip = job.highlights[0].clip!;
const withoutClip = {
  ...job, clip_count: 0, highlights: job.highlights.map(item => ({ ...item, clip: null })),
};

test('selected job keeps refreshing when unrelated SSE events outpace the detail request', async ({ page }) => {
  await page.addInitScript(() => {
    const sources: EventTarget[] = [];
    class FakeEventSource extends EventTarget {
      onopen: (() => void) | null = null;
      onerror: (() => void) | null = null;
      constructor(readonly url: string) { super(); sources.push(this); }
      close() {}
    }
    const scope = window as unknown as {
      EventSource: typeof EventSource;
      __emit: (type: string, data: object) => void;
    };
    scope.EventSource = FakeEventSource as unknown as typeof EventSource;
    scope.__emit = (type, data) => {
      for (const source of sources) source.dispatchEvent(new MessageEvent(type, { data: JSON.stringify(data) }));
    };
  });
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
