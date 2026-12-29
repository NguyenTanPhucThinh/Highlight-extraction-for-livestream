import { expect, test } from '@playwright/test';
import type { Page } from '@playwright/test';
import { health, sessionDetail } from '../src/test/fixtures';

const ONE_PIXEL_PNG = Buffer.from(
  'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==',
  'base64',
);

const clip = sessionDetail.highlights[0].clip!;
const withoutClip = {
  ...sessionDetail,
  clip_count: 0,
  highlights: sessionDetail.highlights.map(item => ({ ...item, clip: null })),
};

async function installFakeEventSource(page: Page) {
  await page.addInitScript(() => {
    const sources: FakeEventSource[] = [];
    class FakeEventSource extends EventTarget {
      onopen: (() => void) | null = null;
      onerror: (() => void) | null = null;
      constructor(readonly url: string) {
        super();
        sources.push(this);
      }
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
    scope.__open = () => {
      for (const source of sources) source.onopen?.();
    };
    scope.__error = () => {
      for (const source of sources) source.onerror?.();
    };
  });
}

test('selected session keeps refreshing when unrelated SSE events outpace the detail request', async ({ page }) => {
  await installFakeEventSource(page);
  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route(`**${clip.stream_url}`, route =>
    route.fulfill({
      status: 206,
      contentType: 'video/mp4',
      headers: { 'Content-Range': 'bytes 0-0/1', 'Accept-Ranges': 'bytes' },
      body: Buffer.from([0]),
    }),
  );
  await page.route('**/api/v1/clips/*/product-image', route =>
    route.fulfill({ status: 200, contentType: 'image/png', body: ONE_PIXEL_PNG }),
  );

  let releaseClip = false;
  let detailRequests = 0;
  await page.route(`**/api/v1/sessions/${sessionDetail.session_id}`, async route => {
    detailRequests += 1;
    const body = releaseClip ? sessionDetail : withoutClip;
    await new Promise(resolve => setTimeout(resolve, 500));
    try {
      await route.fulfill({ json: body });
    } catch {
      /* aborted by dev remount */
    }
  });

  await page.goto(`/sessions/${sessionDetail.session_id}`);

  let storming = true;
  const storm = (async () => {
    let index = 0;
    while (storming) {
      await page.evaluate(idx => {
        const scope = window as unknown as { __emit: (type: string, data: object) => void };
        scope.__emit('session.progress', {
          session_id: 'another-session',
          status: 'STREAMING',
          processed_segments: idx,
        });
      }, index);
      index += 1;
      await page.waitForTimeout(50);
    }
  })();

  await expect(page.getByRole('heading', { name: `@${sessionDetail.unique_id}` })).toBeVisible({ timeout: 3000 });
  storming = false;
  await storm;

  expect(detailRequests, 'unrelated events must not refetch the detail').toBeLessThanOrEqual(4);
  await expect(page.getByText('The clip is still being cut.')).toBeVisible();

  releaseClip = true;
  await page.evaluate(
    ([targetSessionId, targetClipId, targetHighlightId]) => {
      const scope = window as unknown as { __emit: (type: string, data: object) => void };
      scope.__emit('session.clip_cut', {
        session_id: targetSessionId,
        clip_id: targetClipId,
        highlight_id: targetHighlightId,
        cut_status: 'READY',
        vlm_status: 'PENDING',
      });
    },
    [sessionDetail.session_id, clip.clip_id, sessionDetail.highlights[0].highlight_id],
  );
  await expect(page.getByTestId('short-clip-video')).toBeVisible();
});

test('selected session refreshes on SSE reconnect even when batched with an unrelated session event', async ({ page }) => {
  await installFakeEventSource(page);
  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route(`**${clip.stream_url}`, route =>
    route.fulfill({
      status: 206,
      contentType: 'video/mp4',
      headers: { 'Content-Range': 'bytes 0-0/1', 'Accept-Ranges': 'bytes' },
      body: Buffer.from([0]),
    }),
  );
  await page.route('**/api/v1/clips/*/product-image', route =>
    route.fulfill({ status: 200, contentType: 'image/png', body: ONE_PIXEL_PNG }),
  );

  let releaseClip = false;
  await page.route(`**/api/v1/sessions/${sessionDetail.session_id}`, route =>
    route.fulfill({ json: releaseClip ? sessionDetail : withoutClip }),
  );

  await page.goto(`/sessions/${sessionDetail.session_id}`);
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
    scope.__emit('session.clip_cut', {
      session_id: 'another-session',
      clip_id: 'other-clip',
      highlight_id: 'other-hl',
    });
  });

  await expect(page.getByText('Live SSE')).toBeVisible();
  await expect(page.getByTestId('short-clip-video')).toBeVisible();
});

test('selected session drains queued invalidation after an in-flight detail failure', async ({ page }) => {
  await installFakeEventSource(page);
  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  await page.route(`**${clip.stream_url}`, route =>
    route.fulfill({
      status: 206,
      contentType: 'video/mp4',
      headers: { 'Content-Range': 'bytes 0-0/1', 'Accept-Ranges': 'bytes' },
      body: Buffer.from([0]),
    }),
  );
  await page.route('**/api/v1/clips/*/product-image', route =>
    route.fulfill({ status: 200, contentType: 'image/png', body: ONE_PIXEL_PNG }),
  );

  let phase: 'init' | 'fail_slow' | 'succeed' = 'init';
  let slowAttemptCount = 0;
  let releaseFirstFailure!: () => void;
  const firstFailureGate = new Promise<void>(resolve => {
    releaseFirstFailure = resolve;
  });
  let notifyInFlight!: () => void;
  const inFlightStarted = new Promise<void>(resolve => {
    notifyInFlight = resolve;
  });

  await page.route(`**/api/v1/sessions/${sessionDetail.session_id}`, async route => {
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
    await route.fulfill({ json: sessionDetail });
  });

  await page.goto(`/sessions/${sessionDetail.session_id}`);
  const detailView = page.getByTestId('session-detail-view');
  await expect(page.getByText('The clip is still being cut.')).toBeVisible();
  const initialRevision = Number(await detailView.getAttribute('data-revision'));

  phase = 'fail_slow';
  await page.evaluate(targetSessionId => {
    const scope = window as unknown as { __emit: (type: string, data: object) => void };
    scope.__emit('session.progress', {
      session_id: targetSessionId,
      status: 'STREAMING',
      processed_segments: 7,
    });
  }, sessionDetail.session_id);
  await inFlightStarted;
  await expect(detailView).toHaveAttribute('data-revision', String(initialRevision + 1));
  expect(slowAttemptCount).toBe(1);

  await page.evaluate(targetSessionId => {
    const scope = window as unknown as { __emit: (type: string, data: object) => void };
    scope.__emit('session.seed_detected', {
      session_id: targetSessionId,
      seed_id: 'seed-new',
      seed_frame: 12,
    });
  }, sessionDetail.session_id);
  await expect(detailView).toHaveAttribute('data-revision', String(initialRevision + 2));
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => setTimeout(resolve, 0))));
  expect(slowAttemptCount, 'second revision must queue while the failing request is still pending').toBe(1);

  releaseFirstFailure();
  await expect.poll(() => slowAttemptCount).toBe(2);
  await expect(page.getByTestId('short-clip-video')).toBeVisible();
  await expect(page.getByRole('alert')).toHaveCount(0);
});

test('2-phase clip_cut -> clip_enriched updates VLM card in place without reloading video and renders failed cut', async ({
  page,
}) => {
  await installFakeEventSource(page);
  await page.route('**/api/v1/health', route => route.fulfill({ json: health }));
  const pendingClip = sessionDetail.highlights[1].clip!;
  await page.route(`**${pendingClip.stream_url}`, route =>
    route.fulfill({
      status: 206,
      contentType: 'video/mp4',
      headers: { 'Content-Range': 'bytes 0-0/1', 'Accept-Ranges': 'bytes' },
      body: Buffer.from([0]),
    }),
  );
  await page.route('**/api/v1/clips/*/product-image', route =>
    route.fulfill({ status: 200, contentType: 'image/png', body: ONE_PIXEL_PNG }),
  );

  const twoPhaseSession = {
    ...sessionDetail,
    highlights: [
      { ...sessionDetail.highlights[1], highlight_id: 'first', rank: 1, source_seed_id: 'seed-1' },
      {
        ...sessionDetail.highlights[0],
        highlight_id: 'failed-hl',
        rank: 2,
        clip: {
          ...clip,
          clip_id: 'failed-clip-id',
          cut_status: 'FAILED' as const,
          cut_error: 'CutTimeoutError',
          stream_url: null,
          download_url: null,
          vlm_status: 'FAILED' as const,
          product: null,
        },
      },
    ],
  };

  await page.route(`**/api/v1/sessions/${sessionDetail.session_id}`, route => route.fulfill({ json: twoPhaseSession }));
  await page.goto(`/sessions/${sessionDetail.session_id}`);

  const video = page.getByTestId('short-clip-video');
  await expect(video).toBeVisible();
  await expect(page.getByTestId('clip-vlm-card')).toContainText(/Enriching product name, price, and promo/i);

  await video.evaluate(node => {
    (node as unknown as { __sameNode?: string }).__sameNode = 'preserved';
  });

  await page.evaluate(
    ([targetSessionId, targetClipId]) => {
      const scope = window as unknown as { __emit: (type: string, data: object) => void };
      scope.__emit('session.clip_enriched', {
        session_id: targetSessionId,
        clip_id: targetClipId,
        highlight_id: 'first',
        vlm_status: 'READY',
        product_name: 'Serum vitamin C 30ml',
        price_text: '189.000d',
        promo_text: 'Giam 20% gio vang',
        image_url: `/api/v1/clips/${targetClipId}/product-image`,
      });
    },
    [sessionDetail.session_id, pendingClip.clip_id],
  );

  await expect(page.getByTestId('clip-vlm-card')).toContainText('Serum vitamin C 30ml');
  await expect(page.getByTestId('clip-vlm-card')).toContainText('189.000d');
  await expect(page.getByTestId('clip-vlm-card')).toContainText('Giam 20% gio vang');
  expect(
    await video.evaluate(node => (node as unknown as { __sameNode?: string }).__sameNode),
    '<video> element must not remount or reload when VLM metadata arrives',
  ).toBe('preserved');

  await page.getByRole('button', { name: 'Select highlight #2' }).click();
  await expect(page.getByTestId('clip-cut-failed')).toContainText('Clip cutting failed');
  await expect(page.getByTestId('short-clip-video')).toHaveCount(0);
  await expect(page.getByTestId('clip-download-link')).toHaveCount(0);
});
