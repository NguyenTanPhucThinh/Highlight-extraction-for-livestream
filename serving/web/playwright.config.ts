import { existsSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { defineConfig } from '@playwright/test';

const chromium = join(process.env.PLAYWRIGHT_BROWSERS_PATH || join(homedir(), '.cache/ms-playwright'),
  'chromium-1254/chrome-linux64/chrome');
const baseURL = 'http://127.0.0.1:4173';

export default defineConfig({
  testDir: 'e2e',
  use: {
    baseURL, viewport: { width: 1440, height: 900 }, trace: 'retain-on-failure',
    launchOptions: { executablePath: existsSync(chromium) ? chromium : undefined },
  },
  webServer: { command: 'npm run dev -- --host 127.0.0.1 --port 4173 --strictPort', url: baseURL },
});
