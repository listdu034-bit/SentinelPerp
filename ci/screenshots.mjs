// CI-only: deterministic HTTP/WebSocket fixtures, no real backend or OKX.
import { spawn } from 'node:child_process';
import { createWriteStream } from 'node:fs';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

if (process.env.GITHUB_ACTIONS !== 'true') throw new Error('GitHub Actions only');
const output = process.env.CI_ARTIFACTS;
const origin = 'http://127.0.0.1:4173';
const require = createRequire(resolve(process.env.CI_PLAYWRIGHT_DIR, 'package.json'));
const { chromium } = require('playwright');
const load = async name => JSON.parse(await readFile(`frontend/e2e/fixtures/${name}.json`, 'utf8'));
const [profile, rows, minutes, candles] = await Promise.all([
  load('profile'), load('rolling'), load('minutes'), load('candles'),
]);
await mkdir(`${output}/screenshots`, { recursive: true });
const log = createWriteStream(`${output}/preview.log`);
const preview = spawn(process.execPath, [
  resolve('frontend/node_modules/vite/bin/vite.js'), 'preview', '--host', '127.0.0.1',
  '--port', '4173', '--strictPort',
], { cwd: resolve('frontend'), stdio: ['ignore', 'pipe', 'pipe'] });
preview.stdout.pipe(log);
preview.stderr.pipe(log);
let browser;
const manifest = [];
const unexpected = [];
try {
  let ready = false;
  for (let i = 0; i < 100; i++) {
    if (preview.exitCode !== null) throw new Error('vite preview exited early');
    try {
      const result = await fetch(origin);
      if (result.ok) { ready = true; break; }
    } catch { /* preview is still binding */ }
    await delay(100);
  }
  if (!ready) throw new Error('vite preview readiness timeout');
  browser = await chromium.launch({ headless: true });
  const source = await readFile('frontend/src/App.tsx', 'utf8');
  const hasMarket = source.includes('/markets/:symbol');
  for (const width of [1440, 1024, 390]) {
    const context = await browser.newContext({
      viewport: { width, height: 1000 }, deviceScaleFactor: 1,
      locale: 'zh-CN', timezoneId: 'Asia/Shanghai', colorScheme: 'dark',
      reducedMotion: 'reduce', serviceWorkers: 'block',
    });
    await context.addInitScript(() => {
      sessionStorage.setItem('sentinelperp.access-token', 'ci-fixture-session');
    });
    await context.routeWebSocket('**/ws/**', socket => {
      // No connectToServer(): the WebSocket never leaves the fixture router.
      socket.onMessage(message => {
        const event = JSON.parse(String(message));
        if (event.type === 'authenticate') socket.send(JSON.stringify(profile.market));
      });
    });
    await context.route('**/*', async route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin) {
        unexpected.push(`External request blocked: ${url.origin}${url.pathname}`);
        await route.abort('blockedbyclient'); return;
      }
      const path = decodeURIComponent(url.pathname);
      const reply = body => route.fulfill({ status: 200, json: body });
      if (path === '/users/me') return reply(profile.user);
      if (path.startsWith('/auth/')) return reply({ access_token: 'ci-fixture-session', token_type: 'bearer' });
      if (!path.startsWith('/api/')) return route.continue();
      if (path === '/api/features/cross-section') return reply(rows);
      const rolling = path.match(/^\/api\/features\/([^/]+)\/rolling$/);
      if (rolling) {
        const row = rows.find(row => row.symbol === rolling[1]);
        return reply(row ? [{ ...row, time: url.searchParams.get('start') || row.time }] : []);
      }
      if (/^\/api\/features\/[^/]+$/.test(path)) return reply(minutes);
      if (path.startsWith('/api/v1/candles/')) {
        const items = candles[url.searchParams.get('interval') || '1m'];
        return reply({ items, total: items.length, page: 1, size: 500, pages: 1 });
      }
      if (path === '/api/v1/market') return reply(profile.market);
      if (path === '/api/v1/status') return reply(profile.market.status);
      if (path === '/api/v1/quality/summary') return reply({ by_symbol: {}, by_issue_type: {} });
      if (path === '/api/v1/quality/logs') return reply({ items: [], total: 0, page: 1, size: 20, pages: 0 });
      unexpected.push(`Unmapped API: ${path}`);
      return route.fulfill({ status: 501, json: { detail: `Unmapped CI fixture: ${path}` } });
    });
    const page = await context.newPage();
    await page.clock.setFixedTime(new Date(profile.now));
    page.on('pageerror', error => unexpected.push(`Page error: ${error.message}`));
    await page.goto(origin + '/', { waitUntil: 'domcontentloaded' });
    // e8c36c3 sends / to /status. Preserve app code and record the fallback.
    await Promise.race([
      page.waitForURL(url => url.pathname !== '/'),
      page.getByRole('heading', { name: '市场截面', exact: true }).waitFor(),
    ]);
    if (new URL(page.url()).pathname !== '/screener') {
      const rootIsScreener = await page.locator('.sg-page').count();
      if (!rootIsScreener) await page.goto(origin + '/screener', { waitUntil: 'domcontentloaded' });
    }
    await page.getByRole('heading', { name: '市场截面', exact: true }).waitFor();
    await page.locator('[data-symbol="BTC-USDT-SWAP"]').first().waitFor();
    await page.waitForLoadState('networkidle');
    await page.evaluate(async () => {
      await document.fonts.ready;
      await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
    });
    const screenshot = `${output}/screenshots/screener-${width}.png`;
    await page.screenshot({ path: screenshot, fullPage: true, animations: 'disabled' });
    manifest.push({ page: 'screener', width, requested: '/', actual: new URL(page.url()).pathname, screenshot });
    if (hasMarket) {
      await page.goto(origin + '/markets/BTC-USDT-SWAP', { waitUntil: 'domcontentloaded' });
      await page.locator('canvas').first().waitFor();
      await page.getByText('102,600', { exact: false }).first().waitFor();
      await page.waitForLoadState('networkidle');
      await page.evaluate(async () => {
        await document.fonts.ready;
        await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
      });
      const screenshot = `${output}/screenshots/market-${width}.png`;
      await page.screenshot({ path: screenshot, fullPage: true, animations: 'disabled' });
      manifest.push({ page: 'market', width, actual: '/markets/BTC-USDT-SWAP', screenshot });
    } else {
      manifest.push({ page: 'market', width, applicable: false, reason: 'Market route absent from checkout' });
    }
    await context.close();
  }
  if (unexpected.length) throw new Error(unexpected.join('\n'));
} finally {
  await writeFile(`${output}/screenshots/manifest.json`, JSON.stringify({ manifest, unexpected }, null, 2) + '\n');
  await browser?.close();
  preview.kill('SIGTERM');
  const kill = setTimeout(() => preview.kill('SIGKILL'), 2000);
  kill.unref();
  log.end();
}
