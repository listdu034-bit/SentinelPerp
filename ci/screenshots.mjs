// CI-only: deterministic HTTP/WebSocket fixtures, no real backend or OKX.
import { spawn } from 'node:child_process';
import { createWriteStream } from 'node:fs';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import {
  deskAIStatusFixture,
  deskBalanceFixture,
  deskFixture,
  deskLiveAutoFixture,
  deskLiveFixture,
  deskPickDetailFixture,
  deskPicksEmptyFixture,
  deskPicksFixture,
  deskTime,
} from '../frontend/e2e/fixtures/desk.mjs';
import { directionalArchivedV4, directionalCycles, directionalDetail, directionalDetailBars, directionalDetailProgram, directionalOpenCycles, directionalStats } from '../frontend/e2e/fixtures/directional-cycles.mjs';
import {
  freshDeskBalanceFixture,
  freshDeskFixture,
  freshDeskPicksFixture,
  freshDirectionalCycles,
  freshDirectionalOpenCycles,
  freshDirectionalStats,
  freshLiveAutoFixture,
  freshMarketCandles,
  freshMarketMinutes,
  freshMarketRolling,
  freshPipelineFixture,
  freshQualityFixture,
  freshTime,
  freshTradingDisabledReason,
} from '../frontend/e2e/fixtures/fresh-start.mjs';

if (process.env.GITHUB_ACTIONS !== 'true') throw new Error('GitHub Actions only');
const output = process.env.CI_ARTIFACTS;
const origin = 'http://127.0.0.1:4173';
const sessionKey = 'sentinelperp.access-token';
const token = 'ci-fixture-session';
const require = createRequire(resolve(process.env.CI_PLAYWRIGHT_DIR, 'package.json'));
const { chromium } = require('playwright');
const load = async name => JSON.parse(await readFile(`frontend/e2e/fixtures/${name}.json`, 'utf8'));
const [profile, rows, minutes, candles, loginFixture] = await Promise.all([
  load('profile'), load('rolling'), load('minutes'), load('candles'), load('login'),
]);
const accountTime = Date.parse(profile.now);
const emptyOkxSlot = { configured: false, masked_api_key: null, perm: null, ip_bound: null, label: null, saved_at: null };
function exchangeFixture(connected) {
  const apiFields = [{ id: 'api_key', label: 'API Key' }, { id: 'secret_key', label: 'Secret Key' }];
  const passphrase = { id: 'passphrase', label: 'Passphrase' };
  const envs = ['demo', 'live'];
  const status = { demo: emptyOkxSlot, live: emptyOkxSlot };
  const emptyOrders = { demo: null, live: null };
  const live = connected ? { configured: true, masked_api_key: '••••8d3b', perm: 'read_only,trade',
    ip_bound: true, label: 'CI 实盘', saved_at: new Date(accountTime - 86400000).toISOString() } : emptyOkxSlot;
  const okxOrder = connected
    ? { max_orders: 3, order_usdt: 100, leverage: 5, updated_at: new Date(accountTime - 3600000).toISOString() }
    : null;
  const okxAutoLive = { enabled: false, available: true, unavailable_reason: null, enabled_at: null, disabled_reason: null, service_ok: true, last_seen: new Date(accountTime - 10000).toISOString(), activity_ok: true, open_orders: [], recent_skips: [] };
  const binanceAutoLive = { enabled: false, available: false, unavailable_reason: '币安下单还没接上', enabled_at: null, disabled_reason: null, service_ok: false, last_seen: null };
  const unsupportedAuto = { enabled: false, available: false, unavailable_reason: '暂未支持', enabled_at: null, disabled_reason: null, service_ok: false, last_seen: null };
  return [
    { id: 'okx', name: 'OKX', supported: true, envs, fields: [...apiFields, passphrase], status: { demo: emptyOkxSlot, live }, order_settings: { demo: null, live: okxOrder }, order_settings_available: true, auto_order: { demo: unsupportedAuto, live: okxAutoLive } },
    { id: 'binance', name: 'Binance', supported: true, envs, fields: apiFields, status, order_settings: emptyOrders, order_settings_available: true, auto_order: { demo: binanceAutoLive, live: binanceAutoLive } },
    { id: 'bybit', name: 'Bybit', supported: false, envs, fields: apiFields, status, order_settings: emptyOrders, order_settings_available: true, auto_order: { demo: unsupportedAuto, live: unsupportedAuto } },
    { id: 'bitget', name: 'Bitget', supported: false, envs, fields: [...apiFields, passphrase], status, order_settings: emptyOrders, order_settings_available: true, auto_order: { demo: unsupportedAuto, live: unsupportedAuto } },
  ];
}
const expiryDelay = profile.user.expires_at * 1000 - Date.parse(profile.now);
if (!(expiryDelay > 0 && expiryDelay <= 86400000)) {
  throw new Error('Fixture session expiry must be within one day of its fixed clock');
}
const appSource = await readFile('frontend/src/App.tsx', 'utf8');
const hasMarket = /path\s*=\s*["']\/markets\/:symbol["']/.test(appSource);
const [pipelineFixture, qualityFixture] = await Promise.all([load('pipeline'), load('quality-overview')]);
const deskTimeMs = Date.parse(deskTime);
const deskIso = offsetMs => new Date(deskTimeMs + offsetMs).toISOString();
const deskPipelineFixture = {
  ...pipelineFixture,
  time: deskTime,
  latest_minute: deskIso(-60_000),
  latest_final_minute: deskIso(-7 * 60_000),
  window: { start: deskIso(-66 * 60_000), end: deskIso(-7 * 60_000), minutes: 60 },
  collector: pipelineFixture.collector && {
    ...pipelineFixture.collector,
    streams: pipelineFixture.collector.streams
      ? Object.fromEntries(Object.keys(pipelineFixture.collector.streams).map(k => [k, deskTimeMs / 1000 - 5]))
      : null,
  },
};
const deskLatestIntegrity = {
  ...qualityFixture.integrity.runs[0],
  time: deskIso(-10 * 60_000),
  finished: deskIso(-9 * 60_000 - 24_000),
};
const deskQualityFixture = {
  ...qualityFixture,
  time: deskTime,
  integrity: {
    runs: [deskLatestIntegrity],
    latest: deskLatestIntegrity,
  },
  queue: {
    feature: { symbols: 3, minutes: 42, oldest_minute: deskIso(-35 * 60_000), oldest_pending_since: deskIso(-18 * 60_000) },
    basis: { rows: 0, oldest: null },
    cvd: { rows: 0, oldest_day: null },
  },
};
const libraryCases = ['bb000000-0000-4000-8000-000000000001', 'bb000000-0000-4000-8000-000000000002'].map(id => ({ id }));
const collectionModes = await load('collection-modes');
const screenshotDir = `${output}/screenshots`;
await mkdir(screenshotDir, { recursive: true });
const log = createWriteStream(`${output}/preview.log`);
const preview = spawn(process.execPath, [
  resolve('frontend/node_modules/vite/bin/vite.js'), 'preview', '--host', '127.0.0.1',
  '--port', '4173', '--strictPort',
], { cwd: resolve('frontend'), stdio: ['ignore', 'pipe', 'pipe'] });
preview.stdout.pipe(log);
preview.stderr.pipe(log);
const manifest = [];
const failures = [];
const unexpected = [];
let startupError;
let browser;
preview.on('error', error => { startupError = error.stack || String(error); });
const json = (path, value) => writeFile(path, JSON.stringify(value, null, 2) + '\n');
const paint = async page => {
  await page.waitForLoadState('networkidle');
  await page.evaluate(async () => {
    await document.fonts.ready;
    await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
  });
};
try {
  let ready = false;
  for (let i = 0; i < 100; i++) {
    if (startupError || preview.exitCode !== null) throw new Error(startupError || 'vite preview exited early');
    try {
      const result = await fetch(origin);
      if (result.ok) { ready = true; break; }
    } catch { /* preview is still binding */ }
    await delay(100);
  }
  if (!ready) throw new Error('vite preview readiness timeout');
  browser = await chromium.launch({
    headless: true,
    args: ['--use-gl=angle', '--use-angle=swiftshader', '--enable-unsafe-swiftshader'],
  });
  for (const width of [1440, 1024, 390]) {
    let context;
    let page;
    let failed = false;
    const evidence = {
      width, stage: 'setup', lastURL: null, error: null,
      console: [], pageerror: [], unexpected: [], requests: [], responses: [],
      requestFailures: [], captureErrors: [], fixtureExpiryDelayMs: expiryDelay,
    };
    const unexpectedRequest = message => {
      evidence.unexpected.push(message);
      unexpected.push({ width, message });
    };
    try {
      context = await browser.newContext({
        viewport: { width, height: 1000 }, deviceScaleFactor: 1,
        locale: 'zh-CN', timezoneId: 'Asia/Shanghai', colorScheme: 'dark',
        reducedMotion: 'reduce', serviceWorkers: 'block',
      });
      await context.addInitScript(({ origin, sessionKey, token }) => {
        window.__CI_FREEZE_MOTION__ = true;
        if (location.origin === origin && location.pathname !== '/login') sessionStorage.setItem(sessionKey, token);
      }, { origin, sessionKey, token });
      await context.routeWebSocket('**/ws/**', socket => {
        // Never connectToServer(): this WebSocket cannot reach an upstream.
        socket.onMessage(message => {
          try {
            const event = JSON.parse(String(message));
            if (event.type === 'authenticate') socket.send(JSON.stringify(profile.market));
          } catch (error) { unexpectedRequest(`WebSocket message: ${error.message}`); }
        });
      });
      await context.route('**/*', async route => {
        const request = route.request();
        const url = new URL(request.url());
        if (url.origin !== origin) {
          unexpectedRequest(`External request blocked: ${url.origin}${url.pathname}`);
          return route.abort('blockedbyclient');
        }
        const path = decodeURIComponent(url.pathname);
        const isFresh = evidence.stage.startsWith('fresh-');
        const reply = body => route.fulfill({ status: 200, json: body });
        if (path === '/users/me' && request.method() === 'GET') {
          if (request.headers().authorization !== `Bearer ${token}`) {
            unexpectedRequest('Fixture /users/me received no expected Bearer session');
            return route.fulfill({ status: 401, json: { detail: 'Fixture session missing' } });
          }
          if (isFresh) return reply({ ...profile.user, expires_at: Date.parse(freshTime) / 1000 + 3600 });
          if (evidence.stage.startsWith('desk')) return reply({ ...profile.user, expires_at: Date.parse(deskTime) / 1000 + 3600 });
          if (evidence.stage.startsWith('quality')) return reply({ ...profile.user, expires_at: Date.parse(qualityFixture.time) / 1000 + 3600 });
          return reply(evidence.stage.startsWith('status')
            ? { ...profile.user, expires_at: Date.parse(pipelineFixture.time) / 1000 + 3600 }
            : profile.user);
        }
        if (path === '/auth/jwt/login') {
          if (evidence.stage === 'login-error') return route.fulfill({ status: 401, json: { detail: loginFixture.error } });
          return reply({ access_token: token, token_type: 'bearer' });
        }
        if (path === '/auth/jwt/logout') return route.fulfill({ status: 204 });
        if (path === '/api/v1/collection/modes') return reply(collectionModes);
        if (path.startsWith('/api/library/cycles/by-case/')) {
          return path.endsWith(`/${libraryCases[0].id}`)
            ? reply({ id: 1 })
            : route.fulfill({ status: 404, json: { detail: 'Cycle not found' } });
        }
        if (path === '/api/library/cycles/open') {
          if (isFresh) return reply(freshDirectionalOpenCycles);
          const symFilter = (url.searchParams.get('symbol') || '').trim().toUpperCase();
          const filtered = symFilter
            ? directionalOpenCycles.cycles.filter(item => item.symbol.toUpperCase().includes(symFilter))
            : directionalOpenCycles.cycles;
          return reply({ cycles: filtered, total: filtered.length, as_of: directionalOpenCycles.as_of });
        }
        if (path === '/api/library/cycles') {
          if (isFresh) return reply(freshDirectionalCycles);
          const typeFilter = url.searchParams.get('type');
          const riseFilter = url.searchParams.get('rise_type');
          const topFilter = url.searchParams.get('top_type');
          const fallFilter = url.searchParams.get('fall_type');
          const filtered = directionalCycles.filter(item =>
            (!typeFilter || item.type === typeFilter)
            && (!riseFilter || item.rise_type === riseFilter)
            && (!topFilter || item.top_type === topFilter)
            && (!fallFilter || item.fall_type === fallFilter)
          );
          return reply({ cycles: filtered, total: filtered.length });
        }
        if (path === '/api/library/cycles/stats') return reply(isFresh ? freshDirectionalStats : directionalStats);
        if (path === '/api/library/cycles/1') return reply(directionalDetail);
        if (path === '/api/library/cycles/1/bars') {
          return reply(directionalDetailBars(url.searchParams.get('tf') || '1h'));
        }
        if (path === '/api/library/cycles/2') return reply(directionalDetailProgram);
        if (path === '/api/library/cycles/2/bars') {
          return reply({ ...directionalDetailBars(url.searchParams.get('tf') || '1h'), cycle_id: 2, symbol: 'BLUR-USDT-SWAP' });
        }
        if (path === '/api/library/cycles/2/archived-report') return reply(directionalArchivedV4);
        if (path === '/api/settings/ai-config/status') return reply({ configured: true, ai_enabled: true, provider: 'deepseek', model: 'deepseek-v4-pro', base_url: 'https://api.deepseek.com/v1', masked_api_key: '••••demo', embeddings_enabled: false });
        if (path === '/api/exchanges' && request.method() === 'GET') return reply(exchangeFixture(true));
        if (path === '/api/exchanges/okx/contracts' && request.method() === 'GET' && url.searchParams.get('env') === 'live') {
          const missing = ['ADA-USDT-SWAP', 'XRP-USDT-SWAP'];
          return reply({ env: 'live', fetched_at: profile.now, tracked: 287, tradable: 287 - missing.length, missing });
        }
        if (path === '/api/exchanges/okx/bot/live-auto' && request.method() === 'GET') {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          if (isFresh) return reply(freshLiveAutoFixture);
          if (evidence.stage === 'desk' || evidence.stage.startsWith('desk-picks-')) return reply(deskLiveAutoFixture);
          return reply({
            armed: false,
            allow_long: false,
            allow_short: false,
            order_source: 'jev',
            auto_leverage: 1,
            long_leverage: 1,
            short_leverage: 1,
            max_leverage: 20,
            safe_leverage: { long: 7, short: 4 },
            sizing_mode: 'equal_split',
            pct: 0.05,
            max_positions: 5,
            jev_max_positions: 5,
            daily_loss_pct: 0.03,
            cooldown_hours: 24,
            consecutive_errors: 0,
            disarm_reason: null,
            armed_at: null,
            disarmed_at: null,
            last_run: null,
            key_configured: true,
            jev_key_configured: false,
            open_count: 0,
            today_realized: 0,
            unrealized_pnl: 0,
            performance: {
              total_realized: 0,
              closed_count: 0,
              wins: 0,
              losses: 0,
              win_rate: null,
              unrealized: 0,
              total: 0,
              today_realized: 0,
              fees_funding: 0,
              since: null,
              equity: 500,
              total_pct: 0,
            },
            positions: [],
            closed_trades: [],
          });
        }
        const rolling = path.match(/^\/api\/features\/([^/]+)\/rolling$/);
        if (rolling) {
          if (isFresh) return reply(freshMarketRolling(rolling[1], url.searchParams.get('start')));
          const row = rows.find(row => row.symbol === rolling[1]);
          const result = row ? { ...row, time: url.searchParams.get('start') || row.time } : null;
          if (result && new URL(request.headers().referer || origin).searchParams.get('scenario') === 'reference') {
            for (const window of ['15m', '1h', '6h', '24h', '72h']) {
              result['trade_status_' + window] = 'NOT_COLLECTED';
              for (const field of ['volume_usd', 'delta_usd', 'buy_volume_usd', 'sell_volume_usd']) result[field + '_' + window] = null;
            }
          }
          return reply(result ? [result] : []);
        }
        if (/^\/api\/features\/[^/]+$/.test(path)) {
          if (isFresh) return reply(freshMarketMinutes(path.split('/').at(-1)));
          const referenceScenario = new URL(request.headers().referer || origin).searchParams.get('scenario') === 'reference';
          return reply(referenceScenario ? minutes.map(row => ({ ...row, trade_status: 'NOT_COLLECTED', cvd_status: 'NOT_COLLECTED', volume_usd: null, delta_usd: null, buy_volume_usd: null, sell_volume_usd: null, cvd: null, trade_count: null, buy_sell_ratio: null, avg_trade_size_usd: null })) : minutes);
        }
        if (path.startsWith('/api/v1/candles/')) {
          if (isFresh) return reply(freshMarketCandles(path.split('/').at(-1), url.searchParams.get('interval') || '1m'));
          const items = candles[url.searchParams.get('interval') || '1m'];
          return reply({ items, total: items.length, page: 1, size: 500, pages: 1 });
        }
        if (path === '/api/v1/market') return reply(profile.market);
        if (path === '/api/desk') {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          return reply(isFresh ? freshDeskFixture : deskFixture);
        }
        if (path === '/api/desk/balance') {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          return reply(isFresh ? freshDeskBalanceFixture : deskBalanceFixture(url.searchParams.get('range') || '24h'));
        }
        if (path === '/api/desk/ai-status') {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          return reply(deskAIStatusFixture);
        }
        if (path === '/api/desk/picks') {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          if (isFresh) return reply(freshDeskPicksFixture);
          if (evidence.stage === 'desk-picks-empty') return reply(deskPicksEmptyFixture);
          return reply(deskPicksFixture);
        }
        if (/^\/api\/desk\/picks\/\d+$/.test(path)) {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          return reply(deskPickDetailFixture(path.split('/').at(-1)));
        }
        if (path.startsWith('/api/desk/live/')) {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          return reply(deskLiveFixture(decodeURIComponent(path.split('/').at(-1))));
        }
        if (path === '/api/v1/status/pipeline') {
          return reply(isFresh ? freshPipelineFixture : deskPipelineFixture);
        }
        if (path === '/api/v1/status') return reply(profile.market.status);
        if (path === '/api/v1/quality/summary') return reply({ by_symbol: {}, by_issue_type: {} });
        if (path === '/api/v1/quality/overview') {
          return reply(isFresh ? freshQualityFixture : deskQualityFixture);
        }
        if (/^\/(api|users|auth)(\/|$)/.test(path)) {
          unexpectedRequest(`Unmapped API: ${request.method()} ${path}`);
          return route.fulfill({ status: 501, json: { detail: `Unmapped CI fixture: ${path}` } });
        }
        return route.continue();
      });
      page = await context.newPage();
      page.setDefaultTimeout(15000);
      page.on('console', message => evidence.console.push({ type: message.type(), text: message.text(), location: message.location() }));
      page.on('pageerror', error => evidence.pageerror.push({ message: error.message, stack: error.stack }));
      page.on('request', request => evidence.requests.push({ method: request.method(), url: request.url() }));
      page.on('response', response => evidence.responses.push({ status: response.status(), url: response.url() }));
      page.on('requestfailed', request => evidence.requestFailures.push({ url: request.url(), error: request.failure()?.errorText }));
      await page.clock.setFixedTime(new Date(profile.now));
      evidence.stage = 'login-default';
      await page.goto(origin + '/login', { waitUntil: 'domcontentloaded' });
      await page.getByRole('heading', { name: '登录', exact: true }).waitFor();
      await paint(page);
      const loginScreenshot = `${screenshotDir}/login-default-${width}.png`;
      await page.screenshot({ path: loginScreenshot, fullPage: true, animations: 'disabled' });
      manifest.push({ page: 'login', width, scenario: 'default', screenshot: loginScreenshot });
      if (await page.locator('[class^="ant-"], [class*=" ant-"]').count()) throw new Error('Ant Design markup remains on login');
      evidence.stage = 'login-error';
      await page.getByLabel('用户名', { exact: true }).fill(loginFixture.username);
      await page.getByLabel('密码', { exact: true }).fill(loginFixture.password);
      await page.getByLabel('密码', { exact: true }).press('Enter');
      await page.getByRole('alert').filter({ hasText: loginFixture.error }).waitFor();
      await page.evaluate(() => { if (document.activeElement instanceof HTMLElement) document.activeElement.blur(); });
      await paint(page);
      const loginErrorScreenshot = `${screenshotDir}/login-error-${width}.png`;
      await page.screenshot({ path: loginErrorScreenshot, fullPage: true, animations: 'disabled' });
      manifest.push({ page: 'login', width, scenario: 'error', screenshot: loginErrorScreenshot });
      if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Login horizontal overflow');
      const controlHeight = width <= 480 ? 44 : 38;
      if (await page.locator('.sl-control, .sl-submit').evaluateAll((elements, height) => elements.some(element => element.getBoundingClientRect().height !== height), controlHeight)) throw new Error('Login control height differs from design');
      evidence.stage = 'authentication';
      const [authResponse] = await Promise.all([
        page.waitForResponse(response => new URL(response.url()).pathname === '/users/me'),
        page.getByRole('button', { name: '登录', exact: true }).click(),
      ]);
      if (authResponse.status() !== 200) throw new Error(`Fixture authentication returned ${authResponse.status()}`);
      await page.waitForURL(origin + '/desk');

      if (width === 1440 || width === 1024 || width === 390) {
        evidence.stage = 'desk';
        await page.clock.setFixedTime(new Date(deskTime));
        await page.goto(origin + '/', { waitUntil: 'domcontentloaded' });
        await page.waitForURL(origin + '/desk');
        const desk = page.locator('.desk-page.desk-neon');
        await desk.getByRole('heading', { name: '交易台', level: 1, exact: true }).waitFor();
        await desk.getByText('数据自 12-21 起重新积累 · 72 小时', { exact: true }).waitFor();
        await desk.getByText('自动交易 已暂停', { exact: true }).waitFor();

        // Removed panels must be absent
        for (const removed of ['实时信号滚动条', '周期相位', '选币', '信号流', '信号记录', '选中币图', '行情']) {
          if (await desk.getByRole('region', { name: removed, exact: true }).count() !== 0) {
            throw new Error(`Desk must not render removed region "${removed}"`);
          }
        }

        const starmapRegion = desk.getByRole('region', { name: '全市场星图', exact: true });
        await starmapRegion.getByText('289 合约 · 持仓 3', { exact: true }).waitFor();
        await starmapRegion.getByRole('img', { name: '全市场星图：289 合约，持仓 3' }).waitFor();
        const starLegend = starmapRegion.locator('.dn-legend');
        await starLegend.getByText('持仓', { exact: true }).waitFor();
        await starLegend.getByText('上涨', { exact: true }).waitFor();
        await starLegend.getByText('下跌', { exact: true }).waitFor();
        await starLegend.getByText('平盘', { exact: true }).waitFor();
        const starSrList = starmapRegion.locator('.dn-sr-only[role="group"][aria-label="星图持仓合约"]');
        await starSrList.waitFor({ state: 'attached' });
        await starSrList.getByRole('button', { name: '持仓 BTW 多', exact: true }).waitFor({ state: 'attached' });
        await starSrList.getByRole('button', { name: '持仓 EDEN 空', exact: true }).waitFor({ state: 'attached' });
        await starSrList.getByRole('button', { name: '持仓 MEME 多', exact: true }).waitFor({ state: 'attached' });

        const picksRegion = desk.getByRole('region', { name: '实时选币', exact: true });
        await picksRegion.getByRole('heading', { level: 2, name: '◆ 实时选币', exact: true }).waitFor();
        await picksRegion.getByText('看了 512 个币 · 22:35', { exact: true }).waitFor();
        await picksRegion.getByText('只记录，不下单', { exact: true }).waitFor();
        if (await picksRegion.getByText('只记录，不下单', { exact: true }).count() !== 1) {
          throw new Error(`Expected single V8 notice in 实时选币 at ${width}px`);
        }
        await picksRegion.getByText('进行中空单（2）', { exact: true }).waitFor();
        await picksRegion.getByText('最近平仓', { exact: true }).waitFor();
        await picksRegion.getByText('就差哪一条', { exact: true }).waitFor();
        await picksRegion.getByText('三天涨了 120%，反弹没过前高，持仓比昨天少 8%，又在净卖', { exact: true }).waitFor();
        await picksRegion.getByText('认错线 9.18', { exact: true }).waitFor();
        await picksRegion.getByText('成绩', { exact: true }).waitFor();
        await picksRegion.getByText('25 笔：14/25', { exact: true }).waitFor();

        const heroRegion = desk.getByRole('region', { name: '实盘绩效', exact: true });
        await heroRegion.getByText('◆ 实盘', { exact: true }).waitFor();
        await heroRegion.getByText('实盘', { exact: true }).waitFor();
        const perfStrip = heroRegion.locator('[data-desk-perf="strip"]');
        await perfStrip.waitFor();
        await perfStrip.getByText('总收益', { exact: true }).waitFor();
        await perfStrip.getByText('+63.60 U', { exact: true }).waitFor();
        await perfStrip.getByText('+11.7%', { exact: true }).waitFor();
        await perfStrip.getByText('75%', { exact: true }).waitFor();
        await perfStrip.getByText('3/4', { exact: true }).waitFor();
        await perfStrip.getByText('+24.50 U', { exact: true }).waitFor();
        await perfStrip.getByText('+39.10 U', { exact: true }).waitFor();
        await perfStrip.getByText('自 12-18 起 · 已平 4 笔 · 手续费+资金费 −0.42 U · 样本少', { exact: true }).waitFor();
        const perfLayout = await perfStrip.evaluate(strip => {
          const hero = strip.querySelector('[data-perf-metric="total"]')?.getBoundingClientRect();
          const cells = [...strip.querySelectorAll('.dn-hero-cell')].map(el => el.getBoundingClientRect());
          if (!hero || cells.length !== 3) return { ok: false, reason: `expected hero + 3 cells, got ${cells.length}` };
          const [c0, c1, c2] = cells;
          const rowAligned = Math.abs(c0.top - c1.top) <= 2 && Math.abs(c1.top - c2.top) <= 2
            && c1.left >= c0.right - 2 && c2.left >= c1.right - 2;
          const belowHero = c0.top >= hero.bottom - 2;
          return {
            ok: rowAligned && belowHero,
            reason: `heroBottom=${hero.bottom.toFixed(0)} c0=(${c0.left.toFixed(0)},${c0.top.toFixed(0)}) c1=(${c1.left.toFixed(0)},${c1.top.toFixed(0)}) c2=(${c2.left.toFixed(0)},${c2.top.toFixed(0)})`,
          };
        });
        if (!perfLayout.ok) {
          throw new Error(`Desk hero panel must show total above 3-cell metrics row at ${width}px (${perfLayout.reason})`);
        }

        const balanceRegion = desk.getByRole('region', { name: '账户余额', exact: true });
        await balanceRegion.getByRole('img', { name: '全部交易所账户余额曲线', exact: true }).waitFor();
        await balanceRegion.getByText('OKX 1,234.50', { exact: true }).waitFor();

        const ordersRegion = desk.getByRole('region', { name: '下单', exact: true });
        await ordersRegion.getByText('◆ 持仓', { exact: true }).waitFor();
        await ordersRegion.getByText('3/5 持仓', { exact: true }).waitFor();
        await ordersRegion.getByText('BTW', { exact: true }).waitFor();
        await ordersRegion.getByText('EDEN', { exact: true }).waitFor();
        await ordersRegion.getByText('MEME', { exact: true }).waitFor();
        await ordersRegion.getByText('止盈', { exact: true }).waitFor();
        if (await ordersRegion.locator('.dn-order-card').count() !== 3) {
          throw new Error('Desk OrdersPanel should render 3 live position cards');
        }
        if (await ordersRegion.locator('.dn-slot-empty').count() !== 2) {
          throw new Error('Desk OrdersPanel should render 2 empty slot placeholders for 5-slot panel');
        }
        if (await desk.getByText(/模拟盘/).count() !== 0) {
          throw new Error('Desk must not display demo (模拟盘) text');
        }

        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Desk horizontal overflow');

        const stageMeta = await starmapRegion.locator('.dn-torus-stage').evaluate(el => {
          const r = el.getBoundingClientRect();
          return {
            renderer: el.getAttribute('data-renderer'),
            holeX: Number(el.dataset.holeX ?? r.width * 0.5),
            holeY: Number(el.dataset.holeY ?? r.height * 0.5),
            torusCx: Number(el.dataset.torusCx ?? r.width * 0.5),
            torusCy: Number(el.dataset.torusCy ?? r.height * 0.5),
            discTopY: Number(el.dataset.discTopY ?? 0),
            topTipY: Number(el.dataset.topTipY ?? 12),
            bottomTipY: Number(el.dataset.bottomTipY ?? r.height - 12),
            aligned: el.dataset.aligned ?? 'false',
            stageTop: r.top,
            cssW: r.width || 1,
            cssH: r.height || 1,
          };
        });
        const starmapRenderer = stageMeta.renderer;
        if (starmapRenderer !== 'webgl' && starmapRenderer !== 'canvas') {
          throw new Error(`Desk torus stage missing valid data-renderer at ${width}px (got ${starmapRenderer})`);
        }
        const overlaySample = await starmapRegion.locator('canvas.dn-torus-canvas').evaluate((canvas, meta) => {
          const ctx = canvas.getContext('2d');
          const rect = canvas.getBoundingClientRect();
          if (!ctx || canvas.width === 0 || canvas.height === 0 || rect.width <= 0 || rect.height <= 0) {
            return {
              total: 0, centre: 0, rimSpikes: 0, darkBlob: 0, holeMean: 0, bgMean: 0,
              holeStrandPixels: 0, holeDarkFillPixels: 0, ringMean: 0, holeWidthPx: 0,
              scaleAspect: 0, largestHeldDotArea: 0, largestHeldDotAspect: 0,
              bufW: canvas.width, bufH: canvas.height, rectW: rect.width, rectH: rect.height,
            };
          }
          const w = canvas.width;
          const h = canvas.height;
          const data = ctx.getImageData(0, 0, w, h).data;
          const scaleX = w / rect.width;
          const scaleY = h / rect.height;
          const scaleAspect = scaleX / Math.max(1e-4, scaleY);
          const hx = meta.holeX * scaleX;
          const hy = meta.holeY * scaleY;
          const ringIn2 = (20 * scaleX) ** 2;
          const ringOut2 = (52 * scaleX) ** 2;
          const cx = w * 0.5;
          const cy = h * 0.5;
          const minDim = Math.min(w, h);
          const rMin2 = (minDim * 0.22) ** 2;
          const rMax2 = (minDim * 0.5) ** 2;
          let total = 0;
          let centre = 0;
          let rimSpikes = 0;
          let darkBlob = 0;
          let ringLumSum = 0;
          let ringCount = 0;
          for (let y = 0; y < h; y += 2) {
            for (let x = 0; x < w; x += 2) {
              const off = (y * w + x) * 4;
              const r = data[off];
              const g = data[off + 1];
              const b = data[off + 2];
              const a = data[off + 3];
              const lum = (0.2126 * r + 0.7152 * g + 0.0722 * b) * (a / 255);
              const hd2 = (x - hx) * (x - hx) + (y - hy) * (y - hy);
              if (hd2 >= ringIn2 && hd2 <= ringOut2) {
                ringLumSum += lum;
                ringCount++;
              }
              if (a <= 10) continue;
              total++;
              if (x >= w * 0.25 && x <= w * 0.75 && y >= h * 0.25 && y <= h * 0.75) centre++;
              if (x >= w * 0.35 && x <= w * 0.65 && y >= h * 0.35 && y <= h * 0.65 && a > 140 && r < 25 && g < 30 && b < 40) darkBlob++;
              const d2 = (x - cx) * (x - cx) + (y - cy) * (y - cy);
              if (d2 >= rMin2 && d2 <= rMax2) rimSpikes++;
            }
          }
          let bgLumSum = 0;
          let bgCount = 0;
          for (let y = Math.max(0, Math.round(16 * scaleY)); y < Math.min(h, Math.round(26 * scaleY)); y++) {
            for (let x = Math.max(0, Math.round(16 * scaleX)); x < Math.min(w, Math.round(26 * scaleX)); x++) {
              const off = (y * w + x) * 4;
              bgLumSum += (0.2126 * data[off] + 0.7152 * data[off + 1] + 0.0722 * data[off + 2]) * (data[off + 3] / 255);
              bgCount++;
            }
          }
          const bgMean = bgCount > 0 ? bgLumSum / bgCount : 0;
          let holeLumSum = 0;
          let holeCount = 0;
          let holeStrandPixels = 0;
          let holeDarkFillPixels = 0;
          for (let y = Math.max(0, Math.round(hy - 5 * scaleY)); y < Math.min(h, Math.round(hy + 5 * scaleY)); y++) {
            for (let x = Math.max(0, Math.round(hx - 5 * scaleX)); x < Math.min(w, Math.round(hx + 5 * scaleX)); x++) {
              const off = (y * w + x) * 4;
              const a = data[off + 3];
              const lum = (0.2126 * data[off] + 0.7152 * data[off + 1] + 0.0722 * data[off + 2]) * (a / 255);
              holeLumSum += lum;
              holeCount++;
              if (lum > bgMean + 30) holeStrandPixels++;
              if (a > 10 && lum < 25) holeDarkFillPixels++;
            }
          }
          const visited = new Uint8Array(w * h);
          let largestHeldDotArea = 0;
          let largestHeldDotAspect = 0;
          const isHeldCore = idx => {
            const o = idx * 4;
            return data[o + 3] >= 220 && data[o] >= 210 && data[o + 1] >= 220 && data[o + 2] >= 230 && data[o + 1] > data[o] + 2;
          };
          for (let y = 0; y < h; y++) {
            for (let x = 0; x < w; x++) {
              const start = y * w + x;
              if (visited[start] || !isHeldCore(start)) continue;
              const queue = [start];
              visited[start] = 1;
              let head = 0;
              let minX = x, maxX = x, minY = y, maxY = y;
              while (head < queue.length) {
                const cur = queue[head++];
                const cxp = cur % w;
                const cyp = (cur - cxp) / w;
                if (cxp < minX) minX = cxp;
                if (cxp > maxX) maxX = cxp;
                if (cyp < minY) minY = cyp;
                if (cyp > maxY) maxY = cyp;
                if (cxp > 0 && !visited[cur - 1] && isHeldCore(cur - 1)) { visited[cur - 1] = 1; queue.push(cur - 1); }
                if (cxp + 1 < w && !visited[cur + 1] && isHeldCore(cur + 1)) { visited[cur + 1] = 1; queue.push(cur + 1); }
                if (cyp > 0 && !visited[cur - w] && isHeldCore(cur - w)) { visited[cur - w] = 1; queue.push(cur - w); }
                if (cyp + 1 < h && !visited[cur + w] && isHeldCore(cur + w)) { visited[cur + w] = 1; queue.push(cur + w); }
              }
              if (queue.length > largestHeldDotArea) {
                largestHeldDotArea = queue.length;
                const cssDotW = (maxX - minX + 1) / scaleX;
                const cssDotH = (maxY - minY + 1) / scaleY;
                largestHeldDotAspect = cssDotH > 0 ? cssDotW / cssDotH : 0;
              }
            }
          }
          const holeMean = holeCount > 0 ? holeLumSum / holeCount : 0;
          const ringMean = ringCount > 0 ? ringLumSum / ringCount : 0;
          const scanHalf = 48;
          const colLums = [];
          for (let dx = -scanHalf; dx <= scanHalf; dx++) {
            const sx = Math.max(0, Math.min(w - 1, Math.round(hx + dx * scaleX)));
            let sum = 0, cnt = 0;
            for (let dy = -8; dy <= 8; dy += 2) {
              const sy = Math.max(0, Math.min(h - 1, Math.round(hy + dy * scaleY)));
              const off = (sy * w + sx) * 4;
              sum += (0.2126 * data[off] + 0.7152 * data[off + 1] + 0.0722 * data[off + 2]) * (data[off + 3] / 255);
              cnt++;
            }
            colLums.push(cnt > 0 ? sum / cnt : 0);
          }
          let minColIdx = scanHalf, minColLum = Infinity;
          for (let i = scanHalf - 10; i <= scanHalf + 10; i++) {
            if (colLums[i] < minColLum) { minColLum = colLums[i]; minColIdx = i; }
          }
          const slitThresh = minColLum + (ringMean - minColLum) * 0.45;
          let holeWidthPx = 0;
          if (ringMean > 1 && minColLum < ringMean * 0.85) {
            let lo = minColIdx;
            while (lo > 0 && colLums[lo] < slitThresh) lo--;
            let hi = minColIdx;
            while (hi < colLums.length - 1 && colLums[hi] < slitThresh) hi++;
            holeWidthPx = hi - lo - 1;
          }
          return {
            total, centre, rimSpikes, darkBlob, holeMean, bgMean,
            holeStrandPixels, holeDarkFillPixels, ringMean, holeWidthPx,
            scaleAspect, largestHeldDotArea, largestHeldDotAspect,
            bufW: w, bufH: h, rectW: rect.width, rectH: rect.height,
          };
        }, stageMeta);
        if (overlaySample.total < 20) throw new Error(`Desk torus 2D overlay appears blank at ${width}px`);
        if (overlaySample.rimSpikes < 15) throw new Error(`Desk horn torus rim tentacles missing at ${width}px`);
        if (overlaySample.darkBlob > 0) throw new Error(`Desk horn torus must not draw a solid dark centre blob at ${width}px`);
        if (Math.abs(overlaySample.scaleAspect - 1) > 0.02) throw new Error(`Desk torus 2D canvas has non-uniform X/Y scale at ${width}px`);
        if (overlaySample.largestHeldDotArea < 20 || overlaySample.largestHeldDotAspect < 0.85 || overlaySample.largestHeldDotAspect > 1.15) {
          throw new Error(`Desk torus held tip dot is not round at ${width}px (area=${overlaySample.largestHeldDotArea}, aspect=${overlaySample.largestHeldDotAspect.toFixed(3)})`);
        }
        if (Math.abs(overlaySample.holeMean - overlaySample.bgMean) > 8 || overlaySample.holeStrandPixels > 0 || overlaySample.holeDarkFillPixels > 0) {
          throw new Error(`Desk horn torus 2D overlay has pixels inside 10x10 hole centre at ${width}px`);
        }
        if (stageMeta.topTipY < 7) throw new Error(`Desk horn torus top tentacle clips at ${width}px`);
        if (stageMeta.bottomTipY > stageMeta.cssH - 7) throw new Error(`Desk horn torus bottom tentacle clips at ${width}px`);

        const conduitsActive = await desk.locator('canvas.dn-order-pulses').getAttribute('data-conduits-active');
        if (conduitsActive !== 'false') {
          throw new Error(`Desk order conduits must be inactive under reduced-motion/CI freeze at ${width}px`);
        }

        if (width === 1440) {
          const heroBox = await heroRegion.boundingBox();
          const balanceBox = await desk.getByRole('region', { name: '账户余额', exact: true }).boundingBox();
          const aiBox = await desk.getByRole('region', { name: 'AI 面板', exact: true }).boundingBox();
          const starBox = await starmapRegion.boundingBox();
          const ordersBox = await ordersRegion.boundingBox();
          const picksBox = await picksRegion.boundingBox();
          const heatBox = await desk.getByRole('region', { name: '爆仓热力', exact: true }).boundingBox();
          if (!heroBox || !balanceBox || !aiBox || !starBox || !ordersBox || !picksBox || !heatBox) {
            throw new Error('Missing Desk panel bounding boxes at 1440');
          }
          if (Math.abs(heroBox.height - balanceBox.height) > 2 || Math.abs(balanceBox.height - aiBox.height) > 2
            || Math.abs(heroBox.y - balanceBox.y) > 2 || Math.abs(balanceBox.y - aiBox.y) > 2
            || heroBox.x + heroBox.width > balanceBox.x + 2 || balanceBox.x + balanceBox.width > aiBox.x + 2) {
            throw new Error('Desk Row 1 must place 实盘绩效 | 账户余额 | AI 面板 side by side with equal height at 1440');
          }
          if (starBox.y < heroBox.y + heroBox.height - 2 || starBox.y - (heroBox.y + heroBox.height) > 24) {
            throw new Error('Desk Row 2 全市场星图 must sit directly below Row 1 with no gap at 1440');
          }
          if (Math.abs(starBox.height - ordersBox.height) > 2 || Math.abs(ordersBox.height - picksBox.height) > 2
            || Math.abs(starBox.y - ordersBox.y) > 2 || Math.abs(ordersBox.y - picksBox.y) > 2
            || starBox.x + starBox.width > ordersBox.x + 2 || ordersBox.x + ordersBox.width > picksBox.x + 2) {
            throw new Error('Desk Row 2 must place 全市场星图 | 下单 | 实时选币 side by side with equal height at 1440');
          }
          if (heatBox.y < starBox.y + starBox.height - 2) {
            throw new Error('Desk Row 3 爆仓热力 must sit below Row 2 at 1440');
          }
        }
        if (width === 1024) {
          const heroBox = await heroRegion.boundingBox();
          const balanceBox = await desk.getByRole('region', { name: '账户余额', exact: true }).boundingBox();
          const starBox = await starmapRegion.boundingBox();
          const ordersBox = await ordersRegion.boundingBox();
          if (!heroBox || !balanceBox || !starBox || !ordersBox) throw new Error('Missing Desk panel boxes at 1024');
          if (Math.abs(heroBox.height - balanceBox.height) > 2 || heroBox.x + heroBox.width > balanceBox.x + 2) {
            throw new Error('Desk 1024 Row 1 must place 实盘绩效 | 账户余额 side by side');
          }
          if (Math.abs(starBox.height - ordersBox.height) > 2 || starBox.x + starBox.width > ordersBox.x + 2) {
            throw new Error('Desk 1024 Row 3 must place 全市场星图 | 下单 side by side');
          }
        }
        if (width === 390) {
          const order = await desk.locator('.dn-grid > section').evaluateAll(elements =>
            [...elements].sort((a, b) => a.getBoundingClientRect().top - b.getBoundingClientRect().top)
              .map(element => element.getAttribute('aria-label')));
          if (order.join('|') !== '实盘绩效|账户余额|AI 面板|下单|全市场星图|实时选币|爆仓热力') {
            throw new Error(`Desk phone panel order differs: ${order.join('|')}`);
          }
          const starBox390 = await starmapRegion.boundingBox();
          if (!starBox390 || starBox390.height < 350 || starBox390.height > 390) {
            throw new Error(`Desk phone torus panel height must be ~360-380px at 390px (got ${starBox390?.height})`);
          }
          if (await desk.locator('button').evaluateAll(elements =>
            elements.some(element => element.offsetHeight < 44 || element.offsetWidth < 44))) {
            throw new Error('Desk touch targets must be at least 44px');
          }
        }
        const deskShot = `${screenshotDir}/desk-${width}.png`;
        await page.screenshot({ path: deskShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'desk', width, screenshot: deskShot, starmapRenderer });

        if (width === 1440) {
          const primaryNav = page.getByRole('navigation', { name: '主导航', exact: true });
          const navHrefs = await primaryNav.locator('a').evaluateAll(els => els.map(el => el.getAttribute('href')));
          if (navHrefs.join(',') !== '/desk,/library,/settings') {
            throw new Error(`Desktop primary nav must show only /desk,/library,/settings, got ${navHrefs.join(',')}`);
          }
          if (await primaryNav.getByRole('button', { name: '系统', exact: true }).count() !== 0) {
            throw new Error('Desktop nav must promote 设置 to top level instead of a 系统 dropdown');
          }
        }

        if (width === 1440 || width === 390) {
          evidence.stage = 'desk-health';
          const healthChip = desk.locator('[data-desk-health="chip"]');
          await healthChip.waitFor();
          if (await healthChip.getAttribute('data-health-level') !== 'bad') {
            throw new Error(`Expected Desk system health chip level "bad" at ${width}px`);
          }
          if (width === 390) {
            const reasonHidden = await healthChip.locator('.dn-health-reason').evaluate(el => getComputedStyle(el).display === 'none');
            if (!reasonHidden) throw new Error('Desk health chip must hide reason text at 390px');
          }
          await healthChip.click();
          const healthSurface = width === 390
            ? page.locator('[data-desk-health="sheet"]')
            : page.locator('[data-desk-health="popover"]');
          await healthSurface.waitFor();
          await healthSurface.getByRole('region', { name: '数据管线', exact: true }).waitFor();
          await healthSurface.getByRole('region', { name: '数据质量', exact: true }).waitFor();
          await healthSurface.getByText('齐全', { exact: true }).waitFor();
          await healthSurface.getByText('缺失 1m K 线、重算积压', { exact: true }).waitFor();
          await healthSurface.getByText(/每 30 秒刷新 · 快照/).waitFor();
          if (await healthSurface.locator('.dn-health-sources .dn-health-dot').count() !== 10) {
            throw new Error(`Desk health popover must show 10 source dots at ${width}px`);
          }
          await paint(page);
          const healthShot = `${screenshotDir}/desk-health-${width}.png`;
          await page.screenshot({ path: healthShot, fullPage: false, animations: 'disabled' });
          manifest.push({ page: 'desk', width, scenario: 'health', screenshot: healthShot });
          if (width === 390) {
            await healthSurface.getByRole('button', { name: '关闭系统健康', exact: true }).click();
          } else {
            await page.keyboard.press('Escape');
          }
          await healthSurface.waitFor({ state: 'detached' });

          evidence.stage = 'desk-observation';
          const obsTrigger = desk.locator('[data-desk-obs="trigger"]');
          await obsTrigger.waitFor();
          const obsLabel = (await obsTrigger.textContent())?.trim();
          if (obsLabel !== '观察队列 2') {
            throw new Error(`Expected Desk observation trigger "观察队列 2" at ${width}px, got "${obsLabel}"`);
          }
          await obsTrigger.click();
          const obsDialog = page.locator('[data-desk-obs="dialog"]');
          await obsDialog.waitFor();
          await obsDialog.getByRole('heading', { name: '观察队列', exact: true }).waitFor();
          const obsBtc = obsDialog.getByRole('listitem').filter({
            has: page.locator('.cm-symbol').filter({ hasText: 'BTC-USDT-SWAP' }),
          });
          await obsBtc.getByText('仅 K 线', { exact: true }).waitFor();
          const obsEth = obsDialog.getByRole('listitem').filter({
            has: page.locator('.cm-symbol').filter({ hasText: 'ETH-USDT-SWAP' }),
          });
          await obsEth.getByText('参考模式', { exact: true }).waitFor();
          await paint(page);
          if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
            throw new Error(`Desk observation dialog caused horizontal overflow at ${width}px`);
          }
          const obsShot = `${screenshotDir}/desk-observation-${width}.png`;
          await page.screenshot({ path: obsShot, fullPage: false, animations: 'disabled' });
          manifest.push({ page: 'desk', width, scenario: 'observation', screenshot: obsShot });
          await obsDialog.getByRole('button', { name: '关闭观察队列', exact: true }).click();
          await obsDialog.waitFor({ state: 'detached' });
          evidence.stage = 'desk';
        }

        // Search box finds any coin with 详情 link
        const searchBox = picksRegion.getByRole('searchbox', { name: '搜币', exact: true });
        await searchBox.fill('BTW');
        const btwDetailHref = await picksRegion.getByRole('link', { name: '查看 BTW 详情', exact: true }).getAttribute('href');
        if (btwDetailHref !== '/markets/BTW-USDT-SWAP') {
          throw new Error(`Expected 实时选币 search link /markets/BTW-USDT-SWAP, got ${btwDetailHref}`);
        }
        await searchBox.fill('');

        // Open pick detail across full width directly under the grid row
        if (width === 1440 || width === 390) {
          evidence.stage = 'desk-picks-detail';
          const firstPickBtn = picksRegion.locator('[data-pick-id="201"]');
          await firstPickBtn.click();
          const detailRegion = desk.getByRole('region', { name: '选币详情', exact: true });
          await detailRegion.getByText('入场与关键线', { exact: true }).waitFor();
          await detailRegion.getByText('另一条认错线（12 小时最高，只作对比）', { exact: true }).waitFor();
          await detailRegion.getByText('三天涨了 120%，反弹没过前高，持仓比昨天少 8%，又在净卖', { exact: true }).waitFor();
          if (width === 1440) {
            const picksBox = await picksRegion.boundingBox();
            const detailBox = await detailRegion.boundingBox();
            const starBox = await starmapRegion.boundingBox();
            if (!picksBox || !detailBox || !starBox) throw new Error('Missing detail bounding boxes at 1440');
            if (detailBox.y < picksBox.y + picksBox.height - 2 || detailBox.y - (picksBox.y + picksBox.height) > 24) {
              throw new Error('选币详情 must sit directly under the picks grid row at 1440');
            }
            if (Math.abs(detailBox.x - starBox.x) > 4 || detailBox.width < starBox.width * 1.5) {
              throw new Error('选币详情 must span full desk width at 1440');
            }
          }
          await paint(page);
          if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
            throw new Error(`Desk pick detail caused horizontal overflow at ${width}px`);
          }
          const detailShot = `${screenshotDir}/desk-picks-detail-${width}.png`;
          await page.screenshot({ path: detailShot, fullPage: true, animations: 'disabled' });
          manifest.push({ page: 'desk', width, scenario: 'picks-detail', screenshot: detailShot });
          await detailRegion.getByRole('button', { name: '关闭选币详情', exact: true }).click();
          await detailRegion.waitFor({ state: 'detached' });

          // Nothing qualified scenario
          evidence.stage = 'desk-picks-empty';
          await page.reload({ waitUntil: 'domcontentloaded' });
          const emptyPicks = desk.getByRole('region', { name: '实时选币', exact: true });
          await emptyPicks.getByText('当前没有进行中的空单', { exact: true }).waitFor();
          await emptyPicks.getByText('就差哪一条', { exact: true }).waitFor();
          await emptyPicks.getByText('差：持仓还没低于昨天', { exact: true }).waitFor();
          await paint(page);
          if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
            throw new Error(`Desk empty picks caused horizontal overflow at ${width}px`);
          }
          const emptyShot = `${screenshotDir}/desk-picks-empty-${width}.png`;
          await page.screenshot({ path: emptyShot, fullPage: true, animations: 'disabled' });
          manifest.push({ page: 'desk', width, scenario: 'picks-empty', screenshot: emptyShot });

          evidence.stage = 'desk-error';
          await page.reload({ waitUntil: 'domcontentloaded' });
          await desk.getByRole('alert').first().waitFor();
          if (width === 1440) {
            for (const removedRoute of ['/rankings', '/screener', '/opportunities', '/opportunity-model', '/status', '/quality', '/movers', '/picks']) {
              evidence.stage = `desk-redirect-${removedRoute.slice(1).replace(/\//g, '-')}`;
              await page.goto(origin + removedRoute, { waitUntil: 'domcontentloaded' });
              await page.waitForURL(origin + '/desk');
              await page.locator('.desk-page.desk-neon').getByRole('heading', { name: '交易台', level: 1, exact: true }).waitFor();
            }
          }
        }
        await page.clock.setFixedTime(new Date(profile.now));
      }

      if (hasMarket) {
        evidence.stage = 'market';
        await page.goto(origin + '/markets/BTC-USDT-SWAP', { waitUntil: 'domcontentloaded' });
        await page.locator('canvas').first().waitFor();
        await page.getByText('102,600', { exact: false }).first().waitFor();
        await page.getByRole('region', { name: '滚动窗口', exact: true }).waitFor();
        await page.getByRole('region', { name: '分钟结果', exact: true }).waitFor();
        if (await page.getByRole('heading', { name: '60 天阶段', exact: true }).count() !== 0) {
          throw new Error('Market page must not render removed 60 天阶段 strip');
        }
        await paint(page);
        const screenshot = `${screenshotDir}/market-${width}.png`;
        await page.screenshot({ path: screenshot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'market', width, actual: new URL(page.url()).pathname, screenshot });

        evidence.stage = 'market-reference';
        await page.goto(origin + '/markets/BTC-USDT-SWAP?scenario=reference', { waitUntil: 'domcontentloaded' });
        await page.getByText('参考币：用作大盘背景，不采集逐笔成交（成交量、CVD、买卖比为空）', { exact: true }).waitFor();
        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Reference market overflow');
        const referenceScreenshot = `${screenshotDir}/market-reference-${width}.png`;
        await page.screenshot({ path: referenceScreenshot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'market', width, scenario: 'reference', screenshot: referenceScreenshot });

        if (width === 1440 || width === 390) {
          evidence.stage = 'legacy-analysis-redirects';
          for (const [path, target] of [
            ['/account', '/desk'],
            ['/feature-analysis?symbol=BLUR-USDT-SWAP&time=2026-11-19T07%3A45%3A00Z', '/markets/BLUR-USDT-SWAP'],
            ['/feature-analysis?symbol=..%2Faccount', '/markets/BTC-USDT-SWAP'],
          ]) {
            await page.goto(origin + path, { waitUntil: 'domcontentloaded' });
            await page.waitForURL(origin + target);
          }
        }
      } else {
        manifest.push({ page: 'market', width, applicable: false, reason: 'Market route absent from checkout' });
      }

      if (width === 1440 || width === 390) {
        await page.clock.setFixedTime(new Date(profile.now));
        for (const [scenario, path, ready] of [
          ['list', '/library', width === 390 ? '.cycle-card' : '.cycle-table-wrap tbody tr'],
          ['detail', '/library/cycles/1', '.cycle-bars-chart canvas'],
          ['detail-program', '/library/cycles/2', '.cycle-program-report'],
        ]) {
          evidence.stage = `directional-cycles-${scenario}`;
          await page.goto(origin + path, { waitUntil: 'domcontentloaded' });
          await page.locator(ready).first().waitFor();
          await paint(page);
          if (scenario === 'list' && await page.locator(ready).count() !== directionalCycles.length) {
            throw new Error('Unexpected directional cycle count');
          }
          if (scenario === 'list') {
            await page.getByRole('heading', { name: '全部已完成周期' }).waitFor();
            const riseTable = page.getByRole('table', { name: '按涨幅' });
            const typeTable = page.getByRole('table', { name: '按类型' });
            const byRise = await riseTable.boundingBox();
            const byType = await typeTable.boundingBox();
            for (const [table, phoneLabels] of [
              [riseTable, ['涨幅', '个数', '跌幅', '用时']],
              [typeTable, ['类型', '个数', '涨幅', '跌幅', '用时', '跌回']],
            ]) {
              const caption = await table.locator('caption').boundingBox();
              const header = await table.locator('thead').boundingBox();
              if (caption.y >= header.y) throw new Error('Cycle statistics caption should appear above rows');
              if (width === 390) {
                const headers = await table.locator('thead th').allInnerTexts();
                if (headers.map(text => text.trim()).join('/') !== phoneLabels.join('/')) {
                  throw new Error('Cycle statistics should use abbreviated phone headers');
                }
                const fits = await table.evaluate(element => element.parentElement.scrollWidth <= element.parentElement.clientWidth
                  && [...element.querySelectorAll('th, td')].every(cell => getComputedStyle(cell).whiteSpace === 'nowrap'));
                if (!fits) throw new Error('Cycle statistics should fit without wrapping at 390px');
              }
            }
            if (width === 390 && byType.y < byRise.y + byRise.height) {
              throw new Error('Cycle statistics tables should stack on phone');
            }
            if (width === 1440 && (byType.x <= byRise.x || (await page.locator(ready).first().boundingBox()).y >= 900)) {
              throw new Error('Cycle statistics should sit side by side above the list');
            }
            if (!await page.locator(ready).first().getByText('轧空型', { exact: true }).getAttribute('title')) {
              throw new Error('Cycle type rule is missing');
            }
            await page.locator(ready).first().getByText('F2 阶梯阴跌', { exact: true }).waitFor();
            await page.locator(ready).nth(2).getByText('仅价格', { exact: true }).waitFor();
          }
          if (scenario === 'list' && width === 390) {
            const card = page.locator(ready).first();
            await card.getByText('BICO', { exact: true }).waitFor();
            if ((await card.boundingBox()).height > 85) throw new Error('Directional cycle phone card is too tall');
          }
          if (scenario === 'detail') {
            await page.locator('.cycle-document-title').getByText('轧空型', { exact: true }).waitFor();
            const strip = page.locator('.cycle-stf-strip');
            await strip.getByText('S1 慢逼空', { exact: true }).waitFor();
            await strip.getByText('实时', { exact: true }).waitFor();
            await strip.getByText('T1 爆空尖顶', { exact: true }).waitFor();
            await strip.getByText('事后', { exact: true }).waitFor();
            await strip.getByText('F2 阶梯阴跌', { exact: true }).waitFor();
            await strip.getByText('反抽 ≥8%', { exact: true }).waitFor();
            const price = page.locator('.cycle-bars-pane-price .cycle-bars-canvas');
            const oi = page.locator('.cycle-bars-pane .cycle-bars-canvas').nth(1);
            if ((await price.boundingBox()).height <= 2 * (await oi.boundingBox()).height) {
              throw new Error('Price panel must be the tallest');
            }
            for (const label of ['1分钟', '15分钟', '1小时', '1天']) {
              await page.getByRole('button', { name: label, exact: true }).waitFor();
            }
            if (await page.getByRole('button', { name: '1小时', exact: true }).getAttribute('aria-pressed') !== 'true') {
              throw new Error('Expected 1小时 timeframe to be selected by default');
            }
            const rangeText = await page.locator('.cycle-bars-range').innerText();
            if (!rangeText.includes('北京时间') || !rangeText.includes('共 30 天')) {
              throw new Error(`Unexpected cycle chart range text: ${rangeText}`);
            }
            await page.locator('.cycle-bars-readout').getByText('大户持仓比').waitFor();
            const phaseTable = page.getByRole('table', { name: '阶段数据' });
            if (await phaseTable.locator('tbody tr').count() !== 5) throw new Error('Expected five phase rows');
            await page.getByRole('heading', { name: 'AI 分析' }).waitFor();
            await page.getByRole('table', { name: '逐段走势' }).waitFor();
            await page.getByRole('button', { name: '报告有问题' }).waitFor();
          }
          if (scenario === 'detail-program') {
            await page.getByRole('heading', { name: '综合判断' }).waitFor();
            await page.getByRole('heading', { name: '原因标签' }).waitFor();
            await page.getByText('追买 + 逼空混合', { exact: true }).waitFor();
            await page.getByRole('table', { name: /逐段走势/ }).waitFor();
            await page.getByRole('table', { name: '关键 5 分钟' }).waitFor();
            if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
              throw new Error(`Program report page horizontal overflow at ${width}px`);
            }
            const toggleBtn = page.getByRole('button', { name: '查看旧的 AI 报告' });
            await toggleBtn.click();
            await page.getByText(/本轮从 0\.113 拉升至 0\.244/).waitFor();
            if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
              throw new Error(`Program report archived toggle horizontal overflow at ${width}px`);
            }
          }
          if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
            throw new Error('Directional cycle page horizontal overflow');
          }
          const screenshot = `${screenshotDir}/directional-cycles-${scenario}-${width}.png`;
          await page.screenshot({ path: screenshot, fullPage: true, animations: 'disabled' });
          manifest.push({ page: 'directional-cycles', width, scenario, screenshot });
        }
        evidence.stage = 'library-redirects';
        for (const [path, target] of [
          ['/library/cases', '/library'],
          ['/library/cases/new', '/library'],
          ['/library/new?symbol=BLUR', '/library'],
          [`/library/cases/${libraryCases[0].id}`, '/library/cycles/1'],
          [`/library/${libraryCases[0].id}`, '/library/cycles/1'],
          [`/library/${libraryCases[1].id}`, '/library'],
        ]) {
          await page.goto(origin + path, { waitUntil: 'domcontentloaded' });
          await page.waitForURL(origin + target);
        }
        evidence.stage = 'directional-cycles-open';
        await page.goto(origin + '/library?tab=open', { waitUntil: 'domcontentloaded' });
        const openReady = width === 390 ? '.cycle-open-card' : '.cycle-table-wrap tbody tr';
        await page.locator(openReady).first().waitFor();
        await paint(page);
        if (await page.locator(openReady).count() !== directionalOpenCycles.cycles.length) {
          throw new Error('Unexpected open directional cycle count');
        }
        const firstOpen = page.locator(openReady).first();
        await firstOpen.getByText('+68%', { exact: false }).waitFor();
        await firstOpen.getByText('-4.1%', { exact: false }).waitFor();
        const openHref = width === 390
          ? await firstOpen.getAttribute('href')
          : await firstOpen.getByRole('link', { name: 'BLUR' }).getAttribute('href');
        if (openHref !== '/markets/BLUR-USDT-SWAP') {
          throw new Error(`Expected open cycle link to /markets/BLUR-USDT-SWAP, got ${openHref}`);
        }
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
          throw new Error('Open cycles tab horizontal overflow');
        }
        const openShot = `${screenshotDir}/directional-cycles-open-${width}.png`;
        await page.screenshot({ path: openShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'directional-cycles', width, scenario: 'open', screenshot: openShot });

        evidence.stage = 'directional-cycles-rules-fallback';
        await page.goto(origin + '/library?tab=rules', { waitUntil: 'domcontentloaded' });
        await page.getByRole('heading', { name: '全部已完成周期' }).waitFor();
        if (await page.getByRole('tab', { name: '规则', exact: true }).count() !== 0) {
          throw new Error('Removed 规则 tab must not render');
        }
      }

      if (width === 1440 || width === 390) {
        await page.clock.setFixedTime(new Date(profile.now));
        evidence.stage = 'settings-exchanges';
        await page.goto(origin + '/settings#exchanges', { waitUntil: 'domcontentloaded' });
        const exchanges = page.getByRole('region', { name: '交易所', exact: true });
        const okxCard = exchanges.getByRole('region', { name: 'OKX', exact: true });
        const liveSlot = okxCard.getByRole('region', { name: '实盘' });
        await liveSlot.getByText('••••8d3b', { exact: true }).waitFor();
        await liveSlot.getByText('交易权限仅用于已开启的实盘自动下单', { exact: true }).waitFor();
        const okxOrderPanel = okxCard.getByRole('region', { name: '下单设置', exact: true });
        await okxOrderPanel.getByText('已设置', { exact: true }).waitFor();
        await okxOrderPanel.getByText('500 USDT', { exact: true }).waitFor();
        await okxOrderPanel.getByRole('switch', { name: '自动下单' }).waitFor();
        await okxOrderPanel.getByText('已关闭', { exact: true }).waitFor();
        const bnCard = exchanges.getByRole('region', { name: 'Binance', exact: true });
        await bnCard.getByText('请使用只读 API 密钥（不要开启交易和提现权限）', { exact: true }).first().waitFor();
        const bnOrderPanel = bnCard.getByRole('region', { name: '下单设置', exact: true });
        await bnOrderPanel.getByText('未设置', { exact: true }).waitFor();
        await bnOrderPanel.getByText('币安下单还没接上', { exact: true }).waitFor();
        if (await exchanges.getByRole('region', { name: '模拟盘' }).count() !== 0) {
          throw new Error('Exchange settings must not render demo slot');
        }
        if (await page.getByRole('region', { name: 'Jev 实盘自动选单配置', exact: true }).count() !== 0) {
          throw new Error('Settings must not render removed Jev 实盘自动选单配置 section');
        }
        if (await page.getByText(/模拟盘/).count() !== 0) {
          throw new Error('Settings must not contain demo (模拟盘) copy');
        }
        for (const name of ['Bybit', 'Bitget']) {
          await exchanges.getByRole('region', { name }).getByText('暂未支持').waitFor();
        }
        const collectionPanel = page.getByRole('region', { name: '采集范围', exact: true });
        const btcMode = collectionPanel.getByRole('listitem').filter({
          has: page.locator('.cm-symbol').filter({ hasText: 'BTC-USDT-SWAP' }),
        });
        await btcMode.getByText('仅 K 线', { exact: true }).waitFor();
        const ethMode = collectionPanel.getByRole('listitem').filter({
          has: page.locator('.cm-symbol').filter({ hasText: 'ETH-USDT-SWAP' }),
        });
        await ethMode.getByText('参考模式', { exact: true }).waitFor();
        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Exchange settings horizontal overflow');
        const settingsShot = `${screenshotDir}/settings-exchanges-${width}.png`;
        await page.screenshot({ path: settingsShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'settings', width, scenario: 'exchanges', screenshot: settingsShot });

        // Fresh-start Binance fixture (0-6h history, OKX trading disabled)
        await page.clock.setFixedTime(new Date(freshTime));

        evidence.stage = 'fresh-desk';
        await page.goto(origin + '/desk', { waitUntil: 'domcontentloaded' });
        const freshDesk = page.locator('.desk-page.desk-neon');
        await freshDesk.getByRole('heading', { name: '交易台', level: 1, exact: true }).waitFor();
        await freshDesk.getByText('数据自 12-21 起重新积累 · 4 小时', { exact: true }).waitFor();
        await freshDesk.locator('.dn-venue-bar').getByText('积累中', { exact: true }).waitFor();
        await freshDesk.getByText('交易已停用 · OKX 下单已停用', { exact: true }).waitFor();
        const freshOrders = freshDesk.getByRole('region', { name: '下单', exact: true });
        await freshOrders.getByText('0/5 持仓', { exact: true }).waitFor();
        if (await freshOrders.evaluate(el => /近 5 笔平仓|SOL|WIF|SUI|DOGE|LINK/.test(el.textContent || ''))) {
          throw new Error(`Fresh-start Desk OrdersPanel must hide OKX positions/closed trades at ${width}px`);
        }
        const freshHero = freshDesk.getByRole('region', { name: '实盘绩效', exact: true });
        await freshHero.getByText('总收益', { exact: true }).waitFor();
        await freshHero.getByText('—', { exact: true }).waitFor();
        await freshHero.getByText(freshTradingDisabledReason, { exact: true }).waitFor();
        if (await freshHero.evaluate(el => el.querySelector('.dn-hero-settings') !== null || /胜率|今日|浮盈|已平|每仓 =|412\.5/.test(el.textContent || ''))) {
          throw new Error(`Fresh-start Desk LiveHeroPanel must hide OKX performance/sizing at ${width}px`);
        }
        const freshStarmap = freshDesk.getByRole('region', { name: '全市场星图', exact: true });
        await freshStarmap.getByText('512 合约 · 持仓 0', { exact: true }).waitFor();
        const freshPicks = freshDesk.getByRole('region', { name: '实时选币', exact: true });
        await freshPicks.getByText('还没开始选币', { exact: true }).waitFor();
        const freshBalance = freshDesk.getByRole('region', { name: '账户余额', exact: true });
        await freshBalance.getByText('未连接任何交易所，去设置里填只读密钥', { exact: true }).waitFor();
        await freshDesk.locator('[data-desk-health="chip"][data-health-level="ok"]').waitFor();
        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
          throw new Error(`Fresh-start Desk horizontal overflow at ${width}px`);
        }
        const deskFreshShot = `${screenshotDir}/desk-fresh-${width}.png`;
        await page.screenshot({ path: deskFreshShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'desk', width, scenario: 'fresh', screenshot: deskFreshShot });

        evidence.stage = 'fresh-library';
        await page.goto(origin + '/library', { waitUntil: 'domcontentloaded' });
        await page.getByRole('heading', { name: '全部已完成周期', exact: true }).waitFor();
        await page.getByText('数据积累中，暂无已完成周期。', { exact: true }).waitFor();
        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
          throw new Error(`Fresh-start Library horizontal overflow at ${width}px`);
        }
        const libraryFreshShot = `${screenshotDir}/library-fresh-${width}.png`;
        await page.screenshot({ path: libraryFreshShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'library', width, scenario: 'fresh', screenshot: libraryFreshShot });

        if (await page.getByRole('tab', { name: '规则', exact: true }).count() !== 0) {
          throw new Error('Fresh-start Library must not render 规则 tab');
        }

        if (hasMarket) {
          evidence.stage = 'fresh-market';
          await page.goto(origin + '/markets/1000PEPE-USDT-SWAP', { waitUntil: 'domcontentloaded' });
          await page.getByRole('heading', { name: '1000PEPE-USDT-SWAP', exact: true }).waitFor();
          await page.locator('canvas').first().waitFor();
          await page.getByText('历史不足', { exact: true }).first().waitFor();
          await page.getByText('24h 成交量（币）', { exact: true }).waitFor();
          await page.getByText('持仓（币）', { exact: true }).first().waitFor();
          if (await page.locator('.mk-page').evaluate(el => (el.textContent || '').includes('张'))) {
            throw new Error(`Fresh-start Market page must use 币 instead of 张 at ${width}px`);
          }
          await paint(page);
          if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
            throw new Error(`Fresh-start Market horizontal overflow at ${width}px`);
          }
          const marketFreshShot = `${screenshotDir}/market-fresh-${width}.png`;
          await page.screenshot({ path: marketFreshShot, fullPage: true, animations: 'disabled' });
          manifest.push({ page: 'market', width, scenario: 'fresh', screenshot: marketFreshShot });
        }
      }
      if (evidence.unexpected.length || evidence.pageerror.length) throw new Error('Unexpected network request or page error; see width diagnostics');
      evidence.stage = 'complete';
    } catch (error) {
      failed = true;
      evidence.error = error.stack || String(error);
      failures.push({ width, stage: evidence.stage, error: evidence.error });
    } finally {
      evidence.lastURL = page?.url() || null;
      if (failed && page) {
        const captured = await Promise.allSettled([
          page.screenshot({ path: `${screenshotDir}/failure-${width}.png`, fullPage: true, animations: 'disabled', timeout: 5000 }),
          page.content().then(html => writeFile(`${screenshotDir}/failure-${width}.html`, html)),
          page.evaluate(key => ({ tokenPresent: !!sessionStorage.getItem(key), now: Date.now() }), sessionKey).then(value => { evidence.session = value; }),
        ]);
        captured.forEach((result, index) => {
          if (result.status === 'rejected') evidence.captureErrors.push({ target: ['png', 'html', 'session'][index], error: String(result.reason) });
        });
      }
      await json(`${screenshotDir}/${failed ? 'failure' : 'diagnostics'}-${width}.json`, evidence);
      await context?.close().catch(error => failures.push({ width, stage: 'context-close', error: String(error) }));
      await json(`${screenshotDir}/manifest.json`, { manifest, failures, unexpected });
    }
  }
  if (failures.length) {
    const details = failures.map(f => `[width=${f.width} stage=${f.stage}] ${f.error}`).join('\n');
    throw new Error(`${failures.length} screenshot width(s) failed; inspect failure-*.png/html/json\n${details}`);
  }
} catch (error) {
  startupError = error.stack || String(error);
  throw error;
} finally {
  await json(`${screenshotDir}/manifest.json`, { manifest, failures, unexpected, error: startupError });
  if (browser) await browser.close().catch(() => {});
  preview.kill('SIGTERM');
  const kill = setTimeout(() => preview.kill('SIGKILL'), 2000);
  kill.unref();
  preview.stdout.unpipe(log);
  preview.stderr.unpipe(log);
  log.end();
}
