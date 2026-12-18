// CI-only: deterministic HTTP/WebSocket fixtures, no real backend or OKX.
import { spawn } from 'node:child_process';
import { createWriteStream } from 'node:fs';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { cycleHistoryFixture, phaseHistoryFixture } from '../frontend/e2e/fixtures/phase.mjs';
import { caseSignalsSummaryFixture, deskChartFixture, deskFixture, deskLiveFixture, deskTime, jevBotFixture, paperShortSummaryFixture, pickSlotsFixture, picksCurrentFixture, picksHistoryFixture, slotJournalSummaryFixture } from '../frontend/e2e/fixtures/desk.mjs';
import { directionalCycles, directionalDetail, directionalOpenCycles, directionalRules, directionalStats } from '../frontend/e2e/fixtures/directional-cycles.mjs';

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
const okxAccount = {
  env: 'demo', fetched_at: profile.now,
  config: { uid_tail: '4821', acct_lv: '2', pos_mode: 'long_short_mode' },
  balance: { total_eq: 24872.36, avail_usdt: 18421.70, upl: 142.18 },
  positions: [
    { inst_id: 'BTC-USDT-SWAP', side: 'long', size: 12, notional_usd: 11710.08,
      avg_px: 96001.20, mark_px: 97584.00, upl: 189.94, upl_ratio: 0.0495,
      lever: 3, liq_px: 65212.50, margin_mode: 'cross' },
    { inst_id: 'ETH-USDT-SWAP', side: 'short', size: 18, notional_usd: 6444.90,
      avg_px: 3554.00, mark_px: 3580.50, upl: -47.76, upl_ratio: -0.0299,
      lever: 4, liq_px: 4397.62, margin_mode: 'isolated' },
  ],
  orders: [{ inst_id: 'SOL-USDT-SWAP', ord_id: '17833', entry: true, side: 'buy', pos_side: 'long', ord_type: 'limit',
    px: 168.80, sz: 6, filled: 0, state: 'live', created_at: accountTime - 600000 }],
  fills: [
    { inst_id: 'BTC-USDT-SWAP', side: 'buy', pos_side: 'long', px: 96001.20, sz: 12,
      fee: -5.76, fee_ccy: 'USDT', ts: accountTime - 3600000 },
    { inst_id: 'ETH-USDT-SWAP', side: 'sell', pos_side: 'short', px: 3554.00, sz: 18,
      fee: -3.20, fee_ccy: 'USDT', ts: accountTime - 7200000 },
    { inst_id: 'SOL-USDT-SWAP', side: 'sell', pos_side: 'long', px: 175.32, sz: 4,
      fee: -0.35, fee_ccy: 'USDT', ts: accountTime - 86400000 },
  ],
};
const emptyOkxSlot = { configured: false, masked_api_key: null, perm: null, ip_bound: null, label: null, saved_at: null };
const botStatus = {
  paused: true, enabled: true, pct: 0.1, max_positions: 5, daily_loss_pct: 0.03,
  stopped_reason: null, last_run: profile.now, open_count: 1, today_pnl: 67.50,
  non_bot_positions: [okxAccount.positions[0]],
};
const botTrade = {
  signal_hour: profile.now, side: 'long', condition_name: '持仓增量',
  entry_px: 100, tp_px: 110, sl_px: 95, exit_px: null, exit_reason: null,
  pnl_usdt: null, return_pct: null, ev: 0.026, tp_rate: 0.44, skip_reason: null, error: null,
};
const botHistory = {
  paused: true,
  summary: { n: 3, win_rate: 1 / 3, avg_return: -0.015, total_pnl: -45, tp: 1, sl: 1, time: 1,
    real: { n: 2, tp: 0, sl: 1, time: 1, avg_ret: -0.0195 },
    signals: { n: 3, tp: 1, sl: 1, time: 1, avg_ret: 0.02 } },
  trades: [
    { ...botTrade, id: 5, symbol: 'ETH-USDT-SWAP', side: 'short', status: 'open', tp_px: 90, sl_px: 105 },
    { ...botTrade, id: 4, symbol: 'ZETA-USDT-SWAP', status: 'closed',
      entry_px: 0.03154, tp_px: 0.03462, sl_px: 0.02989, exit_px: 0.03136,
      exit_reason: 'tp', trigger_kind: 'tp', trigger_px: 0.03462, funding_usdt: -2.917,
      pnl_usdt: -12.50, return_pct: -0.0125, real_kind: 'sl', real_ret: -0.0533 },
    { ...botTrade, id: 3, symbol: 'XRP-USDT-SWAP', status: 'closed', exit_px: 95, exit_reason: 'sl', pnl_usdt: -50, return_pct: -0.05 },
    { ...botTrade, id: 2, symbol: 'LINK-USDT-SWAP', status: 'closed', exit_px: 101.75, exit_reason: 'time', pnl_usdt: 17.50, return_pct: 0.0175,
      real_kind: 'time', real_ret: 0.0143 },
    { ...botTrade, id: 1, symbol: 'BTC-USDT-SWAP', status: 'skipped', skip_reason: 'already_open',
      sig_trade_kind: 'time', sig_trade_ret: 0.012 },
  ],
};
function exchangeFixture(connected) {
  const apiFields = [{ id: 'api_key', label: 'API Key' }, { id: 'secret_key', label: 'Secret Key' }];
  const passphrase = { id: 'passphrase', label: 'Passphrase' };
  const envs = ['demo', 'live'];
  const status = { demo: emptyOkxSlot, live: emptyOkxSlot };
  const demo = connected ? { configured: true, masked_api_key: '••••7f2a', perm: 'read,trade',
    ip_bound: false, label: 'CI 模拟盘', saved_at: new Date(accountTime - 86400000).toISOString() } : emptyOkxSlot;
  const live = connected ? { ...demo, masked_api_key: '••••8d3b', perm: 'read_only,trade',
    ip_bound: true, label: 'CI 实盘' } : emptyOkxSlot;
  return [
    { id: 'okx', name: 'OKX', supported: true, envs, fields: [...apiFields, passphrase], status: { demo, live } },
    { id: 'binance', name: 'Binance', supported: false, envs, fields: apiFields, status },
    { id: 'bybit', name: 'Bybit', supported: false, envs, fields: apiFields, status },
    { id: 'bitget', name: 'Bitget', supported: false, envs, fields: [...apiFields, passphrase], status },
  ];
}
const expiryDelay = profile.user.expires_at * 1000 - Date.parse(profile.now);
if (!(expiryDelay > 0 && expiryDelay <= 86400000)) {
  throw new Error('Fixture session expiry must be within one day of its fixed clock');
}
const appSource = await readFile('frontend/src/App.tsx', 'utf8');
const hasMarket = /path\s*=\s*["']\/markets\/:symbol["']/.test(appSource);
const hasStatus = /path\s*=\s*["']\/status["']/.test(appSource);
const [pipelineFixture, unavailablePipeline, storageFixture, partialPipeline] = hasStatus
  ? await Promise.all([load('pipeline'), load('pipeline-unavailable'), load('status-storage'), load('pipeline-partial')])
  : [null, null, null, null];
const separateBooksPipeline = pipelineFixture && {
  ...pipelineFixture,
  collector: {
    ...pipelineFixture.collector,
    book_rest: { ...pipelineFixture.collector.book_rest, forgiven_count: 2, forgiven_seconds: 0.53 },
    book_process: {
      mode: 'separate', heartbeat_age_seconds: 3, owner: true, symbols_state: 'ok',
      loop: { process_cpu_percent: 14, lag_p95_seconds: 0.018, lag_max_seconds: 0.047 },
    },
  },
};
const separateTradesPipeline = pipelineFixture && {
  ...pipelineFixture,
  collector: {
    ...pipelineFixture.collector,
    trade_process: 'separate',
    trade_shards: [
      {
        shard_index: 0, event_loop: 'uvloop', heartbeat_age_seconds: 3, stale: false, symbols_count: 143,
        loop: { process_cpu_percent: 42, lag_p95_seconds: 0.012, lag_max_seconds: 0.028 },
        write: { pending_writes: 200, queue_size: 140, queue_capacity: 10000, pause_count: 0 },
        below_max_inserted: 0, last_trade: Date.parse(pipelineFixture.time) / 1000 - 4,
      },
      {
        shard_index: 1, event_loop: 'uvloop', heartbeat_age_seconds: 121, stale: true, symbols_count: 146,
        loop: { process_cpu_percent: 51, lag_p95_seconds: 0.041, lag_max_seconds: 0.097 },
        write: { pending_writes: 8000, queue_size: 7800, queue_capacity: 10000, pause_count: 3 },
        below_max_inserted: 2, last_trade: Date.parse(pipelineFixture.time) / 1000 - 130,
      },
    ],
  },
};
const hasQuality = /path\s*=\s*["']\/quality["']/.test(appSource);
const [qualityFixture, emptyQuality, qualityLogs, qualityPipeline] = hasQuality
  ? await Promise.all([load('quality-overview'), load('quality-overview-empty'), load('quality-logs'), load('quality-pipeline')])
  : [null, null, [], null];
const opportunityModel = await load('opportunity-model');
const oppHour = '2026-11-09T11:00:00Z';
const oppPrev = '2026-11-09T10:00:00Z';
const oppOld = '2026-11-08T11:00:00Z';
const oppNames = ['WOO', 'LAB', 'AKE', 'JELLYJELLY', 'RIVER', 'CASHCAT', 'MET', 'BLUR', 'MEME', 'NES', 'STRK', 'CNPY', 'DOGE', 'WIF', 'PEPE'];
const oppCloses = seed => Array.from({ length: 24 }, (_, index) => 1 + Math.sin((index + seed) / 3) * 0.08 + index * 0.004);
const oppRanks = seed => Array.from({ length: 24 }, (_, index) => (index % 7 === 0 ? null : ((index * 3 + seed) % 40) + 1));
const oppBand = (id, upFirst, up20, down20, either, count) => ({
  band: id, count, up20, down20, up_first: upFirst, median_max_up: 0.074, median_max_down: -0.087, either20: either,
});
function oppRanking(kind, hour, limit) {
  const resolved = hour || oppHour;
  const rows = [...oppNames, '1000000MOG'].map((name, index) => ({
    rank: index + 1,
    symbol: `${name}-USDT-SWAP`,
    score: 2 - index * 0.05,
    other_rank: 15 + index,
    r24: index === 8 ? -0.267 : 0.195,
    range24: 0.46 - index * 0.01,
    closes: oppCloses(index),
    rank_hist: oppRanks(index),
    contributions: [
      { feature: 'range24', rank: 0.99, weight_times_value: 1.2, value: 0.46 },
      { feature: '|vratio24_7d|', rank: 0.99, weight_times_value: 0.8, value: 51.6 },
      { feature: 'dist_low72', rank: 0.9, weight_times_value: 0.3, value: 0.39 },
    ],
    mover: index < 2 ? { id: index + 1, opened_at: '2026-11-08T20:49:00Z', status: index ? 'rising' : 'ended' } : null,
  }));
  return {
    hour: resolved,
    prev_hour: resolved === oppOld ? '2026-11-08T10:00:00Z' : oppPrev,
    next_hour: resolved === oppOld ? oppHour : null,
    model: {
      version: kind === 'move' ? 'move-v1-202612060600' : 'up-v1-202612060600',
      kind,
      trained_from: '2026-11-07T00:00:00Z',
      trained_until: '2026-12-06T00:00:00Z',
      fold_start: '2026-11-21T00:00:00Z',
      fold_end: '2026-12-05T00:00:00Z',
    },
    next_score_at: '2026-11-09T13:13:30Z',
    ranked: 280,
    already_moving: ['AZTEC-USDT-SWAP', 'ESP-USDT-SWAP', 'JCT-USDT-SWAP', 'MUBARAK-USDT-SWAP', 'RAVE-USDT-SWAP', 'ZETA-USDT-SWAP'],
    bands: [
      oppBand('1-3', 0.145, 0.176, 0.134, kind === 'move' ? 0.44 : null, 40),
      oppBand('4-10', 0.09, 0.12, 0.11, kind === 'move' ? 0.3 : null, 70),
      oppBand('11-30', 0.04, 0.06, 0.08, kind === 'move' ? 0.2 : null, 200),
      oppBand('31+', 0.02, 0.03, 0.05, kind === 'move' ? 0.12 : null, 800),
    ],
    base: oppBand(null, 0.021, 0.04, 0.03, kind === 'move' ? 0.08 : null, 4000),
    rows: limit === 'all' ? rows : rows.filter(row => row.rank <= 30),
  };
}
function oppSymbol(kind, symbol, hour, futureHours) {
  const resolved = hour || oppHour;
  const scored = Date.parse(resolved);
  const bars = Array.from({ length: 48 }, (_, index) => {
    const close = 0.008 + Math.sin(index / 6) * 0.0004;
    return { hour: new Date(scored - (47 - index) * 3600000).toISOString(), close, high: close * 1.01, low: close * 0.99 };
  });
  const future = futureHours === '48' ? 48 : resolved === oppOld ? 12 : 0;
  if (future) {
    for (let step = 1; step <= future; step += 1) {
      const close = future === 48
        ? bars[47].close * (1 + 0.0025 * step + 0.015 * Math.sin(step / 3))
        : 0.00829 * (1 + step * 0.012);
      bars.push({ hour: new Date(scored + step * 3600000).toISOString(), close, high: close * 1.01, low: close * 0.99 });
    }
  }
  const ranking = oppRanking(kind, resolved, '30');
  return {
    symbol, hour: resolved, rank: 1, other_rank: 15, score: 1.4,
    contributions: ranking.rows[0].contributions,
    band: ranking.bands[0],
    base: ranking.base,
    rank_hist: { up: oppRanks(1), move: oppRanks(4) },
    movers: [{ id: 1, opened_at: '2026-11-08T20:49:00Z', status: 'ended' }],
    bars,
    outcome: resolved === oppOld ? { max_up: 0.195, max_down: -0.087, up20: true, down20: false, up_first: true, filled_at: new Date(scored + 25 * 3600000).toISOString() } : null,
  };
}
function oppLookback(old) {
  return {
    hour: old ? oppOld : '2026-11-08T11:00:00Z',
    prev_hour: '2026-11-08T10:00:00Z',
    next_hour: old ? oppHour : '2026-11-08T12:00:00Z',
    rows: oppNames.slice(0, 10).map((name, index) => ({
      rank: index + 1,
      symbol: `${name}-USDT-SWAP`,
      max_up: old ? 0.21 : null,
      max_down: old ? -0.06 : null,
      up20: old ? index < 4 : null,
      down20: old ? false : null,
      up_first: old ? index < 4 : null,
      change_24h: old ? 0.08 : null,
      hit: old ? index < 4 : null,
      pending: !old,
    })),
    movers: [
      { id: 9, symbol: 'WOO-USDT-SWAP', opened_at: '2026-11-08T20:49:00Z', status: 'ended', best_rank: 4, lead_hours: 6 },
      { id: 10, symbol: 'LAB-USDT-SWAP', opened_at: '2026-11-08T18:00:00Z', status: 'rising', best_rank: 18, lead_hours: 3 },
      { id: 11, symbol: 'MEME-USDT-SWAP', opened_at: '2026-11-07T12:00:00Z', status: 'ended', best_rank: null, lead_hours: null },
    ],
    counts: { total: 41, best_le_10: 11, best_11_30: 14, worse_or_never: 16 },
  };
}
const librarySymbol = 'BLUR-USDT-SWAP';
const libraryEnd = '2026-11-19T07:45:00Z';
const librarySize = 3 * 1440;
const libraryTime = index => new Date(Date.parse(libraryEnd) + (index - librarySize) * 60000).toISOString();
const libraryPoints = { bottom_at: libraryTime(170), top_at: libraryTime(2200), end_bottom_at: libraryTime(3950) };
const librarySeries = Array.from({ length: librarySize }, (_, index) => {
  const close = index <= 170 ? 0.13 - index * .0001 : index <= 2200
    ? .113 + (index - 170) * .000065 : index <= 3950
      ? .24495 - (index - 2200) * .000058 : .14345 + (index - 3950) * .00004;
  const missing = index >= 740 && index < 756;
  const stale = index >= 3090 && index < 3240;
  return {
    time: libraryTime(index), close: missing ? null : close, present: !missing,
    statuses: { trade_status: missing ? null : 'VALID', book_status: missing ? null : stale ? 'STALE' : 'VALID' },
  };
});
const libraryBounds = { oldest_start: libraryTime(-1440), latest_final: libraryEnd };
const libraryReport = {
  minutes_expected: librarySize, minutes_present: librarySize - 16, gap_minutes: 166, non_final: 0,
  status_counts: { trade_status: { VALID: librarySize - 16 }, book_status: { VALID: librarySize - 166, STALE: 150 } },
};
const libraryPreview = {
  ...libraryBounds, ...libraryReport, suggested_markers: libraryPoints, missing_markers: [],
  series: librarySeries.map(({ time, close }) => ({ time, close })),
};
const libraryJudgement = [
  { analysis_status: 'completed', driver: 'leverage', rule_tags: ['持仓随涨大增', '独立于大盘', '回落放量'], source: 'manual', review: 'kept', mover_event_id: null, back_at: null },
  { analysis_status: 'queued', driver: null, rule_tags: ['回落放量'], source: 'mover', review: 'pending', mover_event_id: 11, back_at: libraryPoints.end_bottom_at },
  { analysis_status: 'none', driver: null, rule_tags: [], source: 'manual', review: 'kept', mover_event_id: null, back_at: null },
];
const libraryCases = ['BLUR', 'AZTEC', 'DOGE'].map((name, index) => ({
  ...libraryPoints,
  ...libraryJudgement[index],
  id: `bb000000-0000-4000-8000-00000000000${index + 1}`, symbol: `${name}-USDT-SWAP`,
  title: `${name} 11-16 周期`, tags: index ? ['观察'] : ['现货放量', '回落'],
  notes: index ? null : '顶部之后出现持续回落。观察回落底部前后盘口质量。',
  window_start: libraryTime(0), window_end: libraryEnd,
  context_symbols: ['BTC-USDT-SWAP', 'ETH-USDT-SWAP'],
  created_at: libraryTime(librarySize + 3 - index), updated_at: libraryTime(librarySize + 3 - index),
  summary: {
    ...libraryReport, bottom_close: .113, top_close: .24495, end_bottom_close: .14345,
    rise_pct: .24495 / .113 - 1, fall_pct: .14345 / .24495 - 1,
    rise_minutes: 2030, fall_minutes: 1750,
  },
}));
const topWarningDay = { symbol: 'WOO-USDT-SWAP', date: '2026-12-12', lit_at: '2026-12-12T03:16:00Z', close: 0.0829 };
const topWarningBody = {
  bar_open: null, bar_close: '2026-12-12T03:16:45Z',
  run: { status: 'ok', finished_at: '2026-12-12T03:16:45Z', next_at: '2026-12-12T03:17:45Z' },
  lit: [
    { ...topWarningDay, first: true, rise: 3.12, ls_min: 0.32, ls: 1.07, ls_multiple: 3.3, tp_max: 1.34, tp: 0.91, tp_drop: 0.32, since: -0.084 },
    { ...topWarningDay, symbol: 'LAB-USDT-SWAP', date: '2026-12-11', lit_at: '2026-12-11T04:35:00Z', first: false, rise: 1.88, ls_min: 0.44, ls: 1.12, ls_multiple: 2.5, tp_max: 1.5, tp: 1.01, tp_drop: 0.327, since: 0.065 },
  ],
  watch: [
    { ...topWarningDay, symbol: 'SOL-USDT-SWAP', state: 'half', rise: 1.52, retail: { current: 0.97, needed: 1, met: false }, top: { current: 0.62, needed: 0.7, met: true } },
    { ...topWarningDay, symbol: 'LINK-USDT-SWAP', state: 'half', rise: 1.01, retail: { current: 1.2, needed: 1.08, met: true }, top: { current: 0.85, needed: 0.71, met: false } },
  ],
  history: [
    { ...topWarningDay, change_1d: null, change_3d: null, change_7d: null },
    { ...topWarningDay, symbol: 'LAB-USDT-SWAP', date: '2026-12-02', lit_at: '2026-12-02T08:42:00Z', change_1d: 0.19, change_3d: -0.21, change_7d: -0.38 },
  ],
};

const consensusBase = { up20: 0.024, down20: 0.034, hours: 104832, from: '2026-11-05T00:00:00Z', to: '2026-12-08T00:00:00Z', symbols: 286 };
const consensusSegment = (n, ev, base_ev, same_hour, same_hour_se) => ({
  n, tp_rate: 0.26, sl_rate: 0.47, ev, base_ev, excess: ev - base_ev, same_hour, same_hour_se,
});
const consensusStats = (n, symbols, ev, base_ev, train, holdout) => ({
  n, symbols, up20: 0.065, down20: 0.036, ev, base_ev, excess: ev - base_ev,
  tp_rate: 0.26, sl_rate: 0.47, time_rate: 0.27, per_day: n / 33, too_many: n / 33 > 20,
  train, holdout,
  checks: {
    weeks: [
      { week: '2026-11-23', n: Math.floor(holdout.n / 2), ev: holdout.ev - 0.002 },
      { week: '2026-11-30', n: Math.ceil(holdout.n / 2), ev: holdout.ev + 0.002 },
    ],
    stress_ev: holdout.ev - 0.003,
    comparison: { n: Math.ceil(holdout.n / 2), ev: 0.004, excess: 0.004 - holdout.base_ev },
  },
});
const consensusClause = (feature, op, value) => ({ feature, op, value });
const agreementFeature = (name, direction, share, n) => ({ name, direction, share, n });
const consensusSupport = (count, total, trainCount, trainTotal) => ({
  count, total, train: { count: trainCount, total: trainTotal },
  cases: [{ id: libraryCases[0].id, symbol: libraryCases[0].symbol }],
});
const consensusRun = {
  id: 'aa000000-0000-4000-8000-000000000001', created_at: '2026-12-08T07:40:00Z',
  prompt_version: 'consensus-v7',
};
const libraryConsensus = {
  run: {
    ...consensusRun, status: 'completed', trigger: 'manual', case_count: 91, model: 'DeepSeek',
    cutoff: '2026-11-22T08:00:00Z', holdout_uses: 3,
    train_case_counts: { long: 40, short: 37 },
    holdout_case_counts: { long: 44, short: 46 },
    skipped: {
      long: { missing: 3, with_data: 40, skipped: null },
      short: { missing: 5, with_data: 37, skipped: null },
    },
    agreement: {
      long: {
        bottom_minus_24: [],
        bottom_minus_1: [agreementFeature('fund24', 'low', 0.45, 40)],
        launch: [agreementFeature('oi6', 'high', 0.8, 40), agreementFeature('r6', 'high', 0.65, 40)],
        launch_plus_6: [agreementFeature('oi24', 'high', 0.5, 36)],
      },
      short: {
        top: [agreementFeature('vratio6', 'high', 0.6, 40)],
        rollover: [agreementFeature('dd_high24', 'low', 0.68, 37)],
        rollover_plus_6: [agreementFeature('r24', 'low', 0.5, 32)],
      },
    },
  },
  running: false,
  base: consensusBase,
  new_cases_since_run: 0,
  failure: null,
  conditions: [
    {
      id: 'cc000000-0000-4000-8000-000000000001', name: '价仓同升', side: 'long',
      enabled: true, unstable: false, verdict: '可交易', agrees: true,
      clauses: [
        consensusClause('oi6_rank', '>=', 0.9), consensusClause('r6_rank', '>=', 0.8),
        consensusClause('fund24_rank', '<=', 0.35), consensusClause('vratio6_rank', '>=', 0.8),
      ],
      rationale: '启动时，持仓增幅和价格涨幅都在全市场靠前。',
      support: consensusSupport(65, 88, 29, 40),
      filter: {
        clauses: [consensusClause('fund24_rank', '<=', 0.35), consensusClause('vratio6_rank', '>=', 0.8)],
        tried: 4, kept: 0.41, support: { count: 38, total: 88 }, message: null,
      },
      stats: consensusStats(275, 157, 0.0082, -0.0113,
        consensusSegment(119, 0.010, -0.012, 0.015, 0.004),
        consensusSegment(146, 0.007, -0.011, 0.011, 0.003)),
    },
    {
      id: 'cc000000-0000-4000-8000-000000000002', name: '放量启动', side: 'long',
      enabled: false, unstable: false, verdict: '优势不显著', agrees: false,
      clauses: [consensusClause('vratio6_rank', '>=', 0.8), consensusClause('r6_rank', '>=', 0.75)],
      rationale: '启动伴随放量，价格涨幅也在全市场靠前。',
      support: consensusSupport(56, 88, 26, 40),
      filter: { clauses: [], tried: 3, message: '没有找到能区分真假启动的条件' },
      stats: consensusStats(174, 121, 0.005, -0.009,
        consensusSegment(72, 0.010, -0.008, 0.009, 0.003),
        consensusSegment(92, 0.003, -0.010, 0.003, 0.004)),
    },
    {
      id: 'cc000000-0000-4000-8000-000000000003', name: '冲高回落', side: 'short',
      enabled: true, unstable: false, verdict: '可交易', agrees: true,
      clauses: [consensusClause('dd_high24', '<=', -0.15), consensusClause('oi6_rank', '<=', 0.2)],
      rationale: '价格从高点回落，持仓变化也在全市场靠后。',
      support: consensusSupport(60, 86, 25, 37),
      filter: { clauses: [], tried: 2, message: '没有找到能区分真假启动的条件' },
      stats: consensusStats(84, 52, 0.008, -0.004,
        consensusSegment(38, 0.009, -0.004, 0.012, 0.003),
        consensusSegment(40, 0.007, -0.005, 0.010, 0.003)),
    },
    {
      id: 'cc000000-0000-4000-8000-000000000004', name: '缩量回落', side: 'short',
      enabled: false, unstable: true, verdict: '前后不一致', agrees: false,
      clauses: [consensusClause('dd_high72', '<=', -0.15), consensusClause('vratio6_rank', '<=', 0.3)],
      rationale: '回落时成交量偏低。',
      support: consensusSupport(53, 86, 23, 37),
      filter: { clauses: [], tried: 1, message: '没有找到能区分真假启动的条件' },
      stats: consensusStats(75, 41, 0.003, -0.004,
        consensusSegment(32, -0.003, -0.005, 0.002, 0.002),
        consensusSegment(38, 0.008, -0.003, 0.009, 0.003)),
    },
  ],
};
const signalRate = (n, up20, down20, ev = 0.0028, tp_rate = 0.26) => ({ n, up20, down20, ev, tp_rate, sl_rate: 0.47 });
const consensusSignalRow = (condition, actuals, changes) => ({
  symbol: 'WOO-USDT-SWAP', condition_id: condition.id, name: condition.name, side: condition.side,
  enabled: condition.enabled, enabled_at_scan: condition.enabled, verdict: condition.verdict, agrees: condition.agrees,
  history: condition.stats, live: signalRate(14, 0.214, 0.071),
  clauses: condition.clauses.map((clause, index) => ({ ...clause, actual: actuals[index] })),
  streak_hours: 1, episode_start: true, backfill: false, rank: { kind: 'up', rank: 5 },
  outcome: null, trade: null, cases: condition.support.cases,
  ...changes,
});
const [launchCondition, volumeCondition, rolloverCondition] = libraryConsensus.conditions;
const consensusSignalsBody = {
  hour: oppHour, prev_hour: oppOld, next_hour: null, scanned: true,
  run: consensusRun,
  base: { up20: consensusBase.up20, down20: consensusBase.down20 },
  enabled_count: libraryConsensus.conditions.filter(condition => condition.enabled).length,
  condition_count: libraryConsensus.conditions.length,
  signals: [
    consensusSignalRow(launchCondition, [0.96, 0.88, 0.29, 0.93], { trade: { kind: 'tp', ret: 0.097 } }),
    consensusSignalRow(launchCondition, [0.92, 0.84, 0.32, 0.90], {
      symbol: 'LAB-USDT-SWAP', episode_start: false, streak_hours: 5, live: signalRate(4, 0.5, 0),
    }),
    consensusSignalRow(rolloverCondition, [-0.17, 0.08], {
      symbol: 'S1-USDT-SWAP', backfill: true, live: signalRate(11, 0.04, 0.12, -0.0012),
      rank: { kind: 'move', rank: 12 }, trade: { kind: 'sl', ret: -0.053 },
    }),
    consensusSignalRow(launchCondition, [0.94, 0.81, 0.29, 0.93], {
      symbol: 'FOUR-USDT-SWAP', trade: { kind: 'time', ret: 0.012 },
    }),
    consensusSignalRow(volumeCondition, [0.89, 0.82], {
      symbol: 'S2-USDT-SWAP', rank: null, live: signalRate(5, null, null, null, null),
    }),
  ],
};
const libraryDetailSeries = {
  [librarySymbol]: librarySeries,
  'BTC-USDT-SWAP': librarySeries.map(({ time }, index) => ({ time, close: 90500 + 1800 * Math.sin(index / 650) })),
  'ETH-USDT-SWAP': librarySeries.map(({ time }, index) => ({ time, close: 3020 + 125 * Math.sin(index / 470) })),
};
const libraryFingerprint = 'a'.repeat(64);
const libraryMetric = (id, label, display) => ({
  id, label, value: display === null ? null : 1, display,
  ...(display === null ? { reason: '没有可用数据' } : {}),
});
const libraryPhase = (name, start, end, price, oi) => ({
  start, end, hours: (Date.parse(end) - Date.parse(start)) / 3600000,
  metrics: [
    libraryMetric(`${name}.price`, '价格', price),
    libraryMetric(`${name}.oi`, '持仓量 (USD)', oi),
    libraryMetric(`${name}.funding_avg`, '资金费均值', '0.0011%'),
    libraryMetric(`${name}.funding_max`, '资金费最高', '0.0050%'),
    libraryMetric(`${name}.delta`, '主动买卖差合计', '-$0.01M'),
    libraryMetric(`${name}.vol_per_hour`, '每小时成交额', '$0.08M'),
    libraryMetric(`${name}.vol_ratio`, '相对起涨前成交', name === 'pre' ? null : '×1.8'),
    libraryMetric(`${name}.basis_avg`, '基差均值', '-5.80 bps'),
    libraryMetric(`${name}.obi_avg`, '盘口失衡 10bps', '+0.010'),
    libraryMetric(`${name}.liq_long`, '爆仓多', '$4.0K'),
    libraryMetric(`${name}.liq_short`, '爆仓空', '$0.00'),
    libraryMetric(`${name}.ls_end`, '散户多空比期末', '1.21'),
    libraryMetric(`${name}.top_ls_end`, '大户多空比期末', '1.40'),
  ],
});
const libraryPhaseNames = ['pre', 'rise', 'fall'];
const libraryPhaseAt = {
  pre: [libraryTime(0), libraryPoints.bottom_at],
  rise: [libraryPoints.bottom_at, libraryPoints.top_at],
  fall: [libraryPoints.top_at, libraryPoints.end_bottom_at],
};
const libraryDigest = {
  symbol: librarySymbol,
  fingerprint: libraryFingerprint,
  tags_version: 'case-tags-v1',
  window: { start: libraryTime(0), end: libraryEnd },
  markers: {
    window_start: libraryTime(0), window_end: libraryEnd, ...libraryPoints,
  },
  tags: [
    { tag: '持仓随涨大增', rule: '上涨期持仓 ≥ +30%', metrics: ['rise.oi'] },
    { tag: '独立于大盘', rule: '上涨 ≥ +15% 且 BTC 上涨 ≤ 0', metrics: ['rise.price', 'btc.rise.price'] },
    { tag: '回落放量', rule: '回落期每小时成交额 ≥ 起涨前的 2 倍', metrics: ['fall.vol_ratio'] },
  ],
  phases: {
    pre: libraryPhase('pre', ...libraryPhaseAt.pre, '-5.60%', '-5.80%'),
    rise: libraryPhase('rise', ...libraryPhaseAt.rise, '+28.80%', '+78.50%'),
    fall: libraryPhase('fall', ...libraryPhaseAt.fall, '-28.80%', '-37.10%'),
    launch: libraryPhase(
      'launch', libraryPoints.bottom_at,
      new Date(Date.parse(libraryPoints.bottom_at) + 6 * 3600000).toISOString(),
      '+4.20%', '+6.10%',
    ),
    after: { start: libraryPoints.end_bottom_at, end: libraryEnd },
  },
  context: {
    btc: {
      symbol: 'BTC-USDT-SWAP',
      phases: Object.fromEntries(libraryPhaseNames.map(name => [name, {
        metrics: [
          libraryMetric(`btc.${name}.price`, '价格', { pre: '-1.40%', rise: '-6.10%', fall: '-22.20%' }[name]),
          libraryMetric(`btc.${name}.oi`, '持仓量 (USD)', { pre: '+0.90%', rise: '+8.70%', fall: '-29.10%' }[name]),
        ],
      }])),
    },
    eth: {
      symbol: 'ETH-USDT-SWAP',
      phases: Object.fromEntries(libraryPhaseNames.map(name => [name, {
        metrics: [
          libraryMetric(`eth.${name}.price`, '价格', { pre: '-0.80%', rise: '-2.40%', fall: '-8.10%' }[name]),
          libraryMetric(`eth.${name}.oi`, '持仓量 (USD)', { pre: '+0.40%', rise: '+1.20%', fall: '-4.60%' }[name]),
        ],
      }])),
    },
  },
  hourly: [0, 60, 170, 2200, 3950].map((index, nth) => ({
    hour: libraryTime(index),
    close: 0.13 + nth * 0.02,
    oi_usd: 1000000 + nth * 100000,
    funding_avg: 0.00011,
    delta_usd: nth % 2 ? -2500 : 5000,
    volume_usd: 80000,
    liq_long: 4000,
    liq_short: 0,
    context: { btc: 90500 + nth * 100, eth: 3020 + nth * 20 },
  })),
};
const libraryNarrativeSummary = '这一轮 BLUR 先在起涨前保持平静，随后价格独立于 BTC 上涨，持仓在上涨段明显放大，说明新开仓是主要动力。回落时多头集中离场，主动卖盘一起增多，资金费没有被推到极端。这次更像杠杆推动的一轮，而不是单纯跟随大盘。阶段对比里可以看到上涨段的持仓和价格一起走高，回落段则对应多头离场。这里只说明这一次已经结束的周期，不把单个案例当成之后的规律。回落之后价格没有再创新高。资金费全程没有脱离观察到的区间。只把这一次已经结束的那个周期讲完而已。';
if (libraryNarrativeSummary.length !== 220) {
  throw new Error(`library analysis summary is ${libraryNarrativeSummary.length}, expected 220`);
}
const libraryAnalysis = {
  fingerprint: libraryFingerprint,
  configured: true,
  analysis: {
    id: 'cc000000-0000-4000-8000-000000000001',
    case_id: libraryCases[0].id,
    fingerprint: libraryFingerprint,
    status: 'completed',
    error_kind: null,
    error: null,
    provider: 'deepseek',
    model: 'deepseek-v4-pro',
    prompt_version: 'case-v1',
    created_at: '2026-12-05T15:12:00Z',
    duration_ms: 9000,
    driver: 'leverage',
    cached: false,
    stale: false,
    result: {
      summary: libraryNarrativeSummary,
      driver: 'leverage',
      driver_evidence: ['rise.oi'],
      phases: { pre: '起涨前没有提前建仓。', rise: '新开仓是主要动力。', fall: '多头集中离场。' },
      signals: [{ text: '上涨启动后持仓量才增加。', evidence: ['pre.oi', 'rise.oi', 'btc.rise.price'] }],
      data_gaps: ['持仓量过期 3 分钟'],
    },
  },
};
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
const waitForLibraryChart = async (page, scenario, width) => {
  const timeout = 10000;
  try {
    await page.waitForFunction(() => {
      const host = document.querySelector('.lib-chart');
      if (!host?.clientWidth) return false;

      // Lightweight Charts tiles the plot and price scale across separate canvases.
      // The scale takes slightly more than 20% of the width on the 390px detail fixture.
      const panes = [...host.querySelectorAll('canvas')]
        .map(canvas => ({ canvas, bounds: canvas.getBoundingClientRect() }))
        .filter(({ bounds }) => bounds.width > 0 && bounds.height >= host.clientHeight * .5);
      if (!panes.length) return false;
      const left = Math.min(...panes.map(({ bounds }) => bounds.left));
      const right = Math.max(...panes.map(({ bounds }) => bounds.right));
      if (right - left < host.clientWidth * .8) return false;

      const accent = getComputedStyle(document.documentElement).getPropertyValue('--accent').trim();
      if (!accent) return false;
      const swatch = document.createElement('canvas').getContext('2d');
      if (!swatch) return false;
      swatch.fillStyle = accent;
      swatch.fillRect(0, 0, 1, 1);
      const [red, green, blue] = swatch.getImageData(0, 0, 1, 1).data;

      return panes.some(({ canvas }) => {
        const { width: columns, height: rows } = canvas;
        if (!columns || !rows) return false;
        const ctx = canvas.getContext('2d');
        if (!ctx) return false;
        const pixels = ctx.getImageData(0, 0, columns, rows).data;
        const occupied = [0, 0, 0, 0, 0];
        // A line spans multiple regions. Isolated markers, axes and the quality strip cannot satisfy this.
        for (let x = 0; x < columns; x++) {
          for (let y = 0; y < rows; y++) {
            const i = (y * columns + x) * 4;
            if (pixels[i + 3] > 200 && Math.abs(pixels[i] - red) <= 24
              && Math.abs(pixels[i + 1] - green) <= 24 && Math.abs(pixels[i + 2] - blue) <= 24) {
              occupied[Math.floor(x * occupied.length / columns)]++;
              break;
            }
          }
        }
        return occupied.filter(count => count >= Math.max(12, Math.floor(columns * .025))).length >= 3;
      });
    }, undefined, { polling: 100, timeout });
  } catch (cause) {
    throw new Error(`Library ${scenario} chart at ${width}px did not render within ${timeout}ms. Expected chart canvases spanning at least 80% of the container width with a visible price series.`, { cause });
  }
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
  browser = await chromium.launch({ headless: true });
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
        const reply = body => route.fulfill({ status: 200, json: body });
        if (path === '/users/me' && request.method() === 'GET') {
          if (request.headers().authorization !== `Bearer ${token}`) {
            unexpectedRequest('Fixture /users/me received no expected Bearer session');
            return route.fulfill({ status: 401, json: { detail: 'Fixture session missing' } });
          }
          if (evidence.stage.startsWith('desk') || evidence.stage.startsWith('picks')) return reply({ ...profile.user, expires_at: Date.parse(deskTime) / 1000 + 3600 });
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
          const symFilter = (url.searchParams.get('symbol') || '').trim().toUpperCase();
          const filtered = symFilter
            ? directionalOpenCycles.cycles.filter(item => item.symbol.toUpperCase().includes(symFilter))
            : directionalOpenCycles.cycles;
          return reply({ cycles: filtered, total: filtered.length, as_of: directionalOpenCycles.as_of });
        }
        if (path === '/api/library/cycles/rules') return reply(directionalRules);
        if (path === '/api/library/cycles') {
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
        if (path === '/api/library/cycles/stats') return reply(directionalStats);
        if (path === '/api/library/cycles/8/match') {
          const features = { volume_x_pre: 4.8, oi_change_pct: 21, retail_change: -.13, liquidation_log_ratio: Math.log(2.7) };
          const top = new Date(libraryPoints.top_at);
          top.setUTCMinutes(0, 0, 0);
          return reply({
            hour: new Date(top.getTime() + 3600000).toISOString(),
            current: { ...directionalCycles[0], id: 8, symbol: 'BLUR-USDT-SWAP',
              top_at: top.toISOString(), rise_pct: 68, fall_pct: 3.1, hours_up: 34, features },
            matches: [directionalCycles[0], directionalCycles[2], directionalCycles[3]].map((cycle, i) => ({
              ...cycle, features: { ...features, volume_x_pre: 4.6 + i * .4 }, distance: .05 + i * .03,
            })),
            similar_median_fall_pct: 50, similar_median_hours_down: 144,
            bucket: { label: '50–100', count: 59, median_fall_pct: 42.6, open_topped_over_72h: 6 },
          });
        }
        if (path === '/api/library/cycles/1') return reply(directionalDetail);
        if (path === '/api/library/bounds') return reply(libraryBounds);
        if (path === '/api/library/preview') return reply(libraryPreview);
        if (path === '/api/library/cases') return reply(evidence.stage === 'library-empty' ? { cases: [], skipped_no_fall: 0 } : { cases: libraryCases, skipped_no_fall: 2 });
        if (path === `/api/library/cases/${libraryCases[0].id}`) return reply(libraryCases[0]);
        if (path === `/api/library/cases/${libraryCases[0].id}/series`) return reply(libraryDetailSeries);
        if (path === `/api/library/cases/${libraryCases[0].id}/digest`) return reply(libraryDigest);
        if (path === `/api/library/cases/${libraryCases[0].id}/analysis`) return reply(libraryAnalysis);
        if (path === '/api/library/consensus' && request.method() === 'GET') {
          return reply(evidence.stage === 'library-consensus' ? libraryConsensus : {
            run: null, running: false, base: null, conditions: [], new_cases_since_run: 0, failure: null,
          });
        }
        if (path === '/api/analysis') return reply([]);
        if (path === '/api/settings/ai-config/status') return reply({configured:true,ai_enabled:true,provider:'deepseek',model:'deepseek-v4-pro',base_url:'https://api.deepseek.com/v1',masked_api_key:'••••demo',embeddings_enabled:false});
        if (path === '/api/settings/jev-config/status') return reply({configured:true,masked_api_key:'••••jev1',base_url:'https://api.typesafe.ai/v1/systemone',model:'jev-latest'});
        if (path === '/api/exchanges' && request.method() === 'GET') return reply(exchangeFixture(evidence.stage !== 'account-empty'));
        if (path === '/api/exchanges/okx/account' && request.method() === 'GET') {
          return reply(url.searchParams.get('env') === 'live'
            ? { ...okxAccount, env: 'live', balance: { total_eq: 12345.67, avail_usdt: 8654.32, upl: -38.42 } }
            : okxAccount);
        }
        if (path === '/api/exchanges/okx/contracts' && request.method() === 'GET') {
          const env = url.searchParams.get('env');
          const missing = env === 'live' ? ['ADA-USDT-SWAP', 'XRP-USDT-SWAP'] : ['ADA-USDT-SWAP'];
          return reply({ env, fetched_at: profile.now, tracked: 287, tradable: 287 - missing.length, missing });
        }
        if (path.startsWith('/api/exchanges/okx/manual/')) {
          const env = url.searchParams.get('env');
          const resource = path.split('/').at(-1);
          if (resource === 'settings' && request.method() === 'GET') return reply({
            enabled: true, max_notional_usdt: '20', max_positions: 2, max_leverage: 1, daily_loss_usdt: '10',
          });
          if (resource === 'tpsl' && request.method() === 'GET') return reply(env === 'live' ? [
            { algo_id: '18451', symbol: 'SOL-USDT-SWAP', side: 'long', sl_px: '158.4', tp_px: '183.4' },
          ] : []);
          if (resource === 'actions' && request.method() === 'GET') return reply(env === 'live' ? [
            { id: 'fixture-unknown', action: 'amend', symbol: 'SOL-USDT-SWAP', status: 'unknown',
              ord_id: '17833', error: '结果未确认，请在 OKX 核对', created_at: profile.now },
          ] : []);
          if (resource === 'contract' && request.method() === 'GET') return reply({
            symbol: 'SOL-USDT-SWAP', last: '168.8', tick: '0.01', lot: '0.01', min_size: '0.01',
            min_notional_usdt: '1.688', ct_val: '1', max_leverage: 5, tradable: true,
          });
          if (resource === 'preview' && request.method() === 'POST' && env === 'live') return reply({
            id: 'fixture-preview', expires_at: new Date(accountTime + 60000).toISOString(),
            summary: { symbol: 'SOL-USDT-SWAP', side: 'long', size: '0.1', notional_usdt: '16.88',
              price: '168.8', est_fee_usdt: '0.01688', margin_usdt: '16.88', leverage: 1,
              sl_px: '160.36', tp_px: '185.68', sl_distance_pct: '5', tp_distance_pct: '10',
              est_loss_usdt: '0.844', est_profit_usdt: '1.688', warnings: ['手续费按 0.1% 估算，实际成交价和费用可能变化'] },
          });
        }
        if (path === '/api/exchanges/okx/bot' && request.method() === 'GET') return reply(botStatus);
        if (path === '/api/exchanges/okx/bot/jev' && request.method() === 'GET') {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          return reply(jevBotFixture);
        }
        if (path === '/api/exchanges/okx/bot/live-auto' && request.method() === 'GET') {
          return reply({
            armed: false,
            allow_long: false,
            allow_short: false,
            order_source: 'rule_top2',
            pct: 0.05,
            max_notional_usdt: 100,
            max_positions: 2,
            daily_loss_pct: 0.03,
            consecutive_errors: 0,
            disarm_reason: null,
            armed_at: null,
            disarmed_at: null,
            last_run: null,
            key_configured: true,
            jev_key_configured: true,
            open_count: 0,
            today_realized: 0,
            unrealized_pnl: 0,
            positions: [],
            closed_trades: [],
          });
        }
        if (path === '/api/exchanges/okx/bot/trades' && request.method() === 'GET') return reply(botHistory);
        const rolling = path.match(/^\/api\/features\/([^/]+)\/rolling$/);
        if (rolling) {
          const row = rows.find(row => row.symbol === rolling[1]);
          const result = row ? {...row,time:url.searchParams.get('start')||row.time} : null;
          if(result && new URL(request.headers().referer||origin).searchParams.get('scenario')==='reference') {
            for(const window of ['15m','1h','6h','24h','72h']) {
              result['trade_status_'+window]='NOT_COLLECTED';
              for(const field of ['volume_usd','delta_usd','buy_volume_usd','sell_volume_usd'])result[field+'_'+window]=null;
            }
          }
          return reply(result?[result]:[]);
        }
        if (/^\/api\/features\/[^/]+$/.test(path)) {
          const referenceScenario = new URL(request.headers().referer || origin).searchParams.get('scenario') === 'reference';
          return reply(referenceScenario ? minutes.map(row => ({...row,trade_status:'NOT_COLLECTED',cvd_status:'NOT_COLLECTED',volume_usd:null,delta_usd:null,buy_volume_usd:null,sell_volume_usd:null,cvd:null,trade_count:null,buy_sell_ratio:null,avg_trade_size_usd:null})) : minutes);
        }
        if (path.startsWith('/api/v1/candles/')) {
          const items = candles[url.searchParams.get('interval') || '1m'];
          return reply({ items, total: items.length, page: 1, size: 500, pages: 1 });
        }
        if (path === '/api/v1/market') return reply(profile.market);
        if (path === '/api/desk') {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          return reply(deskFixture);
        }
        if (path.startsWith('/api/desk/live/')) {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          return reply(deskLiveFixture(decodeURIComponent(path.split('/').at(-1))));
        }
        if (path.startsWith('/api/desk/chart/')) return reply(
          deskChartFixture(path.split('/').at(-1), url.searchParams.get('bar')),
        );
        if (path === '/api/picks/current') {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          return reply(picksCurrentFixture);
        }
        if (path === '/api/picks/slots') {
          if (evidence.stage === 'desk-error') return route.fulfill({ status: 503, json: { detail: 'Fixture unavailable' } });
          return reply(pickSlotsFixture);
        }
        if (path === '/api/picks/paper-short') {
          return reply(paperShortSummaryFixture);
        }
        if (path === '/api/picks/slot-journal') {
          return reply(slotJournalSummaryFixture);
        }
        if (path === '/api/picks/case-signals') {
          return reply(caseSignalsSummaryFixture);
        }
        if (path === '/api/picks/history') {
          const days = Number(url.searchParams.get('days') || '14');
          const track = url.searchParams.get('track') || 'r1';
          if (![7, 14, 30].includes(days)) {
            return route.fulfill({ status: 422, json: { detail: 'days must be 7, 14, or 30' } });
          }
          if (!['r1', 's1-slow', 's3-retail-long', 'h1-funding', 'h2-squeeze', 'h3-bico'].includes(track)) {
            return route.fulfill({ status: 422, json: { detail: 'invalid track' } });
          }
          return reply(picksHistoryFixture(days, track));
        }
        if (path === '/api/v1/status/pipeline') {
          const referer = new URL(request.headers().referer || origin);
          if (referer.pathname === '/quality') return reply(qualityPipeline);
          const scenario = referer.searchParams.get('scenario');
          if (scenario === 'separate-books') return reply(separateBooksPipeline);
          if (scenario === 'separate-trades') return reply(separateTradesPipeline);
          return reply(scenario === 'unavailable' ? unavailablePipeline : scenario === 'partial' ? partialPipeline : pipelineFixture);
        }
        if (path === '/api/v1/status') return reply(
          new URL(request.headers().referer || origin).pathname === '/status'
            ? storageFixture : profile.market.status,
        );
        if (path === '/api/v1/quality/summary') return reply({ by_symbol: {}, by_issue_type: {} });
        if (path === '/api/v1/quality/overview') {
          const scenario = new URL(request.headers().referer || origin).searchParams.get('scenario');
          return reply(scenario === 'empty' ? emptyQuality : qualityFixture);
        }
        if (path.startsWith('/api/opportunity-model/phases/')) {
          const symbol = path.split('/').at(-1);
          return reply(url.searchParams.get('days') === '60' ? cycleHistoryFixture(symbol) : phaseHistoryFixture(symbol));
        }
        if (path === '/api/v1/quality/logs') {
          const params = url.searchParams;
          const filtered = qualityLogs.filter(row =>
            (!params.get('data_type') || row.data_type === params.get('data_type')) &&
            (!params.get('issue_type') || row.issue_type === params.get('issue_type')) &&
            (!params.get('severity') || row.severity === params.get('severity')) &&
            (!params.get('symbol') || row.symbol === params.get('symbol')) &&
            (!params.get('start_time') || Date.parse(row.time) >= Date.parse(params.get('start_time'))) &&
            (!params.get('end_time') || Date.parse(row.time) < Date.parse(params.get('end_time'))) &&
            !(params.get('hide_trade_silence') === 'true' && row.data_type === 'trade' && row.issue_type === 'staleness' && 'silence_seconds' in row.details),
          );
          const page = Number(params.get('page') || 1), size = 20;
          return reply({ items: filtered.slice((page - 1) * size, page * size), total: filtered.length, page, size, pages: Math.ceil(filtered.length / size) });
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
      // Native Enter submission must follow the same form path as the button.
      await page.getByLabel('密码', { exact: true }).press('Enter');
      await page.getByRole('alert').filter({ hasText: loginFixture.error }).waitFor();
      // The approved error state has no focused field.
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
      await page.waitForURL(origin + '/status');
      if (width === 1440 || width === 390) {
        evidence.stage = 'desk';
        await page.clock.setFixedTime(new Date(deskTime));
        await page.goto(origin + '/', { waitUntil: 'domcontentloaded' });
        await page.waitForURL(origin + '/desk');
        const desk = page.locator('.desk-page.desk-neon');
        await desk.getByRole('heading', { name: '交易台', level: 1, exact: true }).waitFor();
        await desk.getByText('自动交易 已暂停', { exact: true }).waitFor();
        await desk.getByText('行情 3 秒前', { exact: true }).waitFor();
        await desk.getByRole('img', { name: '价格 K 线与持仓资金费' }).waitFor();
        await desk.getByRole('img', { name: '全市场合约按周期阶段分布' }).waitFor();
        const slotsRegion = desk.getByRole('region', { name: '选币', exact: true });
        await slotsRegion.getByText('◆ 进场槽位 · 多空共 8 个 · 空最多 4', { exact: true }).waitFor();
        await slotsRegion.getByText('多 2 · 空 1 / 8', { exact: true }).waitFor();
        await slotsRegion.getByText('BTW', { exact: true }).waitFor();
        await slotsRegion.getByText('S1 慢逼空', { exact: true }).waitFor();
        await slotsRegion.getByText('S4 加仓拉升·未拥挤', { exact: true }).waitFor();
        await slotsRegion.getByText('T4 多头拥挤回落', { exact: true }).waitFor();
        await slotsRegion.getByText('EDEN', { exact: true }).waitFor();
        await slotsRegion.getByText('特征', { exact: true }).first().waitFor();
        await slotsRegion.getByText('双确认', { exact: true }).waitFor();
        await slotsRegion.getByText('案例支持', { exact: true }).waitFor();
        await slotsRegion.getByText('空槽', { exact: true }).first().waitFor();
        if (await slotsRegion.locator('.dn-slot-row, .dn-slot-empty').count() !== 8) {
          throw new Error('Desk unified slot board must render exactly 8 cells');
        }
        const btwSlotTitle = await slotsRegion.getByRole('button', { name: /BTW/ }).first().getAttribute('title');
        if (!btwSlotTitle || !btwSlotTitle.includes('已涨 +28.4%') || !btwSlotTitle.includes('资金费 −0.32%') || !btwSlotTitle.includes('币持仓 +84%')) {
          throw new Error(`Expected S1 slot tooltip with rise, funding, and OI change, got: ${btwSlotTitle}`);
        }
        const memeSlotTitle = await slotsRegion.getByRole('button', { name: /MEME/ }).first().getAttribute('title');
        if (!memeSlotTitle || !memeSlotTitle.includes('已涨 +21.5%') || !memeSlotTitle.includes('散户多空比 0.85')) {
          throw new Error(`Expected S4 slot tooltip with rise and retail LS, got: ${memeSlotTitle}`);
        }
        if (await slotsRegion.locator('.dn-pick-tag').filter({ hasText: /负资金费|持仓 \+|资金费 |上涨模型/ }).count() !== 0) {
          throw new Error('Slot chips must show joint-rule names only (S1/S4/T4), not standalone metrics or up-model labels');
        }
        await desk.getByRole('region', { name: '下单', exact: true }).getByText('BTW', { exact: true }).waitFor();
        await desk.getByRole('region', { name: '下单', exact: true }).getByText('警告：T3 高位平台', { exact: true }).waitFor();
        await desk.getByRole('region', { name: '下单', exact: true }).getByText('信号·T1 爆空尖顶', { exact: true }).waitFor();
        const deskArchiveLink = desk.getByRole('region', { name: '选币', exact: true }).getByRole('link', { name: '历史归档 →' });
        await deskArchiveLink.waitFor();
        if (await deskArchiveLink.getAttribute('href') !== '/picks') {
          throw new Error('Desk archive footer link must target /picks');
        }
        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Desk horizontal overflow');
        const tickerBox = await desk.locator('.dn-ticker').boundingBox();
        if (!tickerBox || tickerBox.height >= 40) {
          throw new Error(`Desk LIVE ticker must be a single line (< 40px), got ${tickerBox?.height}`);
        }
        if (width === 390) {
          const order = await desk.locator('section').evaluateAll(elements =>
            [...elements].sort((a, b) => a.getBoundingClientRect().top - b.getBoundingClientRect().top)
              .map(element => element.getAttribute('aria-label')));
          if (order.join('|') !== '选中|选币|下单|信号流|全市场星图|选中币图|爆仓热力|周期相位') {
            throw new Error(`Desk phone panel order differs: ${order.join('|')}`);
          }
          if (await desk.locator('button').evaluateAll(elements =>
            elements.some(element => element.offsetHeight < 44 || element.offsetWidth < 44))) {
            throw new Error('Desk touch targets must be at least 44px');
          }
        }
        const deskShot = `${screenshotDir}/desk-${width}.png`;
        await page.screenshot({ path: deskShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'desk', width, screenshot: deskShot });
        const selected = desk.getByRole('region', { name: '选中', exact: true });
        await desk.locator('.dn-legend').getByText('见顶形态(T1–T4)').waitFor();
        await desk.getByRole('region', { name: '选币', exact: true }).getByRole('button', { name: /BTW/ }).first().click();
        await selected.getByText('◆ 选中 · BTW', { exact: true }).waitFor();
        await selected.getByText('涨法 · 加仓拉升', { exact: true }).waitFor();
        if (await selected.locator('.dn-squeeze-chip, .dn-top-chip').count() !== 0) {
          throw new Error('S4 coin must render subtle label only, not a loud chip');
        }
        await desk.getByRole('region', { name: '信号流' }).getByRole('button', { name: /APE/ }).first().click();
        await selected.getByText('◆ 选中 · APE', { exact: true }).waitFor();
        await selected.getByText('爆空尖顶', { exact: true }).waitFor();
        if (await selected.locator('.dn-squeeze-chip').count() !== 0) {
          throw new Error('Top type chip must take precedence over squeeze chip');
        }
        const apeTitle = await selected.locator('.dn-top-chip').getAttribute('title');
        if (!apeTitle || !apeTitle.includes('涨法：逼空·火箭')) {
          throw new Error(`Expected prior rise type in top chip tooltip, got: ${apeTitle}`);
        }
        await desk.getByRole('region', { name: '信号流' }).getByRole('button', { name: /SAPIEN/ }).first().click();
        await selected.getByText('◆ 选中 · SAPIEN', { exact: true }).waitFor();
        await selected.getByText('高位平台(派发中)', { exact: true }).waitFor();
        if (await selected.locator('.dn-squeeze-chip').count() !== 0) {
          throw new Error('T3 platform chip must not stack with squeeze chip');
        }
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
          throw new Error('Desk horizontal overflow on top type coin');
        }
        await desk.getByRole('region', { name: '信号流' }).getByRole('button', { name: /MEME/ }).first().click();
        await selected.getByText('◆ 选中 · MEME', { exact: true }).waitFor();
        await selected.getByText(/逼空·慢\(BICO型\)/).waitFor();
        await desk.getByRole('region', { name: '信号流' }).getByRole('button', { name: /NES/ }).first().click();
        await selected.getByText('◆ 选中 · NES', { exact: true }).waitFor();
        await selected.getByText(/逼空·火箭/).waitFor();
        await selected.getByText(/爆空占优 · 涨 \+61% · 用时 3h/).waitFor();
        await desk.getByRole('region', { name: '信号流' }).getByRole('button', { name: /VANA/ }).first().click();
        await selected.getByText('◆ 选中 · VANA', { exact: true }).waitFor();
        await selected.getByText('已过顶 · 散户接盘 · 别碰', { exact: true }).waitFor();
        if (await selected.locator('.dn-fall-chip').count() !== 0) {
          throw new Error('Desk avoid warning must merge fall squeeze instead of stacking two boxes');
        }
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
          throw new Error('Desk horizontal overflow on avoid coin');
        }
        await desk.getByRole('region', { name: '信号流' }).getByRole('button', { name: /TRUTH/ }).first().click();
        await selected.getByText('◆ 选中 · TRUTH', { exact: true }).waitFor();
        await desk.getByRole('region', { name: '全市场星图' }).getByRole('button', { name: /^BARD$/ }).click();
        await selected.getByText('◆ 选中 · BARD', { exact: true }).waitFor();
        await selected.getByText(/负费率·散户偏多/).waitFor();
        await Promise.all([
          page.waitForResponse(response => response.url().endsWith('/BARD-USDT-SWAP?bar=4H')),
          desk.getByRole('button', { name: '4H', exact: true }).click(),
        ]);
        evidence.stage = 'desk-error';
        await page.reload({ waitUntil: 'domcontentloaded' });
        await desk.getByRole('alert').first().waitFor();

        evidence.stage = 'picks';
        await page.goto(origin + '/picks', { waitUntil: 'domcontentloaded' });
        const picksPage = page.locator('.picks-page.desk-neon');
        await picksPage.getByRole('heading', { name: '选币记录', level: 1, exact: true }).waitFor();
        await picksPage.getByText('上涨模型已停用 · 2026-12-17', { exact: true }).waitFor();
        await picksPage.getByText('收益为毛收益（不含手续费和资金费）；入场价 = 选出后下一分钟的最终收盘价。', { exact: true }).waitFor();
        await picksPage.getByText('数据不足', { exact: true }).first().waitFor();
        const liveSlotBoard = picksPage.getByRole('region', { name: '实时进场槽位', exact: true });
        await liveSlotBoard.getByText('◆ 进场槽位 · 多空共 8 个 · 空最多 4', { exact: true }).waitFor();
        await liveSlotBoard.getByText('多 2 · 空 1 / 8', { exact: true }).waitFor();
        await liveSlotBoard.getByText('T4 多头拥挤回落', { exact: true }).waitFor();
        await liveSlotBoard.getByText('特征', { exact: true }).first().waitFor();
        await liveSlotBoard.getByText('双确认', { exact: true }).waitFor();
        await liveSlotBoard.getByText('案例支持', { exact: true }).waitFor();
        if (await liveSlotBoard.locator('.pk-sb-cell').count() !== 8) {
          throw new Error('Picks unified slot board must render exactly 8 cells');
        }
        const jevBoard = picksPage.getByRole('region', { name: 'Jev 影子计分板', exact: true });
        await jevBoard.getByText('◆ Jev v3 影子计分板 · 多空分列', { exact: true }).waitFor();
        await jevBoard.getByText('T4 双确认', { exact: true }).waitFor();
        const jevLongBoard = jevBoard.getByRole('article', { name: 'Jev v3 多头计分板', exact: true });
        await jevLongBoard.getByText('n=4 · 3 天', { exact: true }).waitFor();
        await jevLongBoard.getByText('去重前 38', { exact: true }).waitFor();
        await jevBoard.getByText('样本不足', { exact: true }).first().waitFor();
        const slotJournal = picksPage.getByRole('region', { name: '做多槽位日志', exact: true });
        await slotJournal.getByText('X2 实盘口径（部署后前瞻）', { exact: true }).waitFor();
        await slotJournal.getByText('同小时山寨基准（−10%止损/48h，无见顶离场）', { exact: true }).waitFor();
        await slotJournal.getByText('样本不足', { exact: true }).first().waitFor();
        await slotJournal.getByText(/复查 2027-01-25/).waitFor();
        await slotJournal.getByText('既有 24h / TP10·SL5 口径', { exact: true }).waitFor();
        const paperShort = picksPage.getByRole('region', { name: '纸面做空观察', exact: true });
        await paperShort.getByText('T4 多头拥挤 (主)', { exact: true }).waitFor();
        await paperShort.getByText('T2 空头拥挤 (对照 · E1a)', { exact: true }).waitFor();
        await paperShort.getByText('T2 空头拥挤 (对照 · E1b)', { exact: true }).waitFor();
        await paperShort.getByText('样本不足', { exact: true }).first().waitFor();
        await paperShort.getByText(/复查 2027-01-25/).waitFor();
        const caseSignals = picksPage.getByRole('region', { name: '案例相似（影子）', exact: true });
        await caseSignals.getByText('做多 · X2 口径', { exact: true }).waitFor();
        await caseSignals.getByText('做空 · E1a 口径', { exact: true }).waitFor();
        await caseSignals.getByText('实盘前瞻 (1m_live)', { exact: true }).first().waitFor();
        await caseSignals.getByText('历史回填 (hourly_backfill)', { exact: true }).first().waitFor();
        await caseSignals.getByText('样本不足', { exact: true }).first().waitFor();
        await caseSignals.getByText(/复查 2027-01-25/).waitFor();
        await paint(page);
        if (await page.getByRole('heading', { level: 1 }).count() !== 1) throw new Error('Duplicate picks heading');
        if (await picksPage.locator('[class^="ant-"], [class*=" ant-"]').count()) throw new Error('Ant Design markup on picks page');
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Picks horizontal overflow');
        if (width === 390) {
          if (await picksPage.locator('.pk-card').count() < 1) throw new Error('Phone picks should render cards');
          if (await picksPage.locator('.pk-table').count() !== 0) throw new Error('Phone picks should hide the table');
        } else if (await picksPage.locator('.pk-table').count() !== 1) {
          throw new Error('Desktop picks should render the table');
        }
        const picksShot = `${screenshotDir}/picks-${width}.png`;
        await page.screenshot({ path: picksShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'picks', width, screenshot: picksShot });
        await Promise.all([
          page.waitForResponse(response => response.url().includes('/api/picks/history') && response.url().includes('days=7')),
          picksPage.getByRole('radio', { name: '7 天', exact: true }).click(),
        ]);
        await Promise.all([
          page.waitForResponse(response => response.url().includes('/api/picks/history') && response.url().includes('track=s1-slow')),
          picksPage.getByRole('radio', { name: '假设 · 慢逼空(BICO型) · 已停用 · 2026-12-18', exact: true }).click(),
        ]);
        await page.waitForURL(url => url.searchParams.get('track') === 's1-slow');
        await picksPage.getByText('已停用 · 2026-12-18（已由统一 8 槽位 / 纸面做空 / 案例相似替代）；保留历史记录供查看', { exact: true }).waitFor();
        await picksPage.getByText('假设', { exact: true }).first().waitFor();
        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Picks s1-slow horizontal overflow');
        const picksS1Shot = `${screenshotDir}/picks-s1-${width}.png`;
        await page.screenshot({ path: picksS1Shot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'picks', width, scenario: 's1-slow', screenshot: picksS1Shot });
        await Promise.all([
          page.waitForResponse(response => response.url().includes('/api/picks/history') && response.url().includes('track=s3-retail-long')),
          picksPage.getByRole('radio', { name: '假设 · 负费率对照（非散户逼空） · 已停用 · 2026-12-18', exact: true }).click(),
        ]);
        await page.waitForURL(url => url.searchParams.get('track') === 's3-retail-long');
        await picksPage.getByText('负费率对照', { exact: true }).waitFor();
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Picks s3 horizontal overflow');
        await Promise.all([
          page.waitForResponse(response => response.url().includes('/api/picks/history') && response.url().includes('track=h2-squeeze')),
          picksPage.getByRole('radio', { name: '假设 · 逼空 · 已停用（并入 S1/S3）', exact: true }).click(),
        ]);
        await page.waitForURL(url => url.searchParams.get('track') === 'h2-squeeze');
        await picksPage.getByText('已停用（并入 S1/S3），12-16 停用；保留已有记录供对比', { exact: true }).waitFor();
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Picks stopped h2 horizontal overflow');
        if (width === 1440) {
          for (const removedRoute of ['/rankings', '/screener', '/opportunities', '/opportunity-model']) {
            evidence.stage = `desk-redirect-${removedRoute.slice(1)}`;
            await page.goto(origin + removedRoute, { waitUntil: 'domcontentloaded' });
            await page.waitForURL(origin + '/desk');
            await page.locator('.desk-page.desk-neon').getByRole('heading', { name: '交易台', level: 1, exact: true }).waitFor();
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
        await page.getByRole('heading', { name: '60 天阶段', exact: true }).waitFor();
        await paint(page);
        const screenshot = `${screenshotDir}/market-${width}.png`;
        await page.screenshot({ path: screenshot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'market', width, actual: new URL(page.url()).pathname, screenshot });
        if (width === 1440 || width === 390) {
          evidence.stage = 'market-phase';
          await page.goto(origin + '/markets/BICO-USDT-SWAP', { waitUntil: 'domcontentloaded' });
          await page.getByRole('heading', { name: '60 天阶段', exact: true }).waitFor();
          const cells = page.locator('.phase-strip li');
          await cells.last().waitFor();
          const today = cells.last();
          if (await cells.count() !== 60 || !(await today.getAttribute('title'))?.includes('实时') ||
              await today.getAttribute('data-phase') !== 'range' ||
              !(await today.evaluate(el => getComputedStyle(el).backgroundImage)).includes('repeating-linear-gradient')) {
            throw new Error('Market phase strip requires 60 labelled days');
          }
          if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Market phase overflow');
          const phaseShot = `${screenshotDir}/market-phase-${width}.png`;
          await paint(page);
          await page.screenshot({ path: phaseShot, fullPage: true, animations: 'disabled' });
          manifest.push({ page: 'market', width, scenario: 'phase', screenshot: phaseShot });
          await page.clock.setFixedTime(new Date(profile.now));
        }
        evidence.stage = 'market-reference';
        await page.goto(origin + '/markets/BTC-USDT-SWAP?scenario=reference', {waitUntil:'domcontentloaded'});
        await page.getByText('参考币：用作大盘背景，不采集逐笔成交（成交量、CVD、买卖比为空）',{exact:true}).waitFor();
        await paint(page);
        if(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth))throw new Error('Reference market overflow');
        const referenceScreenshot=`${screenshotDir}/market-reference-${width}.png`;
        await page.screenshot({path:referenceScreenshot,fullPage:true,animations:'disabled'});
        manifest.push({page:'market',width,scenario:'reference',screenshot:referenceScreenshot});
      } else {
        manifest.push({ page: 'market', width, applicable: false, reason: 'Market route absent from checkout' });
      }
      if (hasStatus) {
        evidence.stage = 'status';
        // Keep the design snapshot clock and auth expiry consistent. The other
        // pages retain their original November 9 fixture clock.
        await page.clock.setFixedTime(new Date(pipelineFixture.time));
        await page.goto(origin + '/status', { waitUntil: 'domcontentloaded' });
        await page.getByRole('heading', { name: '系统状态', exact: true }).waitFor();
        await page.locator('.st-verdict').getByText('注意', { exact: true }).waitFor();
        await page.locator('.st-kpi').first().waitFor();
        await paint(page);
        const collectionPanel = page.getByRole('region', { name: '采集范围' });
        const btcMode = collectionPanel.getByRole('listitem').filter({
          has: page.locator('.cm-symbol').filter({ hasText: 'BTC-USDT-SWAP' }),
        });
        await btcMode.getByText('参考模式', { exact: true }).waitFor();
        await btcMode.getByRole('button', { name: '恢复采集成交 BTC-USDT-SWAP', exact: true }).waitFor();
        const screenshot = `${screenshotDir}/status-${width}.png`;
        await page.screenshot({ path: screenshot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'status', width, scenario: 'design', actual: new URL(page.url()).pathname, screenshot });
        // Source names must remain single-line without page overflow at all tiers.
        const sourceLayout = await page.locator('.st-source-name>small').evaluateAll(labels => labels.every(label => {
          const style = getComputedStyle(label);
          return style.display === 'none' || (style.whiteSpace === 'nowrap' && !!label.title);
        }));
        if (!sourceLayout || await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Status source layout overflow');
        evidence.stage = 'status-separate-books';
        await page.goto(origin + '/status?scenario=separate-books', { waitUntil: 'domcontentloaded' });
        if (width < 700) await page.locator('details.st-collector').evaluate(element => { element.open = true; });
        await page.locator('.st-collector').getByRole('heading', { name: '盘口 REST（独立进程）' }).waitFor();
        await paint(page);
        const booksScreenshot = `${screenshotDir}/status-separate-books-${width}.png`;
        await page.screenshot({ path: booksScreenshot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'status', width, scenario: 'separate-books', screenshot: booksScreenshot });
        evidence.stage = 'status-separate-trades';
        await page.goto(origin + '/status?scenario=separate-trades', { waitUntil: 'domcontentloaded' });
        if (width < 700) await page.locator('details.st-collector').evaluate(element => { element.open = true; });
        const tradeShards = page.getByRole('region', { name: '成交分片（独立进程）' });
        await tradeShards.locator('.st-bad').filter({ hasText: '121s' }).waitFor();
        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Trade shard layout overflow');
        const tradesScreenshot = `${screenshotDir}/status-separate-trades-${width}.png`;
        await page.screenshot({ path: tradesScreenshot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'status', width, scenario: 'separate-trades', screenshot: tradesScreenshot });
        evidence.stage = 'status-partial';
        await page.goto(origin + '/status?scenario=partial', { waitUntil: 'domcontentloaded' });
        await page.locator('.st-heat-cell.st-cell-unknown').filter({ hasText: '—' }).first().waitFor();
        await paint(page);
        const partialScreenshot = `${screenshotDir}/status-partial-${width}.png`;
        await page.screenshot({ path: partialScreenshot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'status', width, scenario: 'partial', screenshot: partialScreenshot });
        evidence.stage = 'status-unavailable';
        await page.goto(origin + '/status?scenario=unavailable', { waitUntil: 'domcontentloaded' });
        await page.getByText('24 小时统计暂不可用（统计超时）', { exact: true }).waitFor();
        if (width < 700) await page.locator('details.st-collector').evaluate(element => { element.open = true; });
        await page.locator('.st-collector').getByText('采集器无心跳', { exact: true }).waitFor();
        await paint(page);
        const unavailableScreenshot = `${screenshotDir}/status-unavailable-${width}.png`;
        await page.screenshot({ path: unavailableScreenshot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'status', width, scenario: 'unavailable', actual: new URL(page.url()).pathname, screenshot: unavailableScreenshot });
      } else {
        manifest.push({ page: 'status', width, applicable: false, reason: 'Status route absent from checkout' });
      }
      if (hasQuality) {
        evidence.stage = 'quality';
        await page.clock.setFixedTime(new Date(qualityFixture.time));
        await page.goto(origin + '/quality', { waitUntil: 'domcontentloaded' });
        await page.getByRole('heading', { name: '数据质量', exact: true }).waitFor();
        await page.locator('[data-check="missing_candles"]').getByText('发现 120', { exact: true }).waitFor();
        await page.locator('.q-silence').waitFor();
        await page.locator('.q-log-row').first().waitFor();
        await paint(page);
        const screenshot = `${screenshotDir}/quality-${width}.png`;
        await page.screenshot({ path: screenshot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'quality', width, scenario: 'design', screenshot });
        evidence.stage = 'quality-expanded';
        await page.getByRole('button', { name: '展开详情 quality-snapshot-5', exact: true }).click();
        await page.locator('.q-log-expanded').getByText('数量', { exact: true }).waitFor();
        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Quality expanded detail layout overflow');
        const expandedScreenshot = `${screenshotDir}/quality-expanded-${width}.png`;
        await page.screenshot({ path: expandedScreenshot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'quality', width, scenario: 'expanded', screenshot: expandedScreenshot });
        evidence.stage = 'quality-empty';
        await page.goto(origin + '/quality?scenario=empty', { waitUntil: 'domcontentloaded' });
        await page.locator('.q-panel').getByText('部署或 Redis 重启后尚无检查记录，下次检查在 :00/:15/:30/:45', { exact: true }).waitFor();
        await page.getByText('采集事件统计暂不可用（统计超时）', { exact: true }).waitFor();
        await paint(page);
        const emptyScreenshot = `${screenshotDir}/quality-empty-${width}.png`;
        await page.screenshot({ path: emptyScreenshot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'quality', width, scenario: 'empty', screenshot: emptyScreenshot });
      }

      if (width === 1440 || width === 390) {
        await page.clock.setFixedTime(new Date(profile.now));
        for (const [scenario, path, ready] of [
          ['list', '/library', width === 390 ? '.cycle-card' : '.cycle-table-wrap tbody tr'],
          ['detail', '/library/cycles/1', '.cycle-chart-plot svg'],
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
            const price = page.locator('.cycle-chart-price .cycle-chart-plot');
            const volume = page.locator('.cycle-chart-plot').nth(1);
            if ((await price.boundingBox()).height <= 2 * (await volume.boundingBox()).height) {
              throw new Error('Price panel must be the tallest');
            }
            await price.getByText('见顶', { exact: true }).waitFor();
            const phaseTable = page.getByRole('table', { name: '阶段数据' });
            if (await phaseTable.locator('tbody tr').count() !== 5) throw new Error('Expected five phase rows');
            await page.getByRole('heading', { name: 'AI 分析' }).waitFor();
            const plot = page.locator(ready).first();
            await plot.hover({ position: { x: Math.floor((await plot.boundingBox()).width * .65), y: 24 } });
            await page.getByRole('tooltip').getByText('大户持仓比').waitFor();
            if (await page.locator('.cycle-crosshair').count() !== 6) throw new Error('Directional crosshair is out of sync');
            await page.mouse.move(0, 0);
          }
          if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
            throw new Error('Directional cycle page horizontal overflow');
          }
          const screenshot = `${screenshotDir}/directional-cycles-${scenario}-${width}.png`;
          await page.screenshot({ path: screenshot, fullPage: true, animations: 'disabled' });
          manifest.push({ page: 'directional-cycles', width, scenario, screenshot });
        }
        evidence.stage = 'legacy-analysis-redirects';
        for (const [path, target] of [
          ['/feature-analysis?symbol=BLUR-USDT-SWAP&time=2026-11-19T07%3A45%3A00Z', '/markets/BLUR-USDT-SWAP'],
          ['/feature-analysis?symbol=..%2Faccount', '/markets/BTC-USDT-SWAP'],
        ]) {
          await page.goto(origin + path, { waitUntil: 'domcontentloaded' });
          await page.waitForURL(origin + target);
        }
        evidence.stage = 'library-redirects';
        for (const [path, target] of [
          ['/movers', '/library?tab=open'],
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
        await firstOpen.getByText('S1 慢逼空', { exact: true }).waitFor();
        await firstOpen.getByText('T3 平台破位', { exact: true }).waitFor();
        await firstOpen.getByText('见顶观察', { exact: true }).waitFor();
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

        evidence.stage = 'directional-cycles-rules';
        await page.goto(origin + '/library?tab=rules', { waitUntil: 'domcontentloaded' });
        await page.locator('.cycle-rule-card').first().waitFor();
        await paint(page);
        await page.getByText('规则均处于前瞻验证期，模拟自动下单已关闭', { exact: true }).waitFor();
        await page.getByRole('heading', { name: '涨法 · S1–S5' }).waitFor();
        await page.getByRole('heading', { name: '见顶 · T1–T5' }).waitFor();
        await page.getByRole('heading', { name: '下跌 · F1–F5' }).waitFor();
        if (await page.locator('.cycle-rule-card').count() !== 15) {
          throw new Error('Expected 15 rule cards on /library?tab=rules');
        }
        await page.locator('.cycle-rule-card').first().getByText('事后归类 · 仅看结构，非下单依据', { exact: true }).waitFor();
        await page.locator('.cycle-rule-card').first().getByText('前瞻实测 · 2026-12-16 起', { exact: true }).waitFor();
        const s1Link = await page.locator('.cycle-rule-card').first().locator('a.cycle-rule-filter-link').getAttribute('href');
        if (s1Link !== '/library?rise_type=s1_slow') {
          throw new Error(`Expected S1 rule link to /library?rise_type=s1_slow, got ${s1Link}`);
        }
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) {
          throw new Error('Rules tab horizontal overflow');
        }
        const rulesShot = `${screenshotDir}/directional-cycles-rules-${width}.png`;
        await page.screenshot({ path: rulesShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'directional-cycles', width, scenario: 'rules', screenshot: rulesShot });
      }
      if (width === 1440 || width === 390) {
        await page.clock.setFixedTime(new Date(profile.now));
        evidence.stage = 'account';
        await page.goto(origin + '/account', { waitUntil: 'domcontentloaded' });
        await page.getByRole('heading', { name: '账户', exact: true }).waitFor();
        await page.getByText('24,872.36', { exact: true }).waitFor();
        const demoBot = page.getByRole('region', { name: '模拟盘自动下单', exact: true });
        await demoBot.getByText('模拟盘联调（策略未验证）', { exact: true }).waitFor();
        await demoBot.getByText('多：止损 −10% + 见顶离场 + 48h；空：止损 min(参考高点, +20%) + 48h；无止盈', { exact: true }).waitFor();
        await demoBot.getByRole('radio', { name: '规则前 2（默认）', exact: true }).waitFor();
        await demoBot.getByRole('radio', { name: 'Jev', exact: true }).waitFor();
        await page.getByText('持仓中', { exact: true }).waitFor();
        await page.getByText('已暂停：等待新的信号来源', { exact: true }).waitFor();
        if (!await page.getByRole('switch', { name: '自动交易' }).isDisabled()) throw new Error('Demo bot switch must be disabled');
        await page.getByText('模拟盘价格异常', { exact: true }).waitFor();
        await page.getByText('止损 −5.3%', { exact: true }).waitFor();
        await page.getByText('全部信号·真实行情', { exact: true }).waitFor();
        const skipped = page.getByText('未下单的信号 (1)', { exact: true });
        await skipped.click();
        await page.getByText('已有持仓', { exact: true }).waitFor();
        await page.getByText('到期 +1.2%', { exact: true }).waitFor();
        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Account horizontal overflow');
        if (width === 390) {
          if (await page.locator('.account-card').count() !== 11 || await page.locator('.account-table').count() !== 0) throw new Error('Phone account should show eleven cards');
        } else if (await page.locator('.account-table').count() !== 5) throw new Error('Desktop account should show five tables');
        const accountShot = `${screenshotDir}/account-${width}.png`;
        await page.screenshot({ path: accountShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'account', width, scenario: 'demo', screenshot: accountShot });

        evidence.stage = 'account-live';
        await page.getByRole('radiogroup', { name: '交易环境' }).getByText('实盘', { exact: true }).click();
        await page.waitForURL(url => url.searchParams.get('env') === 'live');
        await page.getByText('12,345.67', { exact: true }).waitFor();
        const coverage = page.getByText('可交易合约 285 / 287，缺 2 个', { exact: true });
        await coverage.click();
        await page.getByText('ADA', { exact: true }).waitFor();
        const liveOrders = page.getByRole('region', { name: '挂单', exact: true });
        await liveOrders.getByRole('button', { name: '改单' }).waitFor();
        await liveOrders.getByRole('button', { name: '撤单' }).waitFor();
        const livePositions = page.getByRole('region', { name: '持仓', exact: true });
        await livePositions.getByText('全仓，请在 OKX 操作').waitFor();
        await livePositions.getByRole('button', { name: '平仓' }).waitFor();
        await page.getByRole('region', { name: '止盈止损单' }).getByText('158.4').waitFor();
        await page.getByRole('region', { name: '操作记录' }).getByText('结果未确认，请在 OKX 核对').waitFor();
        if (await page.getByRole('region', { name: '自动交易记录' }).count()) throw new Error('Live account shows demo trade history');
        const liveAuto = page.getByRole('region', { name: '实盘自动下单', exact: true });
        await liveAuto.getByText('前瞻样本不足（2027-01-25 复查），开启即用真实资金', { exact: true }).waitFor();
        await liveAuto.getByText('未开启', { exact: true }).waitFor();
        await liveAuto.getByRole('button', { name: '停止自动交易', exact: true }).waitFor();
        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Live account horizontal overflow');
        const liveShot = `${screenshotDir}/account-live-${width}.png`;
        await page.screenshot({ path: liveShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'account', width, scenario: 'live', screenshot: liveShot });

        evidence.stage = 'account-live-order';
        await page.getByRole('region', { name: '手动交易' }).getByRole('button', { name: '下单', exact: true }).click();
        const dialog = page.getByRole('dialog', { name: '下单' });
        await dialog.getByLabel('合约搜索').fill('SOL');
        await dialog.getByRole('button', { name: '查找合约' }).click();
        await dialog.getByText(/最新价 168.8/).waitFor();
        await dialog.getByLabel('金额 USDT').fill('17');
        await paint(page);
        if (await dialog.evaluate(node => node.scrollWidth > node.clientWidth)) throw new Error('Manual order dialog horizontal overflow');
        const orderShot = `${screenshotDir}/account-live-order-${width}.png`;
        await page.screenshot({ path: orderShot, animations: 'disabled' });
        manifest.push({ page: 'account', width, scenario: 'live-order', screenshot: orderShot });
        await dialog.getByRole('button', { name: '预览下单' }).click();
        await dialog.getByRole('button', { name: '确认实盘下单' }).waitFor();
        await dialog.getByText('实盘 · 真实资金', { exact: true }).waitFor();
        await dialog.getByText(/止损时约亏/).waitFor();
        await paint(page);
        const confirmShot = `${screenshotDir}/account-live-confirm-${width}.png`;
        await page.screenshot({ path: confirmShot, animations: 'disabled' });
        manifest.push({ page: 'account', width, scenario: 'live-confirm', screenshot: confirmShot });

      }
      if (width === 1440) {
        evidence.stage = 'account-empty';
        await page.goto(origin + '/account', { waitUntil: 'domcontentloaded' });
        const settingsLink = page.getByRole('link', { name: '设置 › 交易所' });
        await settingsLink.waitFor();
        await paint(page);
        const emptyShot = `${screenshotDir}/account-empty-1440.png`;
        await page.screenshot({ path: emptyShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'account', width, scenario: 'empty', screenshot: emptyShot });

        evidence.stage = 'settings-exchanges';
        await settingsLink.click();
      } else if (width === 390) {
        evidence.stage = 'settings-exchanges';
        await page.goto(origin + '/settings#exchanges', { waitUntil: 'domcontentloaded' });
      }
      if (width === 1440 || width === 390) {
        const exchanges = page.getByRole('region', { name: '交易所', exact: true });
        await exchanges.getByRole('region', { name: 'OKX' }).getByText(/未绑定 IP/).waitFor();
        await exchanges.getByRole('switch', { name: '自动交易', checked: false }).waitFor();
        const liveSlot = exchanges.getByRole('region', { name: '实盘' });
        await liveSlot.getByText('••••8d3b', { exact: true }).waitFor();
        await liveSlot.getByText('交易权限仅用于你确认的手动操作', { exact: true }).waitFor();
        for (const name of ['Binance', 'Bybit', 'Bitget']) {
          await exchanges.getByRole('region', { name }).getByText('暂未支持').waitFor();
        }
        await paint(page);
        if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error('Exchange settings horizontal overflow');
        const settingsShot = `${screenshotDir}/settings-exchanges-${width}.png`;
        await page.screenshot({ path: settingsShot, fullPage: true, animations: 'disabled' });
        manifest.push({ page: 'settings', width, scenario: 'exchanges', screenshot: settingsShot });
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
        // Independent attempts: a failed PNG must not discard HTML or logs.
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
  if (failures.length) throw new Error(`${failures.length} screenshot width(s) failed; inspect failure-*.png/html/json`);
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
