// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { URL as NodeURL } from 'node:url';
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import type {
  LiveAutoClosedTrade,
  LiveAutoPerformance,
  LiveAutoPosition,
  LiveAutoStatusResponse,
  PickSlotsResponse,
} from '../types';
import { authHttp } from '../auth';
import { http } from '../api';
import { m2Http } from '../m2';
import { LIVE_AUTO_ENDPOINT } from '../components/LiveAutoCard';
import type { OpenCycle } from '../signal/directionalCycles';
import type { PipelineStatus } from '../signal/pipeline';
import {
  BINANCE_INTEGRITY_STALE_MS,
  binanceChecks,
  binanceFailureSeverity,
  checks,
  checksForVenue,
  checkTitle,
  detail,
  integritySourceGapCount,
  logIssueName,
  summarizeBinanceIntegrity,
  type IntegrityRun,
  type QualityOverview,
} from '../signal/quality';
import Desk from './Desk';
import { combineHealthVerdicts } from './DeskSystemHealth';
import type { ChartData, DeskData } from './deskData';
import { LIVE_AUTO_REFETCH_MS } from './orderProgress';

const nowIso = '2026-12-15T14:35:12Z';

const deskFixture: DeskData = {
  generated_at: nowIso,
  market_minute_at: '2026-12-15T14:34:00Z',
  slow_cached_at: '2026-12-15T14:34:50Z',
  header: {
    contracts: 5,
    latest_final_minute: '2026-12-15T14:32:31Z',
    open_up_cycles: 71,
    squeeze_count: 1,
    fall_squeeze_count: 2,
    avoid_count: 1,
    lit_count: 1,
    top_watch_24h_count: 2,
    bot_enabled: false,
    bot_paused: true,
    bot_state: 'paused' as const,
    bot_directions: null,
    bot_disarm_reason: null,
    pipeline: { time: nowIso, latest_final_minute: '2026-12-15T14:32:31Z' },
  },
  default_symbol: 'EDEN-USDT-SWAP',
  stars: [
    {
      symbol: 'EDEN-USDT-SWAP', live_phase: 'pullback', color_band: 'lit', vol_x: 12.4, rank: 2,
      price: 0.09524, change_24h: 0.42, cycle_rise: 1.85, oi_coins_multiple: 2.6,
      ls: 1.08, tp: 0.88, funding: -0.0005, oi: 4_200_000, oi_coins: 44_099_118,
      squeeze_funding_bps: null, top_watch_at: null, is_lit: true, has_open_cycle: true,
    },
    {
      symbol: 'MEME-USDT-SWAP', live_phase: 'rally', color_band: 'squeeze', vol_x: 24.0, rank: null,
      price: 0.00037, change_24h: 0.188, cycle_rise: 0.188, drawdown_from_high: -0.04, oi_coins_multiple: 2.04,
      ls: 1.37, tp: 0.92, funding: -0.0025, oi: 1_500_000, oi_coins: 4_054_054_054,
      squeeze_kind: 'pump', squeeze_type: 's1_slow',
      squeeze_metrics: {
        hours_up: 14, rise_pct: 68, oi_chg_pct: 104, pump_funding_bps: -41,
        ls_start: 1.15, ls_min: 0.78, ls_now: 0.85,
        short_liq_usd: 185000, long_liq_usd: 42000, liq_dom: true,
      },
      squeeze_funding_bps: -41, pump_funding_bps: -41, fall_funding_bps: null,
      top_watch_at: '2026-12-15T02:01:00Z', is_lit: false, is_past_top: false, has_open_cycle: true,
    },
    {
      symbol: 'ROCKET-USDT-SWAP', live_phase: 'rally', color_band: 'squeeze_rocket', vol_x: 19.0, rank: null,
      price: 0.55, change_24h: 0.61, cycle_rise: 0.61, drawdown_from_high: -0.02, oi_coins_multiple: 1.04,
      ls: 0.95, tp: 1.05, funding: 0.0001, oi: 1_100_000, oi_coins: 2_000_000,
      squeeze_kind: 'pump', squeeze_type: 's2_rocket',
      squeeze_metrics: {
        hours_up: 3, rise_pct: 61, oi_chg_pct: 4, pump_funding_bps: 1.0,
        ls_start: 1.3, ls_min: 0.92, ls_now: 0.95,
        short_liq_usd: 95000, long_liq_usd: 12000, liq_dom: true,
      },
      squeeze_funding_bps: 1.0, pump_funding_bps: 1.0, fall_funding_bps: null,
      top_watch_at: null, is_lit: false, is_past_top: false, has_open_cycle: true,
    },
    {
      symbol: 'RETAIL-USDT-SWAP', live_phase: 'rally', color_band: 'squeeze_s3', vol_x: 11.0, rank: null,
      price: 0.22, change_24h: 0.28, cycle_rise: 0.38, drawdown_from_high: -0.05, oi_coins_multiple: 1.4,
      ls: 1.35, tp: 0.9, funding: -0.0018, oi: 800_000, oi_coins: 3_636_363,
      squeeze_kind: 'pump', squeeze_type: 's3_retail_long',
      squeeze_metrics: {
        hours_up: 20, rise_pct: 38, oi_chg_pct: 40, pump_funding_bps: -18,
        ls_start: 1.4, ls_min: 1.18, ls_now: 1.35,
        short_liq_usd: 30000, long_liq_usd: 28000, liq_dom: true,
      },
      squeeze_funding_bps: -18, pump_funding_bps: -18, fall_funding_bps: null,
      top_watch_at: null, is_lit: false, is_past_top: false, has_open_cycle: true,
    },
    {
      symbol: 'FALL-USDT-SWAP', live_phase: 'decline', color_band: 'squeeze_fall', vol_x: 9.0, rank: null,
      price: 0.0661, change_24h: -0.35, cycle_rise: 0.87, drawdown_from_high: -0.68, oi_coins_multiple: 1.8,
      ls: 1.12, tp: 0.78, funding: -0.0008, oi: 900_000, oi_coins: 13_615_733,
      squeeze_kind: 'fall', squeeze_funding_bps: -52.5, pump_funding_bps: -3.2, fall_funding_bps: -52.5,
      top_watch_at: null, is_lit: false, is_past_top: true, hint_avoid: false, has_open_cycle: true,
    },
    {
      symbol: 'AVOID-USDT-SWAP', live_phase: 'decline', color_band: 'avoid', vol_x: 7.5, rank: null,
      price: 0.125, change_24h: -0.22, cycle_rise: 0.75, drawdown_from_high: -0.52, oi_coins_multiple: 1.4,
      ls: 1.55, tp: 0.72, funding: -0.0018, oi: 700_000, oi_coins: 5_600_000,
      squeeze_kind: 'fall', squeeze_funding_bps: -34.0, pump_funding_bps: -2.0, fall_funding_bps: -34.0,
      top_watch_at: null, is_lit: false, is_past_top: true, hint_avoid: true, has_open_cycle: true,
    },
    {
      symbol: 'OTHER-USDT-SWAP', live_phase: 'ended', color_band: 'other', vol_x: null, rank: null,
      price: 1.2, change_24h: -0.02, cycle_rise: null, oi_coins_multiple: null,
      ls: 0.95, tp: 1.01, funding: 0.0001, oi: 500_000, oi_coins: 416_666,
      squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: false,
    },
  ],
  extra_coins: {
    'EXTRA-USDT-SWAP': {
      symbol: 'EXTRA-USDT-SWAP', live_phase: 'unknown', color_band: 'other', vol_x: null, rank: null,
      price: 2.5, change_24h: -0.08, cycle_rise: null, oi_coins_multiple: null,
      ls: 1.1, tp: 1.0, funding: 0.0001, oi: 100_000, oi_coins: 40_000,
      squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: false,
    },
  },
  feed: [
    { id: 'f1', time: '2026-12-15T14:31:00Z', symbol: 'MEME-USDT-SWAP', kind: 'liq_burst', fact: '空单 $2.1k · 1 分钟内' },
    { id: 'f2', time: '2026-12-15T13:30:00Z', symbol: 'MEME-USDT-SWAP', kind: 'squeeze_on', fact: '资金费 −0.41% · 散户 1.37' },
    { id: 'f2b', time: '2026-12-15T13:00:00Z', symbol: 'FALL-USDT-SWAP', kind: 'fall_on', fact: '高点后资金费 −0.53% · 散户 1.84' },
    { id: 'f3', time: '2026-12-15T12:10:00Z', symbol: 'EXTRA-USDT-SWAP', kind: 'rocket_blocked', fact: '涨幅 +75% · 逼空中拦截' },
    { id: 'f4', time: '2026-12-15T09:59:00Z', symbol: 'EDEN-USDT-SWAP', kind: 'lit', fact: '散户 0.20→1.08 · 大户 1.89→0.88' },
  ],
  heat_mode: 'squeeze',
  heat_end: '2026-12-15T14:32:00Z',
  heat: [
    { symbol: 'MEME-USDT-SWAP', cells: Array.from({ length: 30 }, (_, i) => (i === 20 ? 2108 : 0)), total: 2108 },
  ],
  paper: {
    top_watch: {
      window_days: 30, n: 5, settled: 4, win: 3, lose: 1, neither: 0, mean_short_return_24h: 0.125,
    },
    rocket: {
      window_days: 60, n: 2, settled: 1, blocked_n: 3,
      mean_x1: 0.14, mean_x2: 0.09, mean_rand_x1: 0.01, mean_rand_x2: -0.02, win_share_x1: 1.0,
    },
  },
};

const makeChart = (symbol: string, bar: '1H' | '4H' | '1D' = '1H'): ChartData => ({
  symbol,
  bar,
  watch_line: symbol === 'EDEN-USDT-SWAP' ? 0.06 : null,
  buckets: [
    { time: '2026-12-15T12:00:00Z', open: 10, high: 12, low: 9, close: 11, oi: 1100, oi_coins: 100, funding: -0.001 },
    { time: '2026-12-15T13:00:00Z', open: 11, high: 14, low: 10, close: 13, oi: 2600, oi_coins: 200, funding: -0.0025 },
  ],
  phase_portrait: symbol === 'EXTRA-USDT-SWAP' ? null : {
    cycle_id: 1,
    status: 'open',
    start_at: '2026-12-15T10:00:00Z',
    trigger_at: '2026-12-15T11:00:00Z',
    top_at: '2026-12-15T12:00:00Z',
    points: [
      { hour: '2026-12-15T10:00:00Z', close: 10, oi_coins: 100, segment: 'pre' },
      { hour: '2026-12-15T11:00:00Z', close: 13, oi_coins: 180, segment: 'rise' },
      { hour: '2026-12-15T13:00:00Z', close: 12, oi_coins: 190, segment: 'after_top' },
    ],
  },
});

const baseScoreboard = {
  n: 12,
  tp10: 5,
  hit_rate: 5 / 12,
  avg_ret_24h: 0.031,
  bracket_avg_ret: 0.018,
  signal_exit_avg_ret: 0.029,
  signal_exit_win_rate: 0.58,
  signal_exit_count: 4,
  uncapped_avg_ret: 0.042,
  gate_hit_rate: 0.38,
  gate_min_n: 30,
  gate_passed: false,
  random_n: 12,
  random_hit_rate: 4 / 12,
  random_avg_ret_24h: 0.009,
  rule_top2_n: 12,
  rule_top2_hit_rate: 4 / 12,
  rule_top2_avg_ret_24h: 0.016,
};

const makeSlotsFixture = (): PickSlotsResponse => {
  const now = Date.now();
  const extraTail = Array.from({ length: 12 }, (_, idx) => {
    const rank = idx + 4;
    return {
      slot_index: rank,
      symbol: `POOL${rank}-USDT-SWAP`,
      direction: 'long' as const,
      source: 'feature' as const,
      rule_tier: 2,
      rule_sources: ['s4_build'],
      rule_tags: ['S4 加仓拉升·未拥挤'],
      strength: Math.max(0.1, 0.4 - idx * 0.02),
      badge: null,
      sample_n: 36,
      entered_at: new Date(now - (25 + idx * 5) * 60_000).toISOString(),
      price_at_enter: 1.0,
      current_price: 1.02,
      ret_since_entry: 0.02,
      jev_visible: rank <= 12,
      jev_chosen: false,
      jev_prob: null,
      jev_tp_prob: null,
    };
  });
  return {
    generated_at: new Date(now).toISOString(),
    updated_at: new Date(now - 30_000).toISOString(),
    max_slots: null,
    max_short: null,
    jev_pool_cap: 12,
    total_candidates: 15,
    sample_n: { long: 14, short: 0 },
    jev: {
      configured: true,
      status: 'ok',
      decided_at: new Date(now - 120_000).toISOString(),
      model_id: 'jev-latest',
      picks: [
        {
          symbol: 'MEME-USDT-SWAP',
          direction: 'long',
          key: 'MEME-USDT-SWAP',
          prob: 0.48,
          tp_prob: 0.48,
          confidence: 0.7,
        },
      ],
      scoreboard: baseScoreboard,
    },
    slots: [
      {
        slot_index: 1,
        symbol: 'MEME-USDT-SWAP',
        direction: 'long',
        source: 'feature',
        rule_tier: 1,
        rule_sources: ['s1_slow'],
        rule_tags: ['S1 慢逼空'],
        strength: 1.74,
        badge: '观察中 · 样本不足',
        sample_n: 14,
        entered_at: new Date(now - 15 * 60_000).toISOString(),
        price_at_enter: 0.00037,
        current_price: 0.0003855,
        ret_since_entry: 0.042,
        rise_pct: 28.4,
        funding_bps: -41.0,
        oi_chg_pct: 104.0,
        ls: 0.85,
        tp: 0.92,
        vol_24h_usd: 12_400_000,
        jev_visible: true,
        jev_chosen: true,
        jev_prob: 0.48,
        jev_tp_prob: 0.48,
      },
      {
        slot_index: 2,
        symbol: 'OTHER-USDT-SWAP',
        direction: 'long',
        source: 'case',
        rule_tier: 2,
        rule_sources: ['s4_build'],
        rule_tags: ['S4 加仓拉升·未拥挤'],
        strength: 0.45,
        badge: null,
        sample_n: 36,
        entered_at: new Date(now - 90 * 60_000).toISOString(),
        price_at_enter: 1.16,
        current_price: 1.2,
        ret_since_entry: 0.034,
        rise_pct: 21.5,
        funding_bps: -2.0,
        oi_chg_pct: 45.0,
        ls: 0.96,
        tp: 1.08,
        vol_24h_usd: 3_200_000,
        jev_visible: true,
        jev_chosen: false,
        jev_prob: null,
        jev_tp_prob: null,
      },
      {
        slot_index: 3,
        symbol: 'EDEN-USDT-SWAP',
        direction: 'short',
        source: 'both',
        rule_tier: 1,
        rule_sources: ['t4_long_crowd'],
        rule_tags: ['T4 多头拥挤回落'],
        strength: 0.062,
        badge: '观察中 · 样本不足',
        sample_n: 0,
        entered_at: new Date(now - 20 * 60_000).toISOString(),
        price_at_enter: 0.85,
        current_price: 0.82,
        ret_since_entry: 0.0353,
        rise_pct: 58.0,
        funding_bps: 3.5,
        oi_chg_pct: null,
        ls: 1.38,
        tp: 0.81,
        vol_24h_usd: 8_400_000,
        ref_high: 0.91,
        stop_price: 0.91,
        jev_visible: true,
        jev_chosen: false,
        jev_prob: null,
        jev_tp_prob: null,
      },
      ...extraTail,
    ],
  };
};

const makeLiveAutoFixture = (
  overrides: Partial<LiveAutoStatusResponse> = {},
): LiveAutoStatusResponse => ({
  armed: false,
  allow_long: false,
  allow_short: false,
  order_source: 'jev',
  auto_leverage: 2,
  pct: 0.05,
  max_notional_usdt: 100,
  max_positions: 5,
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
  ...overrides,
});

const makeOpenCycle = (overrides: Partial<OpenCycle> = {}): OpenCycle => ({
  id: 401,
  symbol: 'BTW-USDT-SWAP',
  start_at: '2026-12-15T00:00:00Z',
  start_price: 0.35,
  trigger_at: '2026-12-15T02:00:00Z',
  extreme_at: '2026-12-15T13:00:00Z',
  extreme_price: 0.48,
  running_high: 0.48,
  current_price: 0.461,
  price_at: nowIso,
  rise_now_pct: 32.5,
  drawdown_from_high_pct: -3.2,
  hours_since_trigger: 12.5,
  rise_type: 's4_build',
  top_type: null,
  top_clear_reason: null,
  exit_signal: null,
  exit_signal_label: null,
  exit_signal_at: null,
  t3_platform_warning: false,
  ...overrides,
});

const makePipelineFixture = (overrides: Partial<PipelineStatus> = {}): PipelineStatus => ({
  time: nowIso,
  expected_symbols: 289,
  latest_minute: '2026-12-15T14:34:00Z',
  latest_final_minute: '2026-12-15T14:28:00Z',
  provisional_rows: 1445,
  window: { start: '2026-12-15T13:29:00Z', end: '2026-12-15T14:28:00Z', minutes: 60 },
  window_rows: 17340,
  window_final_rows: 17340,
  quality_avg: 1.0,
  sources: {
    trade: { VALID: 16200, ZERO: 1140 },
    book: { VALID: 17340 },
    obi: { VALID: 17000, ZERO: 340 },
    oi: { VALID: 17340 },
    funding: { VALID: 17340 },
    basis: { VALID: 17340 },
    liq: { NONE_OBSERVED: 17250, OBSERVED: 90 },
    als: { VALID: 17340 },
    tls: { VALID: 17340 },
    tps: { VALID: 17340 },
  },
  minutes: [],
  hours: [],
  collector: {
    heartbeat_age_seconds: 5,
    instruments: 289,
    streams: null,
    write: { paused: false, pause_count: 0, queue_size: 120, queue_capacity: 10000, pending_writes: 120 },
    loop: null,
    book_rest: null,
    mark_index: null,
    long_short: null,
    completeness: null,
  },
  degraded: false,
  ...overrides,
});

const makeQualityFixture = (overrides: Partial<QualityOverview> = {}): QualityOverview => ({
  time: nowIso,
  integrity: {
    runs: [
      {
        time: '2026-12-15T14:30:00Z',
        finished: '2026-12-15T14:30:20Z',
        failures: {},
        errors: {},
        durations_ms: {},
        checks: ['missing_candles', 'missing_features', 'oldest_invalidation'],
        queue: null,
      },
    ],
    latest: {
      time: '2026-12-15T14:30:00Z',
      finished: '2026-12-15T14:30:20Z',
      failures: {},
      errors: {},
      durations_ms: {},
      checks: ['missing_candles', 'missing_features', 'oldest_invalidation'],
      queue: null,
    },
  },
  queue: {
    feature: { symbols: 0, minutes: 0, oldest_minute: null, oldest_pending_since: null },
    basis: { rows: 0, oldest: null },
    cvd: { rows: 0, oldest_day: null },
    liquidation: { rows: 0, oldest_pending_since: null },
  },
  events: {
    start: '2026-12-14T14:35:00Z',
    end: nowIso,
    groups: [],
  },
  degraded: false,
  ...overrides,
});

let mock: MockAdapter;
let apiMock: MockAdapter;
let m2Mock: MockAdapter;
let reducedMotion = false;
let narrowViewport = false;

beforeEach(() => {
  reducedMotion = false;
  narrowViewport = false;
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null);
  Object.defineProperty(window, 'matchMedia', {
    writable: true,
    value: vi.fn().mockImplementation((query: string) => ({
      matches: query.includes('prefers-reduced-motion')
        ? reducedMotion
        : query.includes('max-width: 640px')
          ? narrowViewport
          : false,
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
    })),
  });
  mock = new MockAdapter(authHttp);
  apiMock = new MockAdapter(http);
  m2Mock = new MockAdapter(m2Http);
  mock.onGet('/api/desk').reply(200, deskFixture);
  mock.onGet('/api/picks/slots').reply(200, makeSlotsFixture());
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture());
  apiMock.onGet('/status/pipeline').reply(200, makePipelineFixture());
  apiMock.onGet('/quality/overview').reply(200, makeQualityFixture());
  apiMock.onGet('/collection/modes').reply(200, {
    time: nowIso,
    reference_symbols: [],
    candles_only_symbols: [],
    history: [],
  });
  m2Mock.onGet('/library/cycles/open').reply(200, { cycles: [], total: 0, as_of: nowIso });
  mock.onGet(/\/api\/desk\/chart\/.+/).reply(config => {
    const sym = decodeURIComponent((config.url ?? '').split('/').pop() ?? '');
    const bar = (config.params?.bar ?? '1H') as '1H' | '4H' | '1D';
    return [200, makeChart(sym, bar)];
  });
});

afterEach(() => {
  cleanup();
  mock.restore();
  apiMock.restore();
  m2Mock.restore();
  vi.restoreAllMocks();
});

function renderDesk() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <MemoryRouter>
        <Desk />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

it('renders neon desk panels without SelectedPanel, header counters, and honest copy', async () => {
  renderDesk();
  const chart = await screen.findByRole('region', { name: '选中币图' });
  await within(chart).findByRole('heading', { level: 2, name: '◆ EDEN · 价格 / 持仓量（币） / 资金费 · 36h' });

  expect(screen.queryByRole('region', { name: '选中' })).toBeNull();
  const deskHeader = screen.getByRole('region', { name: '交易台概览' });
  expect(within(deskHeader).getByRole('heading', { level: 1, name: '交易台' })).toBeTruthy();
  const deskBrandImg = deskHeader.querySelector('img.dn-brand-mark') as HTMLImageElement | null;
  expect(deskBrandImg?.getAttribute('src')).toBe('/brand/mark-128.png');
  expect(deskBrandImg?.getAttribute('alt')).toBe('');
  expect(within(deskHeader).queryByText('SP')).toBeNull();
  expect(screen.queryByText(/SENTINEL/)).toBeNull();
  expect(screen.queryByText(/LIVE TERMINAL/)).toBeNull();
  expect(screen.getByText('自动交易 已暂停')).toBeTruthy();
  expect(within(screen.getByRole('region', { name: '交易台概览' })).getByText('空头拥挤')).toBeTruthy();
  expect(within(screen.getByRole('region', { name: '交易台概览' })).getByText('别碰')).toBeTruthy();
  const starmap = screen.getByRole('region', { name: '全市场星图' });
  await within(starmap).findByText('5 合约 · 候选 15 · 持仓 0');
  expect(within(starmap).getByRole('img', { name: '全市场星图：5 合约，候选 15，持仓 0' })).toBeTruthy();
  // WebGL is mocked null in jsdom -> falls back to Canvas 2D and exposes data-renderer="canvas".
  const stage = starmap.querySelector('.dn-torus-stage');
  expect(stage?.getAttribute('data-renderer')).toBe('canvas');
  // No visible right/bottom label tray; keyboard/a11y buttons live in visually-hidden sr-only group.
  expect(starmap.querySelector('.dn-torus-labels')).toBeNull();
  expect(starmap.querySelector('.dn-sr-only[role="group"]')).not.toBeNull();
  const legend = starmap.querySelector('.dn-legend') as HTMLElement;
  expect(legend).not.toBeNull();
  expect(within(legend).getByText('持仓')).toBeTruthy();
  expect(within(legend).getByText('候选·做多')).toBeTruthy();
  expect(within(legend).getByText('候选·做空')).toBeTruthy();
  expect(within(legend).getByText('见顶信号')).toBeTruthy();
  expect(within(legend).getByText('别碰')).toBeTruthy();
  expect(within(legend).getByText('其他')).toBeTruthy();
  expect(within(legend).queryByText('逼空·火箭')).toBeNull();
  expect(within(legend).queryByText('负费率·散户偏多')).toBeNull();
  expect(within(legend).queryByText('空头拥挤')).toBeNull();
  expect(screen.getByText('71')).toBeTruthy();
  expect(within(screen.getByRole('region', { name: '交易台概览' })).getByText(/^全市场 /)).toBeTruthy();

  const heat = screen.getByRole('region', { name: '爆仓热力' });
  expect(within(heat).getByText('−30m')).toBeTruthy();
  expect(within(heat).getByText('22:32')).toBeTruthy();
  expect(within(heat).queryByText('now')).toBeNull();

  const phase = screen.getByRole('region', { name: '周期相位' });
  await within(phase).findByText('高点后回落');

  await within(chart).findByRole('img', { name: '价格 K 线与持仓资金费' });
});

it('selects coins from 信号流 (including extra_coins), 星图候选连线, and 爆仓热力 to drive bottom panels', async () => {
  renderDesk();
  const chart = await screen.findByRole('region', { name: '选中币图' });
  await within(chart).findByRole('heading', { level: 2, name: '◆ EDEN · 价格 / 持仓量（币） / 资金费 · 36h' });

  // Click MEME in 信号流 -> drives chart heading
  const feed = screen.getByRole('region', { name: '信号流' });
  fireEvent.click(within(feed).getAllByRole('button', { name: /MEME/ })[0]);
  await within(chart).findByRole('heading', { level: 2, name: '◆ MEME · 价格 / 持仓量（币） / 资金费 · 36h' });

  // Focus & click OTHER sr-only button in 星图 -> shows tooltip with coin+direction+rule tag & drives chart
  const starmap = screen.getByRole('region', { name: '全市场星图' });
  const otherLabelBtn = await within(starmap).findByRole('button', { name: 'OTHER 多 S4' });
  fireEvent.focus(otherLabelBtn);
  const tooltip = starmap.querySelector('.dn-star-tooltip');
  expect(tooltip).not.toBeNull();
  expect(tooltip?.textContent).toContain('OTHER 多 S4');
  fireEvent.click(otherLabelBtn);
  await within(chart).findByRole('heading', { level: 2, name: '◆ OTHER · 价格 / 持仓量（币） / 资金费 · 36h' });

  // Click arbitrary symbol EXTRA from 信号流 (only in extra_coins) -> resolves cleanly & shows empty phase state
  fireEvent.click(within(feed).getByRole('button', { name: /EXTRA.*已拦截·逼空中/ }));
  await within(chart).findByRole('heading', { level: 2, name: '◆ EXTRA · 价格 / 持仓量（币） / 资金费 · 36h' });
  const phase = screen.getByRole('region', { name: '周期相位' });
  await within(phase).findByText('近 7 天暂无上涨周期相位数据');

  // Click EDEN short candidate label in 星图 -> selects EDEN
  fireEvent.click(within(starmap).getByRole('button', { name: 'EDEN 空 T4' }));
  await within(chart).findByRole('heading', { level: 2, name: '◆ EDEN · 价格 / 持仓量（币） / 资金费 · 36h' });

  // Click MEME row in 爆仓热力 selects MEME
  const heat = screen.getByRole('region', { name: '爆仓热力' });
  fireEvent.click(within(heat).getByRole('button', { name: /MEME/ }));
  await within(chart).findByRole('heading', { level: 2, name: '◆ MEME · 价格 / 持仓量（币） / 资金费 · 36h' });

  // Switch chart bar to 4H
  fireEvent.click(screen.getByRole('button', { name: '4H' }));
  await waitFor(() => {
    expect(mock.history.get.some(req => req.url === '/api/desk/chart/MEME-USDT-SWAP' && req.params?.bar === '4H')).toBe(true);
  });
});

it('disables motion classes under prefers-reduced-motion and locks desktop/mobile layout in CSS', async () => {
  reducedMotion = true;
  const view = renderDesk();
  await screen.findByRole('heading', { level: 2, name: '◆ EDEN · 价格 / 持仓量（币） / 资金费 · 36h' });
  const root = view.container.querySelector('.desk-page.desk-neon');
  expect(root?.className).toContain('is-reduced-motion');
  // Duplicate aria-hidden ticker items are omitted when reduced-motion is enabled.
  const ticker = screen.getByRole('region', { name: '实时信号滚动条' });
  expect(ticker.querySelectorAll('.dn-tape-item')).toHaveLength(deskFixture.feed.length);

  const css = readFileSync(new NodeURL('./desk.css', import.meta.url), 'utf8');
  expect(css).toContain('prefers-reduced-motion: reduce');
  expect(css).toMatch(/\.dn-tape\s*\{[^}]*flex-wrap:\s*nowrap/);
  expect(css).not.toMatch(/\.desk-neon \.dn-tape\s*\{[^}]*flex-wrap:\s*wrap/);
  // Desktop 12-col 3-row tight grid: Row 1 (A|B|C 300px), Row 2 (D|E|F 620px), Row 3 (G|H 280px).
  expect(css).toContain('grid-template-rows: 300px 620px 280px;');
  expect(css).toContain('.dn-hero { grid-column: 1 / 4; grid-row: 1; }');
  expect(css).toContain('.dn-chart { grid-column: 4 / 10; grid-row: 1; }');
  expect(css).toContain('.dn-phase { grid-column: 10 / 13; grid-row: 1; }');
  expect(css).toContain('.dn-orders { grid-column: 7 / 10; grid-row: 2; }');
  expect(css).toContain('.dn-picks { grid-column: 10 / 13; grid-row: 2; }');
  expect(css).toContain('.dn-heat { grid-column: 1 / 7; grid-row: 3; }');
  expect(css).toContain('.dn-feed { grid-column: 7 / 13; grid-row: 3; }');
  // Mobile (< 768px) stack order: A, E, D, F, B, C, G, H.
  expect(css).not.toContain('.dn-selected');
  expect(css).toContain('.dn-hero { grid-column: auto; grid-row: auto; order: 1; }');
  expect(css).toContain('.dn-orders { grid-column: auto; grid-row: auto; order: 2; }');
  expect(css).toContain('.dn-starmap { grid-column: auto; grid-row: auto; order: 3; height: 376px; }');
  expect(css).toContain('.dn-picks { grid-column: auto; grid-row: auto; order: 4; }');
  expect(css).toContain('.dn-chart { grid-column: auto; grid-row: auto; order: 5; }');
  expect(css).toContain('.dn-phase { grid-column: auto; grid-row: auto; order: 6; }');
  expect(css).toContain('.dn-heat { grid-column: auto; grid-row: auto; order: 7; }');
  expect(css).toContain('.dn-feed { grid-column: auto; grid-row: auto; order: 8; }');
  expect(css).toContain('min-height: 44px;');
  expect(css).toMatch(/\.dn-slot-row\s*\{[^}]*flex:\s*0 0 auto/);
  // DOM order of the 8 Desk grid panels matches Row 1 -> Row 2 -> Row 3 (A, B, C, D, E, F, G, H).
  const gridPanels = Array.from(view.container.querySelectorAll('.dn-grid > section')).map(el =>
    el.getAttribute('aria-label'),
  );
  expect(gridPanels).toEqual([
    '实盘绩效',
    '选中币图',
    '周期相位',
    '全市场星图',
    '下单',
    '选币',
    '爆仓热力',
    '信号流',
  ]);
});

it('renders uncapped candidate pool with Jev-top-12 cap, dimmed unseen rows, short stop, and empty state', async () => {
  renderDesk();
  const chart = await screen.findByRole('region', { name: '选中币图' });
  await within(chart).findByRole('heading', { level: 2, name: '◆ EDEN · 价格 / 持仓量（币） / 资金费 · 36h' });

  const poolPanel = screen.getByRole('region', { name: '选币' });
  expect(within(poolPanel).getByRole('heading', { level: 2, name: '◆ 候选池 · 15 · Jev 前 12' })).toBeTruthy();
  expect(within(poolPanel).getByText('多 14 · 空 1')).toBeTruthy();
  await within(poolPanel).findByText('S1 慢逼空');
  expect(within(poolPanel).getAllByText('S4 加仓拉升·未拥挤').length).toBeGreaterThanOrEqual(1);
  expect(within(poolPanel).getByText('T4 多头拥挤回落')).toBeTruthy();
  expect(within(poolPanel).getByText('★ 48%')).toBeTruthy();
  expect(within(poolPanel).getByText('双确认')).toBeTruthy();
  expect(within(poolPanel).getByText('案例')).toBeTruthy();
  expect(within(poolPanel).queryByText('空槽')).toBeNull();
  expect(poolPanel.querySelectorAll('.dn-slot-row')).toHaveLength(15);
  expect(poolPanel.querySelectorAll('.dn-slot-row.is-beyond-jev')).toHaveLength(3);
  expect(within(poolPanel).getAllByText('Jev 未看')).toHaveLength(3);
  const edenShortBtn = within(poolPanel).getByRole('button', { name: /#3.*EDEN/ });
  expect(edenShortBtn.className).toContain('is-short-slot');
  expect(within(edenShortBtn).getByText('止损 0.91')).toBeTruthy();
  expect(edenShortBtn.getAttribute('title')).toContain('参考高点 0.91');
  expect(edenShortBtn.getAttribute('title')).toContain('止损 0.91');
  expect(edenShortBtn.getAttribute('title')).toContain('来源 双确认');
  expect(within(poolPanel).queryByText('负资金费')).toBeNull();
  const memeSlotBtn = within(poolPanel).getByRole('button', { name: /MEME/ });
  expect(memeSlotBtn.className).toContain('is-long-slot');
  expect(memeSlotBtn.getAttribute('title')).toContain('已涨 +28.4%');
  expect(memeSlotBtn.getAttribute('title')).toContain('资金费 −0.41%');
  expect(memeSlotBtn.getAttribute('title')).toContain('币持仓 +104%');
  expect(memeSlotBtn.getAttribute('title')).toContain('散户多空比 0.85');
  const otherSlotBtn = within(poolPanel).getByRole('button', { name: /OTHER/ });
  expect(otherSlotBtn.getAttribute('title')).toContain('来源 案例');
  expect(otherSlotBtn.getAttribute('title')).toContain('已涨 +21.5%');
  expect(otherSlotBtn.getAttribute('title')).toContain('资金费 −0.02%');
  const archiveLink = within(poolPanel).getByRole('link', { name: '候选池与计分板 →' });
  expect(archiveLink.getAttribute('href')).toBe('/picks');

  // Clicking a candidate selects that coin in the bottom chart panel.
  fireEvent.click(within(poolPanel).getByRole('button', { name: /OTHER/ }));
  await within(chart).findByRole('heading', { level: 2, name: '◆ OTHER · 价格 / 持仓量（币） / 资金费 · 36h' });

  // Unlisted candidate shows muted 账户无此合约 badge and env tooltip.
  cleanup();
  const baseSlots = makeSlotsFixture();
  const unlistedSlots = baseSlots.slots.map((item, idx) =>
    idx === 0
      ? { ...item, symbol: 'MON-USDT-SWAP', jev_chosen: false, jev_visible: false, not_listed: 'live' as const }
      : item,
  );
  mock.onGet('/api/picks/slots').reply(200, { ...baseSlots, slots: unlistedSlots });
  renderDesk();
  const unlistedPool = await screen.findByRole('region', { name: '选币' });
  const monBtn = await within(unlistedPool).findByRole('button', { name: /#1.*MON/ });
  expect(monBtn.className).toContain('is-beyond-jev');
  expect(within(monBtn).getByText('账户无此合约')).toBeTruthy();
  expect(monBtn.getAttribute('title')).toContain('实盘账户无此合约');

  // Held candidate shows muted 已持仓 badge and tooltip.
  cleanup();
  const heldSlots = baseSlots.slots.map((item, idx) =>
    idx === 0
      ? { ...item, symbol: 'MON-USDT-SWAP', jev_chosen: false, jev_visible: false, held: true }
      : item,
  );
  mock.onGet('/api/picks/slots').reply(200, { ...baseSlots, slots: heldSlots });
  renderDesk();
  const heldPool = await screen.findByRole('region', { name: '选币' });
  const heldMonBtn = await within(heldPool).findByRole('button', { name: /#1.*MON/ });
  expect(heldMonBtn.className).toContain('is-beyond-jev');
  expect(within(heldMonBtn).getByText('已持仓')).toBeTruthy();
  expect(within(heldMonBtn).queryByText('Jev 未看')).toBeNull();
  expect(heldMonBtn.getAttribute('title')).toContain('实盘已持仓');

  // Thin-book candidate shows muted 盘口太薄 badge and tooltip.
  cleanup();
  const thinSlots = baseSlots.slots.map((item, idx) =>
    idx === 0
      ? { ...item, symbol: 'MON-USDT-SWAP', jev_chosen: false, jev_visible: false, thin_book: true }
      : item,
  );
  mock.onGet('/api/picks/slots').reply(200, { ...baseSlots, slots: thinSlots });
  renderDesk();
  const thinPool = await screen.findByRole('region', { name: '选币' });
  const thinMonBtn = await within(thinPool).findByRole('button', { name: /#1.*MON/ });
  expect(thinMonBtn.className).toContain('is-beyond-jev');
  expect(within(thinMonBtn).getByText('盘口太薄')).toBeTruthy();
  expect(within(thinMonBtn).queryByText('Jev 未看')).toBeNull();
  expect(thinMonBtn.getAttribute('title')).toContain('盘口太薄');

  // Empty candidate pool shows explicit empty state (no slot padding).
  cleanup();
  mock.onGet('/api/picks/slots').reply(200, {
    ...makeSlotsFixture(),
    updated_at: null,
    total_candidates: 0,
    slots: [],
  });
  renderDesk();
  const emptyPool = await screen.findByRole('region', { name: '选币' });
  expect(await within(emptyPool).findByText('暂无符合规则的币')).toBeTruthy();
  expect(within(emptyPool).getByRole('heading', { level: 2, name: '◆ 候选池 · 0 · Jev 前 12' })).toBeTruthy();
  expect(emptyPool.querySelectorAll('.dn-slot-empty')).toHaveLength(0);
});

it('renders 下单 panel live-only with 5 slots (disarmed empty state, live position click, and error state)', async () => {
  renderDesk();
  const chart = await screen.findByRole('region', { name: '选中币图' });
  await within(chart).findByRole('heading', { level: 2, name: '◆ EDEN · 价格 / 持仓量（币） / 资金费 · 36h' });

  const heroPanel = screen.getByRole('region', { name: '实盘绩效' });
  expect(within(heroPanel).getByRole('heading', { level: 2, name: '◆ 实盘 · Jev 5 仓' })).toBeTruthy();
  await within(heroPanel).findByText('实盘');

  const ordersPanel = screen.getByRole('region', { name: '下单' });
  expect(within(ordersPanel).getByRole('heading', { level: 2, name: '◆ 持仓 · Jev 5 仓' })).toBeTruthy();
  expect(within(ordersPanel).queryByText(/模拟盘/)).toBeNull();
  expect(within(ordersPanel).queryByText(/旧版 v2/)).toBeNull();
  expect(within(ordersPanel).getByText('实盘自动交易未开启 · 在账户页开启')).toBeTruthy();
  expect(within(ordersPanel).getByText('Jev 从候选池前 12 中选 ≤5 个下单 · 实盘')).toBeTruthy();

  // Clicking a live open position selects that coin and shows warning badge + 4 empty placeholders.
  cleanup();
  const now = Date.now();
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    armed: true,
    allow_long: true,
    max_positions: 5,
    open_count: 1,
    positions: [
      {
        id: 901,
        symbol: 'MEME-USDT-SWAP',
        side: 'long',
        status: 'open',
        entry_time: new Date(now - 45 * 60_000).toISOString(),
        entry_px: 0.00037,
        current_px: 0.000385,
        size: 1000,
        sl_px: 0.000333,
        pnl_usdt: 14.2,
        return_pct: 0.041,
        source: 'jev',
        exit_status: 'warning',
        exit_signal: 't3_platform',
        exit_signal_label: 'T3 高位平台',
      },
    ],
    closed_trades: [
      {
        id: 890,
        symbol: 'OTHER-USDT-SWAP',
        side: 'long',
        entry_time: new Date(now - 10 * 3_600_000).toISOString(),
        closed_at: new Date(now - 2 * 3_600_000).toISOString(),
        entry_px: 1.125,
        exit_px: 1.25,
        sl_px: 1.0125,
        exit_reason: 'signal',
        exit_signal: 't1_blowoff',
        exit_signal_label: 'T1 爆空尖顶',
        pnl_usdt: 38.4,
        return_pct: 0.1,
        source: 'jev',
      },
    ],
  }));
  renderDesk();
  const chart2 = await screen.findByRole('region', { name: '选中币图' });
  await within(chart2).findByRole('heading', { level: 2, name: '◆ EDEN · 价格 / 持仓量（币） / 资金费 · 36h' });
  const orders2 = screen.getByRole('region', { name: '下单' });
  await within(orders2).findByText('警告：T3 高位平台');
  await within(orders2).findByText('无进行中周期数据');
  expect(within(orders2).getAllByText('空仓位')).toHaveLength(4);
  expect(within(orders2).getByText('+4.1%')).toBeTruthy();
  expect(within(orders2).getByText('+$14.20')).toBeTruthy();
  expect(within(orders2).getByText('近 5 笔平仓')).toBeTruthy();
  expect(within(orders2).getByText('信号·T1 爆空尖顶')).toBeTruthy();
  expect(within(orders2).getByText('+10.0%')).toBeTruthy();
  expect(within(orders2).getByText('+$38.40')).toBeTruthy();
  fireEvent.click(within(orders2).getByRole('button', { name: /MEME/ }));
  await within(chart2).findByRole('heading', { level: 2, name: '◆ MEME · 价格 / 持仓量（币） / 资金费 · 36h' });

  // Error state when live-auto endpoint fails.
  cleanup();
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(503, { detail: 'unavailable' });
  renderDesk();
  const errOrders = await screen.findByRole('region', { name: '下单' });
  await within(errOrders).findByText('自动下单状态加载失败');
});

it('shows role=alert on desk error and explicit empty states when lists are empty', async () => {
  mock.onGet('/api/desk').reply(503, { detail: 'unavailable' });
  renderDesk();
  const alerts = await screen.findAllByRole('alert');
  expect(alerts.some(el => el.textContent?.includes('交易台数据加载失败'))).toBe(true);

  cleanup();
  mock.onGet('/api/desk').reply(200, {
    ...deskFixture,
    feed: [],
    heat: [],
    heat_mode: 'top_liq',
  });
  renderDesk();
  const feed = await screen.findByRole('region', { name: '信号流' });
  await within(feed).findByText('近 7 天暂无信号记录');
  const heat = screen.getByRole('region', { name: '爆仓热力' });
  expect(within(heat).getByText('近 30 分钟全市场无爆仓记录')).toBeTruthy();
});

it('uses pipeline.latest_minute for 采集延迟 with tooltip and severity colours', async () => {
  const now = Date.now();
  const mountWithLag = (latestMinute: string | null, latestFinal: string | null) => {
    cleanup();
    mock.onGet('/api/desk').reply(200, {
      ...deskFixture,
      header: {
        ...deskFixture.header,
        latest_final_minute: latestFinal,
        pipeline: { ...deskFixture.header.pipeline, latest_minute: latestMinute, latest_final_minute: latestFinal },
      },
    });
    renderDesk();
  };

  // Normal <= 5m: uses latest_minute (2m) instead of latest_final_minute (9m).
  mountWithLag(new Date(now - 120_000).toISOString(), new Date(now - 540_000).toISOString());
  await screen.findByRole('heading', { level: 2, name: '◆ EDEN · 价格 / 持仓量（币） / 资金费 · 36h' });
  const counter = screen.getByText('采集延迟').closest('.dn-counter') as HTMLElement;
  expect(counter.getAttribute('title')).toBe('最新分钟数据距现在的时间（正常 2–3 分钟）');
  const normalValue = counter.querySelector('.dn-counter-value')!;
  expect(normalValue.textContent).toMatch(/^2:0\d$/);
  expect(normalValue.className).toBe('dn-counter-value');

  // Amber 5-10m: falls back to latest_final_minute (7m) when latest_minute is null.
  mountWithLag(null, new Date(now - 420_000).toISOString());
  await screen.findByRole('heading', { level: 2, name: '◆ EDEN · 价格 / 持仓量（币） / 资金费 · 36h' });
  const amberValue = screen.getByText('采集延迟').closest('.dn-counter')!.querySelector('.dn-counter-value')!;
  expect(amberValue.className).toContain('dn-counter-amber');

  // Red > 10m.
  mountWithLag(new Date(now - 720_000).toISOString(), new Date(now - 900_000).toISOString());
  await screen.findByRole('heading', { level: 2, name: '◆ EDEN · 价格 / 持仓量（币） / 资金费 · 36h' });
  const redValue = screen.getByText('采集延迟').closest('.dn-counter')!.querySelector('.dn-counter-value')!;
  expect(redValue.className).toContain('dn-counter-red');
});

it('renders slot case chips (双确认, 案例分歧, 案例支持, 案例不支持) in Desk SlotsPanel', async () => {
  const base = makeSlotsFixture();
  const now = Date.now();
  mock.onGet('/api/picks/slots').reply(200, {
    ...base,
    slots: [
      {
        ...base.slots[0],
        slot_index: 1,
        symbol: 'MEME-USDT-SWAP',
        direction: 'long',
        source: 'feature',
        case_hint: 'support',
      },
      {
        ...base.slots[0],
        slot_index: 2,
        symbol: 'NES-USDT-SWAP',
        direction: 'long',
        source: 'feature',
        case_hint: 'unsupport',
      },
      {
        slot_index: 3,
        symbol: 'EDEN-USDT-SWAP',
        direction: 'short',
        source: 'both',
        case_disagree: false,
        rule_tier: 1,
        rule_sources: ['t4_long_crowd'],
        rule_tags: ['T4 多头拥挤回落'],
        strength: 0.06,
        badge: '观察中 · 样本不足',
        sample_n: 0,
        entered_at: new Date(now - 20 * 60_000).toISOString(),
        price_at_enter: 0.85,
        current_price: 0.82,
        ret_since_entry: 0.035,
        ref_high: 0.9,
        stop_price: 0.9,
        jev_chosen: false,
        jev_prob: null,
        jev_tp_prob: null,
      },
      {
        slot_index: 4,
        symbol: 'APE-USDT-SWAP',
        direction: 'short',
        source: 'feature',
        case_disagree: true,
        rule_tier: 1,
        rule_sources: ['t4_long_crowd'],
        rule_tags: ['T4 多头拥挤回落'],
        strength: 0.05,
        badge: '观察中 · 样本不足',
        sample_n: 0,
        entered_at: new Date(now - 10 * 60_000).toISOString(),
        price_at_enter: 1.2,
        current_price: 1.18,
        ret_since_entry: 0.017,
        ref_high: 1.28,
        stop_price: 1.28,
        jev_chosen: false,
        jev_prob: null,
        jev_tp_prob: null,
      },
    ],
  });

  renderDesk();
  const slots = await screen.findByRole('region', { name: '选币' });
  expect(await within(slots).findByText('双确认')).toBeTruthy();
  expect(within(slots).getByText('案例分歧')).toBeTruthy();
  expect(within(slots).getByText('案例支持')).toBeTruthy();
  expect(within(slots).getByText('案例不支持')).toBeTruthy();
});

it('shows LIVE positions with 实盘 chip, single /cycles/open fetch, exact symbol match, and strict stop ④ gating', async () => {
  const now = Date.now();
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    armed: true,
    allow_long: true,
    allow_short: true,
    auto_leverage: 6,
    long_leverage: 6,
    short_leverage: 4,
    pct: 0.05,
    daily_loss_pct: 0.03,
    open_count: 2,
    positions: [
      {
        id: 1001,
        symbol: 'BTW-USDT-SWAP',
        side: 'long',
        status: 'open',
        entry_time: new Date(now - 95 * 60_000).toISOString(),
        entry_px: 0.444,
        current_px: 0.461,
        size: 120,
        sl_px: 0.3996,
        pnl_usdt: 18.5,
        return_pct: 0.042,
        source: 'jev',
        exit_status: 'none',
        exit_signal: null,
        exit_signal_label: null,
      },
      {
        id: 1002,
        symbol: 'EDEN-USDT-SWAP',
        side: 'short',
        status: 'open',
        entry_time: new Date(now - 30 * 60_000).toISOString(),
        entry_px: 0.842,
        current_px: 0.819,
        size: 60,
        sl_px: 0.903,
        pnl_usdt: 9.2,
        return_pct: 0.027,
        source: 'jev',
        exit_status: 'none',
        exit_signal: null,
        exit_signal_label: null,
      },
    ],
    closed_trades: [
      {
        id: 990,
        symbol: 'TRUTH-USDT-SWAP',
        side: 'long',
        entry_time: new Date(now - 18 * 3_600_000).toISOString(),
        closed_at: new Date(now - 2 * 3_600_000).toISOString(),
        entry_px: 0.25,
        exit_px: 0.27,
        sl_px: 0.225,
        exit_reason: 'signal',
        exit_signal: 't1_blowoff',
        exit_signal_label: 'T1 爆空尖顶',
        pnl_usdt: 24.5,
        return_pct: 0.081,
        source: 'jev',
      },
    ],
  }));
  // BTW open cycle has cycle.exit_signal='top_watch' (from before entry), while pos.exit_status='none'.
  // Stop ④ MUST stay unlit; also BTW2 must NOT collide with BTW.
  m2Mock.onGet('/library/cycles/open').reply(200, {
    cycles: [
      makeOpenCycle({
        id: 500,
        symbol: 'BTW2-USDT-SWAP',
        rise_type: 's1_slow',
        rise_now_pct: 99.0,
        drawdown_from_high_pct: -18.0,
      }),
      makeOpenCycle({
        id: 501,
        symbol: 'BTW-USDT-SWAP',
        rise_type: 's4_build',
        rise_now_pct: 32.5,
        drawdown_from_high_pct: -3.2,
        exit_signal: 'top_watch',
        exit_signal_label: '见顶观察',
        t3_platform_warning: false,
      }),
    ],
    total: 2,
    as_of: nowIso,
  });

  renderDesk();
  const heroPanel = await screen.findByRole('region', { name: '实盘绩效' });
  await within(heroPanel).findByText('实盘');
  expect(within(heroPanel).getByRole('heading', { level: 2, name: '◆ 实盘 · Jev 5 仓' })).toBeTruthy();
  expect(within(heroPanel).getByText('实盘 · 多 6x · 空 4x · 每仓 = 总权益 ÷ 5 · 日亏 3% 自停')).toBeTruthy();

  const ordersPanel = await screen.findByRole('region', { name: '下单' });
  expect(within(ordersPanel).queryByText('模拟盘')).toBeNull();
  expect(within(ordersPanel).getByRole('heading', { level: 2, name: '◆ 持仓 · Jev 5 仓' })).toBeTruthy();
  expect(within(ordersPanel).getByText('2/5 持仓')).toBeTruthy();

  // Wait for /library/cycles/open data to render the 4-stop long progress bar.
  await within(ordersPanel).findByText('上涨中');

  // Live position numbers & closed list + 3 empty slot placeholders (5 - 2).
  expect(within(ordersPanel).getAllByText('空仓位')).toHaveLength(3);
  expect(within(ordersPanel).getByText('+$18.50')).toBeTruthy();
  expect(within(ordersPanel).getByText('+4.2%')).toBeTruthy();
  expect(within(ordersPanel).getByText('SL 0.3996')).toBeTruthy();
  expect(within(ordersPanel).getByText('止损 −10%：0.3996 (−13.3%)')).toBeTruthy();
  expect(within(ordersPanel).getByText('信号·T1 爆空尖顶')).toBeTruthy();
  expect(within(ordersPanel).getByText('+$24.50')).toBeTruthy();
  expect(within(ordersPanel).getByText('+8.1%')).toBeTruthy();

  // Long progress bar: stop ② (上涨中) active, stop ④ (见顶离场) NOT lit despite cycle.exit_signal.
  // Only clean stop titles are rendered visually; rich details stay in aria-label.
  const bars = within(ordersPanel).getAllByRole('progressbar');
  expect(bars).toHaveLength(2);
  expect(bars[0].getAttribute('aria-valuenow')).toBe('2');
  expect(bars[0].getAttribute('aria-valuemax')).toBe('4');
  const longAria = bars[0].getAttribute('aria-label') ?? '';
  expect(longAria).toContain('阶段：上涨中');
  expect(longAria).toContain('S4 加仓拉升');
  expect(longAria).toContain('周期 +32.5%');
  expect(longAria).toContain('离场条件：见顶信号');
  // Unit check & exact symbol match in aria-label: rise_now_pct not 100x, BTW2 not leaked.
  expect(longAria).not.toContain('3250');
  expect(longAria).not.toContain('99.0%');
  const longStopTexts = Array.from(bars[0].querySelectorAll('.dn-prog-stop')).map(el => el.textContent);
  expect(longStopTexts).toEqual(['进场', '上涨中', '见顶预警', '见顶离场']);
  expect(bars[0].querySelectorAll('.dn-prog-stop-detail')).toHaveLength(0);
  expect(within(bars[0]).queryByText(/①|②|③|④|周期|见顶信号/)).toBeNull();
  expect(bars[0].querySelector('.dn-prog-seg.is-exit-end.is-current')).toBeNull();

  // Short progress bar: stop ② (下跌中) active, titles only.
  expect(bars[1].getAttribute('aria-valuenow')).toBe('2');
  expect(bars[1].getAttribute('aria-valuemax')).toBe('4');
  expect(bars[1].getAttribute('aria-label')).toContain('阶段：下跌中');
  const shortStopTexts = Array.from(bars[1].querySelectorAll('.dn-prog-stop')).map(el => el.textContent);
  expect(shortStopTexts).toEqual(['进场', '下跌中', '接近止损', '离场']);
  expect(bars[1].querySelectorAll('.dn-prog-stop-detail')).toHaveLength(0);
  expect(within(bars[1]).queryByText(/T4 多头拥挤|止损 \/ 48h|较入场/)).toBeNull();

  // Single GET /api/library/cycles/open call (no per-symbol fan-out).
  const openCalls = m2Mock.history.get.filter(req => req.url === '/library/cycles/open');
  expect(openCalls).toHaveLength(1);

  // Also shows LIVE when disarmed if live still has open positions.
  cleanup();
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    armed: false,
    disarm_reason: 'user_stop',
    open_count: 1,
    positions: [
      {
        id: 1003,
        symbol: 'BTW-USDT-SWAP',
        side: 'long',
        status: 'open',
        entry_time: new Date(now - 20 * 60_000).toISOString(),
        entry_px: 0.45,
        current_px: 0.46,
        size: 100,
        sl_px: 0.405,
        pnl_usdt: 4.5,
        return_pct: 0.022,
        source: 'jev',
        exit_status: 'none',
        exit_signal: null,
        exit_signal_label: null,
      },
    ],
  }));
  renderDesk();
  const disarmedHero = await screen.findByRole('region', { name: '实盘绩效' });
  await within(disarmedHero).findByText('实盘');
  expect(within(disarmedHero).getByText(/已手动停/)).toBeTruthy();
  const disarmedHolding = screen.getByRole('region', { name: '下单' });
  expect(within(disarmedHolding).getByText('BTW')).toBeTruthy();
});

it('handles LIVE empty state, auto-disarm visibility, and disarmed live-closed history', async () => {
  const now = Date.now();
  // 1) Armed with 0 positions -> shows LIVE empty copy & skips /cycles/open.
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    armed: true,
    allow_long: true,
    auto_leverage: 2,
    pct: 0.1,
    daily_loss_pct: 0.03,
    positions: [],
    closed_trades: [],
  }));
  renderDesk();
  const heroArmedEmpty = await screen.findByRole('region', { name: '实盘绩效' });
  await within(heroArmedEmpty).findByText('实盘');
  const ordersArmedEmpty = await screen.findByRole('region', { name: '下单' });
  await within(ordersArmedEmpty).findByText('空仓观望 · 等待信号');
  expect(within(ordersArmedEmpty).getByText('Jev 从候选池前 12 中选 ≤5 个下单 · 实盘')).toBeTruthy();
  expect(within(ordersArmedEmpty).queryByText(/模拟盘/)).toBeNull();
  expect(m2Mock.history.get.filter(req => req.url === '/library/cycles/open')).toHaveLength(0);

  // 2) Auto-disarmed (daily_stop != user_stop) with 0 positions -> still shows LIVE + disarm warning.
  cleanup();
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    armed: false,
    disarm_reason: 'daily_stop',
    daily_loss_pct: 0.03,
    positions: [],
    closed_trades: [],
  }));
  renderDesk();
  const heroDisarmed = await screen.findByRole('region', { name: '实盘绩效' });
  await within(heroDisarmed).findByText('实盘');
  expect(within(heroDisarmed).getByText(/已自动停：日亏 3% · 实盘/)).toBeTruthy();
  const ordersDisarmed = await screen.findByRole('region', { name: '下单' });
  expect(within(ordersDisarmed).getByText('已自动停：日亏 3%')).toBeTruthy();

  // 3) Live user_stop with closed_trades -> shows disarmed empty copy + LIVE closed history.
  cleanup();
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    armed: false,
    disarm_reason: 'user_stop',
    positions: [],
    closed_trades: [
      {
        id: 777,
        symbol: 'TRUTH-USDT-SWAP',
        side: 'long',
        entry_time: new Date(now - 5 * 3_600_000).toISOString(),
        closed_at: new Date(now - 3_600_000).toISOString(),
        entry_px: 0.25,
        exit_px: 0.28,
        sl_px: 0.225,
        exit_reason: 'time',
        exit_signal: null,
        exit_signal_label: null,
        pnl_usdt: 12.0,
        return_pct: 0.12,
        source: 'jev',
      },
    ],
  }));
  renderDesk();
  const heroLiveClosed = await screen.findByRole('region', { name: '实盘绩效' });
  await within(heroLiveClosed).findByText('实盘');
  const ordersLiveClosed = await screen.findByRole('region', { name: '下单' });
  await within(ordersLiveClosed).findByText('实盘自动交易未开启 · 在账户页开启');
  expect(within(ordersLiveClosed).getByText('TRUTH')).toBeTruthy();
  expect(within(ordersLiveClosed).getByText('+$12.00')).toBeTruthy();
});

it('lights LONG warning/triggered stops and SHORT near-stop/triggered stops accurately', async () => {
  const now = Date.now();
  // Case A: LONG warning via drawdown <= -10% + SHORT near stop (current_px >= sl_px * 0.95).
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    armed: true,
    open_count: 2,
    positions: [
      {
        id: 2001,
        symbol: 'BTW-USDT-SWAP',
        side: 'long',
        status: 'open',
        entry_time: new Date(now - 60 * 60_000).toISOString(),
        entry_px: 0.44,
        current_px: 0.42,
        size: 100,
        sl_px: 0.396,
        pnl_usdt: -4.5,
        return_pct: -0.045,
        source: 'jev',
        exit_status: 'none',
        exit_signal: null,
        exit_signal_label: null,
      },
      {
        id: 2002,
        symbol: 'EDEN-USDT-SWAP',
        side: 'short',
        status: 'open',
        entry_time: new Date(now - 40 * 60_000).toISOString(),
        entry_px: 0.84,
        current_px: 0.87,
        size: 50,
        sl_px: 0.9,
        pnl_usdt: -3.2,
        return_pct: -0.036,
        source: 'jev',
        exit_status: 'none',
        exit_signal: null,
        exit_signal_label: null,
      },
    ],
  }));
  m2Mock.onGet('/library/cycles/open').reply(200, {
    cycles: [
      makeOpenCycle({
        symbol: 'BTW-USDT-SWAP',
        rise_type: 's1_slow',
        rise_now_pct: 41.2,
        drawdown_from_high_pct: -12.4,
        t3_platform_warning: false,
      }),
    ],
    total: 1,
    as_of: nowIso,
  });

  renderDesk();
  const ordersWarn = await screen.findByRole('region', { name: '下单' });
  await within(ordersWarn).findByText('见顶预警');
  const warnBars = within(ordersWarn).getAllByRole('progressbar');
  expect(warnBars[0].getAttribute('aria-valuenow')).toBe('3');
  expect(warnBars[0].getAttribute('aria-label')).toContain('距高点 −12.4%');
  expect(within(warnBars[0]).getByText('见顶预警')).toBeTruthy();
  expect(warnBars[1].getAttribute('aria-valuenow')).toBe('3');
  expect(within(warnBars[1]).getByText('接近止损')).toBeTruthy();

  // Case B: LONG triggered + SHORT triggered -> stop ④ lit on both.
  cleanup();
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    armed: true,
    open_count: 2,
    positions: [
      {
        id: 2003,
        symbol: 'BTW-USDT-SWAP',
        side: 'long',
        status: 'open',
        entry_time: new Date(now - 120 * 60_000).toISOString(),
        entry_px: 0.44,
        current_px: 0.51,
        size: 100,
        sl_px: 0.396,
        pnl_usdt: 15.9,
        return_pct: 0.159,
        source: 'jev',
        exit_status: 'triggered',
        exit_signal: 't1_blowoff',
        exit_signal_label: 'T1 爆空尖顶',
      },
      {
        id: 2004,
        symbol: 'EDEN-USDT-SWAP',
        side: 'short',
        status: 'open',
        entry_time: new Date(now - 90 * 60_000).toISOString(),
        entry_px: 0.84,
        current_px: 0.905,
        size: 50,
        sl_px: 0.9,
        pnl_usdt: -7.7,
        return_pct: -0.077,
        source: 'jev',
        exit_status: 'triggered',
        exit_signal: 'sl',
        exit_signal_label: '止损',
      },
    ],
  }));
  renderDesk();
  const ordersTrig = await screen.findByRole('region', { name: '下单' });
  await within(ordersTrig).findByText('见顶预警');
  const trigBars = within(ordersTrig).getAllByRole('progressbar');
  expect(trigBars[0].getAttribute('aria-valuenow')).toBe('4');
  expect(trigBars[0].getAttribute('aria-label')).toContain('触发：T1 爆空尖顶 · 平仓中');
  expect(trigBars[0].querySelector('.dn-prog-seg.is-exit-end.is-current')).not.toBeNull();
  expect(within(ordersTrig).getByText('触发：T1 爆空尖顶')).toBeTruthy();
  expect(trigBars[1].getAttribute('aria-valuenow')).toBe('4');
  expect(trigBars[1].getAttribute('aria-label')).toContain('触发：止损 · 平仓中');
  expect(within(ordersTrig).getByText('触发：止损')).toBeTruthy();
});

it('handles no-cycle fallback with null prices and open-cycles error state without breaking the card', async () => {
  const now = Date.now();
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    armed: true,
    open_count: 1,
    positions: [
      {
        id: 3001,
        symbol: 'MON-USDT-SWAP',
        side: 'long',
        status: 'open',
        entry_time: new Date(now - 15 * 60_000).toISOString(),
        entry_px: 1.25,
        current_px: null,
        size: 40,
        sl_px: null,
        pnl_usdt: null,
        return_pct: null,
        source: 'jev',
        exit_status: 'none',
        exit_signal: null,
        exit_signal_label: null,
      },
    ],
  }));
  m2Mock.onGet('/library/cycles/open').reply(200, { cycles: [], total: 0, as_of: nowIso });

  renderDesk();
  const ordersNoCycle = await screen.findByRole('region', { name: '下单' });
  await within(ordersNoCycle).findByText('无进行中周期数据');
  const bar = within(ordersNoCycle).getByRole('progressbar');
  expect(bar.getAttribute('aria-valuemax')).toBe('2');
  expect(within(bar).getByText('进场')).toBeTruthy();
  expect(within(bar).getByText('见顶离场')).toBeTruthy();
  expect(within(ordersNoCycle).getByText('止损 −10%：— (—)')).toBeTruthy();

  // Open-cycles API failure -> muted fallback text, card remains intact.
  cleanup();
  m2Mock.onGet('/library/cycles/open').reply(503, { detail: 'unavailable' });
  renderDesk();
  const ordersErr = await screen.findByRole('region', { name: '下单' });
  await within(ordersErr).findByText('阶段数据加载失败');
  expect(within(ordersErr).getByText('MON')).toBeTruthy();
});

it('selects WebGL renderer when available, falls back on webglcontextlost, and hides order conduits below 1100px', async () => {
  const prevWidth = window.innerWidth;
  let lost = false;
  const mockGl = {
    VERTEX_SHADER: 0x8b31,
    FRAGMENT_SHADER: 0x8b30,
    COMPILE_STATUS: 0x8b81,
    LINK_STATUS: 0x8b82,
    ARRAY_BUFFER: 0x8892,
    STATIC_DRAW: 0x88e4,
    BLEND: 0x0be2,
    SRC_ALPHA: 0x0302,
    ONE: 1,
    ONE_MINUS_SRC_ALPHA: 0x0303,
    DEPTH_TEST: 0x0b71,
    COLOR_BUFFER_BIT: 0x4000,
    FLOAT: 0x1406,
    LINES: 0x0001,
    TRIANGLES: 0x0004,
    POINTS: 0x0000,
    createShader: vi.fn(() => ({})),
    shaderSource: vi.fn(),
    compileShader: vi.fn(),
    getShaderParameter: vi.fn(() => true),
    deleteShader: vi.fn(),
    createProgram: vi.fn(() => ({})),
    attachShader: vi.fn(),
    linkProgram: vi.fn(),
    getProgramParameter: vi.fn(() => true),
    deleteProgram: vi.fn(),
    createBuffer: vi.fn(() => ({})),
    bindBuffer: vi.fn(),
    bufferData: vi.fn(),
    deleteBuffer: vi.fn(),
    getAttribLocation: vi.fn(() => 0),
    getUniformLocation: vi.fn(() => ({})),
    enable: vi.fn(),
    blendFuncSeparate: vi.fn(),
    disable: vi.fn(),
    isContextLost: vi.fn(() => lost),
    viewport: vi.fn(),
    clearColor: vi.fn(),
    clear: vi.fn(),
    useProgram: vi.fn(),
    uniform1f: vi.fn(),
    uniform2f: vi.fn(),
    uniform3f: vi.fn(),
    enableVertexAttribArray: vi.fn(),
    vertexAttribPointer: vi.fn(),
    drawArrays: vi.fn(),
  };

  Object.defineProperty(window, 'innerWidth', { configurable: true, writable: true, value: 1024 });
  const getCtxSpy = vi
    .spyOn(HTMLCanvasElement.prototype, 'getContext')
    .mockImplementation(((contextId: string) => (contextId === 'webgl' ? mockGl : null)) as unknown as HTMLCanvasElement['getContext']);

  try {
    const view = renderDesk();
    const starmap = await screen.findByRole('region', { name: '全市场星图' });
    await within(starmap).findByText('5 合约 · 候选 15 · 持仓 0');

    const stage = starmap.querySelector('.dn-torus-stage') as HTMLElement;
    await waitFor(() => {
      expect(stage.getAttribute('data-renderer')).toBe('webgl');
    });
    // Normal alpha blending for crisp individual ribbon strands and 4 static GPU buffers built once.
    expect(mockGl.blendFuncSeparate).toHaveBeenCalledWith(
      mockGl.SRC_ALPHA,
      mockGl.ONE_MINUS_SRC_ALPHA,
      mockGl.ONE,
      mockGl.ONE_MINUS_SRC_ALPHA,
    );
    expect(mockGl.bufferData).toHaveBeenCalledTimes(4);

    // Below 1100px -> order conduits canvas is hidden and inactive.
    const pulsesCanvas = view.container.querySelector('canvas.dn-order-pulses') as HTMLCanvasElement;
    expect(pulsesCanvas).not.toBeNull();
    expect(pulsesCanvas.getAttribute('data-conduits-active')).toBe('false');
    expect(pulsesCanvas.style.display).toBe('none');

    // Simulate webglcontextlost -> preventDefault called and automatic fallback to Canvas 2D.
    const glCanvas = starmap.querySelector('canvas.dn-torus-gl') as HTMLCanvasElement;
    lost = true;
    const lostEvent = new Event('webglcontextlost', { cancelable: true });
    glCanvas.dispatchEvent(lostEvent);
    expect(lostEvent.defaultPrevented).toBe(true);
    await waitFor(() => {
      expect(stage.getAttribute('data-renderer')).toBe('canvas');
    });
  } finally {
    getCtxSpy.mockRestore();
    Object.defineProperty(window, 'innerWidth', { configurable: true, writable: true, value: prevWidth });
  }
});

it('renders header bot chip text and tone for running, paused, and disarmed states', async () => {
  // 1) Default paused
  renderDesk();
  const pausedChip = await within(screen.getByRole('region', { name: '交易台概览' })).findByText('自动交易 已暂停');
  expect(pausedChip.className).toContain('is-paused');

  // 2) Running with directions
  cleanup();
  mock.onGet('/api/desk').reply(200, {
    ...deskFixture,
    header: {
      ...deskFixture.header,
      bot_enabled: true,
      bot_paused: false,
      bot_state: 'running',
      bot_directions: '多空',
      bot_disarm_reason: null,
    },
  });
  renderDesk();
  const runningChip = await within(screen.getByRole('region', { name: '交易台概览' })).findByText('自动交易 运行中 · 多空');
  expect(runningChip.className).toContain('is-running');

  // 3) Disarmed with mapped reason
  cleanup();
  mock.onGet('/api/desk').reply(200, {
    ...deskFixture,
    header: {
      ...deskFixture.header,
      bot_enabled: false,
      bot_paused: true,
      bot_state: 'disarmed',
      bot_directions: '多空',
      bot_disarm_reason: 'daily_stop',
    },
  });
  renderDesk();
  const disarmedChip = await within(screen.getByRole('region', { name: '交易台概览' })).findByText('自动停止 · 日亏停机');
  expect(disarmedChip.className).toContain('is-disarmed');
});

it('renders real-time performance strip with signed number colours, sample-size note, and 5s poll', async () => {
  expect(LIVE_AUTO_REFETCH_MS).toBe(5_000);

  // 1) Positive total, negative today, zero unrealized, < 30 closed trades -> "样本少"
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(
    200,
    makeLiveAutoFixture({
      armed: true,
      auto_leverage: 5,
      long_leverage: 5,
      short_leverage: 5,
      today_realized: -1.25,
      unrealized_pnl: 0,
      performance: {
        total_realized: 12.34,
        closed_count: 4,
        wins: 3,
        losses: 1,
        win_rate: 0.75,
        unrealized: 0,
        total: 12.34,
        today_realized: -1.25,
        fees_funding: -0.42,
        since: '2026-12-18T10:00:00Z',
        equity: 117.8,
        total_pct: 12.34 / (117.8 - 12.34),
      },
    }),
  );

  renderDesk();
  const hero = screen.getByRole('region', { name: '实盘绩效' });
  expect(within(hero).getByRole('heading', { level: 2, name: '◆ 实盘 · Jev 5 仓' })).toBeTruthy();
  const strip = await within(hero).findByLabelText('实盘实时收益');
  expect(within(screen.getByRole('region', { name: '下单' })).queryByLabelText('实盘实时收益')).toBeNull();

  const totalCell = strip.querySelector('[data-perf-metric="total"]') as HTMLElement;
  const winCell = strip.querySelector('[data-perf-metric="win-rate"]') as HTMLElement;
  const todayCell = strip.querySelector('[data-perf-metric="today"]') as HTMLElement;
  const uplCell = strip.querySelector('[data-perf-metric="unrealized"]') as HTMLElement;

  const totalNum = within(totalCell).getByText('+12.34 U');
  expect(totalNum.className).toContain('dn-hero-num');
  expect(totalNum.className).toContain('dn-up');
  const totalPct = within(totalCell).getByText('+11.7%');
  expect(totalPct.className).not.toContain('dn-up');
  expect(totalPct.className).not.toContain('dn-down');

  const winNum = within(winCell).getByText('75%');
  expect(winNum.className).not.toContain('dn-up');
  expect(winNum.className).not.toContain('dn-down');
  expect(within(winCell).getByText('3/4')).toBeTruthy();

  const todayNum = within(todayCell).getByText('−1.25 U');
  expect(todayNum.className).toContain('dn-down');

  const uplNum = within(uplCell).getByText('0.00 U');
  expect(uplNum.className).not.toContain('dn-up');
  expect(uplNum.className).not.toContain('dn-down');

  expect(
    within(strip).getByText('自 12-18 起 · 已平 4 笔 · 手续费+资金费 −0.42 U · 样本少'),
  ).toBeTruthy();
  expect(within(strip).getByText('实盘 · 5x · 每仓 = 总权益 ÷ 5 · 日亏 3% 自停')).toBeTruthy();

  // 2) >= 30 closed trades omits "样本少"; distinct long/short leverages show both sides; null total_pct handled cleanly
  cleanup();
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(
    200,
    makeLiveAutoFixture({
      armed: true,
      auto_leverage: 7,
      long_leverage: 7,
      short_leverage: 4,
      today_realized: 5.5,
      unrealized_pnl: -2.1,
      performance: {
        total_realized: -10,
        closed_count: 30,
        wins: 18,
        losses: 12,
        win_rate: 0.6,
        unrealized: -2.1,
        total: -12.1,
        today_realized: 5.5,
        fees_funding: -3.8,
        since: '2026-12-01T02:00:00Z',
        equity: 500,
        total_pct: null,
      },
    }),
  );
  renderDesk();
  const strip30 = await within(screen.getByRole('region', { name: '实盘绩效' })).findByLabelText(
    '实盘实时收益',
  );
  expect(within(strip30).getByText('−12.10 U').className).toContain('dn-down');
  expect(within(strip30).getByText('60%')).toBeTruthy();
  expect(within(strip30).getByText('18/30')).toBeTruthy();
  expect(within(strip30).getByText('+5.50 U').className).toContain('dn-up');
  expect(within(strip30).getByText('−2.10 U').className).toContain('dn-down');
  expect(within(strip30).getByText('实盘 · 多 7x · 空 4x · 每仓 = 总权益 ÷ 5 · 日亏 3% 自停')).toBeTruthy();
  expect(
    within(strip30).getByText('自 12-01 起 · 已平 30 笔 · 手续费+资金费 −3.80 U'),
  ).toBeTruthy();
  expect(within(strip30).queryByText(/样本少/)).toBeNull();
});

it('computes combined system health verdict as the worse of pipeline and quality', () => {
  const now = Date.parse(nowIso);
  const okPipe = makePipelineFixture();
  const warnPipe = makePipelineFixture({ degraded: true });
  const badPipe = makePipelineFixture({
    collector: { ...okPipe.collector!, heartbeat_age_seconds: 180 },
  });
  const okQual = makeQualityFixture();
  const warnQual = makeQualityFixture({ degraded: true });
  const badQual = makeQualityFixture({
    integrity: {
      runs: [{
        time: '2026-12-15T14:30:00Z',
        finished: '2026-12-15T14:30:20Z',
        failures: { missing_candles: { count: 12, symbols: ['SOL-USDT-SWAP'] } },
        errors: {},
        durations_ms: {},
        checks: ['missing_candles'],
        queue: null,
      }],
      latest: {
        time: '2026-12-15T14:30:00Z',
        finished: '2026-12-15T14:30:20Z',
        failures: { missing_candles: { count: 12, symbols: ['SOL-USDT-SWAP'] } },
        errors: {},
        durations_ms: {},
        checks: ['missing_candles'],
        queue: null,
      },
    },
  });

  expect(combineHealthVerdicts(okPipe, okQual, now).level).toBe('ok');
  expect(combineHealthVerdicts(okPipe, warnQual, now).level).toBe('warn');
  expect(combineHealthVerdicts(warnPipe, badQual, now).level).toBe('bad');
  expect(combineHealthVerdicts(badPipe, okQual, now).level).toBe('bad');
  expect(combineHealthVerdicts(undefined, undefined, now, { pipelineError: true }).level).toBe('unknown');
  expect(combineHealthVerdicts(okPipe, undefined, now, { qualityError: true }).level).toBe('unknown');
});

it('renders Desk header system health chip and opens 360px popover with pipeline and quality rows', async () => {
  const realNow = Date.now;
  vi.spyOn(Date, 'now').mockReturnValue(Date.parse(nowIso));
  try {
    apiMock.onGet('/status/pipeline').reply(200, makePipelineFixture({
      sources: {
        ...makePipelineFixture().sources!,
        book: { VALID: 17325, MISSING: 15 },
      },
    }));
    apiMock.onGet('/quality/overview').reply(200, makeQualityFixture({
      integrity: {
        runs: [{
          time: '2026-12-15T14:30:00Z',
          finished: '2026-12-15T14:30:20Z',
          failures: {
            missing_candles: { count: 12, symbols: ['JCT-USDT-SWAP'] },
            oldest_invalidation: { count: 1, symbols: ['AKE-USDT-SWAP'] },
          },
          errors: {},
          durations_ms: {},
          checks: ['missing_candles', 'oldest_invalidation'],
          queue: null,
        }],
        latest: {
          time: '2026-12-15T14:30:00Z',
          finished: '2026-12-15T14:30:20Z',
          failures: {
            missing_candles: { count: 12, symbols: ['JCT-USDT-SWAP'] },
            oldest_invalidation: { count: 1, symbols: ['AKE-USDT-SWAP'] },
          },
          errors: {},
          durations_ms: {},
          checks: ['missing_candles', 'oldest_invalidation'],
          queue: null,
        },
      },
      queue: {
        feature: { symbols: 3, minutes: 42, oldest_minute: '2026-12-15T14:00:00Z', oldest_pending_since: '2026-12-15T14:15:12Z' },
        basis: { rows: 5, oldest: null },
        cvd: { rows: 1, oldest_day: null },
      },
      events: {
        start: '2026-12-14T14:35:00Z',
        end: nowIso,
        groups: [
          { data_type: 'trade', issue_type: 'staleness', kind: 'silence', severity: 'warning', count: 120, suppressed: 0, symbols: 10, last_time: nowIso, hours: [] },
          { data_type: 'orderbook', issue_type: 'staleness', kind: null, severity: 'error', count: 3, suppressed: 0, symbols: 1, last_time: nowIso, hours: [] },
        ],
      },
    }));

    renderDesk();
    const banner = screen.getByRole('region', { name: '交易台概览' });
    const chip = await within(banner).findByRole('button', { name: '系统 异常' });
    expect(chip.getAttribute('data-health-level')).toBe('bad');
    expect(chip.getAttribute('title')).toContain('缺失 K 线');

    fireEvent.click(chip);
    const popover = await screen.findByLabelText('系统健康');
    expect(popover.getAttribute('data-desk-health')).toBe('popover');

    const pipeSec = within(popover).getByRole('region', { name: '数据管线' });
    expect(within(pipeSec).getByText('最新最终分钟')).toBeTruthy();
    expect(within(pipeSec).getByText(/落后 7\.2 分钟，预期约 7/)).toBeTruthy();
    expect(within(pipeSec).getByText('齐全')).toBeTruthy();
    expect(within(pipeSec).getByText('1,445')).toBeTruthy();
    expect(within(pipeSec).getByText('1.000')).toBeTruthy();
    expect(within(pipeSec).getByText('队列 120/10,000 · 暂停 0 次')).toBeTruthy();
    const sourcesGroup = within(pipeSec).getByLabelText('10 个数据源状态');
    expect(sourcesGroup.querySelectorAll('.dn-health-dot')).toHaveLength(10);
    expect(within(sourcesGroup).getByLabelText('盘口 注意')).toBeTruthy();

    const qualSec = within(popover).getByRole('region', { name: '数据质量' });
    expect(within(qualSec).getByText(/2 项异常/)).toBeTruthy();
    expect(within(qualSec).getByText('缺失 1m K 线、重算积压')).toBeTruthy();
    expect(within(qualSec).getByText('48 · 最久 20 分')).toBeTruthy();
    expect(within(qualSec).getByText('错误 3 · 警告 120')).toBeTruthy();

    expect(within(popover).getByText(/每 30 秒刷新 · 快照/)).toBeTruthy();
  } finally {
    Date.now = realNow;
  }
});

it('opens system health as a bottom sheet on 390px narrow viewports', async () => {
  narrowViewport = true;
  vi.spyOn(Date, 'now').mockReturnValue(Date.parse(nowIso));
  renderDesk();
  const chip = await within(screen.getByRole('region', { name: '交易台概览' })).findByRole('button', { name: '系统 正常' });
  fireEvent.click(chip);
  const sheet = await screen.findByRole('dialog', { name: '系统健康' });
  expect(sheet.getAttribute('data-desk-health')).toBe('sheet');
  expect(within(sheet).getByRole('region', { name: '数据管线' })).toBeTruthy();
  expect(within(sheet).getByRole('region', { name: '数据质量' })).toBeTruthy();
  fireEvent.click(within(sheet).getByRole('button', { name: '关闭系统健康' }));
  await waitFor(() => expect(screen.queryByRole('dialog', { name: '系统健康' })).toBeNull());
});

it('shows observation queue count and names in desk header and opens/closes dialog', async () => {
  const syms = ['BTC-USDT-SWAP', 'ETH-USDT-SWAP', 'HYPE-USDT-SWAP', 'ZEC-USDT-SWAP'];
  apiMock.onGet('/collection/modes').reply(200, {
    time: nowIso,
    reference_symbols: syms,
    candles_only_symbols: syms,
    current: syms.map(symbol => ({
      symbol,
      mode: 'candles_only',
      valid_from: '2026-12-20T00:00:00Z',
      valid_to: null,
      note: null,
    })),
    history: syms.map(symbol => ({
      symbol,
      mode: 'candles_only',
      valid_from: '2026-12-20T00:00:00Z',
      valid_to: null,
      note: null,
    })),
  });
  renderDesk();
  const header = screen.getByRole('region', { name: '交易台概览' });
  const btn = await within(header).findByRole('button', { name: '观察队列 4' });
  expect(btn.getAttribute('title')).toContain('BTC、ETH、HYPE、ZEC');

  fireEvent.click(btn);
  const dialog = await screen.findByRole('dialog', { name: '观察队列' });
  expect(within(dialog).getByText('BTC-USDT-SWAP')).toBeTruthy();
  expect(
    within(dialog).getByText(
      '“仅 K 线”的币只保留币安 1 分钟 K 线，其他数据暂停采集，停采期间的数据补不回来；“参考模式”仅作大盘参考，不参与信号排名。',
    ),
  ).toBeTruthy();

  fireEvent.click(within(dialog).getByRole('button', { name: '关闭观察队列' }));
  await waitFor(() => expect(screen.queryByRole('dialog', { name: '观察队列' })).toBeNull());
});

it('supports nested confirm dialog (Escape closes top only) and sends PUT from desk', async () => {
  apiMock.onGet('/collection/modes').reply(200, {
    time: nowIso,
    reference_symbols: ['BTC-USDT-SWAP'],
    candles_only_symbols: ['BTC-USDT-SWAP'],
    current: [
      {
        symbol: 'BTC-USDT-SWAP',
        mode: 'candles_only',
        valid_from: '2026-12-20T00:00:00Z',
        valid_to: null,
        note: null,
      },
    ],
    history: [
      {
        symbol: 'BTC-USDT-SWAP',
        mode: 'candles_only',
        valid_from: '2026-12-20T00:00:00Z',
        valid_to: null,
        note: null,
      },
    ],
  });
  apiMock
    .onPut('/collection/modes/SOL-USDT-SWAP')
    .reply(200, { effective_minute: '2026-12-15T14:38:00Z' });
  renderDesk();

  const btn = await within(screen.getByRole('region', { name: '交易台概览' })).findByRole(
    'button',
    { name: '观察队列 1' },
  );
  fireEvent.click(btn);
  const outer = await screen.findByRole('dialog', { name: '观察队列' });

  const input = await within(outer).findByRole('textbox', { name: '加入观察队列' });
  fireEvent.change(input, { target: { value: 'sol' } });
  fireEvent.submit(input.closest('form')!);

  const confirm = await screen.findByRole('dialog', { name: '确认采集范围变更' });
  expect(confirm.textContent).toContain('SOL-USDT-SWAP');
  expect(confirm.textContent).toContain('1 分钟 K 线');

  // Escape closes ONLY the top nested confirm dialog; outer observation dialog stays open
  fireEvent.keyDown(confirm, { key: 'Escape' });
  await waitFor(() =>
    expect(screen.queryByRole('dialog', { name: '确认采集范围变更' })).toBeNull(),
  );
  expect(screen.getByRole('dialog', { name: '观察队列' })).toBeTruthy();

  // Re-open confirm via primary button and confirm switch -> sends PUT with candles_only
  fireEvent.click(within(outer).getByRole('button', { name: '设为仅 K 线' }));
  const confirm2 = await screen.findByRole('dialog', { name: '确认采集范围变更' });
  fireEvent.click(within(confirm2).getByRole('button', { name: '确认切换' }));
  await waitFor(() => expect(apiMock.history.put).toHaveLength(1));
  expect(apiMock.history.put[0].url).toBe('/collection/modes/SOL-USDT-SWAP');
  expect(JSON.parse(apiMock.history.put[0].data)).toEqual({ mode: 'candles_only' });
});

it('shows fallback dash and remains clickable when observation queue query fails', async () => {
  apiMock.onGet('/collection/modes').reply(503, { detail: 'unavailable' });
  renderDesk();
  const header = screen.getByRole('region', { name: '交易台概览' });
  const btn = await within(header).findByRole('button', { name: '观察队列 —' });
  await waitFor(() => expect(btn.getAttribute('title')).toBe('观察队列暂不可用'));

  fireEvent.click(btn);
  const dialog = await screen.findByRole('dialog', { name: '观察队列' });
  expect(await within(dialog).findByRole('alert')).toBeTruthy();
  expect(within(dialog).getByRole('button', { name: '重试' })).toBeTruthy();
});

it('renders Binance fresh-start notice and clean empty states on 0-24h history', async () => {
  const freshDesk: DeskData = {
    generated_at: '2026-12-21T13:12:00Z',
    market_minute_at: '2026-12-21T13:11:00Z',
    header: {
      venue: 'binance',
      data_since: '2026-12-21T08:42:00Z',
      history_hours: 4.5,
      trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
      contracts: 512,
      latest_final_minute: '2026-12-21T13:05:00Z',
      open_up_cycles: 0,
      squeeze_count: 0,
      fall_squeeze_count: 0,
      avoid_count: 0,
      lit_count: 0,
      top_watch_24h_count: 0,
      bot_enabled: false,
      bot_paused: true,
      bot_state: 'paused',
      pipeline: { time: '2026-12-21T13:12:00Z', latest_final_minute: '2026-12-21T13:05:00Z' },
    },
    default_symbol: '1000PEPE-USDT-SWAP',
    stars: [
      {
        symbol: '1000PEPE-USDT-SWAP', live_phase: 'range', color_band: 'other', vol_x: null, rank: null,
        price: 0.00001182, change_24h: null, cycle_rise: null, oi_coins_multiple: null,
        ls: 1.02, tp: 0.98, funding: 0.0001, oi: 2_500_000, oi_coins: 211_505_922_165,
        squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: false,
      },
    ],
    feed: [],
    heat_mode: 'top_liq',
    heat_end: '2026-12-21T13:10:00Z',
    heat: [],
    paper: {
      top_watch: { window_days: 30, n: 0, settled: 0, win: 0, lose: 0, neither: 0, mean_short_return_24h: null },
      rocket: {
        window_days: 60, n: 0, settled: 0, blocked_n: 0,
        mean_x1: null, mean_x2: null, mean_rand_x1: null, mean_rand_x2: null, win_share_x1: null,
      },
    },
  };
  mock.resetHandlers();
  mock.onGet('/api/desk').reply(200, freshDesk);
  mock.onGet(/\/api\/desk\/chart\/.+/).reply(200, {
    symbol: '1000PEPE-USDT-SWAP',
    bar: '1H',
    watch_line: null,
    buckets: [],
    phase_portrait: null,
  });
  mock.onGet('/api/picks/slots').reply(200, {
    ...makeSlotsFixture(),
    total_candidates: 0,
    slots: [],
  });
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    venue: 'binance',
    trading_disabled: true,
    trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
    positions: [],
    closed_trades: [],
  }));

  renderDesk();
  const venueBar = await screen.findByRole('note');
  expect(within(venueBar).getByText('币安')).toBeTruthy();
  expect(within(venueBar).getByText('数据自 12-21 起重新积累 · 4.5 小时')).toBeTruthy();
  expect(within(venueBar).getByText('积累中')).toBeTruthy();
  expect(await screen.findByText('积累中 · 暂无符合规则的币')).toBeTruthy();
  expect(await screen.findByText('仅供观察 · 交易已停用')).toBeTruthy();
  expect(await screen.findByText('数据积累中，暂无上涨周期相位数据')).toBeTruthy();
  expect(await screen.findByText('交易已停用 · OKX 下单已停用')).toBeTruthy();
});

it('keeps venue pill until 720h and phase text until 600h while short panels end at 24h', async () => {
  const midDesk: DeskData = {
    generated_at: '2026-12-24T13:12:00Z',
    market_minute_at: '2026-12-24T13:11:00Z',
    header: {
      venue: 'binance',
      data_since: '2026-12-21T08:42:00Z',
      history_hours: 72,
      trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
      contracts: 512,
      latest_final_minute: '2026-12-24T13:05:00Z',
      open_up_cycles: 0,
      squeeze_count: 0,
      fall_squeeze_count: 0,
      avoid_count: 0,
      lit_count: 0,
      top_watch_24h_count: 0,
      bot_enabled: false,
      bot_paused: true,
      bot_state: 'paused',
      pipeline: { time: '2026-12-24T13:12:00Z', latest_final_minute: '2026-12-24T13:05:00Z' },
    },
    default_symbol: '1000PEPE-USDT-SWAP',
    stars: [
      {
        symbol: '1000PEPE-USDT-SWAP', live_phase: 'range', color_band: 'other', vol_x: null, rank: null,
        price: 0.00001182, change_24h: null, cycle_rise: null, oi_coins_multiple: null,
        ls: 1.02, tp: 0.98, funding: 0.0001, oi: 2_500_000, oi_coins: 211_505_922_165,
        squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: false,
      },
    ],
    feed: [],
    heat_mode: 'top_liq',
    heat_end: '2026-12-24T13:10:00Z',
    heat: [],
    paper: {
      top_watch: { window_days: 30, n: 0, settled: 0, win: 0, lose: 0, neither: 0, mean_short_return_24h: null },
      rocket: {
        window_days: 60, n: 0, settled: 0, blocked_n: 0,
        mean_x1: null, mean_x2: null, mean_rand_x1: null, mean_rand_x2: null, win_share_x1: null,
      },
    },
  };
  mock.resetHandlers();
  mock.onGet('/api/desk').reply(200, midDesk);
  mock.onGet(/\/api\/desk\/chart\/.+/).reply(200, {
    symbol: '1000PEPE-USDT-SWAP', bar: '1H', watch_line: null, buckets: [], phase_portrait: null,
  });
  mock.onGet('/api/picks/slots').reply(200, {
    ...makeSlotsFixture(), total_candidates: 0, slots: [], venue: 'binance', trading_disabled: true,
  });
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    venue: 'binance', trading_disabled: true, trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
    positions: [], closed_trades: [],
  }));

  renderDesk();
  const venueBar = await screen.findByRole('note');
  expect(within(venueBar).getByText('积累中')).toBeTruthy();
  expect(await screen.findByText('数据积累中，暂无上涨周期相位数据')).toBeTruthy();
  expect(await screen.findByText('暂无符合规则的币')).toBeTruthy();
  expect(await screen.findByText('仅供观察 · 交易已停用')).toBeTruthy();

  cleanup();
  mock.resetHandlers();
  mock.onGet('/api/desk').reply(200, {
    ...midDesk,
    header: { ...midDesk.header, history_hours: 601 },
  });
  mock.onGet(/\/api\/desk\/chart\/.+/).reply(200, {
    symbol: '1000PEPE-USDT-SWAP', bar: '1H', watch_line: null, buckets: [], phase_portrait: null,
  });
  mock.onGet('/api/picks/slots').reply(200, {
    ...makeSlotsFixture(), total_candidates: 0, slots: [], venue: 'binance', trading_disabled: true,
  });
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    venue: 'binance', trading_disabled: true, trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
    positions: [], closed_trades: [],
  }));
  renderDesk();
  const venueBar601 = await screen.findByRole('note');
  expect(within(venueBar601).getByText('积累中')).toBeTruthy();
  expect(await screen.findByText('近 7 天暂无上涨周期相位数据')).toBeTruthy();
});

it('renders archive-history Binance notice without accumulating pill after publish', async () => {
  const publishedDesk: DeskData = {
    generated_at: '2026-12-21T16:00:00Z',
    market_minute_at: '2026-12-21T15:59:00Z',
    header: {
      venue: 'binance',
      data_since: '2026-11-05T00:00:00Z',
      history_hours: 1120,
      trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
      contracts: 512,
      latest_final_minute: '2026-12-21T15:53:00Z',
      open_up_cycles: 0,
      squeeze_count: 0,
      fall_squeeze_count: 0,
      avoid_count: 0,
      lit_count: 0,
      top_watch_24h_count: 0,
      bot_enabled: false,
      bot_paused: true,
      bot_state: 'paused',
      pipeline: { time: '2026-12-21T16:00:00Z', latest_final_minute: '2026-12-21T15:53:00Z' },
    },
    default_symbol: '1000PEPE-USDT-SWAP',
    stars: [
      {
        symbol: '1000PEPE-USDT-SWAP', live_phase: 'range', color_band: 'other', vol_x: null, rank: null,
        price: 0.00001182, change_24h: null, cycle_rise: null, oi_coins_multiple: null,
        ls: 1.02, tp: 0.98, funding: 0.0001, oi: 2_500_000, oi_coins: 211_505_922_165,
        squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: false,
      },
    ],
    feed: [],
    heat_mode: 'top_liq',
    heat_end: '2026-12-21T15:58:00Z',
    heat: [],
    paper: {
      top_watch: { window_days: 30, n: 0, settled: 0, win: 0, lose: 0, neither: 0, mean_short_return_24h: null },
      rocket: {
        window_days: 60, n: 0, settled: 0, blocked_n: 0,
        mean_x1: null, mean_x2: null, mean_rand_x1: null, mean_rand_x2: null, win_share_x1: null,
      },
    },
  };
  mock.resetHandlers();
  mock.onGet('/api/desk').reply(200, publishedDesk);
  mock.onGet(/\/api\/desk\/chart\/.+/).reply(200, {
    symbol: '1000PEPE-USDT-SWAP', bar: '1H', watch_line: null, buckets: [], phase_portrait: null,
  });
  mock.onGet('/api/picks/slots').reply(200, {
    ...makeSlotsFixture(), total_candidates: 0, slots: [], venue: 'binance', trading_disabled: true,
  });
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    venue: 'binance', trading_disabled: true, trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
    positions: [], closed_trades: [],
  }));

  renderDesk();
  const venueBar = await screen.findByRole('note');
  expect(within(venueBar).getByText('币安')).toBeTruthy();
  expect(within(venueBar).getByText('数据自 11-05 起 · 12-21 前无爆仓和盘口数据')).toBeTruthy();
  expect(within(venueBar).queryByText('积累中')).toBeNull();
  expect(await screen.findByText('近 7 天暂无上涨周期相位数据')).toBeTruthy();
  expect(await screen.findByText('暂无符合规则的币')).toBeTruthy();
});

it('clears OKX positions, closed trades, star map held count, and left hero performance on Binance but keeps them on OKX', async () => {
  const now = Date.now();
  const okxPositions: LiveAutoPosition[] = [
    {
      id: 701, symbol: 'SOL-USDT-SWAP', side: 'long', status: 'open',
      entry_time: new Date(now - 3 * 3_600_000).toISOString(),
      entry_px: 184.2, current_px: 188.4, size: 5, sl_px: 165.8,
      pnl_usdt: 31.2, return_pct: 0.0228, source: 'jev',
      exit_status: 'none', exit_signal: null, exit_signal_label: null,
    },
    {
      id: 702, symbol: 'WIF-USDT-SWAP', side: 'short', status: 'open',
      entry_time: new Date(now - 2 * 3_600_000).toISOString(),
      entry_px: 1.91, current_px: 1.842, size: 200, sl_px: 2.1,
      pnl_usdt: 24.6, return_pct: 0.0356, source: 'jev',
      exit_status: 'none', exit_signal: null, exit_signal_label: null,
    },
    {
      id: 703, symbol: 'SUI-USDT-SWAP', side: 'long', status: 'open',
      entry_time: new Date(now - 1 * 3_600_000).toISOString(),
      entry_px: 4.02, current_px: 4.125, size: 100, sl_px: 3.62,
      pnl_usdt: 17.6, return_pct: 0.0261, source: 'jev',
      exit_status: 'none', exit_signal: null, exit_signal_label: null,
    },
  ];
  const okxClosed: LiveAutoClosedTrade[] = [
    {
      id: 690, symbol: 'DOGE-USDT-SWAP', side: 'long',
      entry_time: new Date(now - 18 * 3_600_000).toISOString(),
      closed_at: new Date(now - 10 * 3_600_000).toISOString(),
      entry_px: 0.301, exit_px: 0.3185, sl_px: 0.271,
      exit_reason: 'signal', exit_signal: 't1_blowoff', exit_signal_label: 'T1 爆空尖顶',
      pnl_usdt: 42.8, return_pct: 0.058, source: 'jev',
    },
    {
      id: 689, symbol: 'LINK-USDT-SWAP', side: 'short',
      entry_time: new Date(now - 26 * 3_600_000).toISOString(),
      closed_at: new Date(now - 16 * 3_600_000).toISOString(),
      entry_px: 23.9, exit_px: 23.18, sl_px: 26.3,
      exit_reason: 'signal', exit_signal: 't4_long_crowd', exit_signal_label: 'T4 多头拥挤',
      pnl_usdt: 15.4, return_pct: 0.03, source: 'jev',
    },
  ];
  const okxPerf: LiveAutoPerformance = {
    total_realized: 339.1,
    closed_count: 8,
    wins: 5,
    losses: 3,
    win_rate: 0.625,
    unrealized: 73.4,
    total: 412.5,
    today_realized: 58.2,
    fees_funding: -6.4,
    since: '2026-12-18T00:00:00Z',
    equity: 12345.67,
    total_pct: 0.034,
  };
  const baseDesk: DeskData = {
    generated_at: '2026-12-21T13:12:00Z',
    market_minute_at: '2026-12-21T13:11:00Z',
    header: {
      venue: 'binance',
      data_since: '2026-12-21T08:42:00Z',
      history_hours: 4.5,
      trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
      contracts: 3,
      latest_final_minute: '2026-12-21T13:05:00Z',
      open_up_cycles: 0, squeeze_count: 0, fall_squeeze_count: 0,
      avoid_count: 0, lit_count: 0, top_watch_24h_count: 0,
      bot_enabled: false, bot_paused: true, bot_state: 'paused',
      pipeline: { time: '2026-12-21T13:12:00Z', latest_final_minute: '2026-12-21T13:05:00Z' },
    },
    default_symbol: '1000PEPE-USDT-SWAP',
    stars: [
      {
        symbol: '1000PEPE-USDT-SWAP', live_phase: 'range', color_band: 'other', vol_x: null, rank: null,
        price: 0.00001182, change_24h: null, cycle_rise: null, oi_coins_multiple: null,
        ls: 1.02, tp: 0.98, funding: 0.0001, oi: 2_500_000, oi_coins: 211_505_922_165,
        squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: false,
      },
      {
        symbol: 'SOL-USDT-SWAP', live_phase: 'range', color_band: 'other', vol_x: null, rank: null,
        price: 188.4, change_24h: null, cycle_rise: null, oi_coins_multiple: null,
        ls: 1.0, tp: 1.0, funding: 0.0001, oi: 5_000_000, oi_coins: 26_500,
        squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: false,
      },
      {
        symbol: 'WIF-USDT-SWAP', live_phase: 'range', color_band: 'other', vol_x: null, rank: null,
        price: 1.842, change_24h: null, cycle_rise: null, oi_coins_multiple: null,
        ls: 1.0, tp: 1.0, funding: 0.0001, oi: 1_500_000, oi_coins: 814_000,
        squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: false,
      },
    ],
    feed: [],
    heat_mode: 'top_liq',
    heat_end: '2026-12-21T13:10:00Z',
    heat: [],
    paper: {
      top_watch: { window_days: 30, n: 0, settled: 0, win: 0, lose: 0, neither: 0, mean_short_return_24h: null },
      rocket: {
        window_days: 60, n: 0, settled: 0, blocked_n: 0,
        mean_x1: null, mean_x2: null, mean_rand_x1: null, mean_rand_x2: null, win_share_x1: null,
      },
    },
  };

  // 1) venue=binance with 3 open OKX positions, 2 closed trades, and performance -> all cleared on Desk.
  mock.resetHandlers();
  mock.onGet('/api/desk').reply(200, baseDesk);
  mock.onGet(/\/api\/desk\/chart\/.+/).reply(200, {
    symbol: '1000PEPE-USDT-SWAP', bar: '1H', watch_line: null, buckets: [], phase_portrait: null,
  });
  mock.onGet('/api/picks/slots').reply(200, {
    ...makeSlotsFixture(), total_candidates: 0, slots: [], venue: 'binance', trading_disabled: true,
  });
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    venue: 'binance',
    trading_disabled: true,
    trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
    armed: false,
    max_positions: 5,
    open_count: 3,
    today_realized: 58.2,
    unrealized_pnl: 73.4,
    performance: okxPerf,
    positions: okxPositions,
    closed_trades: okxClosed,
  }));

  renderDesk();
  const ordersBn = await screen.findByRole('region', { name: '下单' });
  expect(await within(ordersBn).findByText('0/5 持仓')).toBeTruthy();
  expect(within(ordersBn).getByText('交易已停用 · OKX 下单已停用')).toBeTruthy();
  expect(within(ordersBn).queryByText('近 5 笔平仓')).toBeNull();
  for (const sym of ['SOL', 'WIF', 'SUI', 'DOGE', 'LINK']) {
    expect(within(ordersBn).queryByText(sym)).toBeNull();
  }
  const starMapBn = screen.getByRole('region', { name: '全市场星图' });
  expect(within(starMapBn).getByText('3 合约 · 候选 0 · 持仓 0')).toBeTruthy();

  const heroBn = screen.getByRole('region', { name: '实盘绩效' });
  expect(within(heroBn).getByText('总收益')).toBeTruthy();
  expect(within(heroBn).getByText('—')).toBeTruthy();
  expect(within(heroBn).getByText('当前数据源为币安，OKX 下单已停用')).toBeTruthy();
  expect(within(heroBn).queryByText('胜率')).toBeNull();
  expect(within(heroBn).queryByText('今日')).toBeNull();
  expect(within(heroBn).queryByText('浮盈')).toBeNull();
  expect(heroBn.querySelector('.dn-hero-settings')).toBeNull();
  expect(heroBn.textContent).not.toContain('每仓 =');
  expect(heroBn.textContent).not.toContain('已平');
  expect(heroBn.textContent).not.toContain('412.5');
  expect(heroBn.textContent).not.toContain('+3.4%');

  // 2) Same fixture with venue=okx (trading_disabled: false) still shows positions, closed trades, and performance.
  cleanup();
  mock.resetHandlers();
  mock.onGet('/api/desk').reply(200, {
    ...baseDesk,
    header: { ...baseDesk.header, venue: 'okx', data_since: null, history_hours: null, trading_disabled_reason: null },
  });
  mock.onGet(/\/api\/desk\/chart\/.+/).reply(200, {
    symbol: '1000PEPE-USDT-SWAP', bar: '1H', watch_line: null, buckets: [], phase_portrait: null,
  });
  mock.onGet('/api/picks/slots').reply(200, {
    ...makeSlotsFixture(), total_candidates: 0, slots: [], venue: 'okx', trading_disabled: false,
  });
  mock.onGet('/api/library/cycles/open').reply(200, { cycles: [], total: 0 });
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture({
    venue: 'okx',
    trading_disabled: false,
    trading_disabled_reason: null,
    armed: true,
    allow_long: true,
    allow_short: true,
    max_positions: 5,
    open_count: 3,
    today_realized: 58.2,
    unrealized_pnl: 73.4,
    performance: okxPerf,
    positions: okxPositions,
    closed_trades: okxClosed,
  }));

  renderDesk();
  const ordersOkx = await screen.findByRole('region', { name: '下单' });
  expect(await within(ordersOkx).findByText('3/5 持仓')).toBeTruthy();
  expect(within(ordersOkx).getByText('SOL')).toBeTruthy();
  expect(within(ordersOkx).getByText('WIF')).toBeTruthy();
  expect(within(ordersOkx).getByText('SUI')).toBeTruthy();
  expect(within(ordersOkx).getByText('近 5 笔平仓')).toBeTruthy();
  expect(within(ordersOkx).getByText('DOGE')).toBeTruthy();

  const starMapOkx = screen.getByRole('region', { name: '全市场星图' });
  expect(within(starMapOkx).getByText('3 合约 · 候选 0 · 持仓 3')).toBeTruthy();

  const heroOkx = screen.getByRole('region', { name: '实盘绩效' });
  expect(within(heroOkx).getByText('胜率')).toBeTruthy();
  expect(within(heroOkx).getByText('今日')).toBeTruthy();
  expect(within(heroOkx).getByText('浮盈')).toBeTruthy();
  expect(heroOkx.querySelector('.dn-hero-settings')).not.toBeNull();
  expect(heroOkx.textContent).toContain('每仓 =');
  expect(heroOkx.textContent).toContain('412.5');
});

const makeBinancePipelineFixture = (overrides: Partial<PipelineStatus> = {}): PipelineStatus =>
  makePipelineFixture({
    venue: 'binance',
    expected_symbols: 512,
    window_rows: 512 * 60,
    window_final_rows: 512 * 60,
    sources: {
      trade: { VALID: 512 * 60 },
      book: { VALID: 512 * 60 },
      obi: { VALID: 512 * 60 },
      oi: { VALID: 512 * 60 },
      funding: { VALID: 512 * 60 },
      basis: { VALID: 512 * 60 },
      liq: { NONE_OBSERVED: 512 * 60 },
      als: { VALID: 512 * 60 },
      tls: { NOT_COLLECTED: 512 * 60 },
      tps: { VALID: 512 * 60 },
    },
    collector: {
      heartbeat_age_seconds: 4,
      instruments: 512,
      streams: { kline: Date.parse(nowIso) / 1000 - 5, mark: Date.parse(nowIso) / 1000 - 5 },
      write: null,
      loop: null,
      book_rest: null,
      mark_index: null,
      long_short: null,
      completeness: null,
    },
    ...overrides,
  });

const makeBinanceIntegrityRun = (overrides: Partial<IntegrityRun> = {}): IntegrityRun => ({
  time: '2026-12-15T14:30:12Z',
  finished: '2026-12-15T14:30:14Z',
  failures: {},
  errors: {},
  durations_ms: {
    missing_candles: 320,
    missing_features: 180,
    bad_ohlc: 90,
    late_final: 65,
    missing_book: 240,
    missing_oi: 210,
    missing_ratio: 195,
    recompute: 410,
  },
  checks: binanceChecks.map(c => c.key),
  queue: null,
  ...overrides,
});

it('shows waiting-for-first-check grey state for Binance when integrity runs are empty', async () => {
  const realNow = Date.now;
  vi.spyOn(Date, 'now').mockReturnValue(Date.parse(nowIso));
  try {
    const bnPipeline = makeBinancePipelineFixture();
    const emptyQuality: QualityOverview = {
      time: nowIso,
      integrity: { runs: [], latest: null },
      queue: null,
      events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
      degraded: false,
    };

    expect(combineHealthVerdicts(bnPipeline, emptyQuality, Date.parse(nowIso)).level).toBe('ok');

    apiMock.onGet('/status/pipeline').reply(200, bnPipeline);
    apiMock.onGet('/quality/overview').reply(200, emptyQuality);

    renderDesk();
    const banner = screen.getByRole('region', { name: '交易台概览' });
    const chip = await within(banner).findByRole('button', { name: '系统 正常' });
    expect(chip.getAttribute('data-health-level')).toBe('ok');

    fireEvent.click(chip);
    const popover = await screen.findByLabelText('系统健康');
    expect(within(popover).queryByText('币安模式未启用')).toBeNull();
    const integrityRow = within(popover).getByText('最近完整性检查').closest('.dn-health-row') as HTMLElement;
    expect(within(integrityRow).getByText('等待首次检查')).toBeTruthy();
    const dot = integrityRow.querySelector('.dn-health-dot');
    expect(dot?.className).toContain('is-unknown');
    expect(dot?.getAttribute('aria-label')).toBe('未知');

    expect(within(popover).getByText('币安模式直算')).toBeTruthy();
    const sourcesGroup = within(popover).getByLabelText('10 个数据源状态');
    expect(within(sourcesGroup).getByLabelText('大户多空比（人数） 正常')).toBeTruthy();
  } finally {
    Date.now = realNow;
  }
});

it('shows green pass state for Binance when recent integrity run has no failures', async () => {
  const realNow = Date.now;
  const now = Date.parse(nowIso);
  vi.spyOn(Date, 'now').mockReturnValue(now);
  try {
    const bnPipeline = makeBinancePipelineFixture();
    const run = makeBinanceIntegrityRun();
    const passQuality: QualityOverview = {
      time: nowIso,
      integrity: { runs: [run], latest: run },
      queue: null,
      events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
      degraded: false,
    };

    expect(combineHealthVerdicts(bnPipeline, passQuality, now).level).toBe('ok');

    apiMock.onGet('/status/pipeline').reply(200, bnPipeline);
    apiMock.onGet('/quality/overview').reply(200, passQuality);

    renderDesk();
    const banner = screen.getByRole('region', { name: '交易台概览' });
    const chip = await within(banner).findByRole('button', { name: '系统 正常' });
    expect(chip.getAttribute('data-health-level')).toBe('ok');

    fireEvent.click(chip);
    const popover = await screen.findByLabelText('系统健康');
    const integrityRow = within(popover).getByText('最近完整性检查').closest('.dn-health-row') as HTMLElement;
    expect(within(integrityRow).getByText(/· 通过$/)).toBeTruthy();
    const dot = integrityRow.querySelector('.dn-health-dot');
    expect(dot?.className).toContain('is-ok');
    expect(dot?.getAttribute('aria-label')).toBe('正常');
  } finally {
    Date.now = realNow;
  }
});

it('marks Binance red on non-soft-gap failures (both chip and row) and warn on check timeouts', async () => {
  const realNow = Date.now;
  const now = Date.parse(nowIso);
  vi.spyOn(Date, 'now').mockReturnValue(now);
  try {
    const bnPipeline = makeBinancePipelineFixture();
    const failRun = makeBinanceIntegrityRun({
      failures: {
        missing_book: { count: 4, minute_count: 1, symbols: ['BTC-USDT-SWAP'] },
        recompute: { count: 1, minute_count: 1, symbols: ['ETH-USDT-SWAP'] },
      },
    });
    const failQuality: QualityOverview = {
      time: nowIso,
      integrity: { runs: [failRun], latest: failRun },
      queue: null,
      events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
      degraded: false,
    };

    const failVerdict = combineHealthVerdicts(bnPipeline, failQuality, now);
    expect(failVerdict.level).toBe('bad');
    expect(failVerdict.firstReason).toBe('缺盘口、重算不一致');

    const timeoutRun = makeBinanceIntegrityRun({
      errors: { missing_oi: 'TimeoutError' },
    });
    const timeoutQuality: QualityOverview = {
      time: nowIso,
      integrity: { runs: [timeoutRun], latest: timeoutRun },
      queue: null,
      events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
      degraded: false,
    };
    const timeoutVerdict = combineHealthVerdicts(bnPipeline, timeoutQuality, now);
    expect(timeoutVerdict.level).toBe('warn');
    expect(timeoutVerdict.firstReason).toBe('缺持仓量检查超时');

    apiMock.onGet('/status/pipeline').reply(200, bnPipeline);
    apiMock.onGet('/quality/overview').reply(200, failQuality);

    renderDesk();
    const banner = screen.getByRole('region', { name: '交易台概览' });
    const chip = await within(banner).findByRole('button', { name: '系统 异常' });
    expect(chip.getAttribute('data-health-level')).toBe('bad');
    expect(within(chip).getByText('缺盘口、重算不一致')).toBeTruthy();

    fireEvent.click(chip);
    const popover = await screen.findByLabelText('系统健康');
    const integrityRow = within(popover).getByText('最近完整性检查').closest('.dn-health-row') as HTMLElement;
    expect(within(integrityRow).getByText(/· 2 项异常$/)).toBeTruthy();
    expect(within(integrityRow).getByText('缺盘口、重算不一致')).toBeTruthy();
    const dot = integrityRow.querySelector('.dn-health-dot');
    expect(dot?.className).toContain('is-bad');
    expect(dot?.getAttribute('aria-label')).toBe('异常');
  } finally {
    Date.now = realNow;
  }
});

it('classifies Binance soft-gap failures as yellow (小缺口) and escalates past thresholds to red on chip and row', async () => {
  const realNow = Date.now;
  const now = Date.parse(nowIso);
  vi.spyOn(Date, 'now').mockReturnValue(now);
  try {
    const bnPipeline = makeBinancePipelineFixture();

    // Production restart case: missing_book 508 + missing_oi 508 on 1 minute -> YELLOW 小缺口
    const restartRun = makeBinanceIntegrityRun({
      failures: {
        missing_book: {
          count: 508,
          minute_count: 1,
          symbols: ['BTC-USDT-SWAP'],
          minutes: ['2026-12-15T11:52:00+00:00'],
        },
        missing_oi: {
          count: 508,
          minute_count: 1,
          symbols: ['BTC-USDT-SWAP'],
          minutes: ['2026-12-15T11:52:00+00:00'],
        },
      },
    });
    const restartQuality: QualityOverview = {
      time: nowIso,
      integrity: { runs: [restartRun], latest: restartRun },
      queue: null,
      events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
      degraded: false,
    };

    const restartSummary = summarizeBinanceIntegrity(restartRun, now);
    expect(restartSummary.chipLevel).toBe('warn');
    expect(restartSummary.rowLevel).toBe('warn');
    expect(restartSummary.value).toMatch(/· 小缺口$/);
    expect(restartSummary.sub).toBe('缺盘口 1 分钟、缺持仓量 1 分钟');
    const restartVerdict = combineHealthVerdicts(bnPipeline, restartQuality, now);
    expect(restartVerdict.level).toBe('warn');
    expect(restartVerdict.firstReason).toBe('缺盘口 1 分钟、缺持仓量 1 分钟');

    apiMock.onGet('/status/pipeline').reply(200, bnPipeline);
    apiMock.onGet('/quality/overview').reply(200, restartQuality);

    renderDesk();
    const banner = screen.getByRole('region', { name: '交易台概览' });
    const chip = await within(banner).findByRole('button', { name: '系统 注意' });
    expect(chip.getAttribute('data-health-level')).toBe('warn');
    expect(within(chip).getByText('缺盘口 1 分钟、缺持仓量 1 分钟')).toBeTruthy();

    fireEvent.click(chip);
    const popover = await screen.findByLabelText('系统健康');
    const integrityRow = within(popover).getByText('最近完整性检查').closest('.dn-health-row') as HTMLElement;
    expect(within(integrityRow).getByText(/· 小缺口$/)).toBeTruthy();
    expect(within(integrityRow).getByText('缺盘口 1 分钟、缺持仓量 1 分钟')).toBeTruthy();
    const dot = integrityRow.querySelector('.dn-health-dot');
    expect(dot?.className).toContain('is-warn');
    expect(dot?.getAttribute('aria-label')).toBe('注意');

    // Threshold boundaries:
    // - missing_book / missing_oi / missing_ratio: minute_count <= 2 OR count <= 20 => warn; else bad
    expect(binanceFailureSeverity('missing_book', { count: 1016, minute_count: 2, symbols: [] })).toBe('warn');
    expect(binanceFailureSeverity('missing_ratio', { count: 1, minute_count: 1, symbols: [] })).toBe('warn');
    expect(binanceFailureSeverity('missing_ratio', { count: 20, minute_count: 5, symbols: [] })).toBe('warn');
    expect(binanceFailureSeverity('missing_book', { count: 21, minute_count: 3, symbols: [] })).toBe('bad');
    expect(binanceFailureSeverity('missing_oi', { count: 500, minute_count: 3, symbols: [] })).toBe('bad');
    expect(binanceFailureSeverity('missing_ratio', { count: 21, minute_count: 3, symbols: [] })).toBe('bad');

    // All non-soft-gap checks stay RED even with count=1, minute_count=1
    for (const redKey of ['missing_candles', 'missing_features', 'bad_ohlc', 'late_final', 'recompute']) {
      expect(binanceFailureSeverity(redKey, { count: 1, minute_count: 1, symbols: [] })).toBe('bad');
    }

    // Beyond soft-gap threshold -> RED on both chip and row with "N 项异常"
    const heavyGapRun = makeBinanceIntegrityRun({
      failures: {
        missing_book: { count: 21, minute_count: 3, symbols: ['BTC-USDT-SWAP'] },
      },
    });
    const heavySummary = summarizeBinanceIntegrity(heavyGapRun, now);
    expect(heavySummary.chipLevel).toBe('bad');
    expect(heavySummary.rowLevel).toBe('bad');
    expect(heavySummary.value).toMatch(/· 1 项异常$/);
    expect(heavySummary.sub).toBe('缺盘口');
    expect(
      combineHealthVerdicts(
        bnPipeline,
        {
          time: nowIso,
          integrity: { runs: [heavyGapRun], latest: heavyGapRun },
          queue: null,
          events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
          degraded: false,
        },
        now,
      ).level,
    ).toBe('bad');
  } finally {
    Date.now = realNow;
  }
});

it('marks Binance integrity as stopped (red 体检已停) when latest run is older than 35 minutes', async () => {
  const realNow = Date.now;
  const now = Date.parse(nowIso);
  vi.spyOn(Date, 'now').mockReturnValue(now);
  try {
    const bnPipeline = makeBinancePipelineFixture();
    const exactBoundaryRun = makeBinanceIntegrityRun({
      time: new Date(now - BINANCE_INTEGRITY_STALE_MS).toISOString(),
      finished: new Date(now - BINANCE_INTEGRITY_STALE_MS + 2_000).toISOString(),
    });
    expect(
      combineHealthVerdicts(
        bnPipeline,
        {
          time: nowIso,
          integrity: { runs: [exactBoundaryRun], latest: exactBoundaryRun },
          queue: null,
          events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
          degraded: false,
        },
        now,
      ).level,
    ).toBe('ok');

    const staleRun = makeBinanceIntegrityRun({
      time: new Date(now - 40 * 60_000).toISOString(),
      finished: new Date(now - 40 * 60_000 + 2_000).toISOString(),
    });
    const staleQuality: QualityOverview = {
      time: nowIso,
      integrity: { runs: [staleRun], latest: staleRun },
      queue: null,
      events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
      degraded: false,
    };

    const verdict = combineHealthVerdicts(bnPipeline, staleQuality, now);
    expect(verdict.level).toBe('bad');
    expect(verdict.firstReason).toBe('体检已停');

    apiMock.onGet('/status/pipeline').reply(200, bnPipeline);
    apiMock.onGet('/quality/overview').reply(200, staleQuality);

    renderDesk();
    const banner = screen.getByRole('region', { name: '交易台概览' });
    const chip = await within(banner).findByRole('button', { name: '系统 异常' });
    expect(chip.getAttribute('data-health-level')).toBe('bad');
    expect(within(chip).getByText('体检已停')).toBeTruthy();

    fireEvent.click(chip);
    const popover = await screen.findByLabelText('系统健康');
    const integrityRow = within(popover).getByText('最近完整性检查').closest('.dn-health-row') as HTMLElement;
    expect(within(integrityRow).getByText('体检已停')).toBeTruthy();
    expect(within(integrityRow).getByText(/^最近一次 /)).toBeTruthy();
    const dot = integrityRow.querySelector('.dn-health-dot');
    expect(dot?.className).toContain('is-bad');
    expect(dot?.getAttribute('aria-label')).toBe('异常');
  } finally {
    Date.now = realNow;
  }
});

it('keeps OKX integrity behavior and thresholds unchanged (empty 暂无记录, 20m stale, OKX titles)', async () => {
  const realNow = Date.now;
  const now = Date.parse(nowIso);
  vi.spyOn(Date, 'now').mockReturnValue(now);
  try {
    const okxPipe = makePipelineFixture({ venue: 'okx' });
    const emptyOkxQuality = makeQualityFixture({ integrity: { runs: [], latest: null } });
    expect(combineHealthVerdicts(okxPipe, emptyOkxQuality, now).level).toBe('warn');

    apiMock.onGet('/status/pipeline').reply(200, okxPipe);
    apiMock.onGet('/quality/overview').reply(200, emptyOkxQuality);

    renderDesk();
    const banner = screen.getByRole('region', { name: '交易台概览' });
    const chip = await within(banner).findByRole('button', { name: '系统 注意' });
    fireEvent.click(chip);
    const popover = await screen.findByLabelText('系统健康');
    const emptyRow = within(popover).getByText('最近完整性检查').closest('.dn-health-row') as HTMLElement;
    expect(within(emptyRow).getByText('暂无记录')).toBeTruthy();
    expect(within(emptyRow).queryByText('等待首次检查')).toBeNull();
    expect(emptyRow.querySelector('.dn-health-dot')?.className).toContain('is-warn');

    cleanup();
    const stale21mRun: IntegrityRun = {
      time: new Date(now - 21 * 60_000).toISOString(),
      finished: new Date(now - 21 * 60_000 + 20_000).toISOString(),
      failures: {},
      errors: {},
      durations_ms: {},
      checks: checks.map(c => c.key),
      queue: null,
    };
    const stale21mOkxQuality = makeQualityFixture({
      integrity: { runs: [stale21mRun], latest: stale21mRun },
    });
    expect(combineHealthVerdicts(okxPipe, stale21mOkxQuality, now).level).toBe('bad');

    apiMock.onGet('/quality/overview').reply(200, stale21mOkxQuality);
    renderDesk();
    const staleBanner = screen.getByRole('region', { name: '交易台概览' });
    const staleChip = await within(staleBanner).findByRole('button', { name: '系统 异常' });
    fireEvent.click(staleChip);
    const stalePopover = await screen.findByLabelText('系统健康');
    const staleRow = within(stalePopover).getByText('最近完整性检查').closest('.dn-health-row') as HTMLElement;
    expect(within(staleRow).getByText(/· 通过$/)).toBeTruthy();
    expect(staleRow.querySelector('.dn-health-dot')?.className).toContain('is-bad');
  } finally {
    Date.now = realNow;
  }
});

it('exposes Binance-specific check metadata without OKX wording while keeping OKX checks unchanged', () => {
  expect(checks).toHaveLength(8);
  expect(checksForVenue('okx')).toBe(checks);
  expect(checksForVenue()).toBe(checks);
  expect(checksForVenue('binance')).toBe(binanceChecks);
  expect(binanceChecks.map(c => c.key)).toEqual([
    'missing_candles',
    'missing_features',
    'bad_ohlc',
    'late_final',
    'missing_book',
    'missing_oi',
    'missing_ratio',
    'recompute',
  ]);
  for (const item of binanceChecks) {
    expect(item.title + item.meaning).not.toMatch(/逐笔成交|清算标记|重算标记/);
  }
  expect(checkTitle('late_final', 'binance')).toBe('定稿过晚');
  expect(checkTitle('missing_book', 'binance')).toBe('缺盘口');
  expect(checkTitle('missing_oi', 'binance')).toBe('缺持仓量');
  expect(checkTitle('missing_ratio', 'binance')).toBe('缺多空比');
  expect(checkTitle('recompute', 'binance')).toBe('重算不一致');
  expect(checkTitle('trade_gap_unrepaired', 'okx')).toBe('成交缺口未修复');
  expect(checkTitle('unknown_key', 'binance')).toBe('unknown_key');

  expect(logIssueName('integrity_late_final')).toBe('定稿过晚');
  expect(logIssueName('integrity_missing_book')).toBe('缺盘口');
  expect(logIssueName('integrity_missing_oi')).toBe('缺持仓量');
  expect(logIssueName('integrity_missing_ratio')).toBe('缺多空比');
  expect(logIssueName('integrity_recompute')).toBe('重算不一致');
  expect(logIssueName('integrity_trade_gap_unrepaired')).toBe('成交缺口未修复');

  expect(detail({ data_type: 'integrity', issue_type: 'integrity_late_final', details: { count: 3 } })).toBe('3 行未定稿');
  expect(detail({ data_type: 'integrity', issue_type: 'integrity_missing_book', details: { count: 12 } })).toBe('缺 12 行盘口');
  expect(detail({ data_type: 'integrity', issue_type: 'integrity_missing_oi', details: { count: 5 } })).toBe('缺 5 行持仓量');
  expect(detail({ data_type: 'integrity', issue_type: 'integrity_missing_ratio', details: { count: 8 } })).toBe('缺 8 行多空比');
  expect(detail({ data_type: 'integrity', issue_type: 'integrity_recompute', details: { count: 2 } })).toBe('2 处重算不一致');
});

it('shows muted Binance source-gap note on clean integrity row without changing green chip or dot', async () => {
  const realNow = Date.now;
  const now = Date.parse(nowIso);
  vi.spyOn(Date, 'now').mockReturnValue(now);
  try {
    const bnPipeline = makeBinancePipelineFixture();
    const runWithGaps = makeBinanceIntegrityRun({
      source_gaps: {
        count: 2,
        examples: [
          { symbol: 'SUNUSDT', time: '2026-12-15T14:20:00Z' },
          { symbol: 'GASUSDT', time: '2026-12-15T14:15:00Z' },
        ],
      },
    });
    expect(integritySourceGapCount(runWithGaps)).toBe(2);
    expect(integritySourceGapCount(makeBinanceIntegrityRun({ source_gaps: 3 }))).toBe(3);
    expect(integritySourceGapCount(makeBinanceIntegrityRun({ source_gaps: { count: 0, examples: [] } }))).toBe(0);
    expect(integritySourceGapCount(makeBinanceIntegrityRun())).toBe(0);
    expect(integritySourceGapCount(null)).toBe(0);

    const qualityWithGaps: QualityOverview = {
      time: nowIso,
      integrity: { runs: [runWithGaps], latest: runWithGaps },
      queue: null,
      events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
      degraded: false,
    };

    expect(combineHealthVerdicts(bnPipeline, qualityWithGaps, now).level).toBe('ok');

    apiMock.onGet('/status/pipeline').reply(200, bnPipeline);
    apiMock.onGet('/quality/overview').reply(200, qualityWithGaps);

    renderDesk();
    const banner = screen.getByRole('region', { name: '交易台概览' });
    const chip = await within(banner).findByRole('button', { name: '系统 正常' });
    expect(chip.className).toContain('is-ok');
    expect(chip.getAttribute('data-health-level')).toBe('ok');

    fireEvent.click(chip);
    const popover = await screen.findByLabelText('系统健康');
    const integrityRow = within(popover).getByText('最近完整性检查').closest('.dn-health-row') as HTMLElement;
    expect(within(integrityRow).getByText(/· 通过$/)).toBeTruthy();
    const note = integrityRow.querySelector('.dn-health-row-note');
    expect(note?.textContent).toBe('币安未提供 2 期');
    const dot = integrityRow.querySelector('.dn-health-dot');
    expect(dot?.className).toContain('is-ok');
    expect(dot?.getAttribute('aria-label')).toBe('正常');
  } finally {
    Date.now = realNow;
  }
});

it('omits Binance source-gap note when source_gaps is zero or absent', async () => {
  const realNow = Date.now;
  const now = Date.parse(nowIso);
  vi.spyOn(Date, 'now').mockReturnValue(now);
  try {
    const bnPipeline = makeBinancePipelineFixture();
    for (const run of [
      makeBinanceIntegrityRun({ source_gaps: { count: 0, examples: [] } }),
      makeBinanceIntegrityRun(),
    ]) {
      cleanup();
      const quality: QualityOverview = {
        time: nowIso,
        integrity: { runs: [run], latest: run },
        queue: null,
        events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
        degraded: false,
      };
      apiMock.onGet('/status/pipeline').reply(200, bnPipeline);
      apiMock.onGet('/quality/overview').reply(200, quality);

      renderDesk();
      const banner = screen.getByRole('region', { name: '交易台概览' });
      const chip = await within(banner).findByRole('button', { name: '系统 正常' });
      fireEvent.click(chip);
      const popover = await screen.findByLabelText('系统健康');
      const integrityRow = within(popover).getByText('最近完整性检查').closest('.dn-health-row') as HTMLElement;
      expect(within(integrityRow).getByText(/· 通过$/)).toBeTruthy();
      expect(within(integrityRow).queryByText(/币安未提供/)).toBeNull();
      expect(integrityRow.querySelector('.dn-health-row-note')).toBeNull();
    }
  } finally {
    Date.now = realNow;
  }
});

it('keeps Binance system chip and als source dot green when als has only VALID and SOURCE_GAP', async () => {
  const realNow = Date.now;
  const now = Date.parse(nowIso);
  vi.spyOn(Date, 'now').mockReturnValue(now);
  try {
    const basePipeline = makeBinancePipelineFixture();
    const bnPipeline = makeBinancePipelineFixture({
      sources: {
        ...basePipeline.sources!,
        als: { VALID: 100, SOURCE_GAP: 3 },
      },
    });
    const run = makeBinanceIntegrityRun();
    const quality: QualityOverview = {
      time: nowIso,
      integrity: { runs: [run], latest: run },
      queue: null,
      events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
      degraded: false,
    };

    expect(combineHealthVerdicts(bnPipeline, quality, now).level).toBe('ok');

    apiMock.onGet('/status/pipeline').reply(200, bnPipeline);
    apiMock.onGet('/quality/overview').reply(200, quality);

    renderDesk();
    const banner = screen.getByRole('region', { name: '交易台概览' });
    const chip = await within(banner).findByRole('button', { name: '系统 正常' });
    expect(chip.className).toContain('is-ok');
    expect(chip.getAttribute('data-health-level')).toBe('ok');

    fireEvent.click(chip);
    const popover = await screen.findByLabelText('系统健康');
    const sourcesGroup = within(popover).getByLabelText('10 个数据源状态');
    const alsDot = within(sourcesGroup).getByLabelText('散户多空比（人数） 正常');
    expect(alsDot.className).toContain('is-ok');
  } finally {
    Date.now = realNow;
  }
});
