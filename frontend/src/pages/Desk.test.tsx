// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { URL as NodeURL } from 'node:url';
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import type {
  JevBotStatusResponse,
  LiveAutoStatusResponse,
  PickSlotsResponse,
} from '../types';
import { authHttp } from '../auth';
import { m2Http } from '../m2';
import { LIVE_AUTO_ENDPOINT } from '../components/LiveAutoCard';
import type { OpenCycle } from '../signal/directionalCycles';
import Desk from './Desk';
import type { ChartData, DeskData, LiveCoinData } from './deskData';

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

const makeLive = (symbol: string, overrides: Partial<LiveCoinData> = {}): LiveCoinData => {
  const star = deskFixture.stars.find(item => item.symbol === symbol) ?? deskFixture.extra_coins?.[symbol];
  const now = Date.now();
  return {
    symbol,
    as_of: new Date(now).toISOString(),
    price: star?.price ?? null,
    price_at: new Date(now - 3_000).toISOString(),
    price_age_seconds: 3,
    price_source: 'trade',
    funding: star?.funding ?? null,
    funding_at: new Date(now - 4_000).toISOString(),
    funding_age_seconds: 4,
    ls: star?.ls ?? null,
    ls_at: new Date(now - 120_000).toISOString(),
    ls_age_seconds: 120,
    tp: star?.tp ?? null,
    tp_at: new Date(now - 120_000).toISOString(),
    tp_age_seconds: 120,
    ...overrides,
  };
};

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

const makeJevBotFixture = (overrides: Partial<JevBotStatusResponse> = {}): JevBotStatusResponse => {
  const now = Date.now();
  return {
    enabled: false,
    label: '模拟自动下单（未验证）',
    env: 'demo',
    pct: 0.1,
    max_positions: 2,
    daily_loss_pct: 0.03,
    stopped_reason: null,
    last_run: new Date(now - 60_000).toISOString(),
    open_count: 1,
    today_pnl: 14.2,
    key_configured: true,
    demo_key_configured: true,
    empty_reason: null,
    last_decision_status: 'ok',
    last_decision_at: new Date(now - 120_000).toISOString(),
    positions: [
      {
        id: 901,
        symbol: 'MEME-USDT-SWAP',
        direction: 'long',
        status: 'open',
        entry_time: new Date(now - 45 * 60_000).toISOString(),
        entry_price: 0.00037,
        current_price: 0.000385,
        size: 1000,
        tp_price: 0.000407,
        sl_price: 0.0003515,
        real_ret: 0.041,
        demo_pnl_usdt: 14.2,
        demo_ret: 0.0355,
        held_minutes: 45,
        decision_id: 501,
        exit_status: 'warning',
        exit_signal: 't3_platform',
        exit_signal_label: 'T3 高位平台',
      },
    ],
    closed_trades: [
      {
        id: 890,
        symbol: 'OTHER-USDT-SWAP',
        direction: 'long',
        entry_time: new Date(now - 10 * 3_600_000).toISOString(),
        closed_at: new Date(now - 2 * 3_600_000).toISOString(),
        entry_price: 1.125,
        exit_price: 1.25,
        exit_reason: 'signal',
        exit_signal: 't1_blowoff',
        exit_signal_label: 'T1 爆空尖顶',
        real_ret: 0.1,
        real_kind: 'tp',
        demo_pnl_usdt: 38.4,
        demo_ret: 0.096,
      },
    ],
    scoreboard: baseScoreboard,
    ...overrides,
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

let mock: MockAdapter;
let m2Mock: MockAdapter;
let reducedMotion = false;
let liveOverrides: Record<string, Partial<LiveCoinData>> = {};

beforeEach(() => {
  reducedMotion = false;
  liveOverrides = {};
  Object.defineProperty(window, 'matchMedia', {
    writable: true,
    value: vi.fn().mockImplementation((query: string) => ({
      matches: query.includes('prefers-reduced-motion') ? reducedMotion : false,
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
    })),
  });
  mock = new MockAdapter(authHttp);
  m2Mock = new MockAdapter(m2Http);
  mock.onGet('/api/desk').reply(200, deskFixture);
  mock.onGet('/api/picks/slots').reply(200, makeSlotsFixture());
  mock.onGet('/api/exchanges/okx/bot/jev').reply(200, makeJevBotFixture());
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture());
  m2Mock.onGet('/library/cycles/open').reply(200, { cycles: [], total: 0, as_of: nowIso });
  mock.onGet(/\/api\/desk\/live\/.+/).reply(config => {
    const sym = decodeURIComponent((config.url ?? '').split('/').pop() ?? '');
    return [200, makeLive(sym, liveOverrides[sym])];
  });
  mock.onGet(/\/api\/desk\/chart\/.+/).reply(config => {
    const sym = decodeURIComponent((config.url ?? '').split('/').pop() ?? '');
    const bar = (config.params?.bar ?? '1H') as '1H' | '4H' | '1D';
    return [200, makeChart(sym, bar)];
  });
});

afterEach(() => {
  cleanup();
  mock.restore();
  m2Mock.restore();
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

it('renders all six neon panels, header counters, paper results, and honest copy', async () => {
  renderDesk();
  const selected = await screen.findByRole('region', { name: '选中' });
  await within(selected).findByText('◆ 选中 · EDEN');

  expect(screen.getByRole('heading', { level: 1, name: '交易台' })).toBeTruthy();
  expect(screen.queryByText(/SENTINEL/)).toBeNull();
  expect(screen.getByText('LIVE TERMINAL · 单币筹码 · 逼空 → 见顶 → 出货 · Jev 从全部候选中选 ≤2 个下单')).toBeTruthy();
  expect(screen.getByText('自动交易 已暂停')).toBeTruthy();
  expect(within(screen.getByRole('banner')).getByText('空头拥挤')).toBeTruthy();
  expect(within(screen.getByRole('banner')).getByText('别碰')).toBeTruthy();
  const legend = screen.getByRole('region', { name: '全市场星图' }).querySelector('.dn-legend') as HTMLElement;
  expect(legend).not.toBeNull();
  expect(within(legend).getByText('别碰')).toBeTruthy();
  expect(screen.getByText('71')).toBeTruthy();
  expect(within(selected).getByText('资金费（最新）')).toBeTruthy();
  expect(within(selected).getByText('拉升期资金费平均')).toBeTruthy();
  expect(within(selected).getByText('高点后资金费平均')).toBeTruthy();
  expect(screen.queryByText(/资金费（1h）/)).toBeNull();
  expect(within(selected).getByText(/见顶观察（近 30 天）/)).toBeTruthy();
  expect(within(selected).getByText(/\+12\.5%（不含费用）/)).toBeTruthy();
  expect(within(selected).getByText(/火箭回落（近 60 天）/)).toBeTruthy();
  expect(within(selected).getByText('被逼空拦下 3')).toBeTruthy();
  expect(within(selected).getByText('2027-02 前不做结论 · 对照为随机做空')).toBeTruthy();
  await within(selected).findByRole('img', { name: 'EDEN 迷你价格走势' });
  await within(selected).findByText(/^行情 \d+ 秒前$/);
  expect(within(selected).getByText(/多空比 .*（5m 更新）/)).toBeTruthy();
  expect(within(screen.getByRole('banner')).getByText(/^全市场 /)).toBeTruthy();

  const heat = screen.getByRole('region', { name: '爆仓热力' });
  expect(within(heat).getByText('−30m')).toBeTruthy();
  expect(within(heat).getByText('22:32')).toBeTruthy();
  expect(within(heat).queryByText('now')).toBeNull();

  const phase = screen.getByRole('region', { name: '周期相位' });
  await within(phase).findByText('高点后回落');

  const chart = screen.getByRole('region', { name: '选中币图' });
  await within(chart).findByRole('img', { name: '价格 K 线与持仓资金费' });
});

it('selects coins from 信号流 (including extra_coins), 星图 keyboard, and 爆仓热力', async () => {
  renderDesk();
  const selected = await screen.findByRole('region', { name: '选中' });
  await within(selected).findByText('◆ 选中 · EDEN');

  // Click MEME in 信号流 -> shows typed S1 chip + joint metrics tooltip
  const feed = screen.getByRole('region', { name: '信号流' });
  fireEvent.click(within(feed).getAllByRole('button', { name: /MEME/ })[0]);
  await within(selected).findByText('◆ 选中 · MEME');
  expect(within(selected).getByText('逼空·慢(BICO型)')).toBeTruthy();
  expect(within(selected).getByText(/拉升期资金费平均 −0\.41%，散户偏空且持仓加仓，不要做空/)).toBeTruthy();
  const s1Chip = selected.querySelector('.dn-squeeze-chip.is-s1');
  expect(s1Chip?.getAttribute('title')).toContain('币持仓 +104%');

  // Select ROCKET (S2 with positive funding) -> shows rocket chip, NEVER "空头拥挤"
  const starmap0 = screen.getByRole('region', { name: '全市场星图' });
  fireEvent.click(within(starmap0).getByRole('button', { name: /^ROCKET$/ }));
  await within(selected).findByText('◆ 选中 · ROCKET');
  expect(within(selected).getByText('逼空·火箭')).toBeTruthy();
  expect(within(selected).getByText('爆空占优 · 涨 +61% · 用时 3h')).toBeTruthy();
  expect(within(selected).queryByText(/空头拥挤/)).toBeNull();

  // Select RETAIL (S3) -> shows muted 负费率·散户偏多 chip
  fireEvent.click(within(starmap0).getByRole('button', { name: /^RETAIL$/ }));
  await within(selected).findByText('◆ 选中 · RETAIL');
  expect(within(selected).getByText('负费率·散户偏多')).toBeTruthy();
  expect(selected.querySelector('.dn-squeeze-chip.is-s3')).not.toBeNull();

  // Click FALL in 信号流 -> shows fall squeeze chip, 距高点 −68%, and 红灯 已过顶
  fireEvent.click(within(feed).getByRole('button', { name: /FALL/ }));
  await within(selected).findByText('◆ 选中 · FALL');
  expect(within(selected).getByText(/空头拥挤 · 禁追空/)).toBeTruthy();
  expect(within(selected).getByText(/高点后资金费平均 −0\.53%/)).toBeTruthy();
  expect(within(selected).getByText(/距高点/)).toBeTruthy();
  expect(within(selected).getByText('−68%')).toBeTruthy();
  expect(within(selected).getByText('已过顶')).toBeTruthy();

  // Click arbitrary symbol EXTRA from 信号流 (only in extra_coins) -> resolves cleanly & shows empty phase state
  fireEvent.click(within(feed).getByRole('button', { name: /EXTRA.*已拦截·逼空中/ }));
  await within(selected).findByText('◆ 选中 · EXTRA');
  const phase = screen.getByRole('region', { name: '周期相位' });
  await within(phase).findByText('近 7 天暂无上涨周期相位数据');

  // Keyboard Enter on star map SVG dot selects AVOID -> merged violet warning box, no stacked fall chip
  const starmap = screen.getByRole('region', { name: '全市场星图' });
  const avoidStar = within(starmap).getByRole('button', { name: /^AVOID · 下跌 · 别碰 \/ 空头拥挤 · / });
  fireEvent.keyDown(avoidStar, { key: 'Enter' });
  await within(selected).findByText('◆ 选中 · AVOID');
  expect(within(selected).getByText('已过顶 · 散户接盘 · 别碰')).toBeTruthy();
  expect(within(selected).getByText(/高点后资金费平均 −0\.34%/)).toBeTruthy();
  expect(within(selected).getByText(
    '别追空（空头拥挤），也别抄底（回落期多继续跌）。2026-11–12 观察 15 次（10 币），3 天后多数更低、中位约 −13%，资金费抵不了跌幅；样本小，仅作提醒。',
  )).toBeTruthy();
  expect(within(selected).queryByText(/空头拥挤 · 禁追空/)).toBeNull();
  expect(selected.querySelectorAll('.dn-avoid-chip')).toHaveLength(1);
  expect(selected.querySelectorAll('.dn-fall-chip')).toHaveLength(0);

  // Keyboard Enter on star map SVG dot selects EDEN
  const edenStar = within(starmap).getByRole('button', { name: /^EDEN · / });
  fireEvent.keyDown(edenStar, { key: 'Enter' });
  await within(selected).findByText('◆ 选中 · EDEN');

  // Click MEME row in 爆仓热力 selects MEME
  const heat = screen.getByRole('region', { name: '爆仓热力' });
  fireEvent.click(within(heat).getByRole('button', { name: /MEME/ }));
  await within(selected).findByText('◆ 选中 · MEME');

  // Switch chart bar to 4H
  fireEvent.click(screen.getByRole('button', { name: '4H' }));
  await waitFor(() => {
    expect(mock.history.get.some(req => req.url === '/api/desk/chart/MEME-USDT-SWAP' && req.params?.bar === '4H')).toBe(true);
  });
});

it('disables motion classes under prefers-reduced-motion and locks mobile phone order in CSS', async () => {
  reducedMotion = true;
  const view = renderDesk();
  await screen.findByText('◆ 选中 · EDEN');
  const root = view.container.querySelector('.desk-page.desk-neon');
  expect(root?.className).toContain('is-reduced-motion');
  // Duplicate aria-hidden ticker items are omitted when reduced-motion is enabled.
  const ticker = screen.getByRole('region', { name: '实时信号滚动条' });
  expect(ticker.querySelectorAll('.dn-tape-item')).toHaveLength(deskFixture.feed.length);

  const css = readFileSync(new NodeURL('./desk.css', import.meta.url), 'utf8');
  expect(css).toContain('prefers-reduced-motion: reduce');
  expect(css).toMatch(/\.dn-tape\s*\{[^}]*flex-wrap:\s*nowrap/);
  expect(css).not.toMatch(/\.desk-neon \.dn-tape\s*\{[^}]*flex-wrap:\s*wrap/);
  expect(css).toContain('.dn-selected { grid-column: auto; grid-row: auto; order: 1; }');
  expect(css).toContain('.dn-picks { grid-column: auto; grid-row: auto; order: 2; }');
  expect(css).toContain('.dn-orders { grid-column: auto; grid-row: auto; order: 3; }');
  expect(css).toContain('.dn-feed { grid-column: auto; grid-row: auto; order: 4; }');
  expect(css).toContain('.dn-starmap { grid-column: auto; grid-row: auto; order: 5; }');
  expect(css).toContain('.dn-chart { grid-column: auto; grid-row: auto; order: 6; }');
  expect(css).toContain('.dn-heat { grid-column: auto; grid-row: auto; order: 7; }');
  expect(css).toContain('.dn-phase { grid-column: auto; grid-row: auto; order: 8; }');
  expect(css).toContain('min-height: 44px;');
  expect(css).toMatch(/\.dn-slot-row\s*\{[^}]*flex:\s*0 0 auto/);
});

it('renders uncapped candidate pool with Jev-top-12 cap, dimmed unseen rows, short stop, and empty state', async () => {
  renderDesk();
  const selected = await screen.findByRole('region', { name: '选中' });
  await within(selected).findByText('◆ 选中 · EDEN');

  const poolPanel = screen.getByRole('region', { name: '选币' });
  expect(within(poolPanel).getByText('◆ 候选池 · 15 个 · Jev 看前 12')).toBeTruthy();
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

  // Clicking a candidate selects that coin in 选中 panel.
  fireEvent.click(within(poolPanel).getByRole('button', { name: /OTHER/ }));
  await within(selected).findByText('◆ 选中 · OTHER');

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

  // Empty candidate pool shows explicit empty state (no 8-slot padding).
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
  expect(within(emptyPool).getByText('◆ 候选池 · 0 个 · Jev 看前 12')).toBeTruthy();
  expect(emptyPool.querySelectorAll('.dn-slot-empty')).toHaveLength(0);
});

it('renders 下单 panel with exit-signal status, dual PnL, no legacy v2 strip, and empty states', async () => {
  renderDesk();
  const selected = await screen.findByRole('region', { name: '选中' });
  await within(selected).findByText('◆ 选中 · EDEN');

  const ordersPanel = screen.getByRole('region', { name: '下单' });
  expect(within(ordersPanel).getByText('◆ 下单 · Jev 2 仓')).toBeTruthy();
  await within(ordersPanel).findByText('模拟盘');
  expect(within(ordersPanel).getByText('模拟自动下单（未验证）')).toBeTruthy();
  expect(within(ordersPanel).queryByText(/旧版 v2/)).toBeNull();
  expect(within(ordersPanel).getByText('警告：T3 高位平台')).toBeTruthy();
  await within(ordersPanel).findByText('无进行中周期数据');
  expect(within(ordersPanel).getByText('空余仓位')).toBeTruthy();
  expect(within(ordersPanel).getByText('+4.1%')).toBeTruthy();
  expect(within(ordersPanel).getByText('+$14.20')).toBeTruthy();
  expect(within(ordersPanel).getByText('近 5 笔平仓')).toBeTruthy();
  expect(within(ordersPanel).getByText('信号·T1 爆空尖顶')).toBeTruthy();
  expect(within(ordersPanel).getByText('实 +10.0%')).toBeTruthy();
  expect(within(ordersPanel).getByText('模 +$38.40')).toBeTruthy();

  // Clicking an open order selects that coin.
  fireEvent.click(within(ordersPanel).getByRole('button', { name: /MEME/ }));
  await within(selected).findByText('◆ 选中 · MEME');

  for (const [reason, expected] of [
    ['no_jev_key', '空仓观望 · Jev 未接入'],
    ['below_threshold', '空仓观望 · 未达标'],
    ['bot_disabled', '空仓观望 · 自动下单关闭'],
  ] as const) {
    cleanup();
    mock.onGet('/api/exchanges/okx/bot/jev').reply(
      200,
      makeJevBotFixture({ positions: [], open_count: 0, empty_reason: reason }),
    );
    renderDesk();
    const emptyOrders = await screen.findByRole('region', { name: '下单' });
    await within(emptyOrders).findByText(expected);
  }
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
  await screen.findByText('◆ 选中 · EDEN');
  const counter = screen.getByText('采集延迟').closest('.dn-counter') as HTMLElement;
  expect(counter.getAttribute('title')).toBe('最新分钟数据距现在的时间（正常 2–3 分钟）');
  const normalValue = counter.querySelector('.dn-counter-value')!;
  expect(normalValue.textContent).toMatch(/^2:0\d$/);
  expect(normalValue.className).toBe('dn-counter-value');

  // Amber 5-10m: falls back to latest_final_minute (7m) when latest_minute is null.
  mountWithLag(null, new Date(now - 420_000).toISOString());
  await screen.findByText('◆ 选中 · EDEN');
  const amberValue = screen.getByText('采集延迟').closest('.dn-counter')!.querySelector('.dn-counter-value')!;
  expect(amberValue.className).toContain('dn-counter-amber');

  // Red > 10m.
  mountWithLag(new Date(now - 720_000).toISOString(), new Date(now - 900_000).toISOString());
  await screen.findByText('◆ 选中 · EDEN');
  const redValue = screen.getByText('采集延迟').closest('.dn-counter')!.querySelector('.dn-counter-value')!;
  expect(redValue.className).toContain('dn-counter-red');
});

it('overlays live quote on selected coin and re-evaluates 别碰 client-side', async () => {
  liveOverrides['FALL-USDT-SWAP'] = {
    price: 0.0612,
    funding: -0.0018,
    ls: 1.48,
    tp: 0.71,
  };
  renderDesk();
  const selected = await screen.findByRole('region', { name: '选中' });
  await within(selected).findByText('◆ 选中 · EDEN');

  const feed = screen.getByRole('region', { name: '信号流' });
  fireEvent.click(within(feed).getByRole('button', { name: /FALL/ }));
  await within(selected).findByText('◆ 选中 · FALL');
  // Live funding (-0.180%) and live LS (1.48) arrive on a past_top coin ->
  // chip upgrades to merged 别碰 box so chip and displayed numbers never contradict.
  await within(selected).findByText('0.0612');
  expect(within(selected).getByText('−0.180%')).toBeTruthy();
  expect(within(selected).getByText('1.48')).toBeTruthy();
  expect(within(selected).getByText('0.71')).toBeTruthy();
  expect(within(selected).getByText('已过顶 · 散户接盘 · 别碰')).toBeTruthy();
  expect(selected.querySelectorAll('.dn-fall-chip')).toHaveLength(0);
});

it('enforces single-chip top-type precedence with rise type in tooltip and subtle S4 label', async () => {
  mock.onGet('/api/desk').reply(200, {
    ...deskFixture,
    default_symbol: 'TOP1-USDT-SWAP',
    stars: [
      {
        symbol: 'TOP1-USDT-SWAP', live_phase: 'pullback', color_band: 'top_signal', vol_x: 15.0, rank: 1,
        price: 0.88, change_24h: 0.25, cycle_rise: 0.52, drawdown_from_high: -0.12, oi_coins_multiple: 1.15,
        ls: 0.9, tp: 1.0, funding: -0.0012, oi: 2_000_000, oi_coins: 2_272_727,
        squeeze_kind: 'pump', squeeze_type: 's2_rocket',
        squeeze_metrics: { hours_up: 3, rise_pct: 52, oi_chg_pct: 5 },
        rise_type: 's2_rocket',
        rise_metrics: { hours_up: 3, rise_pct: 52, oi_chg_pct: 5 },
        top_type: 't1_blowoff',
        top_metrics: {
          elapsed_h: 2.0, drawdown_pct: -12.0, vol_ratio: 4.5,
          short_liq_h_usd: 150000, long_liq_h_usd: 20000,
        },
        squeeze_funding_bps: -12.0, pump_funding_bps: -12.0, fall_funding_bps: null,
        top_watch_at: null, is_lit: false, is_past_top: false, hint_avoid: false, has_open_cycle: true,
      },
      {
        symbol: 'TOP2-USDT-SWAP', live_phase: 'decline', color_band: 'top_signal', vol_x: 9.0, rank: null,
        price: 0.78, change_24h: -0.18, cycle_rise: 0.32, drawdown_from_high: -0.22, oi_coins_multiple: 1.35,
        ls: 1.1, tp: 0.9, funding: -0.0015, oi: 1_500_000, oi_coins: 1_923_076,
        squeeze_kind: 'fall', squeeze_type: null,
        rise_type: 's1_slow',
        top_type: 't2_post_short',
        top_metrics: { elapsed_h: 5.0, drawdown_pct: -22.0, fall_funding_bps: -15.0, oi_chg_from_h_pct: -4.0 },
        squeeze_funding_bps: -15.0, pump_funding_bps: -6.0, fall_funding_bps: -15.0,
        top_watch_at: null, is_lit: false, is_past_top: false, hint_avoid: false, has_open_cycle: true,
      },
      {
        symbol: 'BUILD-USDT-SWAP', live_phase: 'rally', color_band: 'rally', vol_x: 8.0, rank: 2,
        price: 1.4, change_24h: 0.16, cycle_rise: 0.4, drawdown_from_high: -0.02, oi_coins_multiple: 1.38,
        ls: 1.02, tp: 1.12, funding: 0.0001, oi: 3_000_000, oi_coins: 2_142_857,
        squeeze_kind: null, squeeze_type: null,
        rise_type: 's4_build',
        rise_metrics: { hours_up: 11, rise_pct: 40, oi_chg_pct: 38, pump_funding_bps: 1.0 },
        top_type: null, top_metrics: null,
        squeeze_funding_bps: null, pump_funding_bps: 1.0, fall_funding_bps: null,
        top_watch_at: null, is_lit: false, is_past_top: false, hint_avoid: false, has_open_cycle: true,
      },
    ],
  });

  renderDesk();
  const selected = await screen.findByRole('region', { name: '选中' });
  await within(selected).findByText('◆ 选中 · TOP1');
  const legend = screen.getByRole('region', { name: '全市场星图' }).querySelector('.dn-legend') as HTMLElement;
  expect(within(legend).getByText('见顶形态(T1–T4)')).toBeTruthy();

  // TOP1 has both T1 and pump s2_rocket -> renders ONLY ONE chip (T1), rise type in tooltip.
  expect(within(selected).getByText('爆空尖顶')).toBeTruthy();
  expect(selected.querySelectorAll('.dn-top-chip.is-t1')).toHaveLength(1);
  expect(selected.querySelectorAll('.dn-squeeze-chip')).toHaveLength(0);
  const t1Title = selected.querySelector('.dn-top-chip')?.getAttribute('title') ?? '';
  expect(t1Title).toContain('高点量 ×4.5');
  expect(t1Title).toContain('涨法：逼空·火箭');

  // TOP2 has T2 + fall squeeze -> renders ONLY ONE chip (空头拥挤·加仓), no generic fall chip.
  const starmap = screen.getByRole('region', { name: '全市场星图' });
  fireEvent.click(within(starmap).getByRole('button', { name: /^TOP2$/ }));
  await within(selected).findByText('◆ 选中 · TOP2');
  expect(within(selected).getByText('空头拥挤·加仓')).toBeTruthy();
  expect(selected.querySelectorAll('.dn-top-chip.is-t2')).toHaveLength(1);
  expect(selected.querySelectorAll('.dn-fall-chip')).toHaveLength(0);

  // BUILD (S4) -> subtle label on SelectedPanel only, zero loud chips.
  fireEvent.click(within(starmap).getByRole('button', { name: /^BUILD$/ }));
  await within(selected).findByText('◆ 选中 · BUILD');
  expect(within(selected).getByText('涨法 · 加仓拉升')).toBeTruthy();
  expect(within(selected).getByText('币持仓 +38%')).toBeTruthy();
  expect(selected.querySelectorAll('.dn-s4-label')).toHaveLength(1);
  expect(selected.querySelectorAll('.dn-squeeze-chip, .dn-top-chip, .dn-fall-chip')).toHaveLength(0);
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
    auto_leverage: 2,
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
  const ordersPanel = await screen.findByRole('region', { name: '下单' });
  await within(ordersPanel).findByText('实盘');
  expect(within(ordersPanel).queryByText('模拟盘')).toBeNull();
  expect(within(ordersPanel).getByText('实盘 · 2x · 每单 5% · 日亏 3% 自停')).toBeTruthy();

  // Wait for /library/cycles/open data to render on the long card.
  await within(ordersPanel).findByText('周期 +32.5%');
  // Unit check: rise_now_pct is already percentage points (must NOT multiply by 100).
  expect(within(ordersPanel).queryByText(/3250/)).toBeNull();
  // Exact symbol match: BTW2-USDT-SWAP must not leak into BTW.
  expect(within(ordersPanel).queryByText(/99\.0%/)).toBeNull();

  // Live position numbers & closed list.
  expect(within(ordersPanel).getByText('+$18.50')).toBeTruthy();
  expect(within(ordersPanel).getByText('+4.2%')).toBeTruthy();
  expect(within(ordersPanel).getByText('SL 0.3996 · 无止盈')).toBeTruthy();
  expect(within(ordersPanel).getByText('止损 −10%：0.3996（距现价 −13.3%）')).toBeTruthy();
  expect(within(ordersPanel).getByText('信号·T1 爆空尖顶')).toBeTruthy();
  expect(within(ordersPanel).getByText('+$24.50')).toBeTruthy();
  expect(within(ordersPanel).getByText('+8.1%')).toBeTruthy();

  // Long progress bar: stop ② (上涨中) active, stop ④ (见顶离场) NOT lit despite cycle.exit_signal.
  const bars = within(ordersPanel).getAllByRole('progressbar');
  expect(bars).toHaveLength(2);
  expect(bars[0].getAttribute('aria-valuenow')).toBe('2');
  expect(bars[0].getAttribute('aria-valuemax')).toBe('4');
  expect(bars[0].getAttribute('aria-label')).toContain('阶段：上涨中');
  expect(bars[0].getAttribute('aria-label')).toContain('离场条件：见顶信号');
  expect(within(bars[0]).getAllByText('S4 加仓拉升').length).toBeGreaterThanOrEqual(1);
  expect(within(bars[0]).getByText('周期 +32.5%')).toBeTruthy();
  expect(within(bars[0]).getByText('④ 见顶离场')).toBeTruthy();
  expect(within(bars[0]).getByText('见顶信号 → 卖出')).toBeTruthy();
  expect(bars[0].querySelector('.dn-prog-seg.is-exit-end.is-current')).toBeNull();

  // Short progress bar: stop ② (下跌中) active.
  expect(bars[1].getAttribute('aria-valuenow')).toBe('2');
  expect(bars[1].getAttribute('aria-valuemax')).toBe('4');
  expect(within(bars[1]).getByText('T4 多头拥挤见顶')).toBeTruthy();
  expect(within(bars[1]).getByText('② 下跌中')).toBeTruthy();
  expect(within(bars[1]).getByText('④ 离场')).toBeTruthy();
  expect(within(bars[1]).getByText('止损 / 48h')).toBeTruthy();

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
  const disarmedHolding = await screen.findByRole('region', { name: '下单' });
  await within(disarmedHolding).findByText('实盘');
  expect(within(disarmedHolding).getByText(/已手动停/)).toBeTruthy();
});

it('handles LIVE empty state, auto-disarm visibility, and demo-idle live-closed fallback', async () => {
  const now = Date.now();
  // 1) Armed with 0 positions -> shows LIVE empty copy (never 仅 OKX 模拟盘) & skips /cycles/open.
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
  const ordersArmedEmpty = await screen.findByRole('region', { name: '下单' });
  await within(ordersArmedEmpty).findByText('实盘');
  expect(within(ordersArmedEmpty).getByText('空仓观望 · 等待信号')).toBeTruthy();
  expect(within(ordersArmedEmpty).getByText('Jev 从候选池前 12 中选 ≤2 个下单 · 实盘')).toBeTruthy();
  expect(within(ordersArmedEmpty).queryByText(/仅 OKX 模拟盘/)).toBeNull();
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
  const ordersDisarmed = await screen.findByRole('region', { name: '下单' });
  await within(ordersDisarmed).findByText('实盘');
  expect(within(ordersDisarmed).getByText('已自动停：日亏 3%')).toBeTruthy();
  expect(within(ordersDisarmed).getByText(/已自动停：日亏 3% · 实盘/)).toBeTruthy();

  // 3) Demo disabled & empty + live user_stop with closed_trades -> shows LIVE closed history.
  cleanup();
  mock.onGet('/api/exchanges/okx/bot/jev').reply(
    200,
    makeJevBotFixture({ enabled: false, positions: [], open_count: 0, closed_trades: [] }),
  );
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
  const ordersLiveClosed = await screen.findByRole('region', { name: '下单' });
  await within(ordersLiveClosed).findByText('实盘');
  expect(within(ordersLiveClosed).getByText('实盘自动下单未开启')).toBeTruthy();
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
  await within(ordersWarn).findByText('距高点 −12.4%');
  const warnBars = within(ordersWarn).getAllByRole('progressbar');
  expect(warnBars[0].getAttribute('aria-valuenow')).toBe('3');
  expect(within(warnBars[0]).getByText('③ 见顶预警')).toBeTruthy();
  expect(warnBars[1].getAttribute('aria-valuenow')).toBe('3');
  expect(within(warnBars[1]).getByText('③ 接近止损')).toBeTruthy();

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
  await within(ordersTrig).findByText('触发：T1 爆空尖顶 · 平仓中');
  const trigBars = within(ordersTrig).getAllByRole('progressbar');
  expect(trigBars[0].getAttribute('aria-valuenow')).toBe('4');
  expect(trigBars[0].querySelector('.dn-prog-seg.is-exit-end.is-current')).not.toBeNull();
  expect(trigBars[1].getAttribute('aria-valuenow')).toBe('4');
  expect(within(trigBars[1]).getByText('触发：止损 · 平仓中')).toBeTruthy();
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
  expect(within(bar).getByText('① 进场')).toBeTruthy();
  expect(within(bar).getByText('④ 见顶离场')).toBeTruthy();
  expect(within(ordersNoCycle).getByText('止损 −10%：—（距现价 —）')).toBeTruthy();

  // Open-cycles API failure -> muted fallback text, card remains intact.
  cleanup();
  m2Mock.onGet('/library/cycles/open').reply(503, { detail: 'unavailable' });
  renderDesk();
  const ordersErr = await screen.findByRole('region', { name: '下单' });
  await within(ordersErr).findByText('阶段数据加载失败');
  expect(within(ordersErr).getByText('MON')).toBeTruthy();
});
