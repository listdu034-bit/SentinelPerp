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
} from '../types';
import { authHttp } from '../auth';
import { http } from '../api';
import { LIVE_AUTO_ENDPOINT } from '../components/LiveAutoCard';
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
import type {
  DeskAIStatusData,
  DeskBalanceData,
  DeskData,
  DeskPickDetailResponse,
  DeskPicksResponse,
  V8TradeSummary,
} from './deskData';
import { LIVE_AUTO_REFETCH_MS } from './orderProgress';

const nowIso = '2026-12-15T14:35:12Z';

const deskFixture: DeskData = {
  generated_at: nowIso,
  market_minute_at: '2026-12-15T14:34:00Z',
  slow_cached_at: '2026-12-15T14:34:50Z',
  header: {
    contracts: 5,
    breadth_up: 2,
    breadth_down: 2,
    breadth_median_24h: 0.093,
    btc_change_24h: 0.032,
    latest_final_minute: '2026-12-15T14:32:31Z',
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
      symbol: 'EDEN-USDT-SWAP', vol_x: 12.4,
      price: 0.09524, change_24h: 0.42,
      ls: 1.08, tp: 0.88, funding: -0.0005, oi: 4_200_000, oi_coins: 44_099_118,
      tags: ['cycle:主升'],
    },
    {
      symbol: 'MEME-USDT-SWAP', vol_x: 24.0,
      price: 0.00037, change_24h: 0.188,
      ls: 1.37, tp: 0.92, funding: -0.0025, oi: 1_500_000, oi_coins: 4_054_054_054,
      tags: ['cycle:起涨'],
    },
    {
      symbol: 'FALL-USDT-SWAP', vol_x: 9.0,
      price: 0.0661, change_24h: -0.35,
      ls: 1.12, tp: 0.78, funding: -0.0008, oi: 900_000, oi_coins: 13_615_733,
      tags: [],
    },
    {
      symbol: 'BTC-USDT-SWAP', vol_x: 2.1,
      price: 96420.5, change_24h: 0.032,
      ls: 1.01, tp: 1.02, funding: 0.0001, oi: 8_500_000_000, oi_coins: 88_155,
      tags: [],
    },
    {
      symbol: 'OTHER-USDT-SWAP', vol_x: null,
      price: 1.2, change_24h: -0.002,
      ls: 0.95, tp: 1.01, funding: 0.0001, oi: 500_000, oi_coins: 416_666,
      tags: [],
    },
  ],
  extra_coins: {
    'EXTRA-USDT-SWAP': {
      symbol: 'EXTRA-USDT-SWAP', vol_x: null,
      price: 2.5, change_24h: -0.08,
      ls: 1.1, tp: 1.0, funding: 0.0001, oi: 100_000, oi_coins: 40_000,
    },
  },
  heat_mode: 'top_liq',
  heat_end: '2026-12-15T14:32:00Z',
  heat: [
    { symbol: 'MEME-USDT-SWAP', cells: Array.from({ length: 30 }, (_, i) => (i === 20 ? 2108 : 0)), total: 2108 },
  ],
};

const makeBalanceFixture = (
  range: '24h' | '7d' | '30d' = '24h',
  overrides: Partial<DeskBalanceData> = {},
): DeskBalanceData => ({
  exchange: 'all',
  range,
  status: 'ok',
  configured: true,
  latest: {
    time: '2026-12-15T14:35:00Z',
    wallet: null,
    upl: 70.0,
    equity: 10250.0,
    available: 8400.0,
  },
  lo: 9980.0,
  hi: 10310.0,
  change_usdt: range === '7d' ? 650.0 : range === '30d' ? 1400.0 : 250.0,
  change_pct: range === '7d' ? 0.0677 : range === '30d' ? 0.1582 : 0.025,
  points: [
    { time: '2026-12-14T15:00:00Z', wallet: null, upl: 20, equity: 10000, available: 8100 },
    { time: '2026-12-15T03:00:00Z', wallet: null, upl: 40, equity: 10130, available: 8250 },
    { time: '2026-12-15T14:35:00Z', wallet: null, upl: 70, equity: 10250, available: 8400 },
  ],
  exchanges: [
    {
      id: 'okx',
      name: 'OKX',
      configured: true,
      equity: 1234.5,
      available: 1234.5,
      upl: null,
      time: '2026-12-15T14:35:00Z',
      status: 'ok',
      error: null,
    },
    {
      id: 'binance',
      name: '币安',
      configured: false,
      equity: null,
      available: null,
      upl: null,
      time: null,
      status: 'unconfigured',
      error: null,
    },
  ],
  ...overrides,
});

const makeAIStatusFixture = (
  overrides: Partial<DeskAIStatusData> = {},
): DeskAIStatusData => ({
  as_of: nowIso,
  providers: [
    {
      id: 'claude',
      name: 'Claude',
      subtitle: '订阅 · 主机后台',
      roles: ['周期审核', '写报告', '报告审核'],
      models: ['写: claude-opus-5-5', '审: claude-sonnet-5-5'],
      state: 'running',
      state_label: '运行中',
      quota_text: '额度无法直接查询',
      calls_today: 14,
      last_call_at: '2026-12-15T14:30:00Z',
      last_success_at: '2026-12-15T14:30:00Z',
      last_limit_at: '2026-12-15T11:00:00Z',
      last_limit_reset: 'resets 12pm (UTC)',
      agents: [],
      balance: null,
      currency: null,
      updated_at: '2026-12-15T14:34:00Z',
      detail: null,
    },
    {
      id: 'gemini',
      name: 'Gemini',
      subtitle: 'agy · 顾问 / 写手',
      roles: ['顾问', '写手'],
      models: [],
      state: 'running',
      state_label: '1/4 工作中',
      quota_text: '额度无法直接查询',
      calls_today: null,
      last_call_at: null,
      last_success_at: null,
      last_limit_at: null,
      last_limit_reset: null,
      agents: [
        { name: 'advisor', status: 'working' },
        { name: 'writer2', status: 'idle' },
        { name: 'writer3', status: 'idle' },
        { name: 'antigravity', status: 'offline' },
      ],
      balance: null,
      currency: null,
      updated_at: '2026-12-15T14:35:00Z',
      detail: null,
    },
    {
      id: 'deepseek',
      name: 'DeepSeek',
      subtitle: 'API · 按量计费',
      roles: ['特征分析'],
      models: ['deepseek-v4-pro'],
      state: 'configured',
      state_label: '已配置',
      quota_text: '48.50 CNY',
      calls_today: null,
      last_call_at: null,
      last_success_at: null,
      last_limit_at: null,
      last_limit_reset: null,
      agents: [],
      balance: 48.5,
      currency: 'CNY',
      updated_at: '2026-12-15T14:30:00Z',
      detail: null,
    },
  ],
  ...overrides,
});

const makeV8Trade = (overrides: Partial<V8TradeSummary> = {}): V8TradeSummary => ({
  id: 101,
  symbol: 'EDEN-USDT-SWAP',
  side: 'short',
  rule_version: 8,
  code_commit: 'abc1234',
  state: 'open',
  decision_bar: '2026-12-15T13:30:00Z',
  decided_at: '2026-12-15T13:34:55Z',
  decision_close: 0.102,
  entry_bar: '2026-12-15T13:35:00Z',
  entry_price: 0.1015,
  cancel_reason: null,
  high_48h: 0.115,
  high_48h_bar: '2026-12-14T18:00:00Z',
  low_72h: 0.052,
  low_72h_bar: '2026-12-13T04:00:00Z',
  pump_ratio: 2.2115,
  weak_k_bar: '2026-12-15T08:00:00Z',
  rebound_high: 0.1065,
  rebound_gap_pct: 4.9261,
  shadow_rebound_high: 0.1088,
  reason_text: '三天涨了 121%，反弹没过前高，持仓比昨天少 8%，又在净卖',
  story_words: ['大涨后回落', '反弹未过前高', '持仓回落', '净卖出'],
  okx_status: 'ok',
  okx_symbol: 'EDEN-USDT-SWAP',
  okx_price_mult: 1,
  entry_features: {
    rise_pct: 121.15,
    off_high_pct: -11.3,
    oi: 4_200_000,
    oi_1h_pct: -1.25,
    oi_24h_pct: -8.2,
    funding_rate: 0.00015,
    basis_last: -6.5,
    account_ls_ratio: 1.38,
    top_account_ls_ratio: 1.12,
    top_position_ls_ratio: 0.94,
  },
  last_checked_bar: '2026-12-15T14:30:00Z',
  last_price: 0.09524,
  latest_close: 0.09524,
  latest_close_bar: '2026-12-15T14:30:00Z',
  max_close_held: 0.1024,
  min_close_held: 0.0948,
  last_unknown_reasons: [],
  live_return_pct: 5.97,
  result_pct: 5.97,
  exit_signal_bar: null,
  exit_reason: null,
  exit_late: false,
  exit_bar: null,
  exit_price: null,
  exit_delay_bars: 0,
  hold_minutes: null,
  gross_return_pct: null,
  fee_pct: 0.2,
  funding_pct: null,
  funding_resolved: false,
  funding_settlements: [],
  net_return_pct: null,
  market_median_ratio: null,
  market_coin_count: null,
  market_short_return_pct: null,
  excess_return_pct: null,
  shadow_state: 'open',
  shadow_exit_signal_bar: null,
  shadow_exit_reason: null,
  shadow_exit_bar: null,
  shadow_exit_price: null,
  shadow_gross_return_pct: null,
  shadow_net_return_pct: null,
  entry_cycle_id: 1,
  entry_cycle_status: 'open',
  entry_cycle_phase: 'falling',
  cycle_id: 1,
  cycle_status: 'open',
  cycle_phase: 'falling',
  created_at: '2026-12-15T13:34:55Z',
  updated_at: '2026-12-15T14:30:00Z',
  ...overrides,
});

const makeDeskPicksFixture = (
  overrides: Partial<DeskPicksResponse> = {},
): DeskPicksResponse => {
  const openShort = makeV8Trade({ id: 101, symbol: 'EDEN-USDT-SWAP', state: 'open' });
  const pendingExitShort = makeV8Trade({
    id: 102,
    symbol: 'MEME-USDT-SWAP',
    state: 'pending_exit',
    okx_status: 'not_on_okx',
    okx_symbol: null,
    okx_price_mult: null,
    entry_price: 0.0004,
    latest_close: 0.00037,
    rebound_high: 0.00043,
    result_pct: 7.3,
    live_return_pct: 7.3,
    exit_signal_bar: '2026-12-15T14:25:00Z',
    exit_reason: 'take_profit',
    exit_delay_bars: 1,
  });
  const closedWin = makeV8Trade({
    id: 103,
    symbol: 'FALL-USDT-SWAP',
    state: 'closed',
    okx_status: 'unknown',
    okx_symbol: null,
    okx_price_mult: null,
    entry_price: 0.072,
    exit_price: 0.0661,
    latest_close: 0.0661,
    rebound_high: 0.076,
    exit_bar: '2026-12-15T13:30:00Z',
    exit_reason: 'take_profit',
    hold_minutes: 155,
    gross_return_pct: 8.1944,
    funding_pct: 0.025,
    funding_resolved: true,
    funding_settlements: [
      { time: '2026-12-15T12:00:00Z', rate: 0.00025, pct: 0.025, source: 'bn_funding:Regular' },
    ],
    net_return_pct: 8.0194,
    result_pct: 8.02,
    market_short_return_pct: 0.5,
    excess_return_pct: 7.4944,
    shadow_state: 'closed',
    shadow_exit_bar: '2026-12-15T13:30:00Z',
    shadow_exit_price: 0.0661,
    shadow_exit_reason: 'take_profit',
    shadow_net_return_pct: 8.0194,
  });
  return {
    as_of: nowIso,
    rule_version: 8,
    status: 'ok',
    stale: false,
    scan_age_seconds: 17,
    scan_age_minutes: 0,
    latest_scan: {
      bar_time: '2026-12-15T14:30:00Z',
      decided_at: '2026-12-15T14:34:55Z',
      rule_version: 8,
      code_commit: 'abc1234',
      status: 'ok',
      coins: 512,
      prefiltered: 5,
      entries: 1,
      reason_counts: { pump_below_190: 495, oi_not_below_24h: 11, enter: 1 },
      duration_ms: 420,
      error: null,
    },
    open_trades: [openShort, pendingExitShort],
    recent_closed: [closedWin],
    near_misses: [
      {
        symbol: 'OTHER-USDT-SWAP',
        pump_ratio: 2.05,
        rise_pct: 105,
        close: 1.2,
        high_48h: 1.32,
        failed_conditions: ['oi_not_below_24h'],
        primary_reason: 'oi_not_below_24h',
        missing_text: '差：持仓还没低于昨天',
        okx_status: 'ok',
        okx_symbol: 'OTHER-USDT-SWAP',
        okx_price_mult: 1,
      },
    ],
    scorecard: {
      rule_version: 8,
      trades: 12,
      unresolved_funding_count: 1,
      wins: 8,
      losses: 4,
      win_rate_pct: 66.7,
      mean_net_pct: 4.1,
      mean_without_best3_pct: 1.9,
      median_loss_pct: -5.2,
      worst_pct: -11.4,
      excess_over_market_pct: 3.3,
      checkpoint_failed: false,
      verdict_label: '样本积累中',
      checkpoints: [
        { target: 25, status: 'pending', label: '12/25', sample_count: 12, reasons: [] },
        { target: 50, status: 'pending', label: '12/50', sample_count: 12, reasons: [] },
        { target: 100, status: 'pending', label: '12/100', sample_count: 12, reasons: [] },
      ],
      okx_only: {
        trades: 7,
        win_rate_pct: 71.4,
        mean_net_pct: 5.05,
        mean_without_best3_pct: 2.25,
        worst_pct: -7.5,
      },
    },
    ...overrides,
  };
};

const makePickDetailFixture = (trade: V8TradeSummary): DeskPickDetailResponse => ({
  trade,
});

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
  jev_key_configured: false,
  open_count: 0,
  today_realized: 0,
  unrealized_pnl: 0,
  positions: [],
  closed_trades: [],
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
  mock.onGet('/api/desk').reply(200, deskFixture);
  mock.onGet('/api/desk/balance').reply(config => {
    const r = (config.params?.range ?? '24h') as '24h' | '7d' | '30d';
    return [200, makeBalanceFixture(r)];
  });
  mock.onGet('/api/desk/ai-status').reply(200, makeAIStatusFixture());
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture());
  mock.onGet(/\/api\/desk\/picks\/\d+/).reply(config => {
    const id = Number((config.url ?? '').split('/').pop());
    const fx = makeDeskPicksFixture();
    const all = [...fx.open_trades, ...fx.recent_closed];
    const found = all.find(p => p.id === id) ?? fx.open_trades[0];
    return [200, makePickDetailFixture(found)];
  });
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeLiveAutoFixture());
  apiMock.onGet('/status/pipeline').reply(200, makePipelineFixture());
  apiMock.onGet('/quality/overview').reply(200, makeQualityFixture());
  apiMock.onGet('/collection/modes').reply(200, {
    time: nowIso,
    reference_symbols: [],
    candles_only_symbols: [],
    history: [],
  });
});

afterEach(() => {
  cleanup();
  mock.restore();
  apiMock.restore();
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

it('renders kept neon desk panels without removed rule counters, ticker, candidate pool, phase portrait, chart, or feed', async () => {
  renderDesk();
  const starmap = screen.getByRole('region', { name: '全市场星图' });
  await within(starmap).findByText('5 合约 · 持仓 0');

  expect(screen.queryByRole('region', { name: '实时信号滚动条' })).toBeNull();
  expect(screen.queryByRole('region', { name: '周期相位' })).toBeNull();
  expect(screen.queryByRole('region', { name: '选币' })).toBeNull();
  expect(screen.queryByRole('region', { name: '信号流' })).toBeNull();
  expect(screen.queryByRole('region', { name: '行情' })).toBeNull();
  expect(screen.queryByRole('region', { name: '选中币图' })).toBeNull();
  expect(screen.queryByRole('img', { name: '价格 K 线与持仓资金费' })).toBeNull();
  expect(mock.history.get.some(req => (req.url ?? '').startsWith('/api/desk/chart'))).toBe(false);

  const deskHeader = screen.getByRole('region', { name: '交易台概览' });
  expect(within(deskHeader).getByRole('heading', { level: 1, name: '交易台' })).toBeTruthy();
  const deskBrandImg = deskHeader.querySelector('img.dn-brand-mark') as HTMLImageElement | null;
  expect(deskBrandImg?.getAttribute('src')).toBe('/brand/mark-128.png');
  expect(deskBrandImg?.getAttribute('alt')).toBe('');
  expect(screen.getByText('自动交易 已暂停')).toBeTruthy();
  for (const retired of ['上涨周期', '逼空中', '空头拥挤', '别碰', '红灯亮', '见顶观察(24h)']) {
    expect(within(deskHeader).queryByText(retired)).toBeNull();
  }
  expect(within(deskHeader).getByText(/^全市场 /)).toBeTruthy();
  const breadthBar = deskHeader.querySelector('[data-desk-breadth="bar"]') as HTMLElement;
  expect(within(breadthBar).getByText('山寨涨跌')).toBeTruthy();
  expect(within(breadthBar).getByText('+9.3%')).toBeTruthy();
  expect(within(breadthBar).getByText('+3.2%')).toBeTruthy();

  expect(within(starmap).getByRole('img', { name: '全市场星图：5 合约，持仓 0' })).toBeTruthy();
  const stage = starmap.querySelector('.dn-torus-stage');
  expect(stage?.getAttribute('data-renderer')).toBe('canvas');
  const legend = starmap.querySelector('.dn-legend') as HTMLElement;
  expect(within(legend).getByText('持仓')).toBeTruthy();
  expect(within(legend).getByText('上涨')).toBeTruthy();
  expect(within(legend).getByText('下跌')).toBeTruthy();
  expect(within(legend).getByText('平盘')).toBeTruthy();
  expect(within(legend).getByText('周期')).toBeTruthy();
  for (const retired of ['候选·做多', '候选·做空', '见顶信号', '别碰', 'R1', 'R2', 'R3']) {
    expect(within(legend).queryByText(retired)).toBeNull();
  }

  const heat = screen.getByRole('region', { name: '爆仓热力' });
  expect(within(heat).getByText('−30m')).toBeTruthy();
  expect(within(heat).getByText('22:32')).toBeTruthy();
  expect(within(heat).getByRole('heading', { level: 2, name: /30 分钟爆仓前 16/ })).toBeTruthy();
});

it('renders 实时选币 V8 panel with open shorts first, recent closed, near misses, scorecard checkpoints, and detail drawer', async () => {
  const realNow = Date.now;
  vi.spyOn(Date, 'now').mockReturnValue(Date.parse(nowIso));
  try {
    const view = renderDesk();
    const picks = screen.getByRole('region', { name: '实时选币' });
    await within(picks).findByText('看了 512 个币 · 22:34');

    // Single record-only line
    expect(within(picks).getAllByText('只记录，不下单')).toHaveLength(1);
    // Order: open shorts -> recent closed -> near misses -> scorecard
    const picksText = picks.textContent ?? '';
    expect(picksText.indexOf('进行中空单（2）')).toBeLessThan(picksText.indexOf('最近平仓'));
    expect(picksText.indexOf('最近平仓')).toBeLessThan(picksText.indexOf('就差哪一条'));
    expect(picksText.indexOf('就差哪一条')).toBeLessThan(picksText.indexOf('成绩'));

    // Open short row shows 做空, fill/now, 认错线, one-sentence reason, and pending_exit message
    expect(within(picks).getAllByText('做空').length).toBeGreaterThanOrEqual(3);
    expect(within(picks).getByText('持仓中')).toBeTruthy();
    expect(within(picks).getByText('待平仓')).toBeTruthy();
    expect(within(picks).getByText(/已触发平仓，等待下一根有价格的 K 线成交/)).toBeTruthy();
    expect(within(picks).getByText('认错线 0.1065')).toBeTruthy();
    expect(
      within(picks).getAllByText('三天涨了 121%，反弹没过前高，持仓比昨天少 8%，又在净卖').length,
    ).toBeGreaterThanOrEqual(1);

    // Open/closed rows show OKX availability chips
    expect(within(picks).getAllByText('OKX 能做').length).toBeGreaterThanOrEqual(2);
    expect(within(picks).getByText('OKX 没有')).toBeTruthy();
    expect(within(picks).getByText('OKX 未知')).toBeTruthy();

    // Near misses also show OKX chip
    const nmRegion = within(picks).getByRole('region', { name: '就差哪一条' });
    expect(within(nmRegion).getByText('OTHER')).toBeTruthy();
    expect(within(nmRegion).getByText('OKX 能做')).toBeTruthy();
    expect(within(nmRegion).getByText('差：持仓还没低于昨天')).toBeTruthy();

    // No V7 watch or match parts
    expect(within(picks).queryByText(/盯住中/)).toBeNull();
    expect(within(picks).queryByText(/换仓/)).toBeNull();

    // Scorecard with checkpoints (plain words)
    const scorecard = within(picks).getByRole('region', { name: '成绩' });
    expect(within(scorecard).getByText('平均每笔')).toBeTruthy();
    expect(within(scorecard).getByText('去掉最好 3 笔')).toBeTruthy();
    expect(within(scorecard).getByText('一般亏 / 最多亏')).toBeTruthy();
    expect(within(scorecard).getByText('比空大盘多赚')).toBeTruthy();
    expect(within(scorecard).getByText('66.7%')).toBeTruthy();
    expect(within(scorecard).getByText('25 笔：12/25')).toBeTruthy();
    expect(within(scorecard).getByText('50 笔：12/50')).toBeTruthy();
    expect(within(scorecard).getByText('100 笔：12/100')).toBeTruthy();
    const okxLine = within(scorecard).getByRole('group', { name: '只算 OKX 能做的' });
    expect(within(okxLine).getByText('只算 OKX 能做的')).toBeTruthy();
    expect(within(okxLine).getByText('7 笔')).toBeTruthy();
    expect(within(okxLine).getByText('胜率 71.4%')).toBeTruthy();
    expect(within(okxLine).getByText('平均 +5.05%')).toBeTruthy();
    expect(within(okxLine).getByText('去前 3 +2.25%')).toBeTruthy();
    expect(within(okxLine).getByText('最差 −7.5%')).toBeTruthy();

    // Open full-width V8 detail drawer
    const edenPickBtn = picks.querySelector('[data-pick-id="101"]') as HTMLButtonElement;
    fireEvent.click(edenPickBtn);
    const detail = await screen.findByRole('region', { name: '选币详情' });
    expect(view.container.querySelector('.dn-grid')?.className).toContain('has-pick-detail');
    expect(within(detail).getByText('入场与关键线')).toBeTruthy();
    expect(within(detail).getByText('另一条认错线（12 小时最高，只作对比）')).toBeTruthy();
    expect(within(detail).queryByRole('img', { name: '现在的走势和最像的一段叠在一起' })).toBeNull();
    expect(within(detail).getByRole('link', { name: '查看 EDEN 详情' }).getAttribute('href')).toBe('/markets/EDEN-USDT-SWAP');

    // Close detail
    fireEvent.click(within(detail).getByRole('button', { name: '关闭选币详情' }));
    await waitFor(() => expect(screen.queryByRole('region', { name: '选币详情' })).toBeNull());
    expect(view.container.querySelector('.dn-grid')?.className).not.toContain('has-pick-detail');

    // Search box finds ANY coin from data.stars
    const searchInput = within(picks).getByRole('searchbox', { name: '搜币' });
    fireEvent.change(searchInput, { target: { value: 'btc' } });
    const searchRegion = within(picks).getByRole('region', { name: '搜币结果' });
    expect(within(searchRegion).getByText('BTC')).toBeTruthy();
    expect(within(searchRegion).getByRole('link', { name: '查看 BTC 详情' }).getAttribute('href')).toBe('/markets/BTC-USDT-SWAP');
    fireEvent.change(searchInput, { target: { value: '' } });
  } finally {
    Date.now = realNow;
  }
});

it('renders honest 实时选币 V8 states: empty with near misses, failed checkpoint, never ran, late, failed, stale, and read failure', async () => {
  // 1) Empty open trades + near misses + failed 25-trade checkpoint -> 不合格
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture({
    status: 'empty',
    latest_scan: {
      ...makeDeskPicksFixture().latest_scan!,
      entries: 0,
    },
    open_trades: [],
    recent_closed: [],
    near_misses: [
      {
        symbol: 'ME-USDT-SWAP',
        rise_pct: 110,
        failed_conditions: ['no_rebound_buying'],
        missing_text: '差：转弱后还没出现反弹买盘',
      },
    ],
    scorecard: {
      ...makeDeskPicksFixture().scorecard,
      trades: 25,
      win_rate_pct: 44.0,
      mean_net_pct: -3.2,
      checkpoint_failed: true,
      verdict_label: '不合格',
      checkpoints: [
        { target: 25, status: 'failed', label: '不合格', sample_count: 25, reasons: ['胜率低于 50%', '平均亏超过 2%'] },
        { target: 50, status: 'pending', label: '25/50', sample_count: 25, reasons: [] },
        { target: 100, status: 'pending', label: '25/100', sample_count: 25, reasons: [] },
      ],
    },
  }));
  renderDesk();
  const picksEmpty = screen.getByRole('region', { name: '实时选币' });
  await within(picksEmpty).findByText('当前没有进行中的空单');
  expect(within(picksEmpty).getByText('就差哪一条')).toBeTruthy();
  expect(within(picksEmpty).getByText('差：转弱后还没出现反弹买盘')).toBeTruthy();
  expect(within(picksEmpty).getByText('25 笔：不合格')).toBeTruthy();
  expect(within(picksEmpty).getByText(/检查点不合格：25 笔/)).toBeTruthy();

  // 2) Never ran
  cleanup();
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture({
    status: 'never_ran',
    latest_scan: null,
    scan_age_seconds: null,
    scan_age_minutes: null,
    open_trades: [],
    recent_closed: [],
    near_misses: [],
  }));
  renderDesk();
  const picksNever = screen.getByRole('region', { name: '实时选币' });
  await within(picksNever).findByText('还没开始选币');

  // 3) Late scan (still scans available coins) & not_scanned
  cleanup();
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture({
    status: 'late',
    stale: false,
    latest_scan: {
      ...makeDeskPicksFixture().latest_scan!,
      entries: 0,
      status: 'late',
      error: '5m data behind',
    },
    near_misses: [],
  }));
  renderDesk();
  const picksLate = screen.getByRole('region', { name: '实时选币' });
  await within(picksLate).findByText('这一轮数据没到齐，只看了有数据的币');

  cleanup();
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture({
    status: 'late',
    stale: false,
    latest_scan: {
      ...makeDeskPicksFixture().latest_scan!,
      entries: 0,
      status: 'not_scanned',
    },
    near_misses: [],
  }));
  renderDesk();
  const picksNotScanned = screen.getByRole('region', { name: '实时选币' });
  await within(picksNotScanned).findByText('这一轮没有选');

  // 4) Failed scan
  cleanup();
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture({
    status: 'failed',
    stale: false,
    latest_scan: {
      ...makeDeskPicksFixture().latest_scan!,
      entries: 0,
      status: 'failed',
      error: 'scan crashed',
    },
    near_misses: [],
  }));
  renderDesk();
  const picksFailed = screen.getByRole('region', { name: '实时选币' });
  await within(picksFailed).findByText('这一轮选币出错');

  // 5) Stale (> 12 minutes)
  cleanup();
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture({
    status: 'stale',
    stale: true,
    scan_age_seconds: 18 * 60,
    scan_age_minutes: 18,
    latest_scan: {
      ...makeDeskPicksFixture().latest_scan!,
      entries: 0,
      status: 'failed',
    },
    near_misses: [],
  }));
  renderDesk();
  const picksStale = screen.getByRole('region', { name: '实时选币' });
  await within(picksStale).findByText('选币停了 18 分钟');
  expect(within(picksStale).getByText('这一轮选币出错')).toBeTruthy();

  // 6) Read failure (503)
  cleanup();
  mock.onGet('/api/desk/picks').reply(503, { error: { message: '实时选币数据表不可用' } });
  renderDesk();
  const picksErr = screen.getByRole('region', { name: '实时选币' });
  await within(picksErr).findByRole('alert');
  expect(within(picksErr).getByRole('alert').textContent).toBe('读取失败');

  // 7) Malformed or legacy payload missing V8 fields -> 读取失败 in panel only, Desk stays rendered
  cleanup();
  mock.onGet('/api/desk/picks').reply(200, {
    as_of: nowIso,
    status: 'never_ran',
    stale: false,
    latest_scan: null,
  });
  renderDesk();
  const picksMalformed = screen.getByRole('region', { name: '实时选币' });
  await within(picksMalformed).findByRole('alert');
  expect(within(picksMalformed).getByRole('alert').textContent).toBe('读取失败');
  expect(screen.getByRole('heading', { name: '交易台', level: 1 })).toBeTruthy();
  expect(screen.getByRole('region', { name: '全市场星图' })).toBeTruthy();
});

it('disables motion classes under prefers-reduced-motion and locks 7-panel desktop/tablet/mobile layout in CSS', async () => {
  reducedMotion = true;
  const view = renderDesk();
  await within(screen.getByRole('region', { name: '实时选币' })).findByText('看了 512 个币 · 22:34');
  const root = view.container.querySelector('.desk-page.desk-neon');
  expect(root?.className).toContain('is-reduced-motion');

  const css = readFileSync(new NodeURL('./desk.css', import.meta.url), 'utf8');
  expect(css).toContain('grid-template-rows: 300px 620px 280px;');
  expect(css).toContain('grid-template-rows: 300px 620px auto 280px;');
  expect(css).toContain('grid-template-rows: 300px 300px 620px 420px 260px;');
  expect(css).toContain('.dn-hero { grid-column: 1 / 4; grid-row: 1; }');
  expect(css).toContain('.dn-balance { grid-column: 4 / 9; grid-row: 1; }');
  expect(css).toContain('.dn-ai { grid-column: 9 / 13; grid-row: 1; }');
  expect(css).not.toContain('.dn-chart {');
  expect(css).not.toContain('.dn-markets {');
  expect(css).toContain('.dn-chart-axis');
  expect(css).toContain('.dn-orders { grid-column: 7 / 10; grid-row: 2; }');
  expect(css).toContain('.dn-picks { grid-column: 10 / 13; grid-row: 2; }');
  expect(css).toContain('.dn-pick-detail { grid-column: 1 / 13; grid-row: 3; }');
  expect(css).toContain('.dn-heat { grid-column: 1 / 13; grid-row: 3; }');
  expect(css).not.toContain('.dn-signals');
  expect(css).toContain('min-height: 44px;');

  const gridPanels = Array.from(view.container.querySelectorAll('.dn-grid > section')).map(el =>
    el.getAttribute('aria-label'),
  );
  expect(gridPanels).toEqual([
    '实盘绩效',
    '账户余额',
    'AI 面板',
    '全市场星图',
    '下单',
    '实时选币',
    '爆仓热力',
  ]);
  expect(mock.history.get.some(req => (req.url ?? '').startsWith('/api/desk/chart'))).toBe(false);
});

it('renders total multi-exchange 账户余额 curve with range switch, exchange line, failure/empty/single/flat/gap/time-axis states, and AI 面板 statuses', async () => {
  renderDesk();
  const balPanel = await screen.findByRole('region', { name: '账户余额' });
  expect(within(balPanel).getByRole('heading', { level: 2 }).textContent).toContain('◆ 账户余额');
  expect(within(balPanel).getByRole('heading', { level: 2 }).textContent).toContain('全部交易所');
  await within(balPanel).findByText('10,250.00 USDT');
  expect(within(balPanel).getByRole('img', { name: '全部交易所账户余额曲线' })).toBeTruthy();
  // Change has title="含充值、提现"
  const chgEl = within(balPanel).getByText(/\+250\.00 USDT/);
  expect(chgEl.getAttribute('title')).toBe('含充值、提现');
  // Pre-thinning lo/hi shown even though points are [10000, 10130, 10250]
  expect(within(balPanel).getByText('低 9,980 · 高 10,310')).toBeTruthy();
  // Per-exchange line: OKX 1,234.50 · 币安 未连接
  const exLine = within(balPanel).getByRole('group', { name: '各交易所余额' });
  expect(within(exLine).getByText('OKX 1,234.50')).toBeTruthy();
  expect(within(exLine).getByText('币安 未连接')).toBeTruthy();
  expect(within(balPanel).queryByText(/每 5 分钟/)).toBeNull();

  fireEvent.click(within(balPanel).getByRole('button', { name: '7天' }));
  await within(balPanel).findByText(/\+650\.00 USDT/);
  expect(
    mock.history.get.some(req => req.url === '/api/desk/balance' && req.params?.range === '7d'),
  ).toBe(true);

  fireEvent.click(within(balPanel).getByRole('button', { name: '30天' }));
  await within(balPanel).findByText(/\+1,400\.00 USDT/);

  const aiPanel = screen.getByRole('region', { name: 'AI 面板' });
  expect(await within(aiPanel).findByText('Claude')).toBeTruthy();
  expect(within(aiPanel).getByText('· 今日调用 14 次')).toBeTruthy();
  expect(within(aiPanel).getByText(/resets 12pm \(UTC\)/)).toBeTruthy();
  expect(within(aiPanel).getByText('Gemini')).toBeTruthy();
  expect(within(aiPanel).getByText('advisor')).toBeTruthy();
  expect(within(aiPanel).getByText('writer2')).toBeTruthy();
  expect(within(aiPanel).getByText('writer3')).toBeTruthy();
  expect(within(aiPanel).getByText('antigravity')).toBeTruthy();
  expect(within(aiPanel).getAllByText('额度无法直接查询').length).toBe(2);
  expect(within(aiPanel).getByText('DeepSeek')).toBeTruthy();
  expect(within(aiPanel).getByText('48.50 CNY')).toBeTruthy();

  // Failing exchange: keeps last complete total + time and shows "OKX 读取失败，最后一次 22:41"
  cleanup();
  mock.onGet('/api/desk/balance').reply(200, makeBalanceFixture('24h', {
    status: 'partial_error',
    latest: {
      time: '2026-12-15T14:41:00Z',
      wallet: null,
      upl: null,
      equity: 2234.5,
      available: 2050.0,
    },
    exchanges: [
      {
        id: 'okx',
        name: 'OKX',
        configured: true,
        equity: 1234.5,
        available: 1100.0,
        upl: null,
        time: '2026-12-15T14:41:00Z',
        status: 'error',
        error: '请求超时',
      },
      {
        id: 'binance',
        name: '币安',
        configured: true,
        equity: 1000.0,
        available: 950.0,
        upl: 0,
        time: '2026-12-15T14:42:00Z',
        status: 'ok',
        error: null,
      },
    ],
  }));
  renderDesk();
  const balFail = await screen.findByRole('region', { name: '账户余额' });
  expect(await within(balFail).findByText('2,234.50 USDT')).toBeTruthy();
  expect(within(balFail).getByText('最后完整 22:41')).toBeTruthy();
  expect(within(balFail).getByText('OKX 读取失败，最后一次 22:41')).toBeTruthy();

  // Single point -> dot and "刚开始记录"
  cleanup();
  mock.onGet('/api/desk/balance').reply(200, makeBalanceFixture('24h', {
    lo: 1234.5,
    hi: 1234.5,
    points: [
      { time: '2026-12-15T14:35:00Z', wallet: null, upl: null, equity: 1234.5, available: 1234.5 },
    ],
  }));
  renderDesk();
  const balOne = await screen.findByRole('region', { name: '账户余额' });
  expect(await within(balOne).findByText('刚开始记录')).toBeTruthy();
  expect(balOne.querySelectorAll('svg circle').length).toBe(1);
  expect(balOne.querySelector('svg path')).toBeNull();

  // Flat balance -> flat line right in the middle (y = 61.0)
  cleanup();
  mock.onGet('/api/desk/balance').reply(200, makeBalanceFixture('24h', {
    lo: 500,
    hi: 500,
    points: [
      { time: '2026-12-15T14:00:00Z', wallet: null, upl: null, equity: 500, available: 500 },
      { time: '2026-12-15T14:30:00Z', wallet: null, upl: null, equity: 500, available: 500 },
    ],
  }));
  renderDesk();
  const balFlat = await screen.findByRole('region', { name: '账户余额' });
  await within(balFlat).findByText('低 500 · 高 500');
  const flatD = balFlat.querySelector('svg path')?.getAttribute('d') ?? '';
  expect(flatD).toBe('M6.0 61.0 L454.0 61.0');

  // Gap + time-based X axis (10:00, 10:06 [10% of 60m], GAP, 11:00 [100%])
  cleanup();
  mock.onGet('/api/desk/balance').reply(200, makeBalanceFixture('24h', {
    lo: 100,
    hi: 200,
    points: [
      { time: '2026-12-15T10:00:00Z', wallet: null, upl: null, equity: 100, available: 100 },
      { time: '2026-12-15T10:06:00Z', wallet: null, upl: null, equity: 150, available: 150 },
      { time: '2026-12-15T10:30:00Z', wallet: null, upl: null, equity: null, available: null },
      { time: '2026-12-15T11:00:00Z', wallet: null, upl: null, equity: 200, available: 200 },
    ],
  }));
  renderDesk();
  const balGap = await screen.findByRole('region', { name: '账户余额' });
  await within(balGap).findByText('低 100 · 高 200');
  const gapD = balGap.querySelector('svg path')?.getAttribute('d') ?? '';
  // 10% across [6..454] is 6 + 0.1 * 448 = 50.8 (NOT index-based 155.3!), and gap starts new M
  expect(gapD).toContain('M6.0 110.0 L50.8 61.0');
  expect(gapD).toContain('M454.0 12.0');

  // No exchange connected + unconfigured DeepSeek
  cleanup();
  mock.onGet('/api/desk/balance').reply(200, {
    exchange: 'all',
    range: '24h',
    status: '未连接交易所',
    configured: false,
    latest: null,
    lo: null,
    hi: null,
    change_usdt: null,
    change_pct: null,
    points: [],
    exchanges: [
      { id: 'okx', name: 'OKX', configured: false, equity: null, available: null, upl: null, time: null, status: 'unconfigured', error: null },
      { id: 'binance', name: '币安', configured: false, equity: null, available: null, upl: null, time: null, status: 'unconfigured', error: null },
    ],
  });
  mock.onGet('/api/desk/ai-status').reply(200, makeAIStatusFixture({
    providers: makeAIStatusFixture().providers.map(p =>
      p.id === 'deepseek'
        ? { ...p, state: 'unconfigured', state_label: '未配置', quota_text: '未配置', balance: null, currency: null }
        : p,
    ),
  }));
  renderDesk();
  const balEmpty = await screen.findByRole('region', { name: '账户余额' });
  expect(await within(balEmpty).findByText('未连接任何交易所，去设置里填只读密钥')).toBeTruthy();
  expect(within(balEmpty).getByRole('link', { name: '去设置填写只读密钥' }).getAttribute('href')).toBe('/settings#exchanges');

  const aiEmpty = screen.getByRole('region', { name: 'AI 面板' });
  const dsCard = aiEmpty.querySelector('[data-ai-provider="deepseek"]') as HTMLElement;
  expect(within(dsCard).getAllByText('未配置').length).toBeGreaterThan(0);
});

it('renders 下单 panel live-only with 5 slots (disarmed empty state, live position click, closed history, and error state)', async () => {
  renderDesk();
  const heroPanel = screen.getByRole('region', { name: '实盘绩效' });
  expect(within(heroPanel).getByRole('heading', { level: 2, name: '◆ 实盘' })).toBeTruthy();
  await within(heroPanel).findByText('实盘');

  const ordersPanel = screen.getByRole('region', { name: '下单' });
  expect(within(ordersPanel).getByRole('heading', { level: 2, name: '◆ 持仓' })).toBeTruthy();
  expect(await within(ordersPanel).findByText('实盘自动交易未开启 · 在账户页开启')).toBeTruthy();
  expect(within(ordersPanel).queryByText(/模拟盘/)).toBeNull();
  expect(within(ordersPanel).queryByText(/Jev/)).toBeNull();
  expect(within(ordersPanel).getByText('最多 5 仓 · 实盘')).toBeTruthy();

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
        exit_status: 'none',
        exit_signal: null,
        exit_signal_label: null,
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
        exit_reason: 'tp',
        exit_signal: null,
        exit_signal_label: null,
        pnl_usdt: 38.4,
        return_pct: 0.1,
        source: 'jev',
      },
    ],
  }));
  renderDesk();
  const orders2 = screen.getByRole('region', { name: '下单' });
  await within(orders2).findByText('近 5 笔平仓');
  await within(screen.getByRole('region', { name: '全市场星图' })).findByText('5 合约 · 持仓 1');
  expect(within(orders2).queryByRole('progressbar')).toBeNull();
  expect(within(orders2).getAllByText('空仓位')).toHaveLength(4);
  expect(within(orders2).getByText('+4.1%')).toBeTruthy();
  expect(within(orders2).getByText('+$14.20')).toBeTruthy();
  expect(within(orders2).getByText('止盈')).toBeTruthy();
  expect(within(orders2).getByText('+10.0%')).toBeTruthy();
  expect(within(orders2).getByText('+$38.40')).toBeTruthy();
  const memeOrderBtn = within(orders2).getByRole('button', { name: /MEME/ });
  fireEvent.click(memeOrderBtn);
  expect(memeOrderBtn.getAttribute('aria-pressed')).toBe('true');

  // Focus sr-only held button in StarMapTorus -> shows tooltip with price & 24h change
  const starmap = screen.getByRole('region', { name: '全市场星图' });
  const memeBtn = await within(starmap).findByRole('button', { name: '持仓 MEME 多' });
  fireEvent.focus(memeBtn);
  const tooltip = starmap.querySelector('.dn-star-tooltip');
  expect(tooltip?.textContent).toContain('持仓 MEME 多');
  expect(tooltip?.textContent).toContain('24h +18.8%');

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
    stars: [],
    heat: [],
    heat_mode: 'top_liq',
  });
  renderDesk();
  const heat = screen.getByRole('region', { name: '爆仓热力' });
  await within(heat).findByText('近 30 分钟全市场无爆仓记录');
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

  mountWithLag(new Date(now - 120_000).toISOString(), new Date(now - 540_000).toISOString());
  await within(screen.getByRole('region', { name: '全市场星图' })).findByText('5 合约 · 持仓 0');
  const counter = screen.getByText('采集延迟').closest('.dn-counter') as HTMLElement;
  expect(counter.getAttribute('title')).toBe('最新分钟数据距现在的时间（正常 2–3 分钟）');
  const normalValue = counter.querySelector('.dn-counter-value')!;
  expect(normalValue.textContent).toMatch(/^2:0\d$/);
  expect(normalValue.className).toBe('dn-counter-value');

  mountWithLag(null, new Date(now - 420_000).toISOString());
  await within(screen.getByRole('region', { name: '全市场星图' })).findByText('5 合约 · 持仓 0');
  const amberValue = screen.getByText('采集延迟').closest('.dn-counter')!.querySelector('.dn-counter-value')!;
  expect(amberValue.className).toContain('dn-counter-amber');

  mountWithLag(new Date(now - 720_000).toISOString(), new Date(now - 900_000).toISOString());
  await within(screen.getByRole('region', { name: '全市场星图' })).findByText('5 合约 · 持仓 0');
  const redValue = screen.getByText('采集延迟').closest('.dn-counter')!.querySelector('.dn-counter-value')!;
  expect(redValue.className).toContain('dn-counter-red');
});

it('handles LIVE empty state, auto-disarm visibility, and disarmed live-closed history', async () => {
  const now = Date.now();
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
  expect(within(ordersArmedEmpty).getByText('最多 5 仓 · 实盘')).toBeTruthy();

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
  const ordersLiveClosed = await screen.findByRole('region', { name: '下单' });
  await within(ordersLiveClosed).findByText('实盘自动交易未开启 · 在账户页开启');
  expect(within(ordersLiveClosed).getByText('TRUTH')).toBeTruthy();
  expect(within(ordersLiveClosed).getByText('+$12.00')).toBeTruthy();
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
    await within(starmap).findByText('5 合约 · 持仓 0');

    const stage = starmap.querySelector('.dn-torus-stage') as HTMLElement;
    await waitFor(() => {
      expect(stage.getAttribute('data-renderer')).toBe('webgl');
    });
    expect(mockGl.blendFuncSeparate).toHaveBeenCalledWith(
      mockGl.SRC_ALPHA,
      mockGl.ONE_MINUS_SRC_ALPHA,
      mockGl.ONE,
      mockGl.ONE_MINUS_SRC_ALPHA,
    );
    expect(mockGl.bufferData).toHaveBeenCalledTimes(4);

    const pulsesCanvas = view.container.querySelector('canvas.dn-order-pulses') as HTMLCanvasElement;
    expect(pulsesCanvas).not.toBeNull();
    expect(pulsesCanvas.getAttribute('data-conduits-active')).toBe('false');
    expect(pulsesCanvas.style.display).toBe('none');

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
  renderDesk();
  const pausedChip = await within(screen.getByRole('region', { name: '交易台概览' })).findByText('自动交易 已暂停');
  expect(pausedChip.className).toContain('is-paused');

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
  expect(within(hero).getByRole('heading', { level: 2, name: '◆ 实盘' })).toBeTruthy();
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
  expect(within(winCell).getByText('3/4')).toBeTruthy();
  expect(within(todayCell).getByText('−1.25 U').className).toContain('dn-down');
  expect(within(uplCell).getByText('0.00 U').className).not.toContain('dn-up');

  expect(
    within(strip).getByText('自 12-18 起 · 已平 4 笔 · 手续费+资金费 −0.42 U · 样本少'),
  ).toBeTruthy();
  expect(within(strip).getByText('实盘 · 5x · 每仓 = 总权益 ÷ 5 · 日亏 3% 自停')).toBeTruthy();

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
  expect(within(strip30).getByText('实盘 · 多 7x · 空 4x · 每仓 = 总权益 ÷ 5 · 日亏 3% 自停')).toBeTruthy();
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

  fireEvent.keyDown(confirm, { key: 'Escape' });
  await waitFor(() =>
    expect(screen.queryByRole('dialog', { name: '确认采集范围变更' })).toBeNull(),
  );
  expect(screen.getByRole('dialog', { name: '观察队列' })).toBeTruthy();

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

it('renders Binance fresh-start notice and archive-history notice without accumulating pill after publish', async () => {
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
      bot_enabled: false,
      bot_paused: true,
      bot_state: 'paused',
      pipeline: { time: '2026-12-21T13:12:00Z', latest_final_minute: '2026-12-21T13:05:00Z' },
    },
    default_symbol: '1000PEPE-USDT-SWAP',
    stars: [
      {
        symbol: '1000PEPE-USDT-SWAP', vol_x: null,
        price: 0.00001182, change_24h: null,
        ls: 1.02, tp: 0.98, funding: 0.0001, oi: 2_500_000, oi_coins: 211_505_922_165,
      },
    ],
    heat_mode: 'top_liq',
    heat_end: '2026-12-21T13:10:00Z',
    heat: [],
  };
  mock.resetHandlers();
  mock.onGet('/api/desk').reply(200, freshDesk);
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
  expect(await screen.findByText('交易已停用 · OKX 下单已停用')).toBeTruthy();

  cleanup();
  mock.onGet('/api/desk').reply(200, {
    ...freshDesk,
    header: {
      ...freshDesk.header,
      data_since: '2026-11-05T00:00:00Z',
      history_hours: 1120,
    },
  });
  renderDesk();
  const publishedBar = await screen.findByRole('note');
  expect(within(publishedBar).getByText('数据自 11-05 起 · 12-21 前无爆仓和盘口数据')).toBeTruthy();
  expect(within(publishedBar).queryByText('积累中')).toBeNull();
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
      exit_reason: 'tp', exit_signal: null, exit_signal_label: null,
      pnl_usdt: 42.8, return_pct: 0.058, source: 'jev',
    },
    {
      id: 689, symbol: 'LINK-USDT-SWAP', side: 'short',
      entry_time: new Date(now - 26 * 3_600_000).toISOString(),
      closed_at: new Date(now - 16 * 3_600_000).toISOString(),
      entry_px: 23.9, exit_px: 23.18, sl_px: 26.3,
      exit_reason: 'sl', exit_signal: null, exit_signal_label: null,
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
      bot_enabled: false, bot_paused: true, bot_state: 'paused',
      pipeline: { time: '2026-12-21T13:12:00Z', latest_final_minute: '2026-12-21T13:05:00Z' },
    },
    default_symbol: '1000PEPE-USDT-SWAP',
    stars: [
      {
        symbol: '1000PEPE-USDT-SWAP', vol_x: null,
        price: 0.00001182, change_24h: null,
        ls: 1.02, tp: 0.98, funding: 0.0001, oi: 2_500_000, oi_coins: 211_505_922_165,
      },
      {
        symbol: 'SOL-USDT-SWAP', vol_x: null,
        price: 188.4, change_24h: null,
        ls: 1.0, tp: 1.0, funding: 0.0001, oi: 5_000_000, oi_coins: 26_500,
      },
      {
        symbol: 'WIF-USDT-SWAP', vol_x: null,
        price: 1.842, change_24h: null,
        ls: 1.0, tp: 1.0, funding: 0.0001, oi: 1_500_000, oi_coins: 814_000,
      },
    ],
    heat_mode: 'top_liq',
    heat_end: '2026-12-21T13:10:00Z',
    heat: [],
  };

  mock.resetHandlers();
  mock.onGet('/api/desk').reply(200, baseDesk);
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
  expect(within(starMapBn).getByText('3 合约 · 持仓 0')).toBeTruthy();

  const heroBn = screen.getByRole('region', { name: '实盘绩效' });
  expect(within(heroBn).getByText('总收益')).toBeTruthy();
  expect(within(heroBn).getByText('—')).toBeTruthy();
  expect(within(heroBn).getByText('当前数据源为币安，OKX 下单已停用')).toBeTruthy();
  expect(within(heroBn).queryByText('胜率')).toBeNull();
  expect(heroBn.querySelector('.dn-hero-settings')).toBeNull();
  expect(heroBn.textContent).not.toContain('412.5');

  cleanup();
  mock.resetHandlers();
  mock.onGet('/api/desk').reply(200, {
    ...baseDesk,
    header: { ...baseDesk.header, venue: 'okx', data_since: null, history_hours: null, trading_disabled_reason: null },
  });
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
  expect(within(starMapOkx).getByText('3 合约 · 持仓 3')).toBeTruthy();

  const heroOkx = screen.getByRole('region', { name: '实盘绩效' });
  expect(within(heroOkx).getByText('胜率')).toBeTruthy();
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

it('shows Binance integrity states (waiting, pass, soft-gap warn, red failure, stale >35m, source gaps, SOURCE_GAP green)', async () => {
  const realNow = Date.now;
  const now = Date.parse(nowIso);
  vi.spyOn(Date, 'now').mockReturnValue(now);
  try {
    const bnPipeline = makeBinancePipelineFixture();

    // 1) Empty integrity runs -> waiting grey dot, green chip
    const emptyQuality: QualityOverview = {
      time: nowIso,
      integrity: { runs: [], latest: null },
      queue: null,
      events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
      degraded: false,
    };
    expect(combineHealthVerdicts(bnPipeline, emptyQuality, now).level).toBe('ok');
    apiMock.onGet('/status/pipeline').reply(200, bnPipeline);
    apiMock.onGet('/quality/overview').reply(200, emptyQuality);

    renderDesk();
    const chip1 = await within(screen.getByRole('region', { name: '交易台概览' })).findByRole('button', { name: '系统 正常' });
    fireEvent.click(chip1);
    const pop1 = await screen.findByLabelText('系统健康');
    const row1 = within(pop1).getByText('最近完整性检查').closest('.dn-health-row') as HTMLElement;
    expect(within(row1).getByText('等待首次检查')).toBeTruthy();
    expect(within(pop1).getByText('币安模式直算')).toBeTruthy();

    // 2) Clean run with source gaps -> green chip + muted note
    cleanup();
    const gapRun = makeBinanceIntegrityRun({
      source_gaps: { count: 2, examples: [{ symbol: 'SUNUSDT', time: '2026-12-15T14:20:00Z' }] },
    });
    expect(integritySourceGapCount(gapRun)).toBe(2);
    apiMock.onGet('/status/pipeline').reply(200, makeBinancePipelineFixture({
      sources: { ...bnPipeline.sources!, als: { VALID: 100, SOURCE_GAP: 3 } },
    }));
    apiMock.onGet('/quality/overview').reply(200, {
      time: nowIso,
      integrity: { runs: [gapRun], latest: gapRun },
      queue: null,
      events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
      degraded: false,
    });
    renderDesk();
    const chip2 = await within(screen.getByRole('region', { name: '交易台概览' })).findByRole('button', { name: '系统 正常' });
    fireEvent.click(chip2);
    const pop2 = await screen.findByLabelText('系统健康');
    const row2 = within(pop2).getByText('最近完整性检查').closest('.dn-health-row') as HTMLElement;
    expect(within(row2).getByText(/· 通过$/)).toBeTruthy();
    expect(row2.querySelector('.dn-health-row-note')?.textContent).toBe('币安未提供 2 期');
    expect(within(within(pop2).getByLabelText('10 个数据源状态')).getByLabelText('散户多空比（人数） 正常').className).toContain('is-ok');

    // 3) Soft gap -> warn 小缺口
    const softRun = makeBinanceIntegrityRun({
      failures: {
        missing_book: { count: 508, minute_count: 1, symbols: ['BTC-USDT-SWAP'] },
        missing_oi: { count: 508, minute_count: 1, symbols: ['BTC-USDT-SWAP'] },
      },
    });
    expect(summarizeBinanceIntegrity(softRun, now).chipLevel).toBe('warn');
    expect(binanceFailureSeverity('missing_book', { count: 21, minute_count: 3, symbols: [] })).toBe('bad');
    expect(binanceFailureSeverity('missing_candles', { count: 1, minute_count: 1, symbols: [] })).toBe('bad');

    // 4) Stale > 35m -> red 体检已停
    const staleRun = makeBinanceIntegrityRun({
      time: new Date(now - BINANCE_INTEGRITY_STALE_MS - 60_000).toISOString(),
    });
    expect(combineHealthVerdicts(bnPipeline, {
      time: nowIso,
      integrity: { runs: [staleRun], latest: staleRun },
      queue: null,
      events: { start: '2026-12-14T14:35:00Z', end: nowIso, groups: [] },
      degraded: false,
    }, now).firstReason).toBe('体检已停');

    // 5) Metadata helpers
    expect(checks).toHaveLength(8);
    expect(checksForVenue('binance')).toBe(binanceChecks);
    expect(checkTitle('recompute', 'binance')).toBe('重算不一致');
    expect(logIssueName('integrity_missing_book')).toBe('缺盘口');
    expect(detail({ data_type: 'integrity', issue_type: 'integrity_missing_oi', details: { count: 5 } })).toBe('缺 5 行持仓量');
  } finally {
    Date.now = realNow;
  }
});

it('shows 数据延迟 notice and keeps desk panels populated when snapshot is stale', async () => {
  mock.onGet('/api/desk').reply(200, { ...deskFixture, stale: true });
  renderDesk();
  const staleBar = await screen.findByText('数据延迟');
  expect(staleBar.closest('[data-desk-stale="true"]')).toBeTruthy();
  expect(screen.queryByText('交易台数据加载失败')).toBeNull();
  const heat = screen.getByLabelText('爆仓热力');
  expect(within(heat).getByText('MEME')).toBeTruthy();
  expect(screen.queryByLabelText('行情')).toBeNull();
  expect(screen.queryByLabelText('信号记录')).toBeNull();
});
