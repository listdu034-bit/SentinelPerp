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
  LivePickNeighbour,
  LivePickSummary,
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
  exchange: 'binance',
  range,
  status: 'ok',
  configured: true,
  latest: {
    time: '2026-12-15T14:35:00Z',
    wallet: 10180.0,
    upl: 70.0,
    equity: 10250.0,
    available: 8400.0,
  },
  change_usdt: range === '7d' ? 650.0 : range === '30d' ? 1400.0 : 250.0,
  change_pct: range === '7d' ? 0.0677 : range === '30d' ? 0.1582 : 0.025,
  points: [
    { time: '2026-12-14T15:00:00Z', wallet: 9980, upl: 20, equity: 10000, available: 8100 },
    { time: '2026-12-15T03:00:00Z', wallet: 10090, upl: 40, equity: 10130, available: 8250 },
    { time: '2026-12-15T14:35:00Z', wallet: 10180, upl: 70, equity: 10250, available: 8400 },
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

const makePickNeighbours = (): LivePickNeighbour[] => [
  { rank: 1, symbol: 'EUL-USDT-SWAP', cycle_id: 1, class: 'rise', ref_at: '2026-11-30T06:00:00Z', leg: '主升', distance: 0.42, later: { change_pct: 31.2, hours: 18 } },
  { rank: 2, symbol: 'BERA-USDT-SWAP', cycle_id: 2, class: 'rise', ref_at: '2026-11-30T08:00:00Z', leg: '主升', distance: 0.45, later: { change_pct: 24.5, hours: 14 } },
  { rank: 3, symbol: 'VTHO-USDT-SWAP', cycle_id: 3, class: 'rise', ref_at: '2026-12-16T04:00:00Z', leg: '起涨', distance: 0.48, later: { change_pct: 19.0, hours: 12 } },
  { rank: 4, symbol: 'ZKC-USDT-SWAP', cycle_id: 4, class: 'rise', ref_at: '2026-11-18T10:00:00Z', leg: '回调结束', distance: 0.50, later: { change_pct: 15.8, hours: 9 } },
  { rank: 5, symbol: 'RIVER-USDT-SWAP', cycle_id: 5, class: 'rise', ref_at: '2026-12-01T02:00:00Z', leg: '主升', distance: 0.52, later: { change_pct: 21.4, hours: 15 } },
  { rank: 6, symbol: 'INIT-USDT-SWAP', cycle_id: 6, class: 'rise', ref_at: '2026-11-09T11:00:00Z', leg: '主升', distance: 0.55, later: { change_pct: 12.1, hours: 7 } },
  { rank: 7, symbol: 'BMT-USDT-SWAP', cycle_id: 7, class: 'rise', ref_at: '2026-12-22T05:00:00Z', leg: '主升', distance: 0.58, later: { change_pct: 16.3, hours: 10 } },
  { rank: 8, symbol: 'ME-USDT-SWAP', cycle_id: 8, class: 'top', ref_at: '2026-11-26T09:00:00Z', leg: '冲顶', distance: 0.60, later: { change_pct: -9.5, hours: 6 } },
  { rank: 9, symbol: 'BARD-USDT-SWAP', cycle_id: null, class: 'failed', ref_at: '2026-12-11T03:00:00Z', leg: null, distance: 0.62, later: { change_pct: -3.2, hours: 24 } },
];

const makePickSummary = (overrides: Partial<LivePickSummary> = {}): LivePickSummary => ({
  id: 101,
  symbol: 'EDEN-USDT-SWAP',
  decision_bar: '2026-12-15T14:30:00Z',
  decided_at: '2026-12-15T14:34:55Z',
  entry_bar: null,
  entry_price: null,
  library_version: 'v2026-12-15',
  code_commit: 'abc1234',
  rule_version: 6,
  scan_rank: 1,
  median_distance: 0.48,
  threshold: 0.62,
  closeness: 0.77,
  entry_dist: 0.48,
  entry_t50: 0.62,
  entry_worst_kind: 'price',
  matched_cycle_id: 1,
  matched_symbol: 'EUL-USDT-SWAP',
  matched_point_at: '2026-11-30T12:00:00Z',
  matched_stage: 'rising',
  matched_report_group: 'D',
  kind_comparisons: [
    { kind: 'price', coin_val: 8.2, cycle_val: 7.5, entry_dist: 0.42, post_dist: 0.12, b_ratio: 0.85, unit: '%' },
    { kind: 'oi', coin_val: 14.1, cycle_val: 12.8, entry_dist: 0.31, post_dist: 0.09, b_ratio: 0.62, unit: '%' },
    { kind: 'split', coin_val: 0.45, cycle_val: 0.41, entry_dist: 0.25, post_dist: 0.07, b_ratio: 0.51, unit: 'pt' },
  ],
  story_facts: {
    window_1h: { course: 'C1', payer: 'shorts_pay', funding_state: 'negative', handover: false, unwind: false, spot_dump: false },
  },
  switch_count: 0,
  switch_history: [],
  latest_b_value: null,
  latest_c_line: 1.65,
  has_spot: true,
  missing: [],
  state: 'pending',
  counts: { rise: 7, failed: 1, top_fall: 1, k: 9 },
  pips: ['rise', 'rise', 'rise', 'rise', 'rise', 'rise', 'rise', 'top', 'failed'],
  top_neighbour: makePickNeighbours()[0],
  last_checked_bar: null,
  last_price: null,
  latest_close: 0.09524,
  latest_close_bar: '2026-12-15T14:30:00Z',
  change_pct: null,
  exit_bar: null,
  exit_price: null,
  exit_change_pct: null,
  exit_reason: null,
  created_at: '2026-12-15T14:34:55Z',
  updated_at: '2026-12-15T14:34:55Z',
  ...overrides,
});

const makeDeskPicksFixture = (
  overrides: Partial<DeskPicksResponse> = {},
): DeskPicksResponse => {
  const scanPick = makePickSummary({ id: 101, symbol: 'EDEN-USDT-SWAP', state: 'pending' });
  const holdingPick = makePickSummary({
    id: 102,
    symbol: 'MEME-USDT-SWAP',
    decision_bar: '2026-12-15T11:20:00Z',
    decided_at: '2026-12-15T11:24:55Z',
    entry_bar: '2026-12-15T11:25:00Z',
    entry_price: 0.00035,
    missing: ['spot', 'account_ls:1bars', 'top_account_ls:1bars', 'top_position_ls:1bars', 'basis', 'raw_extra'],
    state: 'holding',
    change_pct: 6.4,
    latest_b_value: 0.85,
    latest_c_line: 1.65,
    latest_b_kind: 'price',
    latest_lag_value: 0.12,
    latest_lag_tau: 0.25,
    latest_lag_behind_count: 1,
    latest_lag_behind_kinds: ['price'],
    latest_lag_e_k: { price: 0.45, oi: -0.20, activity: -0.10 },
    switch_count: 1,
    switch_history: [{
      bar_time: '2026-12-15T12:00:00Z',
      hold_minutes: 35,
      from_symbol: 'EUL-USDT-SWAP',
      to_symbol: 'BERA-USDT-SWAP',
      breach_kind: 'oi',
    }],
    pips: ['rise', 'rise', 'rise', 'rise', 'rise', 'rise', 'failed', 'top', 'fall'],
  });
  const wrongBuyLeft = makePickSummary({
    id: 103,
    symbol: 'FALL-USDT-SWAP',
    decision_bar: '2026-12-15T13:00:00Z',
    entry_bar: '2026-12-15T13:05:00Z',
    entry_price: 0.068,
    state: 'left',
    exit_bar: '2026-12-15T13:30:00Z',
    exit_price: 0.06657,
    exit_change_pct: -2.1,
    change_pct: -2.8,
    exit_reason: 'wrong_buy',
    pips: ['rise', 'rise', 'failed', 'failed', 'failed', 'failed', 'failed', 'failed', 'top'],
  });
  const sellLeft = makePickSummary({
    id: 104,
    symbol: 'OTHER-USDT-SWAP',
    decision_bar: '2026-12-15T05:00:00Z',
    entry_bar: '2026-12-15T05:05:00Z',
    entry_price: 1.0,
    state: 'left',
    exit_bar: '2026-12-15T14:05:00Z',
    exit_price: 1.183,
    exit_change_pct: 18.3,
    change_pct: 18.3,
    exit_reason: 'sell_top_fall',
    pips: ['rise', 'rise', 'top', 'top', 'fall', 'fall', 'fall', 'failed', 'failed'],
  });
  const splitLeft = makePickSummary({
    id: 105,
    symbol: 'BTC-USDT-SWAP',
    decision_bar: '2026-12-15T09:00:00Z',
    entry_bar: '2026-12-15T09:05:00Z',
    entry_price: 96000,
    state: 'left',
    exit_bar: '2026-12-15T10:05:00Z',
    exit_price: 96200,
    exit_change_pct: 0.2,
    change_pct: 0.4,
    exit_reason: 'split',
  });
  return {
    as_of: nowIso,
    status: 'ok',
    stale: false,
    scan_age_seconds: 17,
    scan_age_minutes: 0,
    latest_scan: {
      bar_time: '2026-12-15T14:30:00Z',
      decided_at: '2026-12-15T14:34:55Z',
      library_version: 'v2026-12-15',
      code_commit: 'abc1234',
      coins_scanned: 512,
      skipped_count: 2,
      skipped: [],
      qualified: 1,
      duration_ms: 16200,
      status: 'ok',
      error: null,
    },
    scan_picks: [scanPick],
    watching: [
      {
        symbol: 'WATCH-USDT-SWAP',
        mark_bar: '2026-12-15T14:20:00Z',
        mark_price: 1.25,
        watch_low: 1.12,
        mark_oi: 2_000_000,
        mark_spot_delta: 12000,
        mark_story: 'NEW_MONEY',
        dip_seen: false,
        dip_bar: null,
        last_checked_bar: '2026-12-15T14:30:00Z',
        last_state: 'neutral',
        last_story: null,
        last_block_reason: 'wait_confirm',
        last_missing: [],
        latest_close: 1.23,
      },
      ...Array.from({ length: 9 }, (_, i) => ({
        symbol: `W${i + 2}-USDT-SWAP`,
        mark_bar: `2026-12-15T14:${String(10 - i).padStart(2, '0')}:00Z`,
        mark_price: 2.0 + i * 0.1,
        watch_low: 1.8 + i * 0.1,
        mark_oi: 1_000_000,
        mark_spot_delta: 5000,
        mark_story: i === 0 ? 'SQUEEZE' : 'NEW_MONEY',
        dip_seen: i === 0,
        dip_bar: null,
        last_checked_bar: '2026-12-15T14:30:00Z',
        last_state: 'neutral',
        last_story: null,
        last_block_reason:
          i === 0
            ? 'rise_gate_failed'
            : i === 1
              ? 'missing:oi,basis,account_ls'
              : i === 2
                ? 'unclear_no_thresh:t50'
                : i === 3
                  ? 'incomplete:spot'
                  : i === 4
                    ? '距离太远'
                    : 'no_buy',
        last_missing: [],
        latest_close: 2.0,
      })),
    ],
    open_picks: [scanPick, holdingPick],
    recent_left: [wrongBuyLeft, sellLeft, splitLeft],
    near_misses: [],
    scorecard: {
      rule_version: 6,
      max_concurrent: null,
      max_concurrent_source: 'not_set',
      all_picks: {
        closed_count: 12,
        distinct_coins: 10,
        span_days: 5.0,
        win_count: 6,
        loss_count: 6,
        win_rate_pct: 50.0,
        win_rate_target_pct: 60.0,
        profit_factor: 1.45,
        fee_per_round_trip_pct: 0.3,
        total_gross_return_pct: 18.2,
        total_fee_pct: 3.6,
        total_funding_pct: 0.4,
        total_net_return_pct: 14.2,
        net_without_best_pct: 8.1,
        avg_win_pct: 6.2,
        avg_loss_pct: -3.1,
        payoff_ratio: 2.0,
        wrong_buy_count: 4,
        avg_loss_wrong_buy_pct: -2.4,
        median_minutes_to_wrong_buy: 25,
        first_30_net_pct: null,
        last_30_net_pct: null,
        verdict_status: 'accumulating',
        verdict_label: '样本积累中',
        verdict_reasons: [],
        by_exit_reason: [],
        by_worst_kind: [],
        by_report_group: [{ key: 'D', count: 5, win_rate_pct: 60, avg_net_pct: 2.1, median_hold_minutes: 45 }],
        by_story_fact: { course: [{ key: 'C1', count: 4, win_rate_pct: 75, avg_net_pct: 3.0, median_hold_minutes: 40 }] },
        post_exit_summary: { count_1h: 10, med_1h_pct: -1.2, count_4h: 8, med_4h_pct: -2.5, count_24h: 6, med_24h_pct: -4.1 },
      },
      capped_picks: null,
    },
    ...overrides,
  };
};

const makePickDetailFixture = (pick: LivePickSummary): DeskPickDetailResponse => ({
  pick,
  neighbours: makePickNeighbours(),
  path: {
    live: [1.0, 1.01, 1.03, 1.06, 1.09],
    best: [1.0, 1.02, 1.04, 1.07, 1.10, 1.18, 1.27],
    now_index: 4,
  },
  checks: [
    {
      bar_time: '2026-12-15T14:30:00Z',
      counts: { rise: 6, failed: 2, top_fall: 1, k: 9 },
      action: 'hold',
      price: 0.09524,
      neighbours: makePickNeighbours(),
    },
  ],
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
    const all = [...fx.scan_picks, ...fx.open_picks, ...fx.recent_left];
    const found = all.find(p => p.id === id) ?? fx.scan_picks[0];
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

it('renders 实时选币 panel with state words, accessible 9 pips, coin search, and full-width closable detail', async () => {
  const realNow = Date.now;
  vi.spyOn(Date, 'now').mockReturnValue(Date.parse(nowIso));
  try {
    const view = renderDesk();
    const picks = screen.getByRole('region', { name: '实时选币' });
    await within(picks).findByText('看了 512 个币 · 22:34');

    expect(within(picks).getByText('这一轮选中')).toBeTruthy();
    expect(within(picks).getByText('已经选中，还在跟')).toBeTruthy();
    expect(within(picks).getByText('盯住中 10 个，还没买')).toBeTruthy();
    expect(within(picks).getByText('刚走的')).toBeTruthy();
    // Notice appears ONCE, never twice
    expect(within(picks).getAllByText('卖出规则还没验证有效，只记录，不下单')).toHaveLength(1);
    // Order: holding picks first -> watched coins -> left ones
    const picksText = picks.textContent ?? '';
    expect(picksText.indexOf('已经选中，还在跟')).toBeLessThan(picksText.indexOf('盯住中 10 个，还没买'));
    expect(picksText.indexOf('盯住中 10 个，还没买')).toBeLessThan(picksText.indexOf('刚走的'));
    // Watched items: plain Chinese (no M/L, no raw codes), newest 8 shown, rest behind 展开全部
    const watchRegion = within(picks).getByRole('region', { name: '盯住中' });
    expect(within(watchRegion).getByText('WATCH')).toBeTruthy();
    expect(within(watchRegion).getByText('站上 1.25 才确认 · 跌破 1.12 就丢掉')).toBeTruthy();
    expect(within(watchRegion).getByText(/等第二次买盘/)).toBeTruthy();
    expect(within(watchRegion).getByText(/涨得还不够/)).toBeTruthy();
    expect(within(watchRegion).getByText(/缺数据：持仓、价差、账户多空比/)).toBeTruthy();
    expect(within(watchRegion).getByText(/周期库缺门槛/)).toBeTruthy();
    expect(within(watchRegion).getByText(/周期库不像：距离太远/)).toBeTruthy();
    expect(within(watchRegion).queryByText(/wait_confirm|rise_gate_failed|unclear_no_thresh|incomplete:/)).toBeNull();
    expect(within(watchRegion).queryByText(/\bM\s|\bL\s/)).toBeNull();
    expect(watchRegion.querySelectorAll('[data-watch-symbol]').length).toBe(8);
    expect(within(watchRegion).queryByText('W10')).toBeNull();
    fireEvent.click(within(watchRegion).getByRole('button', { name: '展开全部' }));
    expect(watchRegion.querySelectorAll('[data-watch-symbol]').length).toBe(10);
    expect(within(watchRegion).getByText('W10')).toBeTruthy();

    expect(within(picks).getByText('选中')).toBeTruthy();
    expect(within(picks).getByText('拿着')).toBeTruthy();
    expect(within(picks).getByText('买错，走')).toBeTruthy();
    expect(within(picks).getByText('卖')).toBeTruthy();
    expect(within(picks).getByText('走')).toBeTruthy();
    expect(within(picks).getAllByText(/EUL 11-30 · 还在涨/).length).toBeGreaterThan(0);
    expect(within(picks).getByText('落后 0.12 / 0.25')).toBeTruthy();
    expect(within(picks).getByText('换仓 1/1')).toBeTruthy();
    expect(within(picks).getByText(/选中 3 小时 10 分 · \+6\.4% · 落后：价格/)).toBeTruthy();
    expect(within(picks).getByText(/更像没涨成的/)).toBeTruthy();

    // Scorecard shows v6 metrics, 60% target, unset cap (never invents 3), and 0.30% fee
    const scorecard = within(picks).getByRole('region', { name: '选币记分卡' });
    expect(within(scorecard).getByText('上限未设置')).toBeTruthy();
    expect(within(scorecard).getByText('胜率 / 目标60%')).toBeTruthy();
    expect(within(scorecard).getByText('50.0%')).toBeTruthy();
    expect(within(scorecard).getByText(/已扣 0\.30%\/往返/)).toBeTruthy();

    // Selecting a row opens full-width detail under the grid row with 10 kinds side by side
    const edenPickBtn = picks.querySelector('[data-pick-id="101"]') as HTMLButtonElement;
    fireEvent.click(edenPickBtn);
    const detail = await screen.findByRole('region', { name: '选币详情' });
    expect(view.container.querySelector('.dn-grid')?.className).toContain('has-pick-detail');
    await within(detail).findByRole('img', { name: '现在的走势和最像的一段叠在一起' });
    expect(within(detail).getByText('EUL 11-30')).toBeTruthy();
    expect(within(detail).getByRole('table', { name: '各类指标币与周期对比' })).toBeTruthy();
    expect(within(detail).getByText('大户/散户差')).toBeTruthy();
    expect(within(detail).getByRole('link', { name: '查看 EDEN 详情' }).getAttribute('href')).toBe('/markets/EDEN-USDT-SWAP');

    // Close detail
    fireEvent.click(within(detail).getByRole('button', { name: '关闭选币详情' }));
    await waitFor(() => expect(screen.queryByRole('region', { name: '选币详情' })).toBeNull());
    expect(view.container.querySelector('.dn-grid')?.className).not.toContain('has-pick-detail');

    // Detail translates pick.missing codes to plain Chinese (never raw codes)
    const memePickBtn = picks.querySelector('[data-pick-id="102"]') as HTMLButtonElement;
    fireEvent.click(memePickBtn);
    const detailMissing = await screen.findByRole('region', { name: '选币详情' });
    await within(detailMissing).findByText(
      '缺数据：没有现货、三种多空比最近 1 根还没公布、最新一根没有基差、raw_extra',
    );
    expect(within(detailMissing).queryByText(/account_ls:1bars/)).toBeNull();
    fireEvent.click(within(detailMissing).getByRole('button', { name: '关闭选币详情' }));
    await waitFor(() => expect(screen.queryByRole('region', { name: '选币详情' })).toBeNull());

    // Search box finds ANY coin from data.stars with price, 24h change, and 详情 link
    const searchInput = within(picks).getByRole('searchbox', { name: '搜币' });
    fireEvent.change(searchInput, { target: { value: 'btc' } });
    const searchRegion = within(picks).getByRole('region', { name: '搜币结果' });
    expect(within(searchRegion).getByText('BTC')).toBeTruthy();
    expect(within(searchRegion).getByText('96420.5')).toBeTruthy();
    expect(within(searchRegion).getByText('+3.2%')).toBeTruthy();
    expect(within(searchRegion).getByRole('link', { name: '查看 BTC 详情' }).getAttribute('href')).toBe('/markets/BTC-USDT-SWAP');
    const btcPick = within(searchRegion).getByRole('button', { name: /BTC/ });
    fireEvent.click(btcPick);
    expect(btcPick.getAttribute('aria-pressed')).toBe('true');

    // Clear search -> picks return; old signal records / market overview absent
    fireEvent.change(searchInput, { target: { value: '' } });
    expect(screen.queryByRole('region', { name: '行情' })).toBeNull();
    expect(screen.queryByRole('region', { name: '信号记录' })).toBeNull();
    expect(screen.queryByRole('region', { name: '选中币图' })).toBeNull();
    expect(mock.history.get.some(req => (req.url ?? '').startsWith('/api/desk/chart'))).toBe(false);
  } finally {
    Date.now = realNow;
  }
});

it('renders honest 实时选币 states: empty with near misses, never ran, stale, and read failure', async () => {
  // 1) Nothing qualified + near misses
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture({
    status: 'empty',
    latest_scan: {
      ...makeDeskPicksFixture().latest_scan!,
      qualified: 0,
    },
    scan_picks: [],
    open_picks: [],
    recent_left: [],
    near_misses: [
      { symbol: 'ME-USDT-SWAP', n_rise: 5, closeness: 0.91, missing: '只有 5 段接着涨，要 6 段' },
      { symbol: 'BREV-USDT-SWAP', n_rise: 7, closeness: 1.08, missing: '有 7 段，但整体还不够像' },
    ],
  }));
  renderDesk();
  const picksEmpty = screen.getByRole('region', { name: '实时选币' });
  await within(picksEmpty).findByText('这一轮没有合格的');
  expect(within(picksEmpty).getByText('最接近的，还不能买')).toBeTruthy();
  expect(within(picksEmpty).getByText('只有 5 段接着涨，要 6 段')).toBeTruthy();
  expect(within(picksEmpty).getByText('有 7 段，但整体还不够像')).toBeTruthy();

  // 2) Never ran
  cleanup();
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture({
    status: 'never_ran',
    latest_scan: null,
    scan_age_seconds: null,
    scan_age_minutes: null,
    scan_picks: [],
    open_picks: [],
    recent_left: [],
    near_misses: [],
  }));
  renderDesk();
  const picksNever = screen.getByRole('region', { name: '实时选币' });
  await within(picksNever).findByText('还没开始选币');

  // 3) Late scan (fresh) -> never says 这一轮没有合格的
  cleanup();
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture({
    status: 'late',
    stale: false,
    latest_scan: {
      ...makeDeskPicksFixture().latest_scan!,
      qualified: 0,
      status: 'late',
      error: '5m data behind',
    },
    scan_picks: [],
    near_misses: [],
  }));
  renderDesk();
  const picksLate = screen.getByRole('region', { name: '实时选币' });
  await within(picksLate).findByText('这一轮数据没到齐，没有选');
  expect(within(picksLate).queryByText('这一轮没有合格的')).toBeNull();
  expect(within(picksLate).getByText('已经选中，还在跟')).toBeTruthy();

  // 4) Failed scan (fresh) -> never says 这一轮没有合格的
  cleanup();
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture({
    status: 'failed',
    stale: false,
    latest_scan: {
      ...makeDeskPicksFixture().latest_scan!,
      qualified: 0,
      status: 'failed',
      error: 'matcher crashed',
    },
    scan_picks: [],
    near_misses: [],
  }));
  renderDesk();
  const picksFailed = screen.getByRole('region', { name: '实时选币' });
  await within(picksFailed).findByText('这一轮选币出错');
  expect(within(picksFailed).queryByText('这一轮没有合格的')).toBeNull();

  // 5) Stale (> 12 minutes) with failed latest scan -> stale wins and still avoids 这一轮没有合格的
  cleanup();
  mock.onGet('/api/desk/picks').reply(200, makeDeskPicksFixture({
    status: 'stale',
    stale: true,
    scan_age_seconds: 18 * 60,
    scan_age_minutes: 18,
    latest_scan: {
      ...makeDeskPicksFixture().latest_scan!,
      qualified: 0,
      status: 'failed',
    },
    scan_picks: [],
    near_misses: [],
  }));
  renderDesk();
  const picksStale = screen.getByRole('region', { name: '实时选币' });
  await within(picksStale).findByText('选币停了 18 分钟');
  expect(within(picksStale).getByText('这一轮选币出错')).toBeTruthy();
  expect(within(picksStale).queryByText('这一轮没有合格的')).toBeNull();

  // 6) Read failure (503)
  cleanup();
  mock.onGet('/api/desk/picks').reply(503, { error: { message: '实时选币数据表不可用' } });
  renderDesk();
  const picksErr = screen.getByRole('region', { name: '实时选币' });
  await within(picksErr).findByRole('alert');
  expect(within(picksErr).getByRole('alert').textContent).toBe('读取失败');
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

it('renders Binance 账户余额 curve with range switch, empty/error states, and AI 面板 statuses', async () => {
  renderDesk();
  const balPanel = await screen.findByRole('region', { name: '账户余额' });
  await within(balPanel).findByText('10,250.00 USDT');
  expect(within(balPanel).getByRole('img', { name: '币安账户余额曲线' })).toBeTruthy();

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

  // Unconfigured Binance keys + unconfigured DeepSeek
  cleanup();
  mock.onGet('/api/desk/balance').reply(200, {
    exchange: 'binance',
    range: '24h',
    status: '未填写币安密钥',
    configured: false,
    latest: null,
    change_usdt: null,
    change_pct: null,
    points: [],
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
  expect(await within(balEmpty).findByText('未连接币安账户，去设置里填只读密钥')).toBeTruthy();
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
