import { directionalRules } from './directional-cycles.mjs';

export const freshTime = '2026-12-21T12:42:00Z';
export const freshDataSince = '2026-12-21T08:42:00Z';
export const freshTradingDisabledReason = '当前数据源为币安，OKX 下单已停用';

const freshMs = Date.parse(freshTime);
const stamp = offsetMs => new Date(freshMs + offsetMs).toISOString();

const freshCoins = [
  ['1000PEPE', 0.00001182],
  ['BTC', 96420.5],
  ['ETH', 3412.8],
  ['SOL', 188.4],
  ['1000SHIB', 0.02215],
  ['DOGE', 0.3185],
  ['WIF', 1.842],
  ['SUI', 4.125],
  ['XRP', 2.248],
  ['BNB', 684.2],
  ['AVAX', 38.45],
  ['LINK', 23.18],
  ['ADA', 0.912],
  ['NEAR', 5.21],
  ['OP', 1.94],
  ['ARB', 0.785],
  ['APT', 10.62],
  ['ATOM', 6.84],
  ['FIL', 5.14],
  ['TIA', 5.63],
  ['INJ', 22.45],
  ['SEI', 0.448],
  ['AAVE', 324.5],
  ['UNI', 13.82],
];

const freshStars = freshCoins.map(([name, px], i) => ({
  symbol: `${name}-USDT-SWAP`,
  live_phase: i % 3 === 0 ? 'unknown' : 'range',
  color_band: 'other',
  vol_x: null,
  rank: null,
  price: px,
  change_24h: null,
  cycle_rise: null,
  oi_coins_multiple: null,
  ls: 1.0 + ((i % 5) - 2) * 0.06,
  tp: 1.0 + ((i % 5) - 2) * 0.05,
  funding: 0.0001,
  oi: 1_500_000 + i * 250_000,
  oi_coins: (1_500_000 + i * 250_000) / px,
  squeeze_funding_bps: null,
  top_watch_at: null,
  is_lit: false,
  has_open_cycle: false,
}));

export const freshDeskFixture = {
  generated_at: freshTime,
  market_minute_at: stamp(-60_000),
  slow_cached_at: stamp(-15_000),
  header: {
    venue: 'binance',
    data_since: freshDataSince,
    history_hours: 4,
    trading_disabled_reason: freshTradingDisabledReason,
    contracts: 512,
    latest_final_minute: stamp(-7 * 60_000),
    open_up_cycles: 0,
    squeeze_count: 0,
    fall_squeeze_count: 0,
    avoid_count: 0,
    lit_count: 0,
    top_watch_24h_count: 0,
    bot_enabled: false,
    bot_paused: true,
    bot_state: 'paused',
    bot_directions: null,
    bot_disarm_reason: null,
    pipeline: {
      venue: 'binance',
      time: freshTime,
      latest_minute: stamp(-60_000),
      latest_final_minute: stamp(-7 * 60_000),
      expected_symbols: 512,
      window_rows: 512 * 60,
      window: { start: stamp(-66 * 60_000), end: stamp(-7 * 60_000), minutes: 60 },
      collector: { heartbeat_age_seconds: 4 },
      sources: {},
      degraded: false,
    },
  },
  default_symbol: '1000PEPE-USDT-SWAP',
  stars: freshStars,
  extra_coins: {},
  feed: [],
  heat_mode: 'top_liq',
  heat_end: stamp(-120_000),
  heat: [],
  paper: {
    top_watch: {
      window_days: 30, n: 0, settled: 0, win: 0, lose: 0, neither: 0, mean_short_return_24h: null,
    },
    rocket: {
      window_days: 60, n: 0, settled: 0, blocked_n: 0,
      mean_x1: null, mean_x2: null, mean_rand_x1: null, mean_rand_x2: null, win_share_x1: null,
    },
  },
};

export function freshDeskChartFixture(sym, bar = '1H') {
  const row = freshStars.find(item => item.symbol === sym);
  const basePx = row?.price ?? 0.00001182;
  const stepMs = (bar === '1D' ? 24 : bar === '4H' ? 4 : 1) * 3_600_000;
  const count = bar === '1H' ? 4 : 1;
  const end = Math.floor(freshMs / stepMs) * stepMs;
  const buckets = Array.from({ length: count }, (_, idx) => {
    const t = end - (count - 1 - idx) * stepMs;
    const open = basePx * (1 + idx * 0.004);
    const close = basePx * (1 + (idx + 0.6) * 0.004);
    return {
      time: new Date(t).toISOString(),
      open,
      high: Math.max(open, close) * 1.006,
      low: Math.min(open, close) * 0.994,
      close,
      oi: 2_400_000 + idx * 90_000,
      oi_coins: (2_400_000 + idx * 90_000) / close,
      funding: 0.0001,
    };
  });
  return {
    symbol: sym,
    bar,
    watch_line: null,
    buckets,
    phase_portrait: null,
  };
}

export const freshPipelineFixture = {
  venue: 'binance',
  time: freshTime,
  expected_symbols: 512,
  latest_minute: stamp(-60_000),
  latest_final_minute: stamp(-7 * 60_000),
  provisional_rows: 512 * 5,
  window: {
    start: stamp(-66 * 60_000),
    end: stamp(-7 * 60_000),
    minutes: 60,
  },
  window_rows: 512 * 60,
  window_final_rows: 512 * 60,
  quality_avg: 1.0,
  sources: {
    trade: { VALID: 512 * 60 },
    book: { VALID: 512 * 60 },
    obi: { VALID: 512 * 60 },
    oi: { VALID: 512 * 60 },
    funding: { VALID: 512 * 60 },
    basis: { VALID: 512 * 60 },
    liq: { NONE_OBSERVED: 30600, OBSERVED: 120 },
    als: { VALID: 512 * 60 },
    tls: { NOT_COLLECTED: 512 * 60 },
    tps: { VALID: 512 * 60 },
  },
  minutes: [],
  hours: [],
  collector: {
    heartbeat_age_seconds: 4,
    instruments: 512,
    streams: {
      kline: freshMs / 1000 - 5,
      mark: freshMs / 1000 - 5,
    },
    write: null,
    loop: null,
    book_rest: null,
    mark_index: null,
    long_short: null,
    completeness: null,
  },
  degraded: false,
};

const freshIntegrityRun = {
  time: stamp(-5 * 60_000),
  finished: stamp(-5 * 60_000 + 2_000),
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
  checks: [
    'missing_candles',
    'missing_features',
    'bad_ohlc',
    'late_final',
    'missing_book',
    'missing_oi',
    'missing_ratio',
    'recompute',
  ],
  queue: null,
};

export const freshQualityFixture = {
  time: freshTime,
  integrity: { runs: [freshIntegrityRun], latest: freshIntegrityRun },
  queue: null,
  events: {
    start: stamp(-4 * 3_600_000),
    end: freshTime,
    groups: [],
  },
  degraded: false,
};

const emptyV3Arm = {
  n: 0,
  raw_n: 0,
  days: 0,
  wins: 0,
  win_rate: null,
  mean_net: null,
  mean_alt_net: null,
  mean_excess: null,
  censored: 0,
  skipped: 0,
  sample_insufficient: true,
  badge: '样本不足',
};

export const freshPickSlotsFixture = {
  generated_at: freshTime,
  venue: 'binance',
  trading_disabled: true,
  updated_at: stamp(-30_000),
  max_slots: null,
  max_short: null,
  jev_pool_cap: 12,
  total_candidates: 0,
  sample_n: { long: 0, short: 0 },
  slots: [],
  jev: {
    configured: true,
    status: 'ok',
    decided_at: null,
    model_id: 'jev-latest',
    picks: [],
    scoreboard: {
      n: 0,
      tp10: 0,
      hit_rate: null,
      avg_ret_24h: null,
      gate_hit_rate: 0.38,
      gate_min_n: 30,
      gate_passed: false,
      random_n: 0,
      random_hit_rate: null,
      random_avg_ret_24h: null,
      rule_top2_n: 0,
      rule_top2_hit_rate: null,
      rule_top2_avg_ret_24h: null,
      v3: {
        schema_version: 'v3',
        min_n: 30,
        min_days: 10,
        long: {
          jev: emptyV3Arm,
          rule_top2: emptyV3Arm,
          random2: emptyV3Arm,
        },
        short: {
          jev: emptyV3Arm,
          rule_top2: emptyV3Arm,
          random2: emptyV3Arm,
          t4_both: emptyV3Arm,
        },
      },
    },
  },
};

export const freshPaperShortFixture = {
  review_date: '2027-01-25',
  min_n: 30,
  groups: [
    { key: 't4', label: 'T4 多头拥挤 (主)', n: 0, win_rate: null, mean_net: null, mean_excess: null, censored: 0, skipped: 0, pending: 0, sample_insufficient: true, badge: '样本不足' },
    { key: 't2_e1a', label: 'T2 空头拥挤 (对照 · E1a)', n: 0, win_rate: null, mean_net: null, mean_excess: null, censored: 0, skipped: 0, pending: 0, sample_insufficient: true, badge: '样本不足' },
    { key: 't2_e1b', label: 'T2 空头拥挤 (对照 · E1b)', n: 0, win_rate: null, mean_net: null, mean_excess: null, censored: 0, skipped: 0, pending: 0, sample_insufficient: true, badge: '样本不足' },
  ],
};

const emptyCaseBasis = {
  matured_fires_n: 0,
  win_rate: null,
  mean_net: null,
  mean_excess: null,
  sample_insufficient: true,
  badge: '样本不足',
};

export const freshCaseSignalsFixture = {
  review_date: '2027-01-25',
  min_n: 30,
  k: 15,
  min_pool_cycles: 30,
  long: { side: 'long', scored_n: 0, fires_n: 0, live_1m: emptyCaseBasis, hourly_backfill: emptyCaseBasis },
  short: { side: 'short', scored_n: 0, fires_n: 0, live_1m: emptyCaseBasis, hourly_backfill: emptyCaseBasis },
};

export const freshLiveAutoFixture = {
  venue: 'binance',
  trading_disabled: true,
  trading_disabled_reason: freshTradingDisabledReason,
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
  jev_key_configured: true,
  open_count: 3,
  today_realized: 58.2,
  unrealized_pnl: 73.4,
  performance: {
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
  },
  positions: [
    {
      id: 701,
      symbol: 'SOL-USDT-SWAP',
      side: 'long',
      status: 'open',
      entry_time: stamp(-4 * 3_600_000),
      entry_px: 184.2,
      current_px: 188.4,
      size: 5,
      sl_px: 165.8,
      pnl_usdt: 31.2,
      return_pct: 0.0228,
      source: 'jev',
      exit_status: 'none',
      exit_signal: null,
      exit_signal_label: null,
    },
    {
      id: 702,
      symbol: 'WIF-USDT-SWAP',
      side: 'short',
      status: 'open',
      entry_time: stamp(-3 * 3_600_000),
      entry_px: 1.91,
      current_px: 1.842,
      size: 200,
      sl_px: 2.1,
      pnl_usdt: 24.6,
      return_pct: 0.0356,
      source: 'jev',
      exit_status: 'none',
      exit_signal: null,
      exit_signal_label: null,
    },
    {
      id: 703,
      symbol: 'SUI-USDT-SWAP',
      side: 'long',
      status: 'open',
      entry_time: stamp(-2 * 3_600_000),
      entry_px: 4.02,
      current_px: 4.125,
      size: 100,
      sl_px: 3.62,
      pnl_usdt: 17.6,
      return_pct: 0.0261,
      source: 'jev',
      exit_status: 'none',
      exit_signal: null,
      exit_signal_label: null,
    },
  ],
  closed_trades: [
    {
      id: 690,
      symbol: 'DOGE-USDT-SWAP',
      side: 'long',
      entry_time: stamp(-18 * 3_600_000),
      closed_at: stamp(-10 * 3_600_000),
      entry_px: 0.301,
      exit_px: 0.3185,
      sl_px: 0.271,
      exit_reason: 'signal',
      exit_signal: 't1_blowoff',
      exit_signal_label: 'T1 爆空尖顶',
      pnl_usdt: 42.8,
      return_pct: 0.058,
      source: 'jev',
    },
    {
      id: 689,
      symbol: 'LINK-USDT-SWAP',
      side: 'short',
      entry_time: stamp(-26 * 3_600_000),
      closed_at: stamp(-16 * 3_600_000),
      entry_px: 23.9,
      exit_px: 23.18,
      sl_px: 26.3,
      exit_reason: 'signal',
      exit_signal: 't4_long_crowd',
      exit_signal_label: 'T4 多头拥挤',
      pnl_usdt: 15.4,
      return_pct: 0.03,
      source: 'jev',
    },
  ],
};

export const freshDirectionalStats = {
  total: 0,
  median_rise_pct: null,
  median_fall_pct: null,
  median_hours_up: null,
  median_hours_down: null,
  round_trip_pct: null,
  by_rise: [
    { bucket: '<50', count: 0, median_fall_pct: null, median_hours_down: null },
    { bucket: '50–100', count: 0, median_fall_pct: null, median_hours_down: null },
    { bucket: '>=100', count: 0, median_fall_pct: null, median_hours_down: null },
  ],
  by_type: [
    { type: 'squeeze', count: 0, median_rise_pct: null, median_fall_pct: null, median_hours_down: null, round_trip_pct: null },
    { type: 'new_money', count: 0, median_rise_pct: null, median_fall_pct: null, median_hours_down: null, round_trip_pct: null },
    { type: 'other', count: 0, median_rise_pct: null, median_fall_pct: null, median_hours_down: null, round_trip_pct: null },
  ],
  open: { total: 0, topped_over_72h: 0 },
  stale: 0,
  as_of: freshTime,
};

export const freshDirectionalCycles = { cycles: [], total: 0 };
export const freshDirectionalOpenCycles = { cycles: [], total: 0, as_of: freshTime };

export const freshDirectionalRules = {
  ...directionalRules,
  venue: 'binance',
  as_of: freshTime,
  denominators: {
    ...directionalRules.denominators,
    st_full: 0,
    st_insufficient: 0,
    st_unlabeled: 0,
    fall_labeled: 0,
    fall_unlabeled: 0,
  },
  sections: directionalRules.sections.map(section => ({
    ...section,
    denominator: 0,
    excluded_insufficient: 0,
    rules: section.rules.map(rule => ({
      ...rule,
      hindsight: {
        n: 0,
        share_pct: null,
        median_rise_pct: null,
        median_fall_pct: null,
        median_hours_up: null,
        median_hours_down: null,
        round_trip_pct: null,
      },
    })),
  })),
};

export function freshMarketCandles(symbol, interval = '1m') {
  const basePx = symbol.startsWith('1000PEPE') ? 0.00001182 : 96420.5;
  const stepMs =
    interval === '1d'
      ? 86_400_000
      : interval === '1h'
        ? 3_600_000
        : interval === '5m'
          ? 300_000
          : 60_000;
  const count = interval === '1d' ? 1 : interval === '1h' ? 4 : interval === '5m' ? 48 : 60;
  const end = Math.floor(freshMs / stepMs) * stepMs;
  const items = Array.from({ length: count }, (_, idx) => {
    const t = end - (count - 1 - idx) * stepMs;
    const wave = Math.sin(idx / 5) * 0.003;
    const open = basePx * (1 + wave);
    const close = basePx * (1 + wave + 0.0012);
    return {
      time: new Date(t).toISOString(),
      symbol,
      exchange: 'BINANCE',
      interval,
      open,
      high: Math.max(open, close) * 1.002,
      low: Math.min(open, close) * 0.998,
      close,
      volume: 120_000 + idx * 1_500,
    };
  });
  return { items, total: items.length, page: 1, size: 500, pages: 1 };
}

export function freshMarketMinutes(symbol) {
  const basePx = symbol.startsWith('1000PEPE') ? 0.00001182 : 96420.5;
  return Array.from({ length: 30 }, (_, idx) => {
    const ageMin = idx + 1;
    const close = basePx * (1 + Math.sin(idx / 4) * 0.002);
    return {
      symbol,
      time: stamp(-ageMin * 60_000),
      is_final: ageMin >= 7,
      price_close: close,
      oi: 2_500_000,
      funding_rate: 0.0001,
      basis_mark_index_bps: 1.4,
      obi_10bps: 0.06,
      spread_bps: 1.2,
      volume_usd: 185_000,
      delta_usd: 14_200,
      buy_sell_ratio: 1.08,
      trade_status: 'VALID',
      book_status: 'VALID',
      obi_10bps_status: 'VALID',
      oi_status: 'VALID',
      funding_status: 'VALID',
      basis_status: 'VALID',
      liq_status: 'NONE_OBSERVED',
      account_ls_status: 'VALID',
      top_account_ls_status: 'NOT_COLLECTED',
      top_position_ls_status: 'VALID',
      quality: 1.0,
    };
  });
}

export function freshMarketRolling(symbol, time) {
  return [{
    symbol,
    time: time || stamp(-7 * 60_000),
    is_final: true,
    price_change_pct_15m: 0.42,
    price_change_pct_15m_status: 'VALID',
    price_change_pct_1h: 1.15,
    price_change_pct_1h_status: 'VALID',
    price_change_pct_6h: null,
    price_change_pct_6h_status: 'INSUFFICIENT_HISTORY',
    price_change_pct_24h: null,
    price_change_pct_24h_status: 'INSUFFICIENT_HISTORY',
    price_change_pct_72h: null,
    price_change_pct_72h_status: 'INSUFFICIENT_HISTORY',
    oi_change_pct_15m: 0.3,
    oi_change_pct_15m_status: 'VALID',
    oi_change_pct_1h: 0.9,
    oi_change_pct_1h_status: 'VALID',
    oi_change_pct_6h: null,
    oi_change_pct_6h_status: 'INSUFFICIENT_HISTORY',
    oi_change_pct_24h: null,
    oi_change_pct_24h_status: 'INSUFFICIENT_HISTORY',
    oi_change_pct_72h: null,
    oi_change_pct_72h_status: 'INSUFFICIENT_HISTORY',
    oi_acceleration_24h: null,
    oi_acceleration_24h_status: 'INSUFFICIENT_HISTORY',
    funding_percentile_7d: null,
    funding_percentile_7d_status: 'INSUFFICIENT_HISTORY',
    bid_depth_10bps_change_pct_15m: 1.2,
    bid_depth_10bps_change_pct_15m_status: 'VALID',
    bid_depth_10bps_change_pct_1h: 2.1,
    bid_depth_10bps_change_pct_1h_status: 'VALID',
    bid_depth_10bps_change_pct_6h: null,
    bid_depth_10bps_change_pct_6h_status: 'INSUFFICIENT_HISTORY',
    bid_depth_10bps_change_pct_24h: null,
    bid_depth_10bps_change_pct_24h_status: 'INSUFFICIENT_HISTORY',
    bid_depth_10bps_change_pct_72h: null,
    bid_depth_10bps_change_pct_72h_status: 'INSUFFICIENT_HISTORY',
    ask_depth_10bps_change_pct_15m: -0.8,
    ask_depth_10bps_change_pct_15m_status: 'VALID',
    ask_depth_10bps_change_pct_1h: -1.4,
    ask_depth_10bps_change_pct_1h_status: 'VALID',
    ask_depth_10bps_change_pct_6h: null,
    ask_depth_10bps_change_pct_6h_status: 'INSUFFICIENT_HISTORY',
    ask_depth_10bps_change_pct_24h: null,
    ask_depth_10bps_change_pct_24h_status: 'INSUFFICIENT_HISTORY',
    ask_depth_10bps_change_pct_72h: null,
    ask_depth_10bps_change_pct_72h_status: 'INSUFFICIENT_HISTORY',
    volume_usd_15m: 2_600_000,
    delta_usd_15m: 190_000,
    trade_status_15m: 'VALID',
    volume_usd_1h: 10_400_000,
    delta_usd_1h: 640_000,
    trade_status_1h: 'VALID',
    volume_usd_6h: null,
    delta_usd_6h: null,
    trade_status_6h: 'INSUFFICIENT_HISTORY',
    volume_usd_24h: null,
    delta_usd_24h: null,
    trade_status_24h: 'INSUFFICIENT_HISTORY',
    volume_usd_72h: null,
    delta_usd_72h: null,
    trade_status_72h: 'INSUFFICIENT_HISTORY',
    long_liq_usd_15m: 0,
    short_liq_usd_15m: 0,
    liq_status_15m: 'VALID',
    long_liq_usd_1h: 0,
    short_liq_usd_1h: 0,
    liq_status_1h: 'VALID',
    long_liq_usd_6h: null,
    short_liq_usd_6h: null,
    liq_status_6h: 'INSUFFICIENT_HISTORY',
    long_liq_usd_24h: null,
    short_liq_usd_24h: null,
    liq_status_24h: 'INSUFFICIENT_HISTORY',
    long_liq_usd_72h: null,
    short_liq_usd_72h: null,
    liq_status_72h: 'INSUFFICIENT_HISTORY',
  }];
}

export function freshPhaseHistory(symbol) {
  return { symbol, rows: [] };
}
