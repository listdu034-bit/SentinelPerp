const symbol = coin => `${coin}-USDT-SWAP`;
export const deskTime = '2026-12-15T14:35:12Z';
const stamp = offset => new Date(Date.parse(deskTime) + offset).toISOString();

const featuredSpecs = [
  ['BTW', 0.482, 0.62, 19.2, 0.82, 1.31, 0.0001, 5_100_000],
  ['EDEN', 0.09524, 0.415, 14.5, 1.08, 0.88, -0.0004, 4_200_000],
  ['NES', 0.0421, 0.342, 18.2, 1.60, 0.85, -0.0045, 2_100_000],
  ['DATA', 0.0684, 0.29, 16.4, 1.32, 0.94, 0.0002, 2_800_000],
  ['AT', 0.15336, 0.24, 8.9, 0.95, 1.18, 0.00005, 3_200_000],
  ['SAPIEN', 0.165, 0.214, 8.6, 1.29, 0.91, -0.0013, 2_700_000],
  ['RIVER', 1.1518, 0.19, 7.4, 0.85, 1.09, 0.00036, 6_000_000],
  ['MEME', 0.00037, 0.188, 24.0, 1.37, 0.92, -0.0025, 1_500_000],
  ['BARD', 0.218, 0.154, 11.5, 1.37, 0.96, -0.0028, 2_300_000],
  ['STRK', 0.614, 0.14, 6.1, 1.04, 1.12, 0.0001, 9_800_000],
  ['APE', 1.142, 0.125, 9.8, 1.41, 1.02, -0.0016, 2_500_000],
  ['AXIS', 0.088, 0.112, 5.9, 1.25, 0.95, -0.0008, 3_900_000],
  ['UMA', 2.45, 0.092, 7.1, 1.22, 1.04, -0.0011, 3_100_000],
  ['ZETA', 0.512, 0.084, 5.2, 1.15, 1.01, -0.0007, 4_300_000],
  ['WOO', 0.224, -0.068, 4.7, 1.12, 1.05, -0.0006, 4_700_000],
  ['VANA', 8.91, -0.178, 6.4, 1.42, 0.99, -0.0015, 3_500_000],
];

const featuredTags = {
  BTW: ['cycle:主升', 'r1'],
  EDEN: ['cycle:见顶'],
  NES: ['cycle:起涨', 'r3'],
  MEME: ['cycle:回落', 'r2'],
};

const featuredStars = featuredSpecs.map(([name, px, c24, volx, ls, tp, fund, oi]) => ({
  symbol: symbol(name),
  vol_x: volx,
  price: px,
  change_24h: c24,
  ls,
  tp,
  funding: fund,
  oi,
  oi_coins: oi / px,
  tags: featuredTags[name] ?? [],
}));

const otherStars = Array.from({ length: 289 - featuredStars.length }, (_, i) => {
  const px = 0.2 + (i % 40) * 0.15;
  return {
    symbol: symbol(`M${(i * 117 + 29).toString(36).toUpperCase()}`),
    vol_x: i % 5 === 0 ? 1.4 : null,
    price: px,
    change_24h: ((i % 11) - 5) * 0.012,
    ls: 1.0 + ((i % 7) - 3) * 0.08,
    tp: 1.0 + ((i % 5) - 2) * 0.06,
    funding: 0.0001,
    oi: 1_000_000,
    oi_coins: 1_000_000 / px,
  };
});

const heatMap = {
  MEME: { 19: 1516, 20: 2108, 22: 100, 24: 2 },
  NES: { 4: 3, 24: 1312, 26: 36, 29: 60 },
  BARD: { 2: 760, 19: 43 },
  APE: { 10: 15, 25: 190 },
  SAPIEN: {},
  UMA: { 14: 280 },
  VANA: {},
  AXIS: { 8: 95 },
  ZETA: {},
  WOO: { 27: 410 },
};

const heat = Object.entries(heatMap).map(([name, sparse]) => {
  const cells = Array.from({ length: 30 }, (_, i) => sparse[i] ?? 0);
  return { symbol: symbol(name), cells, total: cells.reduce((a, b) => a + b, 0) };
});

export const deskFixture = {
  generated_at: deskTime,
  market_minute_at: stamp(-161_000),
  slow_cached_at: stamp(-18_000),
  header: {
    venue: 'binance',
    data_since: '2026-12-21T08:42:00Z',
    history_hours: 72,
    breadth_up: 142,
    breadth_down: 121,
    breadth_median_24h: 0.012,
    btc_change_24h: 0.024,
    contracts: 289,
    latest_final_minute: stamp(-480_000),
    bot_enabled: false,
    bot_paused: true,
    bot_state: 'paused',
    bot_directions: null,
    bot_disarm_reason: null,
    pipeline: {
      time: deskTime,
      latest_minute: stamp(-161_000),
      latest_final_minute: stamp(-480_000),
      expected_symbols: 289,
      window_rows: 289 * 60,
      window: { start: stamp(-3_600_000), end: deskTime, minutes: 60 },
      collector: { heartbeat_age_seconds: 5 },
      sources: {},
      degraded: false,
    },
  },
  default_symbol: symbol('EDEN'),
  stars: [...featuredStars, ...otherStars],
  extra_coins: {
    [symbol('TRUTH')]: {
      symbol: symbol('TRUTH'), vol_x: 2.1,
      price: 0.0315, change_24h: -0.112,
      ls: 1.48, tp: 0.76, funding: 0.0001, oi: 620_000, oi_coins: 19_682_539,
    },
    [symbol('INIT')]: {
      symbol: symbol('INIT'), vol_x: 1.8,
      price: 0.412, change_24h: -0.095,
      ls: 1.15, tp: 0.91, funding: 0.0001, oi: 1_100_000, oi_coins: 2_669_902,
    },
  },
  heat_mode: 'top_liq',
  heat_end: stamp(-180_000),
  heat,
  signals: [
    {
      id: 9102,
      rule: 'R1',
      rule_label: 'R1 做多进场',
      symbol: symbol('BTW'),
      triggered_at: stamp(-5 * 3_600_000),
      trigger_price: 0.41,
      current_price: 0.482,
      now_pct: 0.482 / 0.41 - 1,
      max_pct: 0.505 / 0.41 - 1,
      min_pct: 0.398 / 0.41 - 1,
      hours_elapsed: 5.0,
      paper_status: 'open',
      paper_exit_reason: null,
    },
    {
      id: 9101,
      rule: 'R2',
      rule_label: 'R2 做多离场',
      symbol: symbol('MEME'),
      triggered_at: stamp(-14 * 3_600_000),
      trigger_price: 0.00042,
      current_price: 0.00037,
      now_pct: 0.00037 / 0.00042 - 1,
      max_pct: 0.000435 / 0.00042 - 1,
      min_pct: 0.000355 / 0.00042 - 1,
      hours_elapsed: 14.0,
      paper_status: null,
      paper_exit_reason: null,
    },
    {
      id: 9099,
      rule: 'R1',
      rule_label: 'R1 做多进场',
      symbol: symbol('STRK'),
      triggered_at: stamp(-42 * 3_600_000),
      trigger_price: 0.56,
      current_price: 0.614,
      now_pct: 0.614 / 0.56 - 1,
      max_pct: 0.648 / 0.56 - 1,
      min_pct: 0.542 / 0.56 - 1,
      hours_elapsed: 42.0,
      paper_status: 'closed',
      paper_exit_reason: 'r2_exit',
    },
    {
      id: 9103,
      rule: 'R3',
      rule_label: 'R3 溢价转空',
      symbol: symbol('STRK'),
      triggered_at: stamp(-3 * 3_600_000),
      trigger_price: 0.58,
      current_price: 0.614,
      now_pct: 0.614 / 0.58 - 1,
      max_pct: 0.648 / 0.58 - 1,
      min_pct: 0.572 / 0.58 - 1,
      hours_elapsed: 3.0,
      paper_status: null,
      paper_exit_reason: null,
      version_a: true,
    },
  ],
};

export function deskChartFixture(sym, bar = '1H') {
  const row = deskFixture.stars.find(item => item.symbol === sym) ?? deskFixture.extra_coins[sym];
  const basePrice = row?.price ?? 1;
  const step = (bar === '1D' ? 24 : bar === '4H' ? 4 : 1) * 3_600_000;
  const end = Math.floor(Date.parse(deskTime) / step) * step;
  const count = 36;
  const negFunding = (row?.funding ?? 0) < -0.001;
  const buckets = Array.from({ length: count }, (_, index) => {
    const trend = i => basePrice * (0.68 + 0.34 * Math.max(0, i - 14) / 21 + 0.025 * Math.sin(i * 1.9));
    const open = trend(index - 1);
    const close = index === count - 1 ? basePrice : trend(index);
    const oiCoins = (row?.oi_coins ?? 1_000_000) * (0.48 + 0.52 * Math.max(0, index - 12) / 23 + 0.04 * Math.cos(index));
    const funding = negFunding
      ? (index < 18 ? -0.0002 : -0.002 - 0.007 * Math.exp(-((index - 25) ** 2) / 14))
      : (0.0001 - 0.0004 * Math.sin(index / 4));
    return {
      time: new Date(end - (count - 1 - index) * step).toISOString(),
      open,
      close,
      high: Math.max(open, close) * 1.025,
      low: Math.min(open, close) * 0.975,
      oi: oiCoins * close,
      oi_coins: oiCoins,
      funding,
    };
  });

  return {
    symbol: sym,
    bar,
    buckets,
  };
}

export function deskLiveFixture(sym) {
  const row = deskFixture.stars.find(item => item.symbol === sym) ?? deskFixture.extra_coins[sym];
  return {
    symbol: sym,
    as_of: deskTime,
    price: row?.price ?? null,
    price_at: stamp(-3_000),
    price_age_seconds: 3,
    price_source: row?.price != null ? 'trade' : null,
    funding: row?.funding ?? null,
    funding_at: stamp(-4_000),
    funding_age_seconds: 4,
    ls: row?.ls ?? null,
    ls_at: stamp(-120_000),
    ls_age_seconds: 120,
    tp: row?.tp ?? null,
    tp_at: stamp(-120_000),
    tp_age_seconds: 120,
  };
}

export function deskBalanceFixture(range = '24h') {
  const stepMs = (range === '30d' ? 12 : range === '7d' ? 3 : 1) * 3_600_000;
  const count = 24;
  const points = Array.from({ length: count }, (_, idx) => {
    const eq = 10_000 + idx * 14.5 + Math.sin(idx * 0.7) * 42;
    const upl = Math.cos(idx * 0.6) * 65;
    return {
      time: stamp(-(count - 1 - idx) * stepMs),
      wallet: Number((eq - upl).toFixed(2)),
      upl: Number(upl.toFixed(2)),
      equity: Number(eq.toFixed(2)),
      available: Number((eq - 1200).toFixed(2)),
    };
  });
  const latest = points[points.length - 1];
  const changeUsdt = Number((latest.equity - points[0].equity).toFixed(2));
  return {
    exchange: 'binance',
    range,
    status: 'ok',
    configured: true,
    latest,
    change_usdt: changeUsdt,
    change_pct: changeUsdt / points[0].equity,
    points,
  };
}

export const deskAIStatusFixture = {
  as_of: deskTime,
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
      calls_today: 18,
      last_call_at: stamp(-120_000),
      last_success_at: stamp(-120_000),
      last_limit_at: stamp(-4 * 3_600_000),
      last_limit_reset: 'resets 12pm (UTC)',
      agents: [],
      balance: null,
      currency: null,
      updated_at: stamp(-60_000),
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
        { name: 'antigravity', status: 'idle' },
      ],
      balance: null,
      currency: null,
      updated_at: stamp(-30_000),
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
      updated_at: stamp(-180_000),
      detail: null,
    },
  ],
};

export const deskLiveAutoFixture = {
  armed: true,
  allow_long: true,
  allow_short: true,
  order_source: 'jev',
  auto_leverage: 2,
  long_leverage: 2,
  short_leverage: 2,
  pct: 0.05,
  max_notional_usdt: 100,
  max_positions: 5,
  jev_max_positions: 5,
  daily_loss_pct: 0.03,
  cooldown_hours: 24,
  consecutive_errors: 0,
  disarm_reason: null,
  armed_at: stamp(-6 * 3_600_000),
  disarmed_at: null,
  last_run: stamp(-60_000),
  key_configured: true,
  jev_key_configured: false,
  open_count: 3,
  today_realized: 24.5,
  unrealized_pnl: 39.1,
  performance: {
    total_realized: 24.5,
    closed_count: 4,
    wins: 3,
    losses: 1,
    win_rate: 0.75,
    unrealized: 39.1,
    total: 63.6,
    today_realized: 24.5,
    fees_funding: -0.42,
    since: '2026-12-18T08:00:00Z',
    equity: 606.6,
    total_pct: 63.6 / (606.6 - 63.6),
  },
  positions: [
    {
      id: 1901,
      symbol: symbol('BTW'),
      side: 'long',
      status: 'open',
      entry_time: stamp(-38 * 60_000),
      entry_px: 0.444,
      current_px: 0.461,
      size: 900,
      sl_px: 0.3996,
      pnl_usdt: 18.5,
      return_pct: 0.0383,
      source: 'jev',
      exit_status: 'none',
      exit_signal: null,
      exit_signal_label: null,
    },
    {
      id: 1902,
      symbol: symbol('EDEN'),
      side: 'short',
      status: 'open',
      entry_time: stamp(-28 * 60_000),
      entry_px: 0.842,
      current_px: 0.819,
      size: 240,
      sl_px: 0.903,
      pnl_usdt: 9.2,
      return_pct: 0.0273,
      source: 'jev',
      exit_status: 'none',
      exit_signal: null,
      exit_signal_label: null,
    },
    {
      id: 1903,
      symbol: symbol('MEME'),
      side: 'long',
      status: 'open',
      entry_time: stamp(-18 * 60_000),
      entry_px: 0.000368,
      current_px: 0.000376,
      size: 1200,
      sl_px: 0.0003312,
      pnl_usdt: 11.4,
      return_pct: 0.0217,
      source: 'jev',
      exit_status: 'none',
      exit_signal: null,
      exit_signal_label: null,
    },
  ],
  closed_trades: [
    {
      id: 1890,
      symbol: symbol('TRUTH'),
      side: 'long',
      entry_time: stamp(-26 * 3_600_000),
      closed_at: stamp(-8 * 3_600_000),
      entry_px: 0.2565,
      exit_px: 0.285,
      sl_px: 0.2309,
      exit_reason: 'tp',
      exit_signal: null,
      exit_signal_label: null,
      pnl_usdt: 24.5,
      return_pct: 0.111,
      source: 'jev',
    },
    {
      id: 1889,
      symbol: symbol('BARD'),
      side: 'long',
      entry_time: stamp(-40 * 3_600_000),
      closed_at: stamp(-30 * 3_600_000),
      entry_px: 0.218,
      exit_px: 0.2071,
      sl_px: 0.1962,
      exit_reason: 'sl',
      exit_signal: null,
      exit_signal_label: null,
      pnl_usdt: -12.4,
      return_pct: -0.05,
      source: 'jev',
    },
  ],
};
