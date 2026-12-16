const symbol = coin => `${coin}-USDT-SWAP`;
export const deskTime = '2026-12-15T14:35:12Z';
const stamp = offset => new Date(Date.parse(deskTime) + offset).toISOString();

const squeezeSpecs = [
  ['MEME', 'rally', 0.00037, 0.188, 0.188, 2.04, 1.37, 0.92, -0.0025, -41, 24.0, true],
  ['NES', 'rally', 0.0421, 0.342, 0.61, 2.45, 1.60, 0.85, -0.0045, -45, 18.2, false],
  ['BARD', 'rally', 0.218, 0.154, 0.48, 1.82, 1.37, 0.96, -0.0028, -28, 11.5, false],
  ['APE', 'launch', 1.142, 0.125, 0.31, 1.54, 1.41, 1.02, -0.0016, -16, 9.8, false],
  ['SAPIEN', 'rally', 0.165, 0.214, 0.55, 1.91, 1.29, 0.91, -0.0013, -13, 8.6, false],
  ['UMA', 'launch', 2.45, 0.092, 0.28, 1.35, 1.22, 1.04, -0.0011, -11, 7.1, false],
  ['VANA', 'decline', 8.91, -0.178, 0.44, 1.66, 1.42, 0.99, -0.0015, -15, 6.4, false],
  ['AXIS', 'launch', 0.088, 0.112, 0.26, 1.42, 1.25, 0.95, -0.0008, -8, 5.9, false],
  ['ZETA', 'rally', 0.512, 0.084, 0.37, 1.58, 1.15, 1.01, -0.0007, -7, 5.2, false],
  ['WOO', 'decline', 0.224, -0.068, 0.22, 1.29, 1.12, 1.05, -0.0006, -6, 4.7, false],
];

const featuredStars = [
  {
    symbol: symbol('EDEN'), live_phase: 'pullback', color_band: 'lit', vol_x: 14.5, rank: 2,
    price: 0.09524, change_24h: 0.415, cycle_rise: 2.15, drawdown_from_high: -0.14, oi_coins_multiple: 2.68,
    ls: 1.08, tp: 0.88, funding: -0.0004, oi: 4_200_000, oi_coins: 44_099_118,
    squeeze_kind: null, squeeze_funding_bps: null, pump_funding_bps: -2.1, fall_funding_bps: -3.4,
    top_watch_at: null, is_lit: true, is_past_top: false, hint_avoid: false, has_open_cycle: true,
  },
  ...squeezeSpecs.map(([name, phase, px, c24, rise, oim, ls, tp, fund, bps, volx, hasTw], i) => {
    const isFall = name === 'VANA' || name === 'WOO';
    const isAvoid = name === 'VANA';
    return {
      symbol: symbol(name), live_phase: phase,
      color_band: isAvoid ? 'avoid' : isFall ? 'squeeze_fall' : 'squeeze',
      vol_x: volx, rank: i < 4 ? i + 3 : null,
      price: px, change_24h: c24, cycle_rise: rise,
      drawdown_from_high: isFall ? -0.58 : -0.04,
      oi_coins_multiple: oim,
      ls, tp, funding: fund, oi: (1.5 + i * 0.4) * 1e6, oi_coins: ((1.5 + i * 0.4) * 1e6) / px,
      squeeze_kind: isFall ? 'fall' : 'pump',
      squeeze_funding_bps: bps,
      pump_funding_bps: isFall ? -2.4 : bps,
      fall_funding_bps: isFall ? bps : null,
      top_watch_at: hasTw ? stamp(-12.5 * 3_600_000) : null,
      is_lit: false, is_past_top: isFall, hint_avoid: isAvoid, has_open_cycle: true,
    };
  }),
  {
    symbol: symbol('DATA'), live_phase: 'pullback', color_band: 'top_watch', vol_x: 16.4, rank: 1,
    price: 0.0684, change_24h: 0.29, cycle_rise: 0.94, oi_coins_multiple: 1.77,
    ls: 1.32, tp: 0.94, funding: 0.0002, oi: 2_800_000, oi_coins: 40_935_672,
    squeeze_funding_bps: null, top_watch_at: stamp(-3.2 * 3_600_000), is_lit: false, has_open_cycle: true,
  },
  {
    symbol: symbol('BTW'), live_phase: 'rally', color_band: 'rally', vol_x: 19.2, rank: 7,
    price: 0.482, change_24h: 0.62, cycle_rise: 1.39, oi_coins_multiple: 2.91,
    ls: 0.82, tp: 1.31, funding: 0.0001, oi: 5_100_000, oi_coins: 10_580_912,
    squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: true,
  },
  {
    symbol: symbol('AT'), live_phase: 'launch', color_band: 'rally', vol_x: 8.9, rank: 8,
    price: 0.15336, change_24h: 0.24, cycle_rise: 0.48, oi_coins_multiple: 1.44,
    ls: 0.95, tp: 1.18, funding: 0.00005, oi: 3_200_000, oi_coins: 20_865_936,
    squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: true,
  },
  {
    symbol: symbol('RIVER'), live_phase: 'rally', color_band: 'rally', vol_x: 7.4, rank: 9,
    price: 1.1518, change_24h: 0.19, cycle_rise: 0.59, oi_coins_multiple: 1.62,
    ls: 0.85, tp: 1.09, funding: 0.00036, oi: 6_000_000, oi_coins: 5_209_237,
    squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: true,
  },
  {
    symbol: symbol('STRK'), live_phase: 'launch', color_band: 'rally', vol_x: 6.1, rank: 10,
    price: 0.614, change_24h: 0.14, cycle_rise: 0.35, oi_coins_multiple: 1.28,
    ls: 1.04, tp: 1.12, funding: 0.0001, oi: 9_800_000, oi_coins: 15_960_912,
    squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: true,
  },
];

const otherPhases = ['range', 'range', 'range', 'decline', 'ended', 'unknown'];
const otherStars = Array.from({ length: 289 - featuredStars.length }, (_, i) => {
  const px = 0.2 + (i % 40) * 0.15;
  return {
    symbol: symbol(`M${(i * 117 + 29).toString(36).toUpperCase()}`),
    live_phase: otherPhases[i % otherPhases.length],
    color_band: 'other',
    vol_x: i % 5 === 0 ? 1.4 : null,
    rank: null,
    price: px,
    change_24h: ((i % 11) - 5) * 0.012,
    cycle_rise: null,
    oi_coins_multiple: null,
    ls: 1.0 + ((i % 7) - 3) * 0.08,
    tp: 1.0 + ((i % 5) - 2) * 0.06,
    funding: 0.0001,
    oi: 1_000_000,
    oi_coins: 1_000_000 / px,
    squeeze_funding_bps: null,
    top_watch_at: null,
    is_lit: false,
    has_open_cycle: false,
  };
});

const feed = [
  ['liq-1', -4 * 60_000, 'MEME', 'liq_burst', '空单 $2.1k · 1 分钟内'],
  ['liq-2', -5 * 60_000, 'NES', 'liq_burst', '空单 $1.3k · 1 分钟内'],
  ['rk-blk', -18 * 60_000, 'MEME', 'rocket_blocked', '涨幅 +68% · 逼空中拦截'],
  ['sq-1', -65 * 60_000, 'NES', 'squeeze_on', '资金费 −0.45% · 散户 1.60'],
  ['sq-2', -65 * 60_000, 'MEME', 'squeeze_on', '资金费 −0.41% · 散户 1.37'],
  ['sq-3', -65 * 60_000, 'BARD', 'squeeze_on', '资金费 −0.28% · 散户 1.37'],
  ['fall-1', -65 * 60_000, 'VANA', 'fall_on', '高点后资金费 −0.15% · 散户 1.42'],
  ['sq-4', -65 * 60_000, 'APE', 'squeeze_on', '资金费 −0.16% · 散户 1.41'],
  ['lit-1', -4.6 * 3_600_000, 'EDEN', 'lit', '散户 0.20→1.08 · 大户 1.89→0.88'],
  ['tw-1', -12.5 * 3_600_000, 'MEME', 'top_watch', '涨幅 +82% · 成交 ×30.0'],
  ['clr-1', -18 * 3_600_000, 'INIT', 'cleared', '亮 64 分钟'],
  ['rk-1', -26 * 3_600_000, 'DATA', 'rocket', '已结算 · 止损/72h +14.2%'],
  ['tw-2', -30 * 3_600_000, 'TRUTH', 'top_watch', '24h 做空 +11.2% · 已结算'],
  ['sq-off', -36 * 3_600_000, 'SAPIEN', 'squeeze_off', '解除 · 资金费 −0.03%'],
].map(([id, offset, name, kind, fact]) => ({
  id, time: stamp(offset), symbol: symbol(name), kind, fact,
}));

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
    contracts: 289,
    latest_final_minute: stamp(-480_000),
    open_up_cycles: 71,
    squeeze_count: squeezeSpecs.length - 2,
    fall_squeeze_count: 2,
    avoid_count: 1,
    lit_count: 1,
    top_watch_24h_count: 5,
    bot_enabled: false,
    bot_paused: true,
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
      symbol: symbol('TRUTH'), live_phase: 'decline', color_band: 'other', vol_x: 2.1, rank: null,
      price: 0.0315, change_24h: -0.112, cycle_rise: null, oi_coins_multiple: null,
      ls: 1.48, tp: 0.76, funding: 0.0001, oi: 620_000, oi_coins: 19_682_539,
      squeeze_funding_bps: null, top_watch_at: stamp(-30 * 3_600_000), is_lit: false, has_open_cycle: false,
    },
    [symbol('INIT')]: {
      symbol: symbol('INIT'), live_phase: 'decline', color_band: 'other', vol_x: 1.8, rank: null,
      price: 0.412, change_24h: -0.095, cycle_rise: null, oi_coins_multiple: null,
      ls: 1.15, tp: 0.91, funding: 0.0001, oi: 1_100_000, oi_coins: 2_669_902,
      squeeze_funding_bps: null, top_watch_at: null, is_lit: false, has_open_cycle: false,
    },
  },
  feed,
  heat_mode: 'squeeze',
  heat_end: stamp(-180_000),
  heat,
  paper: {
    top_watch: {
      window_days: 30, n: 5, settled: 4, win: 3, lose: 1, neither: 0, mean_short_return_24h: 0.112,
    },
    rocket: {
      window_days: 60, n: 3, settled: 2, blocked_n: 2,
      mean_x1: 0.085, mean_x2: 0.054, mean_rand_x1: 0.012, mean_rand_x2: -0.008, win_share_x1: 0.5,
    },
  },
};

export function deskChartFixture(sym, bar = '1H') {
  const row = deskFixture.stars.find(item => item.symbol === sym) ?? deskFixture.extra_coins[sym];
  const basePrice = row?.price ?? 1;
  const step = (bar === '1D' ? 24 : bar === '4H' ? 4 : 1) * 3_600_000;
  const end = Math.floor(Date.parse(deskTime) / step) * step;
  const count = 36;
  const isSqueeze = row?.squeeze_funding_bps != null;
  const buckets = Array.from({ length: count }, (_, index) => {
    const trend = i => basePrice * (0.68 + 0.34 * Math.max(0, i - 14) / 21 + 0.025 * Math.sin(i * 1.9));
    const open = trend(index - 1);
    const close = index === count - 1 ? basePrice : trend(index);
    const oiCoins = (row?.oi_coins ?? 1_000_000) * (0.48 + 0.52 * Math.max(0, index - 12) / 23 + 0.04 * Math.cos(index));
    const funding = isSqueeze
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

  const hasPortrait = Boolean(row?.has_open_cycle);
  const phase_portrait = hasPortrait ? {
    cycle_id: 42,
    status: 'open',
    start_at: buckets[8].time,
    trigger_at: buckets[18].time,
    top_at: buckets[29].time,
    points: buckets.slice(8).map((b, i) => ({
      hour: b.time,
      close: b.close,
      oi_coins: b.oi_coins,
      segment: i < 10 ? 'pre' : i <= 21 ? 'rise' : 'after_top',
    })),
  } : null;

  return {
    symbol: sym,
    bar,
    buckets,
    watch_line: sym === symbol('EDEN') ? basePrice * 0.65 : null,
    phase_portrait,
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
