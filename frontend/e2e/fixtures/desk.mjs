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
    const sqType = isFall
      ? null
      : name === 'MEME'
        ? 's1_slow'
        : name === 'NES'
          ? 's2_rocket'
          : name === 'BARD'
            ? 's3_retail_long'
            : null;
    const sqMetrics = isFall
      ? null
      : sqType === 's1_slow'
        ? {
            hours_up: 14, rise_pct: 68, oi_chg_pct: 104, pump_funding_bps: bps,
            ls_start: 1.15, ls_min: 0.78, ls_now: 0.85,
            short_liq_usd: 185000, long_liq_usd: 42000, liq_dom: true,
          }
        : sqType === 's2_rocket'
          ? {
              hours_up: 3, rise_pct: 61, oi_chg_pct: 4, pump_funding_bps: bps,
              ls_start: 1.4, ls_min: 0.92, ls_now: 1.05,
              short_liq_usd: 95000, long_liq_usd: 12000, liq_dom: true,
            }
          : sqType === 's3_retail_long'
            ? {
                hours_up: 22, rise_pct: 48, oi_chg_pct: 42, pump_funding_bps: bps,
                ls_start: 1.45, ls_min: 1.18, ls_now: 1.37,
                short_liq_usd: 54000, long_liq_usd: 51000, liq_dom: true,
              }
            : null;
    const topType =
      name === 'APE'
        ? 't1_blowoff'
        : name === 'WOO'
          ? 't2_post_short'
          : name === 'SAPIEN'
            ? 't3_platform'
            : name === 'UMA'
              ? 't4_long_crowd'
              : null;
    const topMetrics =
      topType === 't1_blowoff'
        ? {
            elapsed_h: 2.5, drawdown_pct: -12.4, vol_ratio: 4.2,
            short_liq_h_usd: 210000, long_liq_h_usd: 28000, is_climax: true,
          }
        : topType === 't2_post_short'
          ? {
              elapsed_h: 5.0, drawdown_pct: -21.0, fall_funding_bps: bps,
              fall_funding_minutes: 180, oi_chg_from_h_pct: -3.5,
            }
          : topType === 't3_platform'
            ? {
                elapsed_h: 15.0, drawdown_pct: -4.2, min_low_ratio: 0.925,
                oi_chg_from_h_pct: 2.1, is_climax: false,
              }
            : topType === 't4_long_crowd'
              ? {
                  elapsed_h: 2.0, drawdown_pct: -7.1, ls_at_h: 1.48,
                  funding_at_h_bps: 2.5, after_long_liq_usd: 94000, after_short_liq_usd: 15000,
                }
              : null;
    const riseType =
      sqType
      ?? (name === 'APE' ? 's2_rocket' : name === 'SAPIEN' ? 's4_build' : name === 'WOO' ? 's1_slow' : null);
    const riseMetrics =
      sqMetrics
      ?? (riseType === 's4_build'
        ? { hours_up: 12, rise_pct: 55, oi_chg_pct: 34, pump_funding_bps: 1.2 }
        : riseType === 's2_rocket'
          ? { hours_up: 3, rise_pct: 48, oi_chg_pct: 6, pump_funding_bps: -6.0 }
          : riseType === 's1_slow'
            ? { hours_up: 16, rise_pct: 62, oi_chg_pct: 45, pump_funding_bps: -12.0 }
            : null);
    const band = isAvoid
      ? 'avoid'
      : topType != null
        ? 'top_signal'
        : isFall
          ? 'squeeze_fall'
          : sqType === 's2_rocket'
            ? 'squeeze_rocket'
            : sqType === 's3_retail_long'
              ? 'squeeze_s3'
              : 'squeeze';
    return {
      symbol: symbol(name), live_phase: phase,
      color_band: band,
      vol_x: volx, rank: i < 4 ? i + 3 : null,
      price: px, change_24h: c24, cycle_rise: rise,
      drawdown_from_high: isFall ? -0.58 : topType === 't1_blowoff' ? -0.124 : -0.04,
      oi_coins_multiple: oim,
      ls, tp, funding: fund, oi: (1.5 + i * 0.4) * 1e6, oi_coins: ((1.5 + i * 0.4) * 1e6) / px,
      squeeze_kind: isFall ? 'fall' : 'pump',
      squeeze_type: sqType,
      squeeze_metrics: sqMetrics,
      rise_type: riseType,
      rise_metrics: riseMetrics,
      top_type: topType,
      top_metrics: topMetrics,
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
    rise_type: 's4_build',
    rise_metrics: { hours_up: 14, rise_pct: 139, oi_chg_pct: 36, pump_funding_bps: 1.0 },
    top_type: null, top_metrics: null,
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

export const paperShortSummaryFixture = {
  review_date: '2027-01-25',
  min_n: 30,
  groups: [
    {
      key: 't4',
      label: 'T4 多头拥挤 (主)',
      n: 6,
      win_rate: 4 / 6,
      mean_net: 0.038,
      mean_excess: 0.041,
      censored: 0,
      skipped: 0,
      pending: 2,
      sample_insufficient: true,
      badge: '样本不足',
    },
    {
      key: 't2_e1a',
      label: 'T2 空头拥挤 (对照 · E1a)',
      n: 4,
      win_rate: 0.5,
      mean_net: 0.015,
      mean_excess: 0.011,
      censored: 1,
      skipped: 0,
      pending: 1,
      sample_insufficient: true,
      badge: '样本不足',
    },
    {
      key: 't2_e1b',
      label: 'T2 空头拥挤 (对照 · E1b)',
      n: 4,
      win_rate: 0.5,
      mean_net: 0.021,
      mean_excess: 0.017,
      censored: 1,
      skipped: 0,
      pending: 1,
      sample_insufficient: true,
      badge: '样本不足',
    },
  ],
};

const extraPoolTail = [
  ["NES", "long", "feature", null, 1, ["s1_slow"], ["S1 慢逼空"], 1.32, -55, 0.214, 0.221, 0.0327],
  ["BARD", "long", "feature", null, 2, ["s4_build"], ["S4 加仓拉升·未拥挤"], 0.58, -68, 0.218, 0.224, 0.0275],
  ["APE", "short", "feature", null, 1, ["t4_long_crowd"], ["T4 多头拥挤回落"], 0.055, -34, 1.18, 1.155, 0.0212],
  ["RIVER", "long", "feature", "unsupport", 2, ["s4_build"], ["S4 加仓拉升·未拥挤"], 0.44, -74, 1.115, 1.1518, 0.033],
  ["AT", "long", "feature", null, 2, ["s4_build"], ["S4 加仓拉升·未拥挤"], 0.41, -82, 0.151, 0.15336, 0.0156],
  ["STRK", "long", "feature", null, 2, ["s4_build"], ["S4 加仓拉升·未拥挤"], 0.39, -95, 0.602, 0.614, 0.0199],
  ["SAPIEN", "long", "feature", null, 2, ["s4_build"], ["S4 加仓拉升·未拥挤"], 0.36, -110, 0.312, 0.317, 0.016],
  ["UMA", "long", "feature", null, 2, ["s4_build"], ["S4 加仓拉升·未拥挤"], 0.33, -125, 2.41, 2.44, 0.0124],
  ["WOO", "long", "feature", null, 2, ["s4_build"], ["S4 加仓拉升·未拥挤"], 0.3, -140, 0.185, 0.187, 0.0108],
  ["AXIS", "long", "feature", null, 2, ["s4_build"], ["S4 加仓拉升·未拥挤"], 0.27, -155, 0.42, 0.423, 0.0071],
  ["ZETA", "long", "feature", null, 2, ["s4_build"], ["S4 加仓拉升·未拥挤"], 0.24, -170, 0.54, 0.542, 0.0037],
  ["VANA", "long", "feature", null, 2, ["s4_build"], ["S4 加仓拉升·未拥挤"], 0.21, -185, 6.12, 6.14, 0.0033],
].map(([name, direction, source, case_hint, rule_tier, rule_sources, rule_tags, strength, mins, pxEnter, pxCur, ret], idx) => {
  const rank = idx + 4;
  const isShort = direction === "short";
  return {
    slot_index: rank,
    symbol: symbol(name),
    direction,
    source,
    ...(case_hint ? { case_hint } : {}),
    ...(isShort ? { case_disagree: true, ref_high: Number((pxEnter * 1.08).toFixed(4)), stop_price: Number((pxEnter * 1.08).toFixed(4)) } : {}),
    rule_tier,
    rule_sources,
    rule_tags,
    strength,
    badge: null,
    sample_n: isShort ? 0 : 36,
    entered_at: stamp(mins * 60_000),
    price_at_enter: pxEnter,
    current_price: pxCur,
    ret_since_entry: ret,
    jev_visible: rank <= 12,
    jev_chosen: false,
    jev_prob: null,
    jev_tp_prob: null,
  };
});

export const pickSlotsFixture = {
  generated_at: deskTime,
  updated_at: stamp(-35_000),
  max_slots: null,
  max_short: null,
  jev_pool_cap: 12,
  total_candidates: 15,
  jev: {
    configured: true,
    status: "ok",
    decided_at: stamp(-120_000),
    model_id: "jev-latest",
    picks: [
      {
        symbol: symbol("BTW"),
        direction: "long",
        key: symbol("BTW"),
        prob: 0.49,
        tp_prob: 0.49,
        confidence: 0.72,
      },
      {
        symbol: symbol("EDEN"),
        direction: "short",
        key: symbol("EDEN"),
        prob: 0.46,
        tp_prob: 0.46,
        confidence: 0.68,
      },
    ],
    scoreboard: {
      n: 12,
      tp10: 5,
      hit_rate: 5 / 12,
      avg_ret_24h: 0.032,
      bracket_avg_ret: 0.018,
      signal_exit_avg_ret: 0.029,
      signal_exit_win_rate: 0.58,
      signal_exit_count: 4,
      uncapped_avg_ret: 0.041,
      gate_hit_rate: 0.38,
      gate_min_n: 30,
      gate_passed: false,
      random_n: 12,
      random_hit_rate: 4 / 12,
      random_avg_ret_24h: 0.008,
      random_bracket_avg_ret: 0.004,
      random_signal_avg_ret: 0.011,
      rule_top2_n: 12,
      rule_top2_hit_rate: 4 / 12,
      rule_top2_avg_ret_24h: 0.015,
      rule_top2_bracket_avg_ret: 0.01,
      rule_top2_signal_avg_ret: 0.019,
      v3: {
        schema_version: "jev-v3",
        min_n: 30,
        min_days: 10,
        long: {
          jev: { n: 4, raw_n: 38, days: 3, wins: 3, win_rate: 0.75, mean_net: 0.036, mean_alt_net: 0.008, mean_excess: 0.028, censored: 0, skipped: 0, sample_insufficient: true, badge: "样本不足" },
          rule_top2: { n: 6, raw_n: 54, days: 4, wins: 4, win_rate: 4 / 6, mean_net: 0.029, mean_alt_net: 0.007, mean_excess: 0.022, censored: 0, skipped: 0, sample_insufficient: true, badge: "样本不足" },
          random2: { n: 6, raw_n: 48, days: 4, wins: 3, win_rate: 0.5, mean_net: 0.009, mean_alt_net: 0.007, mean_excess: 0.002, censored: 0, skipped: 0, sample_insufficient: true, badge: "样本不足" },
        },
        short: {
          jev: { n: 2, raw_n: 16, days: 2, wins: 1, win_rate: 0.5, mean_net: 0.018, mean_alt_net: -0.006, mean_excess: 0.024, censored: 0, skipped: 0, sample_insufficient: true, badge: "样本不足" },
          rule_top2: { n: 4, raw_n: 31, days: 3, wins: 3, win_rate: 0.75, mean_net: 0.041, mean_alt_net: -0.005, mean_excess: 0.046, censored: 0, skipped: 0, sample_insufficient: true, badge: "样本不足" },
          random2: { n: 4, raw_n: 27, days: 3, wins: 2, win_rate: 0.5, mean_net: 0.004, mean_alt_net: -0.005, mean_excess: 0.009, censored: 0, skipped: 0, sample_insufficient: true, badge: "样本不足" },
          t4_both: { n: 2, raw_n: 12, days: 2, wins: 2, win_rate: 1.0, mean_net: 0.062, mean_alt_net: -0.004, mean_excess: 0.066, censored: 0, skipped: 0, sample_insufficient: true, badge: "样本不足" },
        },
      },
    },
  },
  slots: [
    {
      slot_index: 1,
      symbol: symbol("BTW"),
      direction: "long",
      source: "feature",
      case_hint: "support",
      rule_tier: 1,
      rule_sources: ["s1_slow"],
      rule_tags: ["S1 慢逼空"],
      strength: 1.82,
      badge: "观察中 · 样本不足",
      sample_n: 14,
      entered_at: stamp(-42 * 60_000),
      price_at_enter: 0.442,
      current_price: 0.461,
      ret_since_entry: 0.043,
      rise_pct: 28.4,
      funding_bps: -32.0,
      oi_chg_pct: 84.0,
      ls: 0.82,
      tp: 1.31,
      vol_24h_usd: 18_500_000,
      jev_visible: true,
      jev_chosen: true,
      jev_prob: 0.49,
      jev_tp_prob: 0.49,
    },
    {
      slot_index: 2,
      symbol: symbol("EDEN"),
      direction: "short",
      source: "both",
      case_disagree: false,
      rule_tier: 1,
      rule_sources: ["t4_long_crowd"],
      rule_tags: ["T4 多头拥挤回落"],
      strength: 0.068,
      badge: "观察中 · 样本不足",
      sample_n: 0,
      entered_at: stamp(-28 * 60_000),
      price_at_enter: 0.842,
      current_price: 0.819,
      ret_since_entry: 0.0273,
      rise_pct: 64.2,
      funding_bps: 4.5,
      oi_chg_pct: null,
      ls: 1.48,
      tp: 0.78,
      vol_24h_usd: 9_600_000,
      ref_high: 0.903,
      stop_price: 0.903,
      jev_visible: true,
      jev_chosen: true,
      jev_prob: 0.46,
      jev_tp_prob: 0.46,
    },
    {
      slot_index: 3,
      symbol: symbol("MEME"),
      direction: "long",
      source: "feature",
      rule_tier: 2,
      rule_sources: ["s4_build"],
      rule_tags: ["S4 加仓拉升·未拥挤"],
      strength: 0.42,
      badge: "观察中 · 样本不足",
      sample_n: 11,
      entered_at: stamp(-9 * 60_000),
      price_at_enter: 0.000368,
      current_price: 0.000371,
      ret_since_entry: 0.0082,
      rise_pct: 21.5,
      funding_bps: -2.0,
      oi_chg_pct: 42.0,
      ls: 0.85,
      tp: 0.92,
      vol_24h_usd: 12_400_000,
      jev_visible: true,
      jev_chosen: false,
      jev_prob: null,
      jev_tp_prob: null,
    },
    ...extraPoolTail,
  ],
  sample_n: { long: 14, short: 0 },
};

export const jevBotFixture = {
  enabled: true,
  order_source: "jev",
  label: "模拟盘联调（策略未验证）",
  exits_note: "多：止损 −10% + 见顶离场 + 48h；空：止损 min(参考高点, +20%) + 48h；无止盈",
  env: "demo",
  pct: 0.1,
  max_positions: 2,
  daily_loss_pct: 0.03,
  stopped_reason: null,
  last_run: stamp(-60_000),
  open_count: 1,
  today_pnl: 14.2,
  key_configured: true,
  demo_key_configured: true,
  empty_reason: null,
  last_decision_status: "ok",
  last_decision_at: stamp(-120_000),
  positions: [
    {
      id: 901,
      symbol: symbol("BTW"),
      direction: "long",
      status: "open",
      entry_time: stamp(-38 * 60_000),
      entry_price: 0.444,
      current_price: 0.461,
      size: 900,
      tp_price: null,
      sl_price: 0.3996,
      real_ret: 0.0383,
      demo_pnl_usdt: 14.2,
      demo_ret: 0.0355,
      held_minutes: 38,
      source: "jev",
      decision_id: 501,
      exit_status: "warning",
      exit_signal: "t3_platform",
      exit_signal_label: "T3 高位平台",
    },
  ],
  closed_trades: [
    {
      id: 890,
      symbol: symbol("TRUTH"),
      direction: "long",
      entry_time: stamp(-26 * 3_600_000),
      closed_at: stamp(-8 * 3_600_000),
      entry_price: 0.2565,
      exit_price: 0.285,
      exit_reason: "signal",
      exit_signal: "t1_blowoff",
      exit_signal_label: "T1 爆空尖顶",
      real_ret: 0.111,
      real_kind: "tp",
      demo_pnl_usdt: 38.4,
      demo_ret: 0.096,
    },
    {
      id: 889,
      symbol: symbol("BARD"),
      direction: "long",
      entry_time: stamp(-40 * 3_600_000),
      closed_at: stamp(-30 * 3_600_000),
      entry_price: 0.218,
      exit_price: 0.2071,
      exit_reason: "sl",
      exit_signal: null,
      exit_signal_label: null,
      real_ret: -0.05,
      real_kind: "sl",
      demo_pnl_usdt: -20.1,
      demo_ret: -0.0502,
    },
  ],
  scoreboard: pickSlotsFixture.jev.scoreboard,
};

export const deskLiveAutoFixture = {
  armed: true,
  allow_long: true,
  allow_short: true,
  order_source: "jev",
  auto_leverage: 2,
  pct: 0.05,
  max_notional_usdt: 100,
  max_positions: 2,
  daily_loss_pct: 0.03,
  consecutive_errors: 0,
  disarm_reason: null,
  armed_at: stamp(-6 * 3_600_000),
  disarmed_at: null,
  last_run: stamp(-60_000),
  key_configured: true,
  jev_key_configured: true,
  open_count: 2,
  today_realized: 24.5,
  unrealized_pnl: 27.7,
  positions: [
    {
      id: 1901,
      symbol: symbol("BTW"),
      side: "long",
      status: "open",
      entry_time: stamp(-38 * 60_000),
      entry_px: 0.444,
      current_px: 0.461,
      size: 900,
      sl_px: 0.3996,
      pnl_usdt: 18.5,
      return_pct: 0.0383,
      source: "jev",
      exit_status: "warning",
      exit_signal: "t3_platform",
      exit_signal_label: "T3 高位平台",
    },
    {
      id: 1902,
      symbol: symbol("EDEN"),
      side: "short",
      status: "open",
      entry_time: stamp(-28 * 60_000),
      entry_px: 0.842,
      current_px: 0.819,
      size: 240,
      sl_px: 0.903,
      pnl_usdt: 9.2,
      return_pct: 0.0273,
      source: "jev",
      exit_status: "none",
      exit_signal: null,
      exit_signal_label: null,
    },
  ],
  closed_trades: [
    {
      id: 1890,
      symbol: symbol("TRUTH"),
      side: "long",
      entry_time: stamp(-26 * 3_600_000),
      closed_at: stamp(-8 * 3_600_000),
      entry_px: 0.2565,
      exit_px: 0.285,
      sl_px: 0.2309,
      exit_reason: "signal",
      exit_signal: "t1_blowoff",
      exit_signal_label: "T1 爆空尖顶",
      pnl_usdt: 24.5,
      return_pct: 0.111,
      source: "jev",
    },
    {
      id: 1889,
      symbol: symbol("BARD"),
      side: "long",
      entry_time: stamp(-40 * 3_600_000),
      closed_at: stamp(-30 * 3_600_000),
      entry_px: 0.218,
      exit_px: 0.2071,
      sl_px: 0.1962,
      exit_reason: "sl",
      exit_signal: null,
      exit_signal_label: null,
      pnl_usdt: -12.4,
      return_pct: -0.05,
      source: "jev",
    },
  ],
};

export const deskBtwOpenCycle = {
  id: 399,
  symbol: symbol("BTW"),
  start_at: stamp(-18 * 3_600_000),
  start_price: 0.348,
  trigger_at: stamp(-14 * 3_600_000),
  extreme_at: stamp(-1 * 3_600_000),
  extreme_price: 0.4925,
  running_high: 0.4925,
  current_price: 0.461,
  price_at: stamp(-120_000),
  rise_now_pct: 32.5,
  drawdown_from_high_pct: -6.4,
  hours_since_trigger: 14.0,
  rise_type: "s4_build",
  top_type: "t3_platform",
  top_clear_reason: null,
  exit_signal: null,
  exit_signal_label: null,
  exit_signal_at: null,
  t3_platform_warning: true,
};

export const caseSignalsSummaryFixture = {
  review_date: '2027-01-25',
  min_n: 30,
  k: 15,
  min_pool_cycles: 30,
  long: {
    side: 'long',
    scored_n: 64,
    fires_n: 12,
    live_1m: {
      matured_fires_n: 4,
      win_rate: 0.75,
      mean_net: 0.042,
      mean_excess: 0.031,
      sample_insufficient: true,
      badge: '样本不足',
    },
    hourly_backfill: {
      matured_fires_n: 38,
      win_rate: 0.658,
      mean_net: 0.029,
      mean_excess: 0.022,
      sample_insufficient: false,
      badge: null,
    },
  },
  short: {
    side: 'short',
    scored_n: 52,
    fires_n: 11,
    live_1m: {
      matured_fires_n: 3,
      win_rate: 0.667,
      mean_net: 0.036,
      mean_excess: 0.028,
      sample_insufficient: true,
      badge: '样本不足',
    },
    hourly_backfill: {
      matured_fires_n: 34,
      win_rate: 0.647,
      mean_net: 0.031,
      mean_excess: 0.024,
      sample_insufficient: false,
      badge: null,
    },
  },
};
