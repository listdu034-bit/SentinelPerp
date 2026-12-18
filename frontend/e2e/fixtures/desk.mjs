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

const currentPicks = [
  {
    id: 105,
    symbol: symbol('BTW'),
    direction: 'long',
    picked_at: stamp(-15 * 60_000),
    rules_version: 'r1',
    rank: 2,
    score: 0.742,
    rule_reasons: ['上涨模型第2名', '红灯未亮', '非过顶'],
    ai_reason: '成交量放大至常规 19 倍，大户多空比 1.31 且散户未扎堆，处于拉升初段。',
    ai_status: 'ok',
    price_at_pick: 0.478,
    entry_price: 0.482,
    ret_1h: null,
    ret_4h: null,
    ret_24h: null,
    alt_ret_24h: null,
    excess_24h: null,
    mfe_24h: null,
    mae_24h: null,
    first_touch: null,
    censored: false,
  },
  {
    id: 104,
    symbol: symbol('DATA'),
    direction: 'short',
    picked_at: stamp(-95 * 60_000),
    rules_version: 'r1',
    rank: 1,
    score: 0.38,
    rule_reasons: ['已过顶 −38%', '非拥挤', '资金费正常'],
    ai_reason: '高点回落 38% 且见顶观察已触发，资金费为正、暂无空头拥挤风险。',
    ai_status: 'ok',
    price_at_pick: 0.0702,
    entry_price: 0.0698,
    ret_1h: 0.032,
    ret_4h: null,
    ret_24h: null,
    alt_ret_24h: null,
    excess_24h: null,
    mfe_24h: null,
    mae_24h: null,
    first_touch: null,
    censored: false,
  },
  {
    id: 103,
    symbol: symbol('RIVER'),
    direction: 'long',
    picked_at: stamp(-5 * 3_600_000),
    rules_version: 'r1',
    rank: 5,
    score: 0.681,
    rule_reasons: ['上涨模型第5名', '持仓增 ×1.6'],
    ai_reason: '温和放量伴随持仓增加，资金费温和，符合上涨模型前十。',
    ai_status: 'ok',
    price_at_pick: 1.112,
    entry_price: 1.115,
    ret_1h: 0.024,
    ret_4h: 0.058,
    ret_24h: null,
    alt_ret_24h: null,
    excess_24h: null,
    mfe_24h: null,
    mae_24h: null,
    first_touch: null,
    censored: false,
  },
  {
    id: 102,
    symbol: symbol('AT'),
    direction: 'long',
    picked_at: stamp(-7 * 3_600_000),
    rules_version: 'r1',
    rank: 8,
    score: 0.614,
    rule_reasons: ['上涨模型第8名', '起爆阶段'],
    ai_reason: '处于起爆区间，量比 ×8.9，但短线回调需留意支撑。',
    ai_status: 'ok',
    price_at_pick: 0.156,
    entry_price: 0.1558,
    ret_1h: -0.012,
    ret_4h: -0.026,
    ret_24h: null,
    alt_ret_24h: null,
    excess_24h: null,
    mfe_24h: null,
    mae_24h: null,
    first_touch: null,
    censored: false,
  },
];

export const pickTracksFixture = [
  { rules_version: 'r1', label: '正式规则 r1 · 已停用 · 2026-12-18', kind: 'rule', active: false },
  { rules_version: 's1-slow', label: '假设 · 慢逼空(BICO型) · 已停用 · 2026-12-18', kind: 'hypothesis', active: false },
  { rules_version: 's3-retail-long', label: '假设 · 负费率对照（非散户逼空） · 已停用 · 2026-12-18', kind: 'hypothesis', active: false },
  { rules_version: 'h2-squeeze', label: '假设 · 逼空 · 已停用（并入 S1/S3）', kind: 'hypothesis', active: false },
  { rules_version: 'h3-bico', label: '假设 · BICO逼空型 · 已停用（并入 S1/S3）', kind: 'hypothesis', active: false },
  { rules_version: 'h1-funding', label: '假设 · 负资金费（已停用）', kind: 'hypothesis', active: false },
];

export const picksCurrentFixture = {
  generated_at: deskTime,
  rules_version: 'r1',
  last_run_at: stamp(-15 * 60_000),
  last_run_status: 'ok',
  picks: currentPicks,
  tracks: pickTracksFixture,
  hypothesis_count: 3,
};

const settledHistoryPicks = [
  {
    id: 101,
    symbol: symbol('STRK'),
    direction: 'long',
    picked_at: stamp(-30 * 3_600_000),
    rules_version: 'r1',
    rank: 3,
    score: 0.72,
    rule_reasons: ['上涨模型第3名', '红灯未亮'],
    ai_reason: '放量突破横盘区间，大户持仓偏多且无红灯预警。',
    ai_status: 'ok',
    price_at_pick: 0.542,
    entry_price: 0.544,
    ret_1h: 0.031,
    ret_4h: 0.068,
    ret_24h: 0.128,
    alt_ret_24h: 0.021,
    excess_24h: 0.107,
    mfe_24h: 0.162,
    mae_24h: -0.018,
    first_touch: 'tp10',
    censored: false,
  },
  {
    id: 100,
    symbol: symbol('TRUTH'),
    direction: 'short',
    picked_at: stamp(-54 * 3_600_000),
    rules_version: 'r1',
    rank: 2,
    score: 0.41,
    rule_reasons: ['已过顶 −41%', '非拥挤'],
    ai_reason: '高点后持续派发，资金费未转深度负值，按回落规则记录做空。',
    ai_status: 'ok',
    price_at_pick: 0.0352,
    entry_price: 0.0350,
    ret_1h: 0.018,
    ret_4h: 0.044,
    ret_24h: 0.094,
    alt_ret_24h: 0.015,
    excess_24h: 0.079,
    mfe_24h: 0.124,
    mae_24h: -0.022,
    first_touch: 'tp10',
    censored: false,
  },
  {
    id: 99,
    symbol: symbol('INIT'),
    direction: 'short',
    picked_at: stamp(-78 * 3_600_000),
    rules_version: 'r1',
    rank: 1,
    score: 0.34,
    rule_reasons: ['已过顶 −34%', '周期高点'],
    ai_reason: '见顶后首次回落，但反抽较快触发止损观察。',
    ai_status: 'ok',
    price_at_pick: 0.438,
    entry_price: 0.436,
    ret_1h: -0.021,
    ret_4h: -0.056,
    ret_24h: -0.064,
    alt_ret_24h: -0.012,
    excess_24h: -0.052,
    mfe_24h: 0.014,
    mae_24h: -0.081,
    first_touch: 'sl5',
    censored: false,
  },
  {
    id: 98,
    symbol: symbol('EDEN'),
    direction: 'long',
    picked_at: stamp(-102 * 3_600_000),
    rules_version: 'r1',
    rank: 4,
    score: 0.66,
    rule_reasons: ['上涨模型第4名', '持仓增 ×2.1'],
    ai_reason: '剧烈双向插针，单分钟同时触及止盈与止损线。',
    ai_status: 'ok',
    price_at_pick: 0.088,
    entry_price: 0.0885,
    ret_1h: 0.012,
    ret_4h: -0.015,
    ret_24h: -0.028,
    alt_ret_24h: 0.004,
    excess_24h: -0.032,
    mfe_24h: 0.105,
    mae_24h: -0.062,
    first_touch: 'both',
    censored: false,
  },
  {
    id: 97,
    symbol: symbol('UMA'),
    direction: 'short',
    picked_at: stamp(-128 * 3_600_000),
    rules_version: 'r1',
    rank: 3,
    score: 0.29,
    rule_reasons: ['已过顶 −29%', '非拥挤'],
    ai_reason: '区间震荡消化跌幅，48 小时内未触及止盈或止损。',
    ai_status: 'ok',
    price_at_pick: 2.52,
    entry_price: 2.51,
    ret_1h: 0.004,
    ret_4h: 0.011,
    ret_24h: 0.019,
    alt_ret_24h: 0.008,
    excess_24h: 0.011,
    mfe_24h: 0.042,
    mae_24h: -0.021,
    first_touch: 'none',
    censored: false,
  },
  {
    id: 96,
    symbol: symbol('ZETA'),
    direction: 'long',
    picked_at: stamp(-150 * 3_600_000),
    rules_version: 'r1',
    rank: 6,
    score: 0.63,
    rule_reasons: ['上涨模型第6名'],
    ai_reason: null,
    ai_status: 'skipped',
    price_at_pick: 0.495,
    entry_price: 0.497,
    ret_1h: 0.009,
    ret_4h: null,
    ret_24h: null,
    alt_ret_24h: null,
    excess_24h: null,
    mfe_24h: null,
    mae_24h: null,
    first_touch: null,
    censored: true,
  },
  {
    id: 95,
    symbol: symbol('WOO'),
    direction: 'short',
    picked_at: stamp(-220 * 3_600_000),
    rules_version: 'r1',
    rank: 2,
    score: 0.36,
    rule_reasons: ['已过顶 −36%', '7d 高点'],
    ai_reason: '超过 7 天前的高点回落样本，仅在 14/30 天窗口显示。',
    ai_status: 'ok',
    price_at_pick: 0.241,
    entry_price: 0.240,
    ret_1h: 0.015,
    ret_4h: 0.039,
    ret_24h: 0.062,
    alt_ret_24h: 0.011,
    excess_24h: 0.051,
    mfe_24h: 0.088,
    mae_24h: -0.019,
    first_touch: 'none',
    censored: false,
  },
];

function summarizePicks(list) {
  const known24 = list.filter(item => item.ret_24h != null);
  const excess24 = list.filter(item => item.excess_24h != null);
  const avg = values => (values.length ? values.reduce((a, b) => a + b, 0) / values.length : null);
  return {
    n: list.length,
    n_24h: known24.length,
    hit_rate_24h: known24.length
      ? known24.filter(item => item.ret_24h > 0).length / known24.length
      : null,
    avg_ret_24h: avg(known24.map(item => item.ret_24h)),
    avg_excess_24h: avg(excess24.map(item => item.excess_24h)),
    tp10: list.filter(item => !item.censored && item.first_touch === 'tp10').length,
    sl5: list.filter(item => !item.censored && item.first_touch === 'sl5').length,
    both: list.filter(item => !item.censored && item.first_touch === 'both').length,
    none: list.filter(item => !item.censored && item.first_touch === 'none').length,
    censored: list.filter(item => item.censored).length,
  };
}

const h1FundingPicks = [
  {
    id: 201,
    symbol: symbol('MEME'),
    direction: 'long',
    picked_at: stamp(-2 * 3_600_000),
    rules_version: 'h1-funding',
    rank: 1,
    score: 0.0025,
    rule_reasons: ['资金费 −0.25%', '周期内未过顶'],
    ai_reason: null,
    ai_status: 'skipped',
    price_at_pick: 0.000371,
    entry_price: 0.000372,
    ret_1h: 0.041,
    ret_4h: null,
    ret_24h: null,
    alt_ret_24h: null,
    excess_24h: null,
    mfe_24h: null,
    mae_24h: null,
    first_touch: null,
    censored: false,
  },
  {
    id: 202,
    symbol: symbol('BTW'),
    direction: 'long',
    picked_at: stamp(-34 * 3_600_000),
    rules_version: 'h1-funding',
    rank: 2,
    score: 0.0009,
    rule_reasons: ['资金费 −0.09%', '周期内未过顶'],
    ai_reason: null,
    ai_status: 'skipped',
    price_at_pick: 0.442,
    entry_price: 0.444,
    ret_1h: 0.022,
    ret_4h: 0.054,
    ret_24h: 0.118,
    alt_ret_24h: 0.019,
    excess_24h: 0.099,
    mfe_24h: 0.146,
    mae_24h: -0.016,
    first_touch: 'tp10',
    censored: false,
  },
];

const h2SqueezePicks = [
  {
    id: 301,
    symbol: symbol('MEME'),
    direction: 'long',
    picked_at: stamp(-2 * 3_600_000),
    rules_version: 'h2-squeeze',
    rank: 1,
    score: 41.0,
    rule_reasons: ['逼空中', '拉升期资金费 −41 bps'],
    ai_reason: null,
    ai_status: 'skipped',
    price_at_pick: 0.000371,
    entry_price: 0.000372,
    ret_1h: 0.041,
    ret_4h: null,
    ret_24h: null,
    alt_ret_24h: null,
    excess_24h: null,
    mfe_24h: null,
    mae_24h: null,
    first_touch: null,
    censored: false,
  },
];

const h3BicoPicks = [
  {
    id: 401,
    symbol: symbol('BICO'),
    direction: 'long',
    picked_at: stamp(-3 * 3_600_000),
    rules_version: 'h3-bico',
    rank: 1,
    score: 0.0011,
    rule_reasons: ['BICO逼空型', '近高点', '资金费 −0.11%', '散户多空比 0.68'],
    ai_reason: null,
    ai_status: 'skipped',
    price_at_pick: 0.312,
    entry_price: 0.313,
    ret_1h: 0.028,
    ret_4h: null,
    ret_24h: null,
    alt_ret_24h: null,
    excess_24h: null,
    mfe_24h: null,
    mae_24h: null,
    first_touch: null,
    censored: false,
  },
];

const s1SlowPicks = [
  {
    id: 501,
    symbol: symbol('MEME'),
    direction: 'long',
    picked_at: stamp(-2 * 3_600_000),
    rules_version: 's1-slow',
    rank: 1,
    score: 41.0,
    rule_reasons: ['慢逼空(BICO型)', '拉升期资金费 −41 bps', '持仓 +104%', '散户最低 0.78'],
    ai_reason: null,
    ai_status: 'skipped',
    price_at_pick: 0.000371,
    entry_price: 0.000372,
    ret_1h: 0.041,
    ret_4h: null,
    ret_24h: null,
    alt_ret_24h: null,
    excess_24h: null,
    mfe_24h: null,
    mae_24h: null,
    first_touch: null,
    censored: false,
  },
];

const s3RetailLongPicks = [
  {
    id: 601,
    symbol: symbol('BARD'),
    direction: 'long',
    picked_at: stamp(-3 * 3_600_000),
    rules_version: 's3-retail-long',
    rank: 1,
    score: 28.0,
    rule_reasons: ['负费率对照', '拉升期资金费 −28 bps', '散户最低 1.18'],
    ai_reason: null,
    ai_status: 'skipped',
    price_at_pick: 0.218,
    entry_price: 0.219,
    ret_1h: -0.008,
    ret_4h: null,
    ret_24h: null,
    alt_ret_24h: null,
    excess_24h: null,
    mfe_24h: null,
    mae_24h: null,
    first_touch: null,
    censored: false,
  },
];

export function picksHistoryFixture(days = 14, track = 'r1') {
  const cutoff = Date.parse(deskTime) - days * 86_400_000;
  const source =
    track === 's1-slow'
      ? s1SlowPicks
      : track === 's3-retail-long'
        ? s3RetailLongPicks
        : track === 'h1-funding'
          ? h1FundingPicks
          : track === 'h2-squeeze'
            ? h2SqueezePicks
            : track === 'h3-bico'
              ? h3BicoPicks
              : [
                  { ...currentPicks[0], entry_price: null },
                  ...currentPicks.slice(1),
                  ...settledHistoryPicks,
                ];
  const picks = source.filter(item => Date.parse(item.picked_at) >= cutoff);
  return {
    days,
    summary: {
      all: summarizePicks(picks),
      long: summarizePicks(picks.filter(item => item.direction === 'long')),
      short: summarizePicks(picks.filter(item => item.direction === 'short')),
    },
    picks,
    tracks: pickTracksFixture,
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

export const pickSlotsFixture = {
  generated_at: deskTime,
  updated_at: stamp(-35_000),
  max_slots: 8,
  jev: {
    configured: true,
    status: 'ok',
    decided_at: stamp(-120_000),
    model_id: 'jev-latest',
    picks: [
      {
        symbol: symbol('BTW'),
        direction: 'long',
        key: symbol('BTW'),
        prob: 0.49,
        tp_prob: 0.49,
        confidence: 0.72,
      },
      {
        symbol: symbol('MEME'),
        direction: 'long',
        key: symbol('MEME'),
        prob: 0.45,
        tp_prob: 0.45,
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
        schema_version: 'jev-v3',
        min_n: 30,
        min_days: 10,
        long: {
          jev: { n: 4, raw_n: 38, days: 3, wins: 3, win_rate: 0.75, mean_net: 0.036, mean_alt_net: 0.008, mean_excess: 0.028, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
          rule_top2: { n: 6, raw_n: 54, days: 4, wins: 4, win_rate: 4 / 6, mean_net: 0.029, mean_alt_net: 0.007, mean_excess: 0.022, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
          random2: { n: 6, raw_n: 48, days: 4, wins: 3, win_rate: 0.5, mean_net: 0.009, mean_alt_net: 0.007, mean_excess: 0.002, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
        },
        short: {
          jev: { n: 2, raw_n: 16, days: 2, wins: 1, win_rate: 0.5, mean_net: 0.018, mean_alt_net: -0.006, mean_excess: 0.024, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
          rule_top2: { n: 4, raw_n: 31, days: 3, wins: 3, win_rate: 0.75, mean_net: 0.041, mean_alt_net: -0.005, mean_excess: 0.046, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
          random2: { n: 4, raw_n: 27, days: 3, wins: 2, win_rate: 0.5, mean_net: 0.004, mean_alt_net: -0.005, mean_excess: 0.009, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
          t4_both: { n: 2, raw_n: 12, days: 2, wins: 2, win_rate: 1.0, mean_net: 0.062, mean_alt_net: -0.004, mean_excess: 0.066, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
        },
      },
    },
  },
  slots: [
    {
      slot_index: 1,
      symbol: symbol('BTW'),
      direction: 'long',
      source: 'feature',
      case_hint: 'support',
      rule_tier: 1,
      rule_sources: ['s1_slow'],
      rule_tags: ['S1 慢逼空'],
      strength: 1.82,
      badge: '观察中 · 样本不足',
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
      jev_chosen: true,
      jev_prob: 0.49,
      jev_tp_prob: 0.49,
    },
    {
      slot_index: 2,
      symbol: symbol('MEME'),
      direction: 'long',
      source: 'feature',
      rule_tier: 2,
      rule_sources: ['s4_build'],
      rule_tags: ['S4 加仓拉升·未拥挤'],
      strength: 0.42,
      badge: '观察中 · 样本不足',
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
      jev_chosen: true,
      jev_prob: 0.45,
      jev_tp_prob: 0.45,
    },
    {
      slot_index: 3,
      symbol: symbol('EDEN'),
      direction: 'short',
      source: 'both',
      case_disagree: false,
      rule_tier: 1,
      rule_sources: ['t4_long_crowd'],
      rule_tags: ['T4 多头拥挤回落'],
      strength: 0.068,
      badge: '观察中 · 样本不足',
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
      jev_chosen: false,
      jev_prob: null,
      jev_tp_prob: null,
    },
  ],
  max_short: 4,
  sample_n: { long: 14, short: 0 },
};

export const jevBotFixture = {
  enabled: false,
  order_source: 'rule_top2',
  label: '模拟盘联调（策略未验证）',
  exits_note: '多：止损 −10% + 见顶离场 + 48h；空：止损 min(参考高点, +20%) + 48h；无止盈',
  env: 'demo',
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
  last_decision_status: 'ok',
  last_decision_at: stamp(-120_000),
  positions: [
    {
      id: 901,
      symbol: symbol('BTW'),
      direction: 'long',
      status: 'open',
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
      source: 'rule_top2',
      decision_id: 501,
      exit_status: 'warning',
      exit_signal: 't3_platform',
      exit_signal_label: 'T3 高位平台',
    },
  ],
  closed_trades: [
    {
      id: 890,
      symbol: symbol('TRUTH'),
      direction: 'long',
      entry_time: stamp(-26 * 3_600_000),
      closed_at: stamp(-8 * 3_600_000),
      entry_price: 0.2565,
      exit_price: 0.285,
      exit_reason: 'signal',
      exit_signal: 't1_blowoff',
      exit_signal_label: 'T1 爆空尖顶',
      real_ret: 0.111,
      real_kind: 'tp',
      demo_pnl_usdt: 38.4,
      demo_ret: 0.096,
    },
    {
      id: 889,
      symbol: symbol('BARD'),
      direction: 'long',
      entry_time: stamp(-40 * 3_600_000),
      closed_at: stamp(-30 * 3_600_000),
      entry_price: 0.218,
      exit_price: 0.2071,
      exit_reason: 'sl',
      exit_signal: null,
      exit_signal_label: null,
      real_ret: -0.05,
      real_kind: 'sl',
      demo_pnl_usdt: -20.1,
      demo_ret: -0.0502,
    },
  ],
  scoreboard: pickSlotsFixture.jev.scoreboard,
};

export const slotJournalSummaryFixture = {
  review_date: '2027-01-25',
  min_n: 30,
  x2: {
    n: 8,
    win_rate: 0.625,
    mean_net: 0.044,
    mean_alt_net: 0.009,
    mean_excess: 0.035,
    sl_count: 1,
    top_exit_count: 5,
    time_count: 2,
    censored: 1,
    pending: 2,
    sample_insufficient: true,
    badge: '样本不足',
    baseline_label: '同小时山寨基准（−10%止损/48h，无见顶离场）',
  },
  legacy_24h: {
    n: 22,
    n_24h: 18,
    hit_rate_24h: 0.556,
    avg_ret_24h: 0.031,
    avg_excess_24h: 0.019,
    tp10: 7,
    sl5: 4,
    both: 1,
    none: 6,
    censored: 1,
  },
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
