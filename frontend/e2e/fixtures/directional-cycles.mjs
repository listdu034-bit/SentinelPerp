const hour = 3600000;
const origin = Date.parse('2026-11-04T12:00:00Z');
const stamp = h => new Date(origin + h * hour).toISOString();
const start = 168;
const trigger = 182;
const top = 240;
const low = 384;

const fallFixtureMeta = [
  {
    fall_type: 'f2_stairstep',
    fall_type_basis: 'full',
    rise_type: 's1_slow',
    top_type: 't1_blowoff',
    top_clear_reason: 'cycle_end',
    fall_metrics: {
      bounces_ge8: 2,
      squeeze_bounces: 0,
      max_bounce_pct: 14.6,
      leg1_depth_pct: 31.2,
      leg1_hours: 18,
      fall_funding_bps: -0.9,
      oi_chg_pct: -42.5,
      short_carry_pct: -0.16,
    },
  },
  {
    fall_type: 'f3_squeeze_bounce',
    fall_type_basis: 'full',
    rise_type: 's2_rocket',
    top_type: 't3_platform',
    top_clear_reason: 'broke',
    fall_metrics: {
      bounces_ge8: 2,
      squeeze_bounces: 1,
      max_bounce_pct: 21.4,
      leg1_depth_pct: 26.8,
      leg1_hours: 14,
      fall_funding_bps: -6.2,
      oi_chg_pct: -31.0,
      short_carry_pct: -0.84,
    },
  },
  {
    fall_type: 'f1_waterfall',
    fall_type_basis: 'price_only',
    rise_type: null,
    top_type: null,
    top_clear_reason: null,
    fall_metrics: {
      bounces_ge8: 0,
      squeeze_bounces: null,
      max_bounce_pct: null,
      leg1_depth_pct: 50.0,
      leg1_hours: 16,
      fall_funding_bps: null,
      oi_chg_pct: null,
      short_carry_pct: null,
    },
  },
  {
    fall_type: 'f4_sideways',
    fall_type_basis: 'full',
    rise_type: 's4_build',
    top_type: 't4_long_crowd',
    top_clear_reason: 'cycle_end',
    fall_metrics: {
      bounces_ge8: 1,
      squeeze_bounces: 0,
      max_bounce_pct: 10.2,
      leg1_depth_pct: 16.5,
      leg1_hours: 22,
      fall_funding_bps: 1.4,
      oi_chg_pct: -18.4,
      short_carry_pct: 0.25,
    },
  },
  {
    fall_type: 'f5_other',
    fall_type_basis: 'full',
    rise_type: null,
    top_type: null,
    top_clear_reason: null,
    fall_metrics: {
      bounces_ge8: 0,
      squeeze_bounces: 0,
      max_bounce_pct: null,
      leg1_depth_pct: 22.0,
      leg1_hours: 19,
      fall_funding_bps: 0.3,
      oi_chg_pct: -12.1,
      short_carry_pct: 0.04,
    },
  },
  {
    fall_type: 'f2_stairstep',
    fall_type_basis: 'full',
    rise_type: 's3_retail_long',
    top_type: 't2_post_short',
    top_clear_reason: 'cycle_end',
    fall_metrics: {
      bounces_ge8: 1,
      squeeze_bounces: 0,
      max_bounce_pct: 11.8,
      leg1_depth_pct: 24.5,
      leg1_hours: 20,
      fall_funding_bps: -1.1,
      oi_chg_pct: -28.0,
      short_carry_pct: -0.19,
    },
  },
];

export const directionalCycles = ['BICO', 'BLUR', 'SOL', 'RIVER', 'AZTEC', 'ETH'].map((symbol, i) => ({
  id: i + 1, symbol: `${symbol}-USDT-SWAP`, status: 'complete',
  start_at: stamp(start - i * 170), top_at: stamp(top - i * 170), low_at: stamp(low - i * 170),
  rise_pct: 116 - 11 * i, fall_pct: 60 - 5 * i, hours_up: 72, hours_down: 144,
  analysis_status: i % 2 ? 'pending' : 'completed',
  type: ['squeeze', 'new_money', 'other'][i % 3],
  ...fallFixtureMeta[i],
}));

export const directionalStats = {
  total: 6, median_rise_pct: 88.5, median_fall_pct: 47.5,
  median_hours_up: 72, median_hours_down: 144, round_trip_pct: 50,
  by_rise: [
    { bucket: '<50', count: 0, median_fall_pct: null, median_hours_down: null },
    { bucket: '50–100', count: 4, median_fall_pct: 42.5, median_hours_down: 144 },
    { bucket: '>=100', count: 2, median_fall_pct: 57.5, median_hours_down: 144 },
  ],
  by_type: [
    { type: 'squeeze', count: 2, median_rise_pct: 99.5, median_fall_pct: 52.5, median_hours_down: 144, round_trip_pct: 50 },
    { type: 'new_money', count: 2, median_rise_pct: 88.5, median_fall_pct: 47.5, median_hours_down: 144, round_trip_pct: 50 },
    { type: 'other', count: 2, median_rise_pct: 77.5, median_fall_pct: 42.5, median_hours_down: 144, round_trip_pct: 50 },
  ],
  open: { total: 3, topped_over_72h: 1 }, stale: 2, as_of: stamp(low),
};

const windows = { pre: [0, start], launch: [start, trigger], rise: [trigger, top - 1],
  top: [top - 1, top + 1], fall: [top + 1, low] };
const phases = Object.keys(windows);
const levels = [[0, .113], [start, .113], [trigger, .149], [top, .24408], [low, .097632], [low + 24, .103]];
function priceAt(t) {
  const next = levels.findIndex(([time]) => time >= t);
  if (next <= 0) return levels[0][1];
  const [lo, initial] = levels[next - 1], [hi, target] = levels[next];
  return initial + (target - initial) * (t - lo) / (hi - lo);
}
export const directionalDetail = {
  ...directionalCycles[0],
  segments: Object.fromEntries(phases.map(phase => [phase, windows[phase].map(stamp)])),
  profile: Object.fromEntries(phases.map((phase, index) => [phase, {
    hours: windows[phase][1] - windows[phase][0], price_change_pct: [0, 31.9, 61.8, -2, -58.9][index],
    volume_per_hour: [82000, 510000, 790000, 1210000, 320000][index],
    volume_x_pre: [1, 6.22, 9.63, 14.76, 3.9][index], oi_change_pct: [12, 25, 47, -10, -57][index],
    funding_bps: [-.6, .9, 4.1, 7.4, -.9][index], basis_bps: [3.9, 8.5, 12.2, -1.2, -9.9][index],
    retail_start: [.91, .97, 1.12, 1.45, 1.31][index], retail_end: [.97, 1.12, 1.45, 1.31, .86][index],
    top_ls_start: [1.12, 1.27, 1.55, 1.24, 1.02][index], top_ls_end: [1.27, 1.55, 1.24, 1.02, .98][index],
    long_liq_usd: [1250, 2500, 8000, 21000, 95000][index], short_liq_usd: [1650, 26000, 48500, 16000, 8000][index],
    buy_sell_ratio: [1.01, 1.52, 1.18, .91, .79][index], obi: [.02, .12, .11, -.04, -.15][index],
  }])),
  hourly: Array.from({ length: low + 25 }, (_, i) => {
    const close = priceAt(i) + Math.sin(i * .84) * .004;
    const open = priceAt(Math.max(0, i - 1)) + Math.sin((i - 1) * .84) * .004;
    const pulse = Math.exp(-Math.abs(i - top) / 18);
    return { hour: stamp(i), open, close, high: Math.max(open, close) + .0028, low: Math.min(open, close) - .002,
      volume_usd: 80000 + 950000 * pulse * (.3 + .7 * Math.abs(Math.sin(i * .33))),
      oi_usd: 7.5e6 + 8e6 * Math.exp(-Math.abs(i - top) / 70) + 380000 * Math.sin(i * .19),
      funding_bps: -.6 + 8 * pulse + Math.sin(i * .22), account_ls_last: .91 + .54 * pulse + .04 * Math.sin(i * .22),
      top_position_ls_last: 1.11 + .51 * Math.exp(-Math.abs(i - trigger) / 36) + .04 * Math.cos(i * .19),
      long_liq_usd: i > top && i % 7 === 0 ? 18000 * Math.exp(-(i - top) / 55) : 0,
      short_liq_usd: i < top && i % 4 === 0 ? 13500 * pulse : 0 };
  }),
  analysis_text: [
    '蓄势阶段，价格横盘，OI 增加 12%，大户持仓比从 1.12 升到 1.27。散户多空比从 0.91 到 0.97，仍低于 1。同期成交额为每小时 82,000 USD，资金费率平均为 −0.6 bps。',
    '起爆阶段，每小时成交额增至 510,000 USD，为蓄势的 6.22 倍。主动买卖比达到 1.52，空头强平 26,000 USD。成交扩大、买盘占优和空头强平同时出现。',
    '拉升阶段，价格再涨 61.8%，OI 增长 47%，资金费率平均为 4.1 bps。散户多空比从 1.12 升到 1.45，大户持仓比从 1.55 降至 1.24，两个群体的多空方向开始分化。',
    '见顶时，每小时成交额达到 1,210,000 USD，主动买卖比降至 0.91，OI 下滑 10%。平均资金费率升至 7.4 bps，而基差已转为 −1.2 bps。',
    '下跌阶段，OI 回落 57%，多头强平累计 95,000 USD，空头强平为 8,000 USD。散户多空比从 1.31 降至 0.86，大户持仓比从 1.02 降到 0.98。主动买卖比降至 0.79，卖方成交占优。',
  ].join('\n\n'),
  analysis_error: null, legacy_analysis: null,
};

export const directionalOpenCycles = {
  cycles: [
    {
      id: 301,
      symbol: 'BLUR-USDT-SWAP',
      start_at: stamp(start),
      start_price: 0.113,
      trigger_at: stamp(trigger),
      extreme_at: stamp(top),
      extreme_price: 0.194,
      running_high: 0.198,
      current_price: 0.1898,
      price_at: stamp(top + 2),
      rise_now_pct: 68.0,
      drawdown_from_high_pct: -4.1,
      hours_since_trigger: 14.5,
      rise_type: 's1_slow',
      top_type: 't3_platform',
      top_clear_reason: 'broke',
      exit_signal: 'top_watch',
      exit_signal_label: '见顶观察',
      exit_signal_at: stamp(top + 1),
      t3_platform_warning: false,
    },
    {
      id: 302,
      symbol: 'BICO-USDT-SWAP',
      start_at: stamp(start + 10),
      start_price: 0.2,
      trigger_at: stamp(trigger + 8),
      extreme_at: stamp(top + 1),
      extreme_price: 0.31,
      running_high: 0.31,
      current_price: 0.2945,
      price_at: stamp(top + 2),
      rise_now_pct: 47.3,
      drawdown_from_high_pct: -5.0,
      hours_since_trigger: 6.2,
      rise_type: 's2_rocket',
      top_type: 't1_blowoff',
      top_clear_reason: null,
      exit_signal: 'lit',
      exit_signal_label: '红灯',
      exit_signal_at: stamp(top + 2),
      t3_platform_warning: false,
    },
    {
      id: 303,
      symbol: 'RIVER-USDT-SWAP',
      start_at: stamp(start + 20),
      start_price: 1.0,
      trigger_at: stamp(trigger + 16),
      extreme_at: stamp(top + 2),
      extreme_price: 1.32,
      running_high: 1.32,
      current_price: 1.32,
      price_at: stamp(top + 2),
      rise_now_pct: 32.0,
      drawdown_from_high_pct: 0.0,
      hours_since_trigger: 0.7,
      rise_type: 's4_build',
      top_type: 't3_platform',
      top_clear_reason: null,
      exit_signal: null,
      exit_signal_label: null,
      exit_signal_at: null,
      t3_platform_warning: true,
    },
  ],
  total: 3,
  as_of: stamp(top + 2),
};
