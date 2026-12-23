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
    st_type_basis: 'full',
    rise_type: 's1_slow',
    rise_type_source: 'live',
    top_type: 't1_blowoff',
    top_type_source: 'hindsight',
    top_clear_reason: null,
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
    st_type_basis: 'full',
    rise_type: 's2_rocket',
    rise_type_source: 'live',
    top_type: 't3_platform',
    top_type_source: 'live',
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
    st_type_basis: 'insufficient',
    rise_type: null,
    rise_type_source: null,
    top_type: null,
    top_type_source: null,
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
    st_type_basis: 'full',
    rise_type: 's4_build',
    rise_type_source: 'hindsight',
    top_type: 't4_long_crowd',
    top_type_source: 'hindsight',
    top_clear_reason: null,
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
    st_type_basis: 'full',
    rise_type: 's5_other',
    rise_type_source: 'hindsight',
    top_type: 't5_other',
    top_type_source: 'hindsight',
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
    st_type_basis: 'full',
    rise_type: 's3_retail_long',
    rise_type_source: 'hindsight',
    top_type: 't2_post_short',
    top_type_source: 'hindsight',
    top_clear_reason: null,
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

export function directionalDetailBars(tf = '1h') {
  const stepSec = tf === '1d' ? 86400 : tf === '15m' ? 900 : tf === '1m' ? 60 : 3600;
  const winStartMs = Date.parse('2026-11-01T00:00:00Z');
  const winEndMs = Date.parse('2026-12-01T00:00:00Z');
  const totalSec = Math.floor((winEndMs - winStartMs) / 1000);
  const count = tf === '1m' ? 720 : Math.floor(totalSec / stepSec) + 1;
  const startSec = Math.floor(winStartMs / 1000);
  const bars = {
    t: [], o: [], h: [], l: [], c: [],
    volume_usd: [], buy_volume_usd: [], sell_volume_usd: [],
    oi_usd: [], funding_bps: [], account_ls: [], top_position_ls: [],
    long_liq_usd: [], short_liq_usd: [], is_final: [],
  };
  for (let i = 0; i < count; i += 1) {
    const sec = startSec + i * stepSec;
    const hr = (sec * 1000 - origin) / hour;
    const clampedHr = Math.max(0, Math.min(low + 24, hr));
    const close = priceAt(clampedHr) + Math.sin(i * 0.42) * 0.004;
    const open = priceAt(Math.max(0, clampedHr - stepSec / 3600)) + Math.sin((i - 1) * 0.42) * 0.004;
    const pulse = Math.exp(-Math.abs(clampedHr - top) / 18);
    const vol = 80000 + 950000 * pulse * (0.3 + 0.7 * Math.abs(Math.sin(i * 0.33)));
    bars.t.push(sec);
    bars.o.push(open);
    bars.h.push(Math.max(open, close) + 0.0028);
    bars.l.push(Math.min(open, close) - 0.002);
    bars.c.push(close);
    bars.volume_usd.push(vol);
    bars.buy_volume_usd.push(vol * 0.54);
    bars.sell_volume_usd.push(vol * 0.46);
    bars.oi_usd.push(7.5e6 + 8e6 * Math.exp(-Math.abs(clampedHr - top) / 70) + 380000 * Math.sin(i * 0.19));
    bars.funding_bps.push(-0.6 + 8 * pulse + Math.sin(i * 0.22));
    bars.account_ls.push(0.91 + 0.54 * pulse + 0.04 * Math.sin(i * 0.22));
    bars.top_position_ls.push(1.11 + 0.51 * Math.exp(-Math.abs(clampedHr - trigger) / 36) + 0.04 * Math.cos(i * 0.19));
    bars.long_liq_usd.push(clampedHr > top && i % 7 === 0 ? 18000 * Math.exp(-(clampedHr - top) / 55) : 0);
    bars.short_liq_usd.push(clampedHr < top && i % 4 === 0 ? 13500 * pulse : 0);
    bars.is_final.push(true);
  }
  return {
    cycle_id: directionalDetail.id,
    symbol: directionalDetail.symbol,
    status: directionalDetail.status,
    tf,
    window_start: new Date(winStartMs).toISOString(),
    window_end: new Date(winEndMs).toISOString(),
    data_days: 30,
    marks: {
      start_at: directionalDetail.start_at,
      top_at: directionalDetail.top_at,
      low_at: directionalDetail.low_at,
    },
    count: bars.t.length,
    bars,
  };
}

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
      exit_signal: 't1_blowoff',
      exit_signal_label: 'T1 离场',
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

export const directionalRules = {
  as_of: stamp(top + 2),
  banner: '规则均处于前瞻验证期，仅作历史结构与前瞻统计参考',
  badges: {
    hindsight: '事后归类 · 仅看结构，非下单依据',
    forward: '前瞻实测 · 2026-12-16 起',
    sample_insufficient: '样本不足',
  },
  denominators: {
    st_full: 5,
    st_insufficient: 1,
    st_unlabeled: 0,
    fall_labeled: 6,
    fall_unlabeled: 0,
    excludes_majors: true,
    excluded_symbols: ['BTC-USDT-SWAP', 'ETH-USDT-SWAP'],
  },
  sections: [
    {
      id: 'rise',
      title: '涨法 · S1–S5',
      subtitle: '拉升段（起点 → 最高点）特征归类；优先级 S2 > S1 > S3 > S4 > S5',
      filter_param: 'rise_type',
      denominator: 5,
      excluded_insufficient: 1,
      rules: [
        {
          key: 's1_slow',
          code: 'S1',
          label: 'S1 慢逼空',
          condition: '拉升 > 6h + 资金费负压（均值 < −0.05% 或单小时 ≤ −0.10%）+ 散户多空比低点 < 1.0 + 币本位 OI ≥ +30% + 空头爆仓 > 多头爆仓',
          role_badge: '做多观察 Tier 1',
          role_tone: 'long',
          role_detail: '同步写入实时涨法事件与特征库前瞻统计',
          filter_param: 'rise_type',
          filter_value: 's1_slow',
          hindsight: { n: 1, share_pct: 20.0, median_rise_pct: 116.0, median_fall_pct: 60.0, median_hours_up: 72.0, median_hours_down: 144.0, round_trip_pct: 100.0 },
          forward: {
            kind: 'slot_x2',
            available: true,
            review_date: '2027-01-25',
            min_n: 30,
            sample_insufficient: true,
            note: null,
            slot_x2: { n: 0, pending: 0, censored: 0, win_rate: null, mean_net: null, mean_excess: null, min_n: 30, sample_insufficient: true, badge: '样本不足', review_date: '2027-01-25' },
            type_events: { total: 4, pending: 1, n_24h: 3, mean_ret_24h: 0.051, n_72h: 2, mean_ret_72h: 0.018, n_new_high_72h: 2, new_high_72h_rate: 0.5, sample_insufficient: true },
          },
        },
        {
          key: 's2_rocket',
          code: 'S2',
          label: 'S2 火箭拉升',
          condition: '拉升 ≤ 6h + 涨幅 ≥ +30% + 空头爆仓 > 多头爆仓 + 币本位 OI < +15% + 资金费负压或散户转空',
          role_badge: '火箭回落纸面空',
          role_tone: 'paper',
          role_detail: '停顿 3h 后由 rocket_fade 做纸面做空前瞻跟踪',
          filter_param: 'rise_type',
          filter_value: 's2_rocket',
          hindsight: { n: 1, share_pct: 20.0, median_rise_pct: 105.0, median_fall_pct: 55.0, median_hours_up: 5.0, median_hours_down: 48.0, round_trip_pct: 100.0 },
          forward: {
            kind: 'rocket_fade',
            available: true,
            review_date: '2027-02',
            min_n: 30,
            sample_insufficient: true,
            note: null,
            rocket: { n: 4, scored: 2, mean_x1: 0.081, mean_x2: 0.054, mean_rand_x1: 0.012, mean_rand_x2: 0.008, win_share_x1: 0.5 },
            type_events: { total: 2, pending: 0, n_24h: 2, mean_ret_24h: -0.062, n_72h: 2, mean_ret_72h: -0.115, n_new_high_72h: 2, new_high_72h_rate: 0.0, sample_insufficient: true },
          },
        },
        {
          key: 's3_retail_long',
          code: 'S3',
          label: 'S3 负费率·散户偏多',
          condition: '资金费负压（均值 < −0.05% 或单小时 ≤ −0.10%）+ 期间散户多空比始终 ≥ 1.0（非火箭）',
          role_badge: '已排除 · 对照',
          role_tone: 'excluded',
          role_detail: '仅作 S1 慢逼空的纸面负面对照组',
          filter_param: 'rise_type',
          filter_value: 's3_retail_long',
          hindsight: { n: 1, share_pct: 20.0, median_rise_pct: 61.0, median_fall_pct: 35.0, median_hours_up: 28.0, median_hours_down: 72.0, round_trip_pct: 0.0 },
          forward: {
            kind: 'type_event',
            available: true,
            review_date: '2027-01-25',
            min_n: 30,
            sample_insufficient: true,
            note: '仅作实时事件对照跟踪',
            type_events: { total: 2, pending: 1, n_24h: 1, mean_ret_24h: -0.028, n_72h: 1, mean_ret_72h: -0.065, n_new_high_72h: 1, new_high_72h_rate: 0.0, sample_insufficient: true },
          },
        },
        {
          key: 's4_build',
          code: 'S4',
          label: 'S4 加仓拉升',
          condition: '无负费率挤压 + 拉升 > 6h + 币本位 OI ≥ +15%（早段未拥挤子集：涨幅 < +50% 且散户多空比 < 1.2）',
          role_badge: '做多观察 Tier 2',
          role_tone: 'long',
          role_detail: '全量记入实时涨法事件，区分早段未拥挤子集',
          filter_param: 'rise_type',
          filter_value: 's4_build',
          hindsight: { n: 1, share_pct: 20.0, median_rise_pct: 83.0, median_fall_pct: 45.0, median_hours_up: 42.0, median_hours_down: 96.0, round_trip_pct: 0.0 },
          forward: {
            kind: 'slot_x2',
            available: true,
            review_date: '2027-01-25',
            min_n: 30,
            sample_insufficient: true,
            note: null,
            slot_x2: { n: 0, pending: 0, censored: 0, win_rate: null, mean_net: null, mean_excess: null, min_n: 30, sample_insufficient: true, badge: '样本不足', review_date: '2027-01-25' },
            type_events: { total: 3, pending: 1, n_24h: 2, mean_ret_24h: 0.022, n_72h: 1, mean_ret_72h: -0.01, n_new_high_72h: 1, new_high_72h_rate: 1.0, sample_insufficient: true },
          },
        },
        {
          key: 's5_other',
          code: 'S5',
          label: 'S5 普通上涨',
          condition: '完整特征口径下，不满足 S1–S4 的其余上涨周期',
          role_badge: '兜底 · 非信号',
          role_tone: 'muted',
          role_detail: '仅作特征库事后结构兜底，不产生实时事件也不作交易依据',
          filter_param: 'rise_type',
          filter_value: 's5_other',
          hindsight: { n: 1, share_pct: 20.0, median_rise_pct: 72.0, median_fall_pct: 40.0, median_hours_up: 36.0, median_hours_down: 80.0, round_trip_pct: 0.0 },
          forward: { kind: 'none', available: false, review_date: null, min_n: 30, sample_insufficient: false, note: '仅作事后结构归类，无前瞻下单轨道' },
        },
      ],
    },
    {
      id: 'top',
      title: '见顶 · T1–T5',
      subtitle: '高点与顶后 24h 特征归类；优先级 T1 > T2 > T3 > T4 > T5',
      filter_param: 'top_type',
      denominator: 5,
      excluded_insufficient: 1,
      rules: [
        {
          key: 't1_blowoff',
          code: 'T1',
          label: 'T1 爆空尖顶',
          condition: '高点小时成交额 ≥ 3 倍 7 日均量 + 空头爆仓 > 多头爆仓 + 6h 内收盘或低点跌至 ≤ 0.90 × 高点',
          role_badge: '多单离场参考',
          role_tone: 'exit',
          role_detail: '仅作已持仓多单离场参考；不进纸面做空',
          filter_param: 'top_type',
          filter_value: 't1_blowoff',
          hindsight: { n: 1, share_pct: 20.0, median_rise_pct: 116.0, median_fall_pct: 60.0, median_hours_up: 72.0, median_hours_down: 144.0, round_trip_pct: 100.0 },
          forward: {
            kind: 'top_rejected_short',
            available: true,
            review_date: null,
            min_n: 30,
            sample_insufficient: true,
            note: '做空回测未通过（仅作多单离场）',
            type_events: { total: 2, pending: 0, n_24h: 2, mean_ret_24h: -0.041, n_72h: 2, mean_ret_72h: -0.09, n_new_high_72h: 2, new_high_72h_rate: 0.0, sample_insufficient: true },
          },
        },
        {
          key: 't2_post_short',
          code: 'T2',
          label: 'T2 顶后空头拥挤',
          condition: '高点后 ≥ 3h 且跌破 0.85 × 高点 + 顶后有效资金费 ≥ 30m 且均值 < −0.05% + 币本位 OI ≥ −10%',
          role_badge: '多单离场 + 纸面空（对照）',
          role_tone: 'paper',
          role_detail: '触发多单离场与禁入；同步进入纸面做空对照组（E1a + 逼空反抽 E1b）',
          filter_param: 'top_type',
          filter_value: 't2_post_short',
          hindsight: { n: 1, share_pct: 20.0, median_rise_pct: 61.0, median_fall_pct: 35.0, median_hours_up: 28.0, median_hours_down: 72.0, round_trip_pct: 0.0 },
          forward: {
            kind: 'paper_short',
            available: true,
            review_date: '2027-01-25',
            min_n: 30,
            sample_insufficient: true,
            note: null,
            paper_short: [
              { key: 't2_e1a', label: 'T2 空头拥挤 (对照 · E1a)', n: 2, win_rate: 0.5, mean_net: 0.012, mean_excess: -0.005, censored: 0, skipped: 0, pending: 1, sample_insufficient: true, badge: '样本不足' },
              { key: 't2_e1b', label: 'T2 空头拥挤 (对照 · E1b)', n: 2, win_rate: 0.5, mean_net: 0.024, mean_excess: 0.007, censored: 0, skipped: 0, pending: 1, sample_insufficient: true, badge: '样本不足' },
            ],
            type_events: { total: 3, pending: 1, n_24h: 2, mean_ret_24h: -0.032, n_72h: 2, mean_ret_72h: -0.051, n_new_high_72h: 2, new_high_72h_rate: 0.5, sample_insufficient: true },
          },
        },
        {
          key: 't3_platform',
          code: 'T3',
          label: 'T3 平台派发',
          condition: '高点非放量高潮 + 顶后 ≥ 12h 最低价守住 ≥ 0.90 × 高点 + 币本位 OI ≤ +10%（破 0.90 × 高点转「T3 平台破位」）',
          role_badge: '平台警告 · 破位离场',
          role_tone: 'exit',
          role_detail: '平台期仅作警告徽章，破位触发多单离场与 1h 禁入；不进纸面做空',
          filter_param: 'top_type',
          filter_value: 't3_platform',
          hindsight: { n: 1, share_pct: 20.0, median_rise_pct: 105.0, median_fall_pct: 55.0, median_hours_up: 5.0, median_hours_down: 48.0, round_trip_pct: 100.0 },
          forward: {
            kind: 'top_rejected_short',
            available: true,
            review_date: null,
            min_n: 30,
            sample_insufficient: true,
            note: '做空回测未通过（仅作多单离场）',
            type_events: { total: 3, pending: 1, n_24h: 2, mean_ret_24h: -0.015, n_72h: 2, mean_ret_72h: -0.04, n_new_high_72h: 2, new_high_72h_rate: 0.5, sample_insufficient: true },
          },
        },
        {
          key: 't4_long_crowd',
          code: 'T4',
          label: 'T4 多头拥挤回落',
          condition: '高点散户多空比 ≥ 1.2 + 高点资金费 ≥ 0 + 顶后严格多头爆仓 > 空头爆仓 + 回落至 ≤ 0.95 × 高点',
          role_badge: '多单离场 + 纸面空（主）',
          role_tone: 'paper',
          role_detail: '触发多单离场与禁入；前瞻纸面做空主轨道（E1a 48h / 限顶 20% 止损）',
          filter_param: 'top_type',
          filter_value: 't4_long_crowd',
          hindsight: { n: 1, share_pct: 20.0, median_rise_pct: 83.0, median_fall_pct: 45.0, median_hours_up: 42.0, median_hours_down: 96.0, round_trip_pct: 0.0 },
          forward: {
            kind: 'paper_short',
            available: true,
            review_date: '2027-01-25',
            min_n: 30,
            sample_insufficient: true,
            note: null,
            paper_short: [
              { key: 't4', label: 'T4 多头拥挤 (主)', n: 4, win_rate: 0.75, mean_net: 0.068, mean_excess: 0.052, censored: 0, skipped: 0, pending: 1, sample_insufficient: true, badge: '样本不足' },
            ],
            type_events: { total: 5, pending: 1, n_24h: 4, mean_ret_24h: -0.058, n_72h: 4, mean_ret_72h: -0.11, n_new_high_72h: 4, new_high_72h_rate: 0.25, sample_insufficient: true },
          },
        },
        {
          key: 't5_other',
          code: 'T5',
          label: 'T5 其他/混合见顶',
          condition: '完整特征口径下，不满足 T1–T4 的其余见顶结构',
          role_badge: '兜底 · 非信号',
          role_tone: 'muted',
          role_detail: '仅作特征库事后结构兜底，不产生实时见顶事件也不作离场或做空依据',
          filter_param: 'top_type',
          filter_value: 't5_other',
          hindsight: { n: 1, share_pct: 20.0, median_rise_pct: 72.0, median_fall_pct: 40.0, median_hours_up: 36.0, median_hours_down: 80.0, round_trip_pct: 0.0 },
          forward: { kind: 'none', available: false, review_date: null, min_n: 30, sample_insufficient: false, note: '仅作事后结构归类，无前瞻下单轨道' },
        },
      ],
    },
    {
      id: 'fall',
      title: '下跌 · F1–F5',
      subtitle: '下跌段（最高点 → 周期低点）事后路径形态归类',
      filter_param: 'fall_type',
      denominator: 6,
      excluded_insufficient: 0,
      rules: [
        {
          key: 'f1_waterfall',
          code: 'F1',
          label: 'F1 一泻到底',
          condition: '跌幅 ≥ 30% + 下跌用时 ≤ 24h + 期间无 ≥ 8% 反弹',
          role_badge: '事后形态 · 仅标注',
          role_tone: 'muted',
          role_detail: '仅在周期完成后用于下跌路径归类，不参与实时决策',
          filter_param: 'fall_type',
          filter_value: 'f1_waterfall',
          hindsight: { n: 1, share_pct: 16.7, median_rise_pct: 94.0, median_fall_pct: 50.0, median_hours_up: 72.0, median_hours_down: 144.0, round_trip_pct: 100.0 },
          forward: { kind: 'none', available: false, review_date: null, min_n: 30, sample_insufficient: false, note: '仅作事后结构归类，无前瞻下单轨道' },
        },
        {
          key: 'f2_stairstep',
          code: 'F2',
          label: 'F2 阶梯阴跌',
          condition: '跌幅 ≥ 25% +（下跌用时 > 24h 或期间出现非逼空反弹）',
          role_badge: '事后形态 · 仅标注',
          role_tone: 'muted',
          role_detail: '仅在周期完成后用于下跌路径归类，不参与实时决策',
          filter_param: 'fall_type',
          filter_value: 'f2_stairstep',
          hindsight: { n: 2, share_pct: 33.3, median_rise_pct: 88.5, median_fall_pct: 47.5, median_hours_up: 72.0, median_hours_down: 144.0, round_trip_pct: 50.0 },
          forward: { kind: 'none', available: false, review_date: null, min_n: 30, sample_insufficient: false, note: '仅作事后结构归类，无前瞻下单轨道' },
        },
        {
          key: 'f3_squeeze_bounce',
          code: 'F3',
          label: 'F3 逼空反抽',
          condition: '完整特征口径下，下跌途中出现 ≥ 15% 的空头挤压反弹（空头爆仓 > 多头爆仓且负费率或散户转空）',
          role_badge: '事后形态 · 仅标注',
          role_tone: 'muted',
          role_detail: '仅在周期完成后用于识别下跌途中的轧空反抽风险',
          filter_param: 'fall_type',
          filter_value: 'f3_squeeze_bounce',
          hindsight: { n: 1, share_pct: 16.7, median_rise_pct: 105.0, median_fall_pct: 55.0, median_hours_up: 72.0, median_hours_down: 144.0, round_trip_pct: 100.0 },
          forward: { kind: 'none', available: false, review_date: null, min_n: 30, sample_insufficient: false, note: '仅作事后结构归类，无前瞻下单轨道' },
        },
        {
          key: 'f4_sideways',
          code: 'F4',
          label: 'F4 浅跌横盘',
          condition: '跌幅 < 25% + 下跌用时 ≥ 48h',
          role_badge: '事后形态 · 仅标注',
          role_tone: 'muted',
          role_detail: '仅在周期完成后用于下跌路径归类，不参与实时决策',
          filter_param: 'fall_type',
          filter_value: 'f4_sideways',
          hindsight: { n: 1, share_pct: 16.7, median_rise_pct: 83.0, median_fall_pct: 45.0, median_hours_up: 72.0, median_hours_down: 144.0, round_trip_pct: 0.0 },
          forward: { kind: 'none', available: false, review_date: null, min_n: 30, sample_insufficient: false, note: '仅作事后结构归类，无前瞻下单轨道' },
        },
        {
          key: 'f5_other',
          code: 'F5',
          label: 'F5 快浅回调',
          condition: '不满足 F1–F4 的短时浅幅回调周期',
          role_badge: '事后形态 · 仅标注',
          role_tone: 'muted',
          role_detail: '仅在周期完成后用于下跌路径归类，不参与实时决策',
          filter_param: 'fall_type',
          filter_value: 'f5_other',
          hindsight: { n: 1, share_pct: 16.7, median_rise_pct: 72.0, median_fall_pct: 40.0, median_hours_up: 72.0, median_hours_down: 144.0, round_trip_pct: 0.0 },
          forward: { kind: 'none', available: false, review_date: null, min_n: 30, sample_insufficient: false, note: '仅作事后结构归类，无前瞻下单轨道' },
        },
      ],
    },
  ],
};
