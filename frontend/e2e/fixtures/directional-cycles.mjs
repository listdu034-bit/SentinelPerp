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
  deep_report_status: 'passed',
  deep_report: {
    version: 1,
    status: 'passed',
    feedback_pending: false,
    mode: 'full',
    updated_at: stamp(low + 2),
    writer_model: 'claude-opus-5-5',
    auditor_model: 'claude-sonnet-5-5',
    data_quality: ['full_1m', 'no_tacc'],
    reviewed_cohort_count: 193,
    one_liner: '本轮从 0.113 拉升至 0.244（+116%），由杠杆新仓与空头回补共同推升；见顶后挂单卖压吸收买盘，随后持仓回落 38% 完成下跌。',
    phases: [
      {
        id: 'P1',
        start_bj: '11-28 08:00',
        end_bj: '11-30 07:59',
        hours: 48,
        title: '横盘蓄势',
        price_summary: '0.113→0.113（0.0%），高 0.118 / 低 0.110',
        oi_coin_summary: '66.4→74.3M，+12.0%',
        narrative: '价格横盘、成交温和，持仓（币）小幅增加 12.0%，账户多空比仍在 1 以下。',
        who_buys: '少量多头低位建仓',
        who_sells: '空头小幅对冲',
        evidence: [{ ref: 'P1.oi_coin.chg_pct', value: '+12.0%' }],
      },
      {
        id: 'P2',
        start_bj: '11-30 08:00',
        end_bj: '12-03 07:59',
        hours: 72,
        title: '拉升见顶',
        price_summary: '0.113→0.244（+116.0%），高 0.247 / 低 0.113',
        oi_coin_summary: '74.3→109.2M，+47.0%',
        narrative: '成交放量、主动净买占优，持仓（币）大增 47.0%，同时伴随空头强平 48.5k。',
        who_buys: '新开多单追买与被动平空',
        who_sells: '高位限价挂单承接',
        evidence: [{ ref: 'P2.short_liq_k', value: '48.5k' }],
      },
      {
        id: 'P3',
        start_bj: '12-03 08:00',
        end_bj: '12-09 07:59',
        hours: 144,
        title: '派发阴跌',
        price_summary: '0.244→0.098（-60.0%），高 0.245 / 低 0.098',
        oi_coin_summary: '109.2→67.7M，-38.0%',
        narrative: '见顶后基差转负至 -9.9bp，持仓（币）回落 38.0%，多头强平累计 95.0k。',
        who_buys: '抄底散户与空头止盈回补',
        who_sells: '多头平仓与强平卖压',
        evidence: [{ ref: 'P3.long_liq_k', value: '95.0k' }],
      },
    ],
    anomalies: [
      { metric: '峰值持仓(币)/起涨前', summary: '本周期 1.64x，略高于库中位 1.49x。' },
    ],
    tags: {
      rise_driver: ['hybrid_buy_squeeze'],
      top_signal: ['distribution_absorption'],
      fall_driver: ['long_liq_cascade'],
      crowd_pattern: 'whale_retail_diverge',
    },
    hypotheses: ['本系统未采集现货成交与新闻，无法确认外部资金催化。'],
    watch: [],
    data_gaps_note: '缺少大户账户多空比（top_account_ls）；无现货数据和新闻。',
    audit_faults: [],
  },
};

export const directionalArchivedV4 = {
  ...directionalDetail.deep_report,
  format: 'ai',
  prompt_version: 'cycle-report-v4',
  has_archived_v4: false,
  archived_at: stamp(low + 3),
};

export const directionalDetailProgram = {
  ...directionalDetail,
  id: 2,
  symbol: 'BLUR-USDT-SWAP',
  venue: 'binance',
  deep_report_status: 'passed',
  deep_report: {
    format: 'program',
    prompt_version: 'program-v1',
    has_archived_v4: true,
    version: 2,
    status: 'passed',
    feedback_pending: false,
    mode: 'full',
    updated_at: stamp(low + 4),
    writer_model: 'program-v1',
    auditor_model: 'claude-sonnet-5-5',
    data_quality: [],
    one_liner: '',
    phases: [],
    anomalies: [],
    watch: [],
    data_gaps_note: '',
    audit_faults: [],
    ai_hidden: false,
    ai_hidden_notice: null,
    synthesis: 'BLUR 本轮自 0.113 拉升至 0.244（+116.0%），上涨期持仓增 47.0% 且伴随空头强平 48.5k；见顶后基差转负至 -9.9bp，持仓回落 38.0% 完成派发下跌。',
    hypotheses: ['外部现货或大额 OTC 买盘可能同步参与，仅凭币安合约数据无法单独证实。'],
    tags: {
      rise_driver: ['hybrid_buy_squeeze'],
      top_signal: ['distribution_absorption'],
      fall_driver: ['long_liq_cascade'],
      crowd_pattern: 'whale_retail_diverge',
    },
    report_md: [
      '# BLUR 周期 5 分钟程序报告（周期 #2）',
      '',
      '## 一句话',
      '11-30 08:00 从 0.113 起涨，12-03 08:00 摸到最高 0.244（+116.0%，用时 72.0 小时）；上涨期间持仓 +47.0%，合约主动净买 +12.50M（占成交 +14.2%）。',
      '',
      '## 逐段走势（顶点固定为分界）',
      '| 段 | 时间 | 价格 | 持仓（币） | 成交（倍数）/ 合约净买 | 现货净买（占比） | 资金费 | 基差均值 |',
      '|---|---|---|---|---|---|---|---|',
      '| L1 放量主升 | 11-30 08:00–12-03 08:00（72.0h） | 0.113→0.244（+116.0%） | +47.0% | 88.20M（9.6x）/ +12.50M（+14.2%） | +4.10M（22%） | -0.006%→+0.074% | +12bp |',
      '| L2 派发阴跌 | 12-03 08:00–12-09 08:00（144.0h） | 0.244→0.098（-60.0%） | -38.0% | 46.10M（3.9x）/ -8.40M（-18.2%） | -2.90M（19%） | +0.074%→-0.009% | -10bp |',
      '',
      '## 每一段谁在买谁在卖',
      '',
      '**L1 放量主升** 11-30 08:00–12-03 08:00，0.113→0.244（+116.0%）',
      '- 买方：新开多单追买，合约主动净买 +12.50M；空头强平 48.5k 助推',
      '- 卖方：高位限价挂单承接，大户持仓比自 1.55 回落至 1.24',
      '',
      '**L2 派发阴跌** 12-03 08:00–12-09 08:00，0.244→0.098（-60.0%）',
      '- 买方：低位抄底散户与空头止盈回补',
      '- 卖方：多头主动平仓叠加多单强平 95.0k',
      '',
      '## 关键 5 分钟',
      '| 时间 | 涨跌 | 成交（倍数） | 合约净买 | 持仓 | 现货净买 | 爆仓 多/空 | 判断 |',
      '|---|---|---|---|---|---|---|---|',
      '| 12-01 14:15 | +12.4% | 4.80M（18x） | +1.25M | +6.2% | +420.0k | 0/24.0k | 放量拉升+空爆 |',
      '| 12-03 09:05 | -9.8% | 3.90M（15x） | -980.0k | -5.1% | -310.0k | 41.0k/0 | 见顶砸盘+多爆 |',
    ].join('\n'),
  },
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
      long_rule_signals: [
        { code: 'R1', label: '空头点火 · 做多进场', tone: 'long', t: stamp(top + 1) },
      ],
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
      long_rule_signals: [
        { code: 'R2', label: '杀空结束 · 做多离场', tone: 'exit', t: stamp(top + 2) },
      ],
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
      long_rule_signals: [],
    },
  ],
  total: 3,
  as_of: stamp(top + 2),
};

export const directionalRules = {
  venue: 'binance',
  as_of: stamp(top + 2),
  badges: {
    forward: '前瞻实测 · 2026-12-24 起',
    sample_insufficient: '样本不足',
  },
  review_date: '2027-01-25',
  rules: [
    {
      key: 'r1_short_keg_ignition',
      code: 'R1',
      label: 'R1 空头拥挤点火',
      role_badge: '做多进场',
      role_tone: 'long',
      condition: '15 分钟涨幅首次 ≥ +3%，且起涨前 15 分钟处于空头拥挤（小时资金费 < −0.5 bps/h + 散户多空比 7 日分位 ≤ 20% + 24h 币本位 OI > +3%）',
      role_detail: '每币 24h 最多触发 1 次（排除 BTC / ETH 与观察列表）；每笔 R1 自动配对 1 笔纸面多单（t+2m 开盘入场，先到 R2 下一分钟开盘 / 15% 移动止损 / 72h 离场）',
      pass_rule: '2027-01-25 复查：n ≥ 30、≥ 15 币、≥ 10 天；纯价格毛收益 > 0；含资金费扣费净收益跑赢同日普通拉升对照（95% 按日自助法 CI > 0）',
      forward_badge: '前瞻实测 · 2026-12-24 起',
      review_date: '2027-01-25',
      min_n: 30,
      sample_insufficient: true,
      sample_badge: '样本不足',
      triggers: { count: 6, coins: 4, days: 3, pending: 1 },
      horizon_vs_control: {
        control_label: '普通拉升对照',
        h24: { n: 5, mean_ret: 0.068, control_n: 22, control_mean_ret: 0.011, diff: 0.057 },
        h48: { n: 4, mean_ret: 0.084, control_n: 18, control_mean_ret: 0.004, diff: 0.08 },
        h72: { n: 3, mean_ret: 0.072, control_n: 15, control_mean_ret: -0.012, diff: 0.084 },
      },
      paired_trade: {
        n: 4,
        open: 2,
        win_rate: 0.75,
        mean_ret: 0.091,
        mean_carry: 0.008,
        mean_net: 0.096,
        mean_hold_hours: 18.5,
        exit_reasons: { r2_exit: 2, trail15: 1, timeout_72h: 1 },
      },
      exit_metrics: null,
      recent_triggers: [
        { symbol: 'BLUR-USDT-SWAP', t: stamp(top + 1), status: 'open', exit_reason: null, outcome_ret: 0.042, hold_hours: null, dn10_48h: null, p24h: null, p48h: null, p72h: null },
        { symbol: 'BICO-USDT-SWAP', t: stamp(top - 12), status: 'closed', exit_reason: 'r2_exit', outcome_ret: 0.145, hold_hours: 14.0, dn10_48h: null, p24h: 0.12, p48h: 0.06, p72h: 0.02 },
        { symbol: 'RIVER-USDT-SWAP', t: stamp(top - 30), status: 'closed', exit_reason: 'trail15', outcome_ret: -0.048, hold_hours: 9.5, dn10_48h: null, p24h: -0.05, p48h: -0.08, p72h: -0.11 },
      ],
    },
    {
      key: 'r2_squeeze_exhaustion',
      code: 'R2',
      label: 'R2 高位杀空结束',
      role_badge: '做多离场 / 别追高',
      role_tone: 'exit',
      condition: '30 日价格分位 ≥ 85% + 7 日涨幅 > +30% + 散户多空比 7 日分位 ≤ 20% + 小时资金费 < 0',
      role_detail: '每币 24h 最多触发 1 次（排除 BTC / ETH 与观察列表）；触发时提示高位不追高，并作为已持仓多单及 R1 配对多单的离场信号',
      pass_rule: '2027-01-25 复查：n ≥ 25、≥ 15 币、≥ 10 天；48h 多头总收益（含资金费）低于对照组 ≤ −5 pp 且 95% CI 上界 < 0、绝对 48h < −3%、48h 跌 10% 率 ≥ 65%；仅当立即离场或 8% 移动止损 CI > 0 跑赢 15% 移动止损时启用主动离场',
      forward_badge: '前瞻实测 · 2026-12-24 起',
      review_date: '2027-01-25',
      min_n: 25,
      sample_insufficient: true,
      sample_badge: '样本不足',
      triggers: { count: 5, coins: 4, days: 3, pending: 1 },
      horizon_vs_control: {
        control_label: '高位非拥挤对照',
        h24: { n: 4, mean_ret: -0.052, control_n: 14, control_mean_ret: 0.009, diff: -0.061 },
        h48: { n: 4, mean_ret: -0.098, control_n: 14, control_mean_ret: -0.011, diff: -0.087 },
        h72: { n: 4, mean_ret: -0.132, control_n: 14, control_mean_ret: -0.025, diff: -0.107 },
      },
      paired_trade: null,
      exit_metrics: {
        n_48h: 4,
        dn10_48h_rate: 0.75,
        missed_up10_48h_rate: 0.25,
        mean_tot48h: -0.098,
        control_mean_tot48h: -0.011,
        exit_now_tot: 0.0,
        exit_trail8_tot: -0.041,
        exit_trail15_tot: -0.088,
      },
      recent_triggers: [
        { symbol: 'BICO-USDT-SWAP', t: stamp(top + 2), status: 'pending', exit_reason: null, outcome_ret: -0.024, hold_hours: null, dn10_48h: null, p24h: null, p48h: null, p72h: null },
        { symbol: 'AZTEC-USDT-SWAP', t: stamp(top - 52), status: 'closed', exit_reason: null, outcome_ret: -0.142, hold_hours: null, dn10_48h: true, p24h: -0.08, p48h: -0.15, p72h: -0.19 },
      ],
    },
    {
      key: 'r3_premium_flip',
      code: 'R3',
      label: 'R3 上涨中散户转空+新空单（溢价）',
      role_badge: '做多记录 · 仅观察',
      role_tone: 'r3',
      condition: '15 分钟收盘较近 6 小时最低点（至少 1 小时前）涨幅 ≥ +10%，期间散户多空比下降 ≥ 15% 且币本位持仓量上升 ≥ +3%，同时当前资金费 > 0 且合约溢价（基差 > 0）',
      role_detail: '每币 24h 最多触发 1 次（排除 BTC / ETH 与观察列表，按突破起算冷却）；不设成交额门槛，按 24h 成交额 ≥ $2M 标记 A版 / B版',
      note: '离场：动态离场设计中，暂只记录',
      pass_rule: '2027-02-10 复查（上线后 45 天）：n ≥ 40；同步对比 A版（24h 成交额 ≥ $2M）与 B版（不限成交额），动态离场方案另行设计',
      forward_badge: '前瞻实测 · 2026-12-27 起',
      review_date: '2027-02-10',
      min_n: 40,
      sample_insufficient: true,
      sample_badge: '样本不足',
      triggers: { count: 2, coins: 2, days: 1, pending: 2 },
      version_counts: { a: 1, b: 1 },
      horizon_vs_control: null,
      paired_trade: null,
      exit_metrics: null,
      recent_triggers: [
        { symbol: 'STRK-USDT-SWAP', t: stamp(top + 2), status: 'pending', exit_reason: null, outcome_ret: 0.065, hold_hours: null, dn10_48h: null, p24h: null, p48h: null, p72h: null, version_a: true },
        { symbol: 'RIVER-USDT-SWAP', t: stamp(top - 3), status: 'pending', exit_reason: null, outcome_ret: -0.012, hold_hours: null, dn10_48h: null, p24h: null, p48h: null, p72h: null, version_a: false },
      ],
    },
  ],
};
