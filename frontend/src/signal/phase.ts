export const phaseLabels = {
  quiet: '死寂', range: '震荡', launch: '起爆', rally: '拉升中',
  pullback: '高位回撤', decline: '下跌', insufficient: '数据不足',
} as const;

export type PhaseKey = keyof typeof phaseLabels;
export type Phase = Exclude<PhaseKey, 'insufficient'>;

export interface PhaseRow {
  symbol: string;
  bar_open: string;
  status: 'ready' | 'insufficient';
  phase: Phase | null;
  close: number | null;
  base: number | null;
  price_x: number | null;
  launch_bar: string | null;
  day_in_cycle: number | null;
  peak_bar: string | null;
  peak_close: number | null;
  days_since_peak: number | null;
  drawdown: number | null;
  doubled: boolean | null;
  vol_x: number | null;
  range30: number | null;
  vshrink: number | null;
  oi30: number | null;
  oi_usd: number | null;
  oi_vs_launch: number | null;
  oi_vs_peak: number | null;
  ls: number | null;
  ls_pre: number | null;
  tp: number | null;
  tp_pre: number | null;
  fund_1d: number | null;
  fund_14d: number | null;
}

export const phaseKeys = Object.keys(phaseLabels) as PhaseKey[];

const ratio = (value: number) => new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 2 }).format(value);
export function phaseNumber(value: number | null, suffix = '') {
  return value == null ? '—' : `${ratio(value)}${suffix}`;
}
export function phasePercent(value: number | null, digits = 0) {
  if (value == null) return '—';
  const units = Number((Math.abs(value) * 100).toFixed(digits));
  return `${units === 0 ? '' : value > 0 ? '+' : '−'}${units}%`;
}
export function flow(before: number | null, now: number | null) {
  return before == null || now == null ? phaseNumber(now) : `${ratio(before)}→${ratio(now)}`;
}
export function segment(value: number | null, render: (value: number) => string) {
  return value == null ? undefined : render(value);
}

export function phaseLine(row: PhaseRow) {
  if (!row.phase) return phaseLabels.insufficient;
  const quiet = row.phase === 'quiet' || row.phase === 'range';
  const early = row.phase === 'launch' || row.phase === 'rally';
  const inputs = quiet ? [
    segment(row.range30, value => `30 天振幅 ${Math.round(value * 100)}%`),
    segment(row.vshrink, value => `成交缩到前期 ${ratio(value * 10)} 成`),
    segment(row.oi30, value => `OI 30 天 ${phasePercent(value)}`),
  ] : early ? [
    segment(row.day_in_cycle, value => `起爆第 ${value} 天`),
    segment(row.price_x, value => `价格 ${ratio(value)}× 基准`),
    segment(row.vol_x, value => `成交 ${ratio(value)}× 死寂期`),
    segment(row.oi_vs_launch, value => `OI 比起爆前 ${phasePercent(value)}`),
  ] : [
    segment(row.drawdown, value => `离最高点 ${phasePercent(value)}`),
    segment(row.days_since_peak, value => `最高点 ${value} 天前`),
    segment(row.oi_vs_peak, value => `OI 比最高点 ${phasePercent(value)}`),
  ];
  return [...inputs,
    segment(row.ls, () => `散户 ${flow(early ? row.ls_pre : null, row.ls)}`),
    segment(row.tp, () => `大户 ${flow(early ? row.tp_pre : null, row.tp)}`),
    early && segment(row.fund_1d, value => `资金费 ${phasePercent(value, 4)}/天`),
    early && row.doubled && '已翻倍',
  ].filter(Boolean).join(' · ');
}

export function phaseHistoryNote(phase: Phase | null) {
  switch (phase) {
    case 'quiet':
    case 'range':
      return '历史参考：死寂期没有共同样子，不能用来预测会不会被拉（18 个月研究，12-13）';
    case 'launch':
    case 'rally':
      return '历史参考：过去 94 次拉升，起爆后中位 12 天见顶，见顶时 OI 中位是起爆前 3 倍';
    case 'pullback':
    case 'decline':
      return '历史参考：一半的拉升见顶后 5 天内跌超 30%，OI 约减少 24%';
    default:
      return null;
  }
}

export const phaseDay = new Intl.DateTimeFormat('sv-SE', { timeZone: 'Asia/Shanghai', dateStyle: 'short' });
export const phaseTime = new Intl.DateTimeFormat('sv-SE', {
  timeZone: 'Asia/Shanghai', dateStyle: 'short', timeStyle: 'short',
});
