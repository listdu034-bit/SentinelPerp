export const phaseLabels = {
  range: '未起爆', launch: '起爆', rally: '拉升中',
  pullback: '高位回撤', decline: '下跌', insufficient: '数据不足',
} as const;

export type PhaseKey = keyof typeof phaseLabels;
export type Phase = Exclude<PhaseKey, 'insufficient'>;

export const livePhaseLabels = {
  range: phaseLabels.range, launch: '盘中起爆', rally: phaseLabels.rally,
  pullback: phaseLabels.pullback, decline: phaseLabels.decline,
  ended: '跌回原价', unknown: '盘中未知',
} as const;
export type LivePhaseKey = keyof typeof livePhaseLabels;
export const livePhaseKeys = Object.keys(livePhaseLabels) as LivePhaseKey[];

export interface LivePhase {
  phase: LivePhaseKey;
  price: number | null;
  drawdown: number | null;
  x: number | null;
  changed: boolean;
  at: string | null;
}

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
  hour_in_cycle?: number | null;
  peak_bar: string | null;
  peak_close: number | null;
  days_since_peak: number | null;
  hours_since_peak?: number | null;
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
  live?: LivePhase | null;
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

export function phaseDuration(hours: number | null | undefined, days: number | null = null) {
  if (hours != null && hours < 24) return phaseNumber(hours, ' 小时');
  return phaseNumber(days ?? (hours == null ? null : Math.floor(hours / 24)), ' 天');
}

export const confirmedPhase = (row: PhaseRow) => `最近小时收盘：${phaseLabels[row.phase ?? 'insufficient']}`;

export const periodFunding = (value: number) => `每期资金费 ${phasePercent(value, 4)}`;
const meanFunding = (value: number) => `资金费 14 天均（每期） ${phasePercent(value, 4)}`;

export function phaseLine(row: PhaseRow) {
  if (row.live) {
    const { phase, drawdown, x } = row.live;
    const numbers = [
      segment(drawdown, value => `离最高点 ${phasePercent(value)}`),
      phase !== 'ended' && segment(x, value => `价格 ${ratio(value)}× 基准`),
    ];
    const status = phase === 'ended' ? '已跌回起爆前价格' : livePhaseLabels[phase];
    return [
      `盘中：${[...numbers, status].filter(Boolean).join(' · ')}`,
      confirmedPhase(row),
      segment(row.fund_1d, periodFunding),
      segment(row.fund_14d, meanFunding),
    ].filter(Boolean).join(' · ');
  }
  if (!row.phase) return phaseLabels.insufficient;
  if (row.phase === 'range') return [
    phaseLabels.range,
    segment(row.ls, value => `散户 ${ratio(value)}`),
    segment(row.tp, value => `大户 ${ratio(value)}`),
    segment(row.fund_14d, meanFunding),
  ].filter(Boolean).join(' · ');
  const early = row.phase === 'launch' || row.phase === 'rally';
  const inputs = early ? [
    segment(row.day_in_cycle, value => `起爆第 ${phaseDuration(row.hour_in_cycle, value)}`),
    segment(row.price_x, value => `价格 ${ratio(value)}× 基准`),
    segment(row.vol_x, value => `成交 ${ratio(value)}×`),
    segment(row.oi_vs_launch, value => `OI 比起爆前 ${phasePercent(value)}`),
  ] : [
    segment(row.drawdown, value => `离最高点 ${phasePercent(value)}`),
    segment(row.days_since_peak, value => `最高点 ${phaseDuration(row.hours_since_peak, value)}前`),
    segment(row.oi_vs_peak, value => `OI 比最高点 ${phasePercent(value)}`),
  ];
  return [...inputs,
    segment(row.ls, () => `散户 ${flow(early ? row.ls_pre : null, row.ls)}`),
    segment(row.tp, () => `大户 ${flow(early ? row.tp_pre : null, row.tp)}`),
    early && segment(row.fund_1d, periodFunding),
    early && row.doubled && '已翻倍',
  ].filter(Boolean).join(' · ');
}

export function phaseHistoryNote(phase: Phase | null) {
  switch (phase) {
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
