import type { PhaseRow } from '../signal/phase';
import type { PipelineStatus } from '../signal/pipeline';
import { tradeReasons } from '../signal/tradeReasons';

export interface Stats {
  price: number | null;
  ls: number | null;
  tp: number | null;
  funding: number | null;
  oi: number | null;
}
export interface Watch {
  symbol: string;
  phase?: PhaseRow | null;
  band: 'lit' | 'watch';
  multiple: number;
  low30: number;
  ls_min: number | null;
  tp_max: number | null;
  stats: Stats;
}
export interface Opportunity {
  symbol: string;
  phase?: PhaseRow | null;
  rank: number;
  stats: Stats;
  multiple: number | null;
}
export interface RadarPoint {
  symbol: string;
  phase?: PhaseRow | null;
  band: 'lit' | 'watch' | 'up' | 'other';
  score: number;
}
export interface LogRow {
  id: number;
  time: string;
  symbol: string;
  side: string;
  status: string;
  reason: string;
  exit_reason: string | null;
  trigger_kind: string | null;
  entry_px: number | null;
  exit_px: number | null;
  tp_px: number | null;
  sl_px: number | null;
  pnl_usdt: number | null;
  real_kind: string | null;
  real_ret: number | null;
  sig_trade_kind: string | null;
  sig_trade_ret: number | null;
}
export interface DeskData {
  header: { contracts: number; latest_final_minute: string | null; bot_enabled: boolean; pipeline: PipelineStatus };
  watch: Watch[];
  radar: RadarPoint[];
  up: Opportunity[];
  up_hour: string | null;
  backtest: { rate: number | null; base: number | null };
  bot: {
    total_pnl: number;
    signals: { n: number; avg_ret: number | null };
    ordered: number;
    skipped: number;
    failed: number;
  };
  log: LogRow[];
  coins: { symbol: string; real_ret: number }[];
  curve: number[];
}
export const chartBars = ['1H', '4H', '1D'] as const;
export type Bar = typeof chartBars[number];
export interface Bucket {
  time: string;
  open: number | null;
  high: number | null;
  low: number | null;
  close: number | null;
  ls: number | null;
  tp: number | null;
  oi: number | null;
}
export interface ChartData {
  buckets: Bucket[];
  watch_line: number | null;
  markers: {
    kind: 'entry' | 'exit';
    time: string;
    price: number;
    side: string;
    real_kind: 'tp' | 'sl' | 'time' | null;
  }[];
}

const clock = new Intl.DateTimeFormat('sv-SE', {
  timeZone: 'Asia/Shanghai', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit',
});
export const beijing = (time: string | null, withDay = false) => time == null ? '—' :
  (withDay ? clock.format(new Date(time)) : clock.format(new Date(time)).slice(-5));
export const coin = (symbol: string) => symbol.replace(/-USDT-SWAP$/, '');
export const number = (value: number | null, digits = 2) => value == null ? '—' : value.toFixed(digits);
export const price = (value: number | null) => value == null ? '—' :
  value.toLocaleString('en-US', { useGrouping: false, maximumSignificantDigits: 7 });
export const money = (value: number | null) => value == null ? '—' :
  `${value < 0 ? '−' : ''}$${Math.abs(value).toFixed(2)}`;
export const percent = (value: number | null, digits = 2) => value == null ? '—' :
  `${value < 0 ? '−' : value > 0 ? '+' : ''}${Math.abs(value * 100).toFixed(digits)}%`;
export const interest = (value: number | null) => value == null ? '—' : `$${(value / 1e6).toFixed(1)}M`;
export const multiple = (value: number | null) => value == null ? '—' : `${number(value)}×`;
export const tone = (value: number | null) => value == null || value === 0 ? '' : value < 0 ? 'desk-down' : 'desk-up';

export function jointView({ ls, tp, funding, oi }: Stats, watch?: Watch) {
  const ratio = ls != null && watch?.ls_min ? ls / watch.ls_min : null;
  const topRatio = tp != null && watch?.tp_max ? tp / watch.tp_max : null;
  const drop = topRatio == null ? null : Math.max(0, 1 - topRatio);
  const retailProgress = ls != null && ratio != null ? Math.min(1, ls, ratio / 2) : null;
  const topProgress = drop == null ? null : Math.min(1, drop / .3);
  const retailMet = ls != null && ls >= 1 && ratio != null && ratio >= 2;
  const topMet = topRatio != null && topRatio <= .7;
  const retail = ls == null ? '散户多空比 —' : ls < .7
    ? `散户一边倒做空（1 人做多对 ${number(ls > 0 ? 1 / ls : null, 1)} 人做空）`
    : `${ls < 1 ? '散户偏空' : '散户已经转成做多'}（${number(ls)}）`;
  let top = tp == null ? '大户持仓比 —' :
    `${tp >= 1.1 ? '大户的钱在做多' : tp >= .95 ? '大户多空差不多' : '大户的钱偏空'}（${number(tp)}）`;
  if (drop != null && topRatio != null && topRatio <= .9) top += `，比 11 天高点少了 ${Math.round(drop * 100)}%`;
  const fund = funding == null ? '费率 —' : Math.abs(funding) < .0001 ? '费率正常' :
    funding > 0 ? `多头在付费率 ${(funding * 100).toFixed(3)}%` : '空头在付费率';
  const stage = retailMet && topMet ? '两个条件都满足：见顶红灯亮' :
    retailMet ? '散户已追多，等大户撤' : topMet ? '大户已在撤，散户还没追多' : '还在拉的阶段，没到见顶条件';
  return {
    retailProgress, topProgress,
    stage, stageShort: retailMet && topMet ? '亮灯' : retailMet || topMet ? '半亮' : '拉升',
    story: `${retail}，${top}，${fund}，OI ${interest(oi)}。`,
    retailText: ratio == null ? '—' : `×${number(ratio)}${retailMet ? ' ✓' : ''}`,
    topText: drop == null ? '—' : `−${Math.round(drop * 100)}%${topMet ? ' ✓' : ''}`,
  };
}

export function decision(row: LogRow) {
  if (row.status === 'closed') {
    const kind = row.trigger_kind ?? row.exit_reason;
    const move = row.entry_px != null && row.exit_px != null
      ? (row.exit_px - row.entry_px) * (row.side === 'long' ? 1 : -1) : null;
    const anomaly = move != null && ((row.trigger_kind === 'tp' && move < 0) ||
      (row.trigger_kind === 'sl' && move > 0));
    const reason = kind ? tradeReasons[kind] ?? '未知' : row.reason;
    return { action: '平仓', reason: anomaly ? `模拟盘假价格触发${reason}` :
      [reason, move != null ? `${price(row.entry_px)} → ${price(row.exit_px)}` : ''].filter(Boolean).join(' · ') };
  }
  if (row.status === 'skipped' || row.status === 'failed') {
    const reason = row.reason === 'no_instrument' ? '模拟盘没有这个合约' : tradeReasons[row.reason];
    return { action: row.status === 'skipped' ? '跳过' : '失败', reason: reason ??
      (row.status === 'skipped' ? '未下单' : '下单失败') };
  }
  return { action: '开仓', reason: row.status === 'pending' ? '等待确认' :
    `共识信号 · 止盈 ${price(row.tp_px)} / 止损 ${price(row.sl_px)}` };
}

export function settlement(row: LogRow) {
  const signal = row.status === 'skipped' || row.status === 'failed';
  const kind = signal ? row.sig_trade_kind : row.real_kind;
  const ret = signal ? row.sig_trade_ret : row.real_ret;
  return { kind: kind ? tradeReasons[kind] ?? '未知' : null, ret };
}
