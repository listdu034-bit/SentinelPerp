import { clauseLabel, clauseText, clauseValue } from './opportunityReasons';
import { rateText } from './opportunityModel';

export interface SignalClause { feature: string; op: string; value: number; actual: number | null }
export interface SignalRate {
  n: number;
  up20: number | null;
  down20: number | null;
  tp_rate?: number | null;
  sl_rate?: number | null;
  ev?: number | null;
  outcome_n?: number | null;
}
export interface ConsensusSignal {
  symbol: string;
  condition_id: string;
  name: string;
  side: 'long' | 'short';
  enabled: boolean;
  enabled_at_scan: boolean;
  verdict: string | null;
  agrees: boolean;
  history: SignalRate;
  live: SignalRate;
  clauses: SignalClause[];
  streak_hours: number;
  episode_start: boolean;
  backfill: boolean;
  rank: { kind: 'up' | 'move'; rank: number } | null;
  outcome: { max_up: number | null; max_down: number | null; up20: boolean | null; down20: boolean | null } | null;
  trade?: { kind: 'tp' | 'sl' | 'time'; ret: number } | null;
  cases: Array<{ id: string; symbol: string }>;
}
export interface ConsensusSignalsResponse {
  hour: string | null;
  prev_hour: string | null;
  next_hour: string | null;
  scanned: boolean;
  run: { id: string; created_at: string; prompt_version: string | null } | null;
  base: { up20: number | null; down20: number | null } | null;
  enabled_count: number;
  condition_count: number;
  signals: ConsensusSignal[];
}

/** Live rates need at least this many finished new episodes. */
export const LIVE_MIN = 10;

export function sideLabel(side: ConsensusSignal['side'], v6 = false): string {
  if (side === 'short') return '见顶回落·找做空';
  return v6 ? '启动·找做多' : '起涨前·找做多';
}

/** The ranking model whose detail the page shows: long reads 上涨, short 大波动. */
export function detailKind(side: 'long' | 'short'): 'up' | 'move' {
  return side === 'long' ? 'up' : 'move';
}

/** `≥ +20%` part of a clause, without the feature name. */
export function thresholdText(clause: SignalClause): string {
  const text = clauseText(clause.feature, clause.op, clause.value);
  const at = text.search(/[≥≤<>]|全市场/);
  return at < 0 ? text : text.slice(at);
}

/** `持仓 6h +27%（≥ +20%）`. A missing actual reads as the clause itself. */
export function actualChip(clause: SignalClause): string {
  if (clause.actual == null) return clauseText(clause.feature, clause.op, clause.value);
  const name = clauseLabel(clause.feature);
  return `${name} ${clauseValue(clause.feature, clause.actual)}（${thresholdText(clause)}）`;
}

export function streakText(signal: ConsensusSignal): string {
  return signal.episode_start ? '新' : `${signal.streak_hours} 小时`;
}

export function historyText(signal: ConsensusSignal): string {
  const { up20, down20, ev, tp_rate } = signal.history;
  if (ev != null) return tradeRateText(ev, tp_rate);
  return `涨 ${rateText(up20)} / 跌 ${rateText(down20)}`;
}

export function liveText(signal: ConsensusSignal): string {
  const { n, up20, down20, ev, tp_rate, outcome_n } = signal.live;
  if (signal.history.ev != null || ev != null) {
    return n < LIVE_MIN ? `累计中 · ${n} 次` : tradeRateText(ev, tp_rate);
  }
  const count = outcome_n ?? n;
  if (count < LIVE_MIN) return `累计中 · ${count} 次`;
  return `涨 ${rateText(up20)} / 跌 ${rateText(down20)} · ${count} 次`;
}

export function signedReturn(value: number | null | undefined, digits = 2): string {
  if (value == null) return '—';
  return `${value < 0 ? '−' : '+'}${(Math.abs(value) * 100).toFixed(digits)}%`;
}

function tradeRateText(ev: number | null | undefined, tpRate: number | null | undefined): string {
  return `期望 ${signedReturn(ev)} · 先止盈 ${rateText(tpRate ?? null)}`;
}

export function rankText(signal: ConsensusSignal): string {
  if (!signal.rank) return '—';
  return `${signal.rank.kind === 'up' ? '上涨' : '大波动'} #${signal.rank.rank}`;
}

export function outcomeText(signal: ConsensusSignal): string {
  if (!signal.trade) return '—';
  const labels = { tp: '止盈', sl: '止损', time: '到期' };
  return `${labels[signal.trade.kind]} ${signedReturn(signal.trade.ret, 1)}`;
}

export function summaryText(data: ConsensusSignalsResponse): string {
  const on = data.signals.filter(item => item.enabled);
  const fresh = on.filter(item => item.episode_start).length;
  return `已启用 ${data.enabled_count} / ${data.condition_count} 条条件 · 这一小时 ${on.length} 个信号（新出现 ${fresh}）`;
}

export function splitSignals(signals: ConsensusSignal[]): { enabled: ConsensusSignal[]; disabled: ConsensusSignal[] } {
  return { enabled: signals.filter(item => item.enabled), disabled: signals.filter(item => !item.enabled) };
}
