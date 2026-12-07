/** Types and copy for the hourly opportunity ranking page. */

import { shortTime } from '../format';
import { rateText, type BandStats, type ModelKind } from './opportunityModel';
import { marketPlace, mergeReasons, reasonWidths, topReasons, type ContributionTerm, type Reason } from './opportunityReasons';

export type { ContributionTerm, Reason };
export { marketPlace, mergeReasons, reasonWidths, topReasons };

export interface ModelRef {
  version: string;
  kind: string;
  trained_from: string | null;
  trained_until: string | null;
  fold_start: string | null;
  fold_end: string | null;
}

export interface MoverRef {
  id: number;
  opened_at: string;
  status: string;
  symbol?: string;
  best_rank?: number | null;
  lead_hours?: number | null;
}

export interface RankingRow {
  rank: number;
  symbol: string;
  score: number | null;
  other_rank: number | null;
  r24: number | null;
  range24: number | null;
  closes: Array<number | null>;
  rank_hist: Array<number | null>;
  contributions: ContributionTerm[] | null;
  mover: MoverRef | null;
}

export interface RankingResponse {
  hour: string | null;
  prev_hour: string | null;
  next_hour: string | null;
  model: ModelRef | null;
  next_score_at: string;
  ranked: number;
  already_moving: string[];
  bands: BandStats[];
  base: BandStats | null;
  rows: RankingRow[];
}

export interface OutcomeView {
  max_up: number | null;
  max_down: number | null;
  up20: boolean | null;
  down20: boolean | null;
  up_first: boolean | null;
  filled_at: string | null;
}

export interface BarView {
  hour: string;
  close: number | null;
  high: number | null;
  low: number | null;
}

export interface SymbolResponse {
  symbol: string;
  hour: string;
  rank: number | null;
  other_rank: number | null;
  score: number | null;
  contributions: ContributionTerm[] | null;
  band: BandStats | null;
  base: BandStats | null;
  rank_hist: { up: Array<number | null>; move: Array<number | null> };
  movers: MoverRef[];
  bars: BarView[];
  outcome: OutcomeView | null;
}

export interface LookbackRow {
  rank: number;
  symbol: string;
  max_up: number | null;
  max_down: number | null;
  up20: boolean | null;
  down20: boolean | null;
  up_first: boolean | null;
  change_24h: number | null;
  hit: boolean | null;
  pending: boolean;
}

export interface LookbackResponse {
  hour: string | null;
  prev_hour: string | null;
  next_hour: string | null;
  rows: LookbackRow[];
  movers: MoverRef[];
  counts: { total: number; best_le_10: number; best_11_30: number; worse_or_never: number };
}

export const PHONE_WIDTH = 760;
export const TABLET_WIDTH = 1100;

export const YEAR_CHECK: Record<ModelKind, { score: string; note: string }> = {
  up: {
    score: '10 / 10 月',
    note: '每月前 10 名是随便挑的 4.9–8.3 倍 · 只用 K 线指标 · 2026-02 → 11（12-07 检验）',
  },
  move: {
    score: '10 / 10 月',
    note: '每月前 10 名是随便挑的 4.0–10.4 倍 · 全市场齐涨齐跌时失灵（如 12-01 → 12-06）',
  },
};

export const BAND_ORDER = ['1-3', '4-10', '11-30', '31+'] as const;

const BAND_LABEL: Record<string, string> = {
  '1-3': '第 1–3 名',
  '4-10': '第 4–10 名',
  '11-30': '第 11–30 名',
  '31+': '第 31 名以后',
};

const STATUS_TEXT: Record<string, string> = {
  rising: '仍在上涨',
  falling: '正在回落',
  back: '已回到起点',
  ended: '现已结束',
};

export function contractBase(symbol: string): string {
  return symbol.endsWith('-USDT-SWAP') ? symbol.slice(0, -'-USDT-SWAP'.length) : symbol;
}

export function priceText(value: number): string {
  const abs = Math.abs(value);
  const digits = abs >= 1000 ? 2 : abs >= 1 || abs === 0 ? 4 : Math.min(8, 3 - Math.floor(Math.log10(abs)));
  return value.toFixed(digits);
}

export function signedPct(value: number | null | undefined, digits = 1): string {
  if (value == null || !Number.isFinite(value)) return '—';
  const scaled = value * 100;
  return `${scaled < 0 ? '−' : '+'}${Math.abs(scaled).toFixed(digits)}%`;
}

export function amplitude(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  return `${(value * 100).toFixed(0)}%`;
}

export function hourLabel(value: string | null | undefined): string {
  return value ? shortTime(value) : '—';
}

export function clockText(value: string | null | undefined): string {
  const time = hourLabel(value).split(' ')[1];
  return time || '—';
}

/** Width of a 10.5px chart label. A canvas measurement wins when it is positive. */
export function chartTextWidth(text: string, measured = 0): number {
  return measured > 0 ? measured : text.length * 6.6;
}

/** Left inset so the longest y label ends before the plot and is never clipped. */
export function chartAxisLeft(labels: string[], measured: number[] = []): number {
  const longest = labels.reduce((best, label, index) => Math.max(best, chartTextWidth(label, measured[index] ?? 0)), 0);
  return Math.ceil(longest + 10);
}

/** Keep the centred 评分 tick. Drop a neighbour whose box would touch it. */
export function chartTickShow(input: {
  padL: number;
  xT: number;
  xEnd: number;
  startWidth: number;
  scoreWidth: number;
  endWidth: number;
}): { start: boolean; end: boolean } {
  const gap = 6;
  const scoreLeft = input.xT - input.scoreWidth / 2;
  const scoreRight = input.xT + input.scoreWidth / 2;
  return {
    start: scoreLeft >= input.padL + input.startWidth + gap,
    end: input.xEnd - input.endWidth >= scoreRight + gap,
  };
}

/** Calendar date of a UTC timestamp, so a fold day does not shift with the zone. */
export function utcMonthDay(value: string | null | undefined): string {
  const match = value ? /^(\d{4})-(\d{2})-(\d{2})/.exec(value) : null;
  return match ? `${match[2]}-${match[3]}` : '—';
}

export function headline(kind: ModelKind): string {
  const rule = kind === 'move'
    ? '按「24 小时内涨或跌 20%」的可能性排名'
    : '按「24 小时内先涨 20%、期间没跌到 −10%」的可能性排名';
  return `每小时给山寨合约打分，${rule} · 不含 BTC / ETH 和 24h 已涨 ≥ 20% 的币`;
}

export function noteCopy(kind: ModelKind, down20: number | null | undefined): string {
  const sentence = `排名靠前 = 接下来 24 小时更可能大动，略偏向先涨；前 3 名里跌过 20% 的也有 ${rateText(down20)}。当作重点观察名单，结合合约详情和特征分析自己判断。`;
  return kind === 'move' ? `${sentence}全市场齐涨齐跌时不准。` : sentence;
}

export function bandId(rank: number): string {
  if (rank <= 3) return '1-3';
  if (rank <= 10) return '4-10';
  if (rank <= 30) return '11-30';
  return '31+';
}

export function bandLabel(id: string | null | undefined): string {
  return id ? BAND_LABEL[id] ?? id : '这一档';
}

export function findBand(bands: BandStats[] | undefined, id: string): BandStats | undefined {
  return bands?.find(band => band.band === id);
}

export interface BandPart {
  label: string;
  value: string;
  tone?: 'target' | 'up' | 'down';
}

export function bandParts(kind: ModelKind, band: BandStats | undefined, base: BandStats | null | undefined): BandPart[] {
  const pick = rateText(kind === 'move' ? base?.either20 : base?.up_first);
  const shared: BandPart[] = [
    { label: '涨过 20%', value: rateText(band?.up20), tone: 'up' },
    { label: '跌过 20%', value: rateText(band?.down20), tone: 'down' },
    { label: '随便挑', value: pick },
  ];
  if (kind === 'move') return [{ label: '涨或跌 20%', value: rateText(band?.either20), tone: 'target' }, ...shared];
  return [{ label: '先涨 20%', value: rateText(band?.up_first), tone: 'target' }, ...shared];
}

export function sampleText(band: BandStats | undefined): string {
  return band?.count == null ? '—' : `${band.count} 个样本`;
}

export function medianLine(kind: ModelKind, band: BandStats | null | undefined, base: BandStats | null | undefined): string {
  const what = kind === 'move' ? '涨或跌 20%' : '先涨 20%';
  const pick = rateText(kind === 'move' ? base?.either20 : base?.up_first);
  return `${bandLabel(band?.band)}这一档的历史结果，中位最大涨 ${signedPct(band?.median_max_up)} / 最大跌 ${signedPct(band?.median_max_down)}。随便挑一个币${what}只有 ${pick}。`;
}

export function heatClass(rank: number | null): string {
  if (rank == null) return '';
  if (rank <= 3) return 'is-top';
  if (rank <= 10) return 'is-high';
  if (rank <= 30) return 'is-mid';
  return 'is-low';
}

export function padSeries(values: Array<number | null> | undefined, size = 24): Array<number | null> {
  const source = values ?? [];
  return Array.from({ length: size }, (_, index) => (index < source.length ? source[index] : null));
}

export function top30Count(ranks: Array<number | null>): number {
  return ranks.filter(rank => rank != null && rank <= 30).length;
}

export function otherKindLabel(kind: ModelKind): string {
  return kind === 'up' ? '大波动' : '上涨';
}

export function statusText(status: string): string {
  return STATUS_TEXT[status] ?? status;
}

export function moverDay(openedAt: string): string {
  return hourLabel(openedAt).slice(0, 5);
}

export function lookbackSentence(kind: ModelKind, rows: LookbackRow[]): { pending: boolean; hits: number; total: number; what: string } {
  const pending = rows.length > 0 && rows.every(row => row.pending || row.hit == null);
  return {
    pending,
    hits: rows.filter(row => row.hit === true).length,
    total: rows.length,
    what: kind === 'move' ? '涨或跌过 20%' : '先涨过 20%，期间没有跌到 −10%',
  };
}

export function resultLabel(kind: ModelKind, row: { hit: boolean | null; pending: boolean }): { text: string; tone: 'hit' | 'miss' | 'wait' } {
  if (row.pending || row.hit == null) return { text: '等待结果', tone: 'wait' };
  if (row.hit) return { text: kind === 'move' ? '涨或跌 20%' : '先涨 20%', tone: 'hit' };
  return { text: '未达', tone: 'miss' };
}

export function moverSentence(counts: LookbackResponse['counts']): string {
  return `近 7 天 ${counts.total} 次异动：触发前 24 小时内 ${counts.best_le_10} 次进过前 10，另 ${counts.best_11_30} 次进过前 30，${counts.worse_or_never} 次没进前 30。`;
}

export function moverChipClass(rank: number | null | undefined): string {
  if (rank == null) return 'is-never';
  if (rank <= 10) return 'is-top';
  if (rank <= 30) return 'is-mid';
  return 'is-low';
}

export function outcomeLine(outcome: OutcomeView): string {
  const mark = outcome.up_first == null ? '—' : outcome.up_first ? '✓' : '✗';
  return `之后 24 小时：最大涨 ${signedPct(outcome.max_up)} / 最大跌 ${signedPct(outcome.max_down)} · 先涨 20% ${mark}`;
}

export function closingLine(kind: ModelKind): string {
  return kind === 'move'
    ? '上线才一天，只看得到这些；全市场齐涨齐跌时这个模型不准。'
    : '上线才一天，只看得到这些；12 个月历史 K 线检验里，前 10 名每月先涨 20% 的比例是 9–16%，随便挑是 1–3%。';
}
