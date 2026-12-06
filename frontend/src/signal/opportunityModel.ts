/** Backtest card and live window for one active opportunity model. */

export type ModelKind = 'up' | 'move';
export type Days = 7 | 14 | 30;
export type MetricKey = 'either20' | 'up_first' | 'up20' | 'down20';

export interface FoldAuc {
  start: string | null;
  end: string | null;
  auc: number | null;
  test: number | null;
}

export interface PrecisionSlice {
  rate: number | null;
  base: number | null;
  count: number | null;
  hours: number | null;
}

export interface Precision {
  top1: PrecisionSlice;
  top3: PrecisionSlice;
  top10: PrecisionSlice;
}

export interface BandStats {
  band: string | null;
  count: number | null;
  up20: number | null;
  down20: number | null;
  up_first: number | null;
  median_max_up: number | null;
  median_max_down: number | null;
  either20: number | null;
}

export interface MoverRecall {
  events: number | null;
  hits: number | null;
  share: number | null;
  median_lead_hours: number | null;
}

export interface BacktestView {
  auc: number | null;
  fold_auc: FoldAuc[];
  precision: Precision;
  bands: BandStats[];
  base: BandStats;
  mover_recall: MoverRecall;
  symbols_per_day: number | null;
}

export interface OpportunityModel {
  version: string;
  kind: string;
  label: string;
  trained_from: string | null;
  trained_until: string | null;
  created_at: string | null;
  backtest: BacktestView;
}

export interface DailyPoint {
  day: string;
  labelled_rows: number;
  top10_rate: number | null;
  base_rate: number | null;
  top10_count: number;
  base_count: number;
}

export interface LiveModel {
  version: string;
  kind: string;
  label: string;
  scored_hours: number;
  last_scored_hour: string | null;
  labelled_hours: number;
  pending_rows: number;
  bands: BandStats[];
  base: BandStats;
  precision: Precision;
  daily: DailyPoint[];
  mover_recall: MoverRecall;
}

export interface LiveReport {
  days: number;
  start: string;
  as_of: string;
  models: LiveModel[];
}

export const DAY_CHOICES: Days[] = [7, 14, 30];
export const PHONE_WIDTH = 760;
export const NARROW_WIDTH = 280;
export const THIN_SAMPLE = 30;
export const WAITING = '等待首批结果（评分满 24 小时后填入）';

export const BANDS: { id: string; label: string }[] = [
  { id: '1-3', label: '第 1–3 名' },
  { id: '4-10', label: '第 4–10 名' },
  { id: '11-30', label: '第 11–30 名' },
  { id: '31+', label: '第 31 名以后' },
];

export interface MetricColumn {
  key: MetricKey;
  label: string;
  focus: boolean;
}

export function metricColumns(kind: string): MetricColumn[] {
  const rest: MetricColumn[] = [
    { key: 'up_first', label: '先涨 20%', focus: kind !== 'move' },
    { key: 'up20', label: '涨 20%', focus: false },
    { key: 'down20', label: '跌 20%', focus: false },
  ];
  if (kind === 'move') {
    return [{ key: 'either20', label: '涨或跌 20%', focus: true }, ...rest.map(column => ({ ...column, focus: false }))];
  }
  return rest;
}

export function rateText(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  return `${(value * 100).toFixed(1)}%`;
}

export function aucText(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  return value.toFixed(3);
}

export function leadText(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  return `${value.toFixed(1)} 小时`;
}

/** Slice a stored UTC day. Parsing the date would shift it in western timezones. */
export function dayLabel(day: string): string {
  const parts = day.split('-');
  return parts.length >= 3 ? `${parts[1]}-${parts[2]}` : day;
}

export function countText(value: number | null | undefined): string {
  return value == null ? '—' : String(value);
}

export function thinSample(count: number | null | undefined, labelled: number): boolean {
  return labelled > 0 && (count ?? 0) < THIN_SAMPLE;
}

export function emptyLive(model: OpportunityModel): LiveModel {
  const slice = (): PrecisionSlice => ({ rate: null, base: null, count: 0, hours: 0 });
  const band = (name: string | null): BandStats => ({
    band: name,
    count: 0,
    up20: null,
    down20: null,
    up_first: null,
    median_max_up: null,
    median_max_down: null,
    either20: null,
  });
  return {
    version: model.version,
    kind: model.kind,
    label: model.label,
    scored_hours: 0,
    last_scored_hour: null,
    labelled_hours: 0,
    pending_rows: 0,
    bands: BANDS.map(item => band(item.id)),
    base: band(null),
    precision: { top1: slice(), top3: slice(), top10: slice() },
    daily: [],
    mover_recall: { events: 0, hits: 0, share: null, median_lead_hours: null },
  };
}

export function recallLine(title: string, recall: MoverRecall): string {
  const known = recall.events != null && recall.hits != null;
  const pair = known ? `${recall.hits}/${recall.events}` : '—';
  const share = known ? rateText(recall.share) : '—';
  return `${title} ${pair}（${share}）· 中位提前 ${leadText(recall.median_lead_hours)}`;
}
