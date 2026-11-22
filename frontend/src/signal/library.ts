import { m2Http } from '../m2';

export const minute = 60_000;
export const markers = ['bottom_at', 'top_at', 'end_bottom_at'] as const;
export type Marker = typeof markers[number];
export type Points = Record<Marker, string | null>;
export const markerNames = { bottom_at: '起涨底部', top_at: '顶部', end_bottom_at: '回落底部' };
export const emptyPoints: Points = { bottom_at: null, top_at: null, end_bottom_at: null };
export const sourceNames: Record<string, string> = {
  trade_status: '成交', book_status: '盘口', oi_status: '持仓', funding_status: '资金费率',
  liq_status: '清算', account_ls_status: '账户多空比', top_account_ls_status: '大户多空比',
  cvd_status: 'CVD', basis_status: '基差', obi_10bps_status: '近档盘口',
};
export const healthy = new Set(['VALID', 'ZERO', 'OBSERVED', 'NONE_OBSERVED', 'NOT_COLLECTED', 'INCOMPLETE_DAY']);
export const isHealthyStatus=(source:string,state:string|null)=>source==='cvd_status'&&(state===null||state==='NULL')||healthy.has(state??'');
export interface ClosePoint {
  time: string;
  close: number | null;
  present?: boolean;
  statuses?: Record<string, string | null>;
}
export type Series = Record<string, ClosePoint[]>;
interface Quality {
  minutes_expected: number;
  minutes_present: number;
  gap_minutes: number;
  non_final: number;
  status_counts: Record<string, Record<string, number>>;
}
export interface Bounds { oldest_start: string; latest_final: string }
export interface Preview extends Quality, Bounds {
  series: ClosePoint[];
  suggested_markers: Points;
  missing_markers: Marker[];
}
export interface Summary extends Quality {
  bottom_close: number;
  top_close: number;
  end_bottom_close: number;
  rise_pct: number | null;
  fall_pct: number | null;
  rise_minutes: number;
  fall_minutes: number;
}
export interface CaseFields {
  title: string;
  tags: string[];
  notes: string | null;
}
export interface LibraryCase extends CaseFields, Points {
  id: string;
  symbol: string;
  window_start: string;
  window_end: string;
  context_symbols: string[];
  summary: Summary;
  created_at: string;
  updated_at: string;
}

export async function libraryGet<T>(path: string, signal?: AbortSignal, params?: object) {
  return (await m2Http.get<T>('/library' + path, { signal, params })).data;
}
export const utcField = (time?: string | null) => {
  const ms = time ? Date.parse(time) : NaN;
  return Number.isFinite(ms) ? new Date(ms).toISOString().slice(0, 16) : '';
};
export const utcText = (time: string) => utcField(time).replace('T', ' ');
export const utcValue = (input: string) => input ? input + ':00Z' : '';
export const percent = (ratio: number | null) =>
  ratio === null ? '—' : `${ratio > 0 ? '+' : ''}${(ratio * 100).toFixed(2)}%`;
export const hours = (minutes: number) => `${(minutes / 60).toFixed(1)} 小时`;
export function periodDuration(minutes: number) {
  const isSubDay = minutes < 1440;
  const quantity = minutes / (isSubDay ? 60 : 1440);
  return `${Number.isInteger(quantity) ? quantity : quantity.toFixed(1)} ${isSubDay ? '小时' : '天'}`;
}

export function priceAxisFormat(points: ClosePoint[]) {
  let magnitude = 0;
  for (const { close } of points) {
    if (close !== null && Number.isFinite(close)) magnitude = Math.max(magnitude, Math.abs(close));
  }
  const precision = magnitude >= 1000 ? 2 : magnitude >= 1 || magnitude === 0
    ? 4 : Math.min(8, 3 - Math.floor(Math.log10(magnitude)));
  return { type: 'price' as const, precision, minMove: Number(`1e-${precision}`) };
}
export const windowLink = (symbol: string, end?: string) =>
  '/library/new?' + new URLSearchParams(end ? { symbol, end } : { symbol });

export function suggestedPoints(preview: Preview): Points {
  return { ...preview.suggested_markers };
}

export function percentSeries(points: ClosePoint[]) {
  const base = points.find(point => point.close !== null)?.close;
  return points.map(point => ({
    ...point,
    close: base && point.close !== null ? (point.close / base - 1) * 100 : null,
  }));
}

export function windowError(start: string, end: string) {
  const from = Date.parse(start), to = Date.parse(end);
  if (from % minute !== 0 || to % minute !== 0) return '请选择 UTC 整分钟。';
  if (to - from < 60 * minute || to - from > 14 * 1440 * minute) return '案例窗口必须在 60 分钟至 14 天之间。';
  return '';
}

export function formError(fields: CaseFields, points: Points, series: ClosePoint[], start: string, end: string) {
  if (!fields.title.trim() || [...fields.title].length > 80) return '标题须为 1 至 80 字。';
  if (fields.tags.length > 10 || fields.tags.some(tag => !tag.length || [...tag].length > 20)) return '最多 10 个标签，每个 1 至 20 字。';
  if ([...(fields.notes ?? '')].length > 2000) return '备注不能超过 2000 字。';
  const [bottom, top, last] = markers.map(key => Date.parse(points[key] ?? ''));
  if (![bottom, top, last].every(time => time % minute === 0)) return '请设置三个整分钟标记。';
  if (!(Date.parse(start) <= bottom && bottom < top && top < last && last < Date.parse(end))) return '三个标记必须依次落在窗口内。';
  const closes = new Set(series.filter(point => point.close !== null).map(point => Date.parse(point.time)));
  if (![bottom, top, last].every(time => closes.has(time))) return '标记必须落在有真实收盘价的分钟。';
  return '';
}

export function phaseSummary(points: Points, series: ClosePoint[]) {
  const times = markers.map(key => Date.parse(points[key] ?? ''));
  const [bottom, top, last] = times.map(time => series.find(point => Date.parse(point.time) === time)?.close);
  if (bottom == null || top == null || last == null || !(times[0] < times[1] && times[1] < times[2])) return null;
  return `${percent(bottom ? top / bottom - 1 : null)} 用时 ${hours((times[1] - times[0]) / minute)} → ${percent(top ? last / top - 1 : null)} 用时 ${hours((times[2] - times[1]) / minute)}`;
}

export function qualityText(quality: Quality) {
  if (!quality.gap_minutes) return '数据完整';
  const parts: string[] = [];
  const missing = quality.minutes_expected - quality.minutes_present;
  if (missing) parts.push(`缺少 ${missing} 分钟记录`);
  for (const [source, counts] of Object.entries(quality.status_counts)) {
    const bad = Object.entries(counts).filter(([state]) => !isHealthyStatus(source,state));
    if (bad.length) parts.push(...bad.map(([state, count]) => {
      const labels: Record<string, string> = { STALE: '过期', INVALID: '无效', MISSING: '缺失', NULL: '状态缺失', PARTIAL: '不全' };
      return `${sourceNames[source] ?? source}${labels[state] ?? state} ${count} 分钟`;
    }));
  }
  return parts.join(' · ');
}
