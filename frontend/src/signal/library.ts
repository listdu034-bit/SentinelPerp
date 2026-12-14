import { m2Http } from '../m2';

export const minute = 60_000;
export const markers = ['bottom_at', 'top_at', 'end_bottom_at'] as const;
export type Marker = typeof markers[number];
export type Points = Record<Marker, string | null>;
export const markerNames = { bottom_at: '起涨底部', top_at: '顶部', end_bottom_at: '回落底部' };
export const emptyPoints: Points = { bottom_at: null, top_at: null, end_bottom_at: null };
export const sourceNames: Record<string, string> = {
  trade_status: '成交', book_status: '盘口', oi_status: '持仓', funding_status: '资金费率',
  liq_status: '清算', account_ls_status: '散户多空比（人数）', top_account_ls_status: '大户多空比（人数）',
  top_position_ls_status: '大户持仓比（金额）',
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
  source?: 'manual' | 'mover';
  review?: 'pending' | 'kept';
  mover_event_id?: number | null;
  back_at?: string | null;
  analysis_status?: 'none' | 'pending' | 'running' | 'completed' | 'failed' | 'stale' | 'unknown' | 'queued' | null;
  driver?: string | null;
  rule_tags?: string[];
}
export interface LibraryCaseList {
  cases: LibraryCase[];
  skipped_no_fall: number;
}
export interface CaseMetric {
  id: string;
  label: string;
  value: number | Record<string, unknown> | null;
  display: string | null;
  reason?: string;
}
export interface CasePhase {
  start: string;
  end: string;
  hours?: number;
  metrics?: CaseMetric[];
}
export interface CaseHour {
  hour: string;
  close: number | null;
  oi_usd: number | null;
  funding_avg: number | null;
  delta_usd: number | null;
  volume_usd: number | null;
  liq_long: number | null;
  liq_short: number | null;
  context: Record<string, number | null>;
}
export interface CaseTag {
  tag: string;
  rule: string;
  metrics: string[];
}
export interface CaseDigest {
  symbol: string;
  fingerprint: string;
  tags_version: string;
  tags: CaseTag[];
  phases: Record<string, CasePhase>;
  context: Record<string, { symbol: string; phases: Record<string, { metrics?: CaseMetric[] }> }>;
  hourly: CaseHour[];
}
export interface PhaseWindow {
  pre: { start: string; end: string };
  rise: { start: string; end: string };
  fall: { start: string; end: string };
}
export interface CaseNarrative {
  summary: string;
  driver: string;
  driver_evidence: string[];
  phases: { pre: string; rise: string; fall: string };
  signals: { text: string; evidence: string[] }[];
  data_gaps: string[];
}
export interface CaseAnalysis {
  id: string;
  status: 'pending' | 'running' | 'completed' | 'failed';
  error_kind: string | null;
  error: string | null;
  model: string;
  prompt_version: string;
  created_at: string;
  duration_ms: number | null;
  driver: string | null;
  result: CaseNarrative | null;
  stale: boolean;
}
export interface CaseAnalysisView {
  fingerprint: string;
  configured: boolean;
  analysis: CaseAnalysis | null;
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
export function integerPercent(ratio: number | null) {
  if (ratio === null || !Number.isFinite(ratio)) return '—';
  const value = Math.round(Math.abs(ratio) * 100);
  if (ratio < 0) return `−${value}%`;
  if (ratio > 0) return `+${value}%`;
  return '0%';
}
const cstOffset = 8 * 60 * 60 * 1000;
export function cstMinute(value?: string | null) {
  if (!value) return '—';
  const ms = Date.parse(value);
  if (!Number.isFinite(ms)) return '—';
  const shifted = new Date(ms + cstOffset);
  const pad = (part: number) => String(part).padStart(2, '0');
  return `${pad(shifted.getUTCMonth() + 1)}-${pad(shifted.getUTCDate())} ${pad(shifted.getUTCHours())}:${pad(shifted.getUTCMinutes())}`;
}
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
  '/library/cases/new?' + new URLSearchParams(end ? { symbol, end } : { symbol });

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

export const driverLabels: Record<string, string> = {
  leverage: '杠杆推动',
  short_squeeze: '空头挤压',
  taker_buying: '主动买盘推动',
  market_beta: '跟随大盘',
  unclear: '无法判断',
};
const phaseNames: Record<string, string> = { pre: '起涨前', rise: '上涨', fall: '回落', launch: '启动' };
const shortLabels: Record<string, string> = {
  price: '价格', oi: '持仓量', funding_avg: '资金费', funding_max: '资金费最高', funding_min: '资金费最低',
  delta: '主动买卖差', vol_per_hour: '每小时成交额', vol_ratio: '相对起涨前成交', basis_avg: '基差', basis_min: '基差最低',
  obi_avg: '盘口失衡', liq_long: '爆仓多', liq_short: '爆仓空', ls_end: '散户多空比（人数）', top_ls_end: '大户多空比（人数）',
  excess_vs_btc: '相对 BTC', quality: '数据质量',
};

export function findMetric(digest: CaseDigest | undefined, id: string) {
  if (!digest) return undefined;
  for (const phase of Object.values(digest.phases)) {
    const hit = phase.metrics?.find(item => item.id === id);
    if (hit) return hit;
  }
  for (const ctx of Object.values(digest.context ?? {})) {
    for (const phase of Object.values(ctx.phases)) {
      const hit = phase.metrics?.find(item => item.id === id);
      if (hit) return hit;
    }
  }
  return undefined;
}

export function metricCaption(digest: CaseDigest | undefined, id: string) {
  const suffix = id.split('.').pop() ?? id;
  return `${shortLabels[suffix] ?? suffix} ${findMetric(digest, id)?.display ?? '—'}`;
}

export function evidenceText(digest: CaseDigest | undefined, id: string) {
  const parts = id.split('.');
  const phaseKey = parts.length >= 3 ? parts[1] : parts[0];
  const phase = phaseNames[phaseKey] ?? phaseKey;
  if (parts.length >= 3 && parts[2] === 'price') return `${phase} · ${parts[0].toUpperCase()} ${findMetric(digest, id)?.display ?? '—'}`;
  return `${phase} · ${metricCaption(digest, id)}`;
}

export function tagTitle(digest: CaseDigest, tag: CaseTag) {
  const used = tag.metrics.map(id => metricCaption(digest, id)).join('，');
  return used ? `${tag.rule}（${used}）` : tag.rule;
}

export function cumulativeDelta(values: (number | null)[]) {
  let sum: number | null = null;
  return values.map(value => {
    if (typeof value !== 'number' || !Number.isFinite(value)) return sum;
    sum = (sum ?? 0) + value;
    return sum;
  });
}

export function judgementText(item: { analysis_status?: string | null; driver?: string | null }) {
  const status = item.analysis_status;
  if (status === 'stale') return '已过期';
  if (status === 'pending' || status === 'running') return '生成中…';
  if (status === 'failed') return '失败';
  if (status === 'unknown') return '—';
  if (status === 'completed') return driverLabels[item.driver ?? ''] ?? '—';
  if (status === 'queued') return '排队中';
  return '—';
}

export function analysisMeta(row: { model: string; prompt_version: string; created_at: string; duration_ms?: number | null }, phone = false) {
  const when = utcText(row.created_at).slice(5);
  if (phone) return `${row.model} · ${row.prompt_version} · ${when}`;
  const spent = typeof row.duration_ms === 'number' && Number.isFinite(row.duration_ms)
    ? ` · 用时 ${Math.max(0, Math.round(row.duration_ms / 1000))} 秒` : '';
  return `${row.model} · 提示词 ${row.prompt_version} · 生成于 ${when}${spent}`;
}

export function phaseWindow(digest: CaseDigest): PhaseWindow {
  return {
    pre: { start: digest.phases.pre.start, end: digest.phases.pre.end },
    rise: { start: digest.phases.rise.start, end: digest.phases.rise.end },
    fall: { start: digest.phases.fall.start, end: digest.phases.fall.end },
  };
}
