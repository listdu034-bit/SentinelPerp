import { useQuery } from '@tanstack/react-query';
import { request } from './m2';
import { compact, percent } from './format';

export const focusWindows = ['15m', '1h', '6h', '24h', '72h'] as const;
export type FocusWindow = typeof focusWindows[number];
export const minutes: Record<FocusWindow, number> = { '15m': 15, '1h': 60, '6h': 360, '24h': 1440, '72h': 4320 };
export interface CrossSectionRow {
  time: string; symbol: string; is_final: boolean;
  [key: string]: string | number | boolean | null | undefined;
}
export interface Metric {
  id: string; title: string; key: string; status: string;
  format: (value: number) => string; signed?: boolean; bar?: boolean;
  window: FocusWindow; count?: string; hidden?: boolean;
}
const usd = (v: number) => v === 0 ? '$0' : `$${compact(v)}`;
const signedUsd = (v: number) => v === 0 ? '$0' : `${v >= 0 ? '+' : '−'}$${compact(Math.abs(v))}`;
export function metrics(w: FocusWindow): Metric[] {
  const endpoint = (id: string, title: string, field: string, bar = false, hidden = false): Metric => ({
    id, title, key: `${field}_${w}`, status: `${field}_${w}_status`, format: percent, signed: true, bar, hidden, window: w,
  });
  const group = (id: string, title: string, field: string, kind: 'trade' | 'liq', signed = false, hidden = false): Metric => ({
    id, title, key: `${field}_${w}`, status: `${kind}_status_${w}`, count: `${kind}_valid_minutes_${w}`,
    window: w, format: signed ? signedUsd : usd, signed, hidden,
  });
  return [
    endpoint('price', '价格变化', 'price_change_pct', true),
    endpoint('oi', 'OI 变化', 'oi_change_pct', true),
    { id: 'acceleration', title: 'OI 加速度 24h', key: 'oi_acceleration_24h', status: 'oi_acceleration_24h_status', format: v => `${v >= 0 ? '+' : ''}${v.toFixed(2)} pp`, signed: true, window: '24h' },
    endpoint('bid', '买深度 10bps', 'bid_depth_10bps_change_pct', false, true),
    endpoint('ask', '卖深度 10bps', 'ask_depth_10bps_change_pct', false, true),
    group('volume', '成交额', 'volume_usd', 'trade'),
    group('delta', '净流入', 'delta_usd', 'trade', true),
    group('longLiq', '多头清算', 'long_liq_usd', 'liq', false, true),
    group('shortLiq', '空头清算', 'short_liq_usd', 'liq', false, true),
  ];
}
export function validValue(row: CrossSectionRow, metric: Metric): number | undefined {
  const value = row[metric.key];
  return row[metric.status] === 'VALID' && typeof value === 'number' && Number.isFinite(value) ? value : undefined;
}
export function cellState(row: CrossSectionRow, metric: Metric, options: { compact?: boolean } = {}) {
  if (!(metric.key in row) || row[metric.status] == null) return { text: '—', reason: '响应未提供该字段或状态', tone: 'muted' };
  const value = validValue(row, metric);
  if (value !== undefined) return { value, text: metric.format(value), tone: metric.signed && value !== 0 ? value > 0 ? 'up' : 'down' : '' };
  if (options.compact && row[metric.status] === 'INCOMPLETE') {
    const count = row[metric.count ?? ''];
    const fraction = (typeof count === 'number' ? count : '—') + '/' + minutes[metric.window];
    const representative = metric.id === 'volume' || metric.id === 'longLiq';
    return { text: representative ? fraction : '—',
      reason: '窗口内有效分钟 ' + fraction + '，不返回部分和',
      tone: representative ? 'warning' : 'muted' };
  }
  const endpoints = metric.id === 'acceleration' ? 'T、T−12h或T−24h端点' : `T或T−${metric.window}端点`;
  const count = row[metric.count ?? ''];
  const validMinutes = typeof count === 'number' ? count : '—';
  switch (row[metric.status]) {
    case 'INSUFFICIENT_HISTORY': return { text: '历史不足', reason: '7 天有效分钟不足 90%', tone: 'muted' };
    case 'NOT_COLLECTED': return { text: '未采集', reason: '参考币不采集成交', tone: 'muted' };
    case 'MISSING': return { text: '缺失', reason: '窗口内没有有效分钟，不返回窗口和', tone: 'muted' };
    case 'ENDPOINT_MISSING': return { text: '缺失', reason: `${endpoints}缺失`, tone: 'muted' };
    case 'INCOMPLETE': return { text: `不全 ${validMinutes}/${minutes[metric.window]}`, reason: `窗口内有效分钟 ${validMinutes}/${minutes[metric.window]}，不返回部分和`, tone: 'muted' };
    case 'ENDPOINT_STALE': return { text: '过期', reason: `${endpoints}来源已过期`, tone: 'warning' };
    case 'ENDPOINT_INVALID': return { text: '无效', reason: `${endpoints}来源状态或数值无效`, tone: 'warning' };
    case 'LOW_BASE': return { text: '基数小', reason: 'T−W 端点 10bps 深度低于 $1,000，百分比无意义', tone: 'warning' };
    case 'ZERO_BASE': return { text: '基期0', reason: metric.id === 'acceleration' ? 'OI端点非正，无法计算对数变化' : '基期端点为0，无法计算变化率', tone: 'warning' };
    default: return { text: '—', reason: '响应未提供可用的有限数值或已知状态', tone: 'muted' };
  }
}
export function compareRows(a: CrossSectionRow, b: CrossSectionRow, metric: Metric, order: 'ascend' | 'descend') {
  const av = validValue(a, metric), bv = validValue(b, metric);
  if (av === undefined && bv !== undefined) return 1;
  if (av !== undefined && bv === undefined) return -1;
  const difference = av !== undefined && bv !== undefined ? (av - bv) * (order === 'ascend' ? 1 : -1) : 0;
  return difference || a.symbol.localeCompare(b.symbol);
}
export function p95(rows: CrossSectionRow[], metric: Metric) {
  const values = rows.flatMap(row => { const v = validValue(row, metric); return v === undefined ? [] : [Math.abs(v)]; }).sort((a, b) => a - b);
  return values[Math.max(0, Math.ceil(values.length * .95) - 1)] ?? 0;
}
export const barWidth = (value: number, scale: number) => scale > 0 ? Math.min(1, Math.abs(value) / scale) : value === 0 ? 0 : 1;
export function summary(rows: CrossSectionRow[], w: FocusWindow) {
  const fields = metrics(w);
  const values = (id: string) => rows.flatMap(row => { const m = fields.find(m => m.id === id); const v = m && validValue(row, m); return v === undefined ? [] : [v]; });
  const prices = values('price').sort((a, b) => a - b), oi = values('oi');
  const middle = Math.floor(prices.length / 2);
  const total = (id: string) => { const v = values(id); return { count: v.length, value: v.length ? v.reduce((a, b) => a + b, 0) : undefined }; };
  return { up: prices.filter(v => v > 0).length, down: prices.filter(v => v < 0).length, priceCount: prices.length, median: prices.length ? prices.length % 2 ? prices[middle] : (prices[middle - 1] + prices[middle]) / 2 : undefined, oiUp: oi.filter(v => v > 0).length, oiCount: oi.length, volume: total('volume'), longLiq: total('longLiq'), shortLiq: total('shortLiq') };
}
export const minuteIso = (value: Date) => new Date(Math.floor(value.getTime() / 60000) * 60000).toISOString();
export function crossSectionOptions(time: string | undefined, w: FocusWindow) {
  return {
    queryKey: ['cross-section', time ?? 'latest', w],
    queryFn: ({ signal }: { signal: AbortSignal }) => request<CrossSectionRow[]>('get', '/features/cross-section', { windows: w === '24h' ? w : `${w},24h`, ...(time ? { time } : {}) }, signal),
    refetchInterval: time ? false as const : 60000,
    // React Query retains successful data during same-key background refetches.
    // Do not display a previous window/minute under a newly selected label.
  };
}
export const useCrossSection = (time: string | undefined, w: FocusWindow) => useQuery(crossSectionOptions(time, w));
