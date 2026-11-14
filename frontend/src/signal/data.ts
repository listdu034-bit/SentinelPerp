import { useQuery } from '@tanstack/react-query';
import { request } from '../m2';
import { barWidth, metrics, validValue, type CrossSectionRow } from '../screener';
import { percent, timestamp } from '../format';

export function histogram(values: number[]) {
  const valid = values.filter(Number.isFinite).sort((a, b) => a - b);
  const bins = Array.from({ length: 48 }, (_, i) => ({ center: -6 + (i + .5) * .25, count: 0 }));
  for (const value of valid) bins[Math.max(0, Math.min(47, Math.floor((value + 6) / .25)))].count++;
  const middle = Math.floor(valid.length / 2);
  const median = valid.length ? valid.length % 2 ? valid[middle] : valid[middle - 1] / 2 + valid[middle] / 2 : undefined;
  return { bins, count: valid.length, median, medianPosition: median === undefined ? undefined : Math.max(0, Math.min(1, (median + 6) / 12)) };
}
export function priceDistribution(rows: CrossSectionRow[], window: Parameters<typeof metrics>[0]) {
  const metric = metrics(window)[0];
  return histogram(rows.flatMap(row => { const value = validValue(row, metric); return value === undefined ? [] : [value]; }));
}
export const heatAlpha = (value: number, scale: number, phone = false) => value === 0 ? 0 : (phone ? .08 : .035) + (phone ? .22 : .20) * barWidth(value, scale);
export function heatColor(value: number | undefined, scale: number, phone = false) {
  if (value === undefined || !Number.isFinite(value) || value === 0) return undefined;
  return `rgba(${value > 0 ? '69,212,131' : '255,107,107'},${heatAlpha(value, scale, phone)})`;
}
export const localMinute = (value?: string) => timestamp(value).slice(0, 16);
export const inputMinute = (value: string) => localMinute(value).replace(' ', 'T');
export const medianLabel = (value?: number) => `中位 ${percent(value)}`;
export function rollingPointOptions(symbol?: string, time?: string) {
  return {
    queryKey: ['rolling-point', symbol, time],
    queryFn: ({ signal }: { signal: AbortSignal }) => request<CrossSectionRow[]>('get', `/features/${encodeURIComponent(symbol!)}/rolling`, { start: time, end: time }, signal),
    enabled: !!symbol && !!time,
    staleTime: Infinity,
    refetchInterval: false as const,
    refetchOnWindowFocus: false,
  };
}
export const useRollingPoint = (symbol?: string, time?: string) => useQuery(rollingPointOptions(symbol, time));
