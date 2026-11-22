import { useQuery } from '@tanstack/react-query';
import { request } from '../m2';
import type { CrossSectionRow } from '../screener';

export type TradeStatus = 'VALID'|'ZERO'|'PARTIAL'|'MISSING'|'INVALID'|'UNKNOWN'|'NOT_COLLECTED';
export type MinuteRow = CrossSectionRow;
export const marketTier = (width: number) => width >= 1200 ? 'wide' : width >= 700 ? 'medium' : 'phone';
export const numeric = (row: MinuteRow | undefined, key: string): number | undefined => {
  const value = row?.[key];
  return typeof value === 'number' && Number.isFinite(value) ? value : undefined;
};
export const sourceState = (row: MinuteRow | undefined, key: string) => {
  const value = row?.[key];
  return typeof value === 'string' ? value : null;
};
export function newestFirst(rows: MinuteRow[]) {
  return rows.filter(row => Number.isFinite(Date.parse(row.time))).slice().sort((a,b) => Date.parse(b.time)-Date.parse(a.time));
}
export function newestFinal(rows: MinuteRow[], now = Date.now()) {
  return newestFirst(rows).find(row => row.is_final === true && Date.parse(row.time) > now-30*60000 && Date.parse(row.time) <= now);
}
export function resolveMarket(value: string) {
  const symbol = value.trim().toUpperCase();
  if (/^[A-Z0-9]+$/.test(symbol)) return symbol + '-USDT-SWAP';
  return /^[A-Z0-9]+-USDT-SWAP$/.test(symbol) ? symbol : undefined;
}
export function minuteOptions(symbol: string) {
  return {
    queryKey: ['market-feature',symbol],
    queryFn: ({signal}: {signal: AbortSignal}) => request<MinuteRow[]>('get','/features/'+encodeURIComponent(symbol),{limit:500},signal),
    enabled: /^[A-Z0-9]+-USDT-SWAP$/.test(symbol),
    refetchInterval: 60000,
    // Same-key background refetches retain rows; changing symbol never borrows
    // the previous contract's data.
  };
}
export const useMinuteRows = (symbol: string) => useQuery(minuteOptions(symbol));
