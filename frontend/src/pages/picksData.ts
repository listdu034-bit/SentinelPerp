import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import type {
  CaseSignalsSummaryResponse,
  PaperShortSummaryResponse,
} from '../types';

export const usePaperShortSummary = () =>
  useQuery({
    queryKey: ['picks', 'paper-short'],
    queryFn: async ({ signal }) =>
      (await authHttp.get<PaperShortSummaryResponse>('/api/picks/paper-short', { signal })).data,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

export const useCaseSignalsSummary = () =>
  useQuery({
    queryKey: ['picks', 'case-signals'],
    queryFn: async ({ signal }) =>
      (await authHttp.get<CaseSignalsSummaryResponse>('/api/picks/case-signals', { signal })).data,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

export function formatUtcShort(iso: string | null | undefined): string {
  if (!iso) return '—';
  const ms = Date.parse(iso);
  if (Number.isNaN(ms)) return '—';
  const d = new Date(ms);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}`;
}

export function retTone(value: number | null | undefined): string {
  if (value == null) return 'dn-muted';
  if (value > 0) return 'dn-up';
  if (value < 0) return 'dn-down';
  return '';
}

export function hitRatePercent(value: number | null | undefined): string {
  if (value == null) return '—';
  return `${(value * 100).toFixed(1)}%`;
}
