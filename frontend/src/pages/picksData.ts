import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import type {
  CoinPick,
  PickHistoryDays,
  PicksCurrentResponse,
  PicksHistoryResponse,
  PicksSummary,
} from '../types';

export const usePicksCurrent = () =>
  useQuery({
    queryKey: ['picks', 'current'],
    queryFn: async ({ signal }) =>
      (await authHttp.get<PicksCurrentResponse>('/api/picks/current', { signal })).data,
    refetchInterval: 30_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

export const usePicksHistory = (days: PickHistoryDays) =>
  useQuery({
    queryKey: ['picks', 'history', days],
    queryFn: async ({ signal }) =>
      (
        await authHttp.get<PicksHistoryResponse>('/api/picks/history', {
          signal,
          params: { days },
        })
      ).data,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

export const PICK_DAYS_OPTIONS: readonly PickHistoryDays[] = [7, 14, 30];

export const PICKS_NOTE =
  '收益为毛收益（不含手续费和资金费）；入场价 = 选出后下一分钟的最终收盘价。';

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

export function firstTouchInfo(
  pick: Pick<CoinPick, 'censored' | 'first_touch'>,
): { label: string; className: string } {
  if (pick.censored) return { label: '数据不足', className: 'pk-censored' };
  switch (pick.first_touch) {
    case 'tp10':
      return { label: 'tp10', className: 'dn-up' };
    case 'sl5':
      return { label: 'sl5', className: 'dn-down' };
    case 'both':
      return { label: 'both', className: 'dn-amber' };
    case 'none':
      return { label: 'none', className: 'dn-muted' };
    default:
      return { label: '—', className: 'dn-muted' };
  }
}

export function pickAiText(
  pick: Pick<CoinPick, 'ai_reason' | 'ai_status'>,
): { text: string; muted: boolean } {
  if (pick.ai_reason) return { text: pick.ai_reason, muted: false };
  if (pick.ai_status === 'pending') return { text: '生成中…', muted: true };
  return { text: '—', muted: true };
}

export const EMPTY_SUMMARY: PicksSummary = {
  n: 0,
  n_24h: 0,
  hit_rate_24h: null,
  avg_ret_24h: null,
  avg_excess_24h: null,
  tp10: 0,
  sl5: 0,
  both: 0,
  none: 0,
  censored: 0,
};
