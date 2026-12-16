import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import type {
  JevBotStatusResponse,
  JevEmptyReason,
  PickSlotItem,
  PickSlotsResponse,
} from '../types';

export const PICK_SLOTS_QUERY_KEY = ['picks', 'slots'] as const;
export const JEV_BOT_QUERY_KEY = ['exchanges', 'okx', 'bot', 'jev'] as const;

export const usePickSlots = () =>
  useQuery({
    queryKey: PICK_SLOTS_QUERY_KEY,
    queryFn: async ({ signal }) =>
      (await authHttp.get<PickSlotsResponse>('/api/picks/slots', { signal })).data,
    refetchInterval: 15_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

export const useJevBotStatus = () =>
  useQuery({
    queryKey: JEV_BOT_QUERY_KEY,
    queryFn: async ({ signal }) =>
      (
        await authHttp.get<JevBotStatusResponse>('/api/exchanges/okx/bot/jev', {
          signal,
          params: { env: 'demo' },
        })
      ).data,
    refetchInterval: 15_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

export function padToEightSlots(
  slots: PickSlotItem[] | undefined,
  maxSlots = 8,
): (PickSlotItem | null)[] {
  const byIndex = new Map<number, PickSlotItem>();
  for (const item of slots ?? []) {
    byIndex.set(item.slot_index, item);
  }
  const out: (PickSlotItem | null)[] = [];
  for (let i = 1; i <= maxSlots; i += 1) {
    out.push(byIndex.get(i) ?? null);
  }
  return out;
}

export function formatHeldMinutes(minutes: number): string {
  if (!Number.isFinite(minutes) || minutes < 1) return '<1m';
  if (minutes < 60) return `${Math.floor(minutes)}m`;
  const h = Math.floor(minutes / 60);
  const m = Math.floor(minutes % 60);
  return m > 0 ? `${h}h${m}m` : `${h}h`;
}

export function formatProbPct(prob: number | null | undefined): string {
  if (prob == null || !Number.isFinite(prob)) return '—';
  return `${(prob * 100).toFixed(0)}%`;
}

export function jevEmptyStateLabel(reason: JevEmptyReason): string {
  if (reason === 'no_jev_key') return '空仓观望 · Jev 未接入';
  if (reason === 'bot_disabled') return '空仓观望 · 自动下单关闭';
  return '空仓观望 · 未达标';
}

export function formatUsdtSigned(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  const sign = value > 0 ? '+' : value < 0 ? '−' : '';
  return `${sign}$${Math.abs(value).toFixed(2)}`;
}
