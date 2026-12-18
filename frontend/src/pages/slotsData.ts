import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import type {
  JevBotStatusResponse,
  JevEmptyReason,
  PickSlotItem,
  PickSlotSource,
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

export const DEFAULT_JEV_POOL_CAP = 12;

export function isCandidateJevVisible(
  slot: PickSlotItem,
  index: number,
  cap = DEFAULT_JEV_POOL_CAP,
): boolean {
  if (slot.not_listed) return false;
  if (typeof slot.jev_visible === 'boolean') return slot.jev_visible;
  return index < cap;
}

export function elapsedMinutesSince(
  iso: string | null | undefined,
  nowMs: number,
): number {
  if (!iso) return 0;
  const ms = Date.parse(iso);
  if (Number.isNaN(ms)) return 0;
  return Math.max(0, (nowMs - ms) / 60_000);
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

function formatVolUsd(value: number): string {
  if (value >= 1_000_000) return `$${(value / 1_000_000).toFixed(1)}M`;
  if (value >= 1_000) return `$${(value / 1_000).toFixed(0)}k`;
  return `$${Math.round(value)}`;
}

export function slotSourceKey(source?: PickSlotSource | null): PickSlotSource {
  if (source === 'case' || source === 'both') return source;
  return 'feature';
}

export function slotSourceLabel(source?: PickSlotSource | null): string {
  if (source === 'case') return '案例';
  if (source === 'both') return '双确认';
  return '特征';
}

export function slotCaseChip(
  slot: PickSlotItem,
): { label: string; tone: string } | null {
  if (slot.direction === 'short' && slot.case_disagree) {
    return { label: '案例分歧', tone: 'is-case-disagree' };
  }
  if (slot.direction === 'long' && slot.case_hint === 'support') {
    return { label: '案例支持', tone: 'is-case-support' };
  }
  if (slot.direction === 'long' && slot.case_hint === 'unsupport') {
    return { label: '案例不支持', tone: 'is-case-unsupport' };
  }
  return null;
}

export function slotTooltip(slot: PickSlotItem): string {
  const parts: string[] = [`来源 ${slotSourceLabel(slot.source)}`];
  if (slot.not_listed) {
    parts.push(
      slot.not_listed === 'live' ? '实盘账户无此合约' : '模拟盘账户无此合约',
    );
  }
  const caseChip = slotCaseChip(slot);
  if (caseChip) {
    parts.push(caseChip.label);
  }
  if (slot.ref_high != null && Number.isFinite(slot.ref_high) && slot.ref_high > 0) {
    parts.push(`参考高点 ${slot.ref_high}`);
  }
  if (slot.stop_price != null && Number.isFinite(slot.stop_price) && slot.stop_price > 0) {
    parts.push(`止损 ${slot.stop_price}`);
  }
  if (slot.rise_pct != null && Number.isFinite(slot.rise_pct)) {
    const r = slot.rise_pct;
    const sign = r > 0 ? '+' : r < 0 ? '−' : '';
    parts.push(`已涨 ${sign}${Math.abs(r).toFixed(1)}%`);
  }
  if (slot.funding_bps != null && Number.isFinite(slot.funding_bps)) {
    const bps = slot.funding_bps;
    const sign = bps < 0 ? '−' : bps > 0 ? '+' : '';
    parts.push(`资金费 ${sign}${Math.abs(bps / 100).toFixed(2)}%`);
  }
  if (slot.oi_chg_pct != null && Number.isFinite(slot.oi_chg_pct)) {
    const oi = slot.oi_chg_pct;
    const sign = oi > 0 ? '+' : oi < 0 ? '−' : '';
    parts.push(`币持仓 ${sign}${Math.abs(oi).toFixed(0)}%`);
  }
  if (slot.ls != null && Number.isFinite(slot.ls)) {
    parts.push(`散户多空比 ${slot.ls.toFixed(2)}`);
  }
  if (slot.tp != null && Number.isFinite(slot.tp)) {
    parts.push(`大户持仓比 ${slot.tp.toFixed(2)}`);
  }
  if (slot.vol_24h_usd != null && Number.isFinite(slot.vol_24h_usd) && slot.vol_24h_usd > 0) {
    parts.push(`24h 成交 ${formatVolUsd(slot.vol_24h_usd)}`);
  }
  return parts.join(' · ');
}
