import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import { LIVE_AUTO_ENDPOINT, LIVE_AUTO_QUERY_KEY } from '../components/LiveAutoCard';
import type {
  LiveAutoClosedTrade,
  LiveAutoPerformance,
  LiveAutoPosition,
  LiveAutoStatusResponse,
  PickDirection,
} from '../types';
import { beijing } from './deskData';

export const DEFAULT_MAX_POSITIONS = 5;
export const LIVE_AUTO_REFETCH_MS = 5_000;
export const PERF_SAMPLE_MIN = 30;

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

export function formatUsdtSigned(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  const sign = value > 0 ? '+' : value < 0 ? '−' : '';
  return `${sign}$${Math.abs(value).toFixed(2)}`;
}

export function resolveMaxPositions(live?: Pick<LiveAutoStatusResponse, 'max_positions'>): number {
  const n = live?.max_positions;
  return typeof n === 'number' && Number.isFinite(n) && n > 0
    ? Math.floor(n)
    : DEFAULT_MAX_POSITIONS;
}

export const useLiveAutoBotStatus = () =>
  useQuery<LiveAutoStatusResponse>({
    queryKey: LIVE_AUTO_QUERY_KEY,
    queryFn: async ({ signal }) =>
      (await authHttp.get<LiveAutoStatusResponse>(LIVE_AUTO_ENDPOINT, { signal })).data,
    refetchInterval: LIVE_AUTO_REFETCH_MS,
    refetchIntervalInBackground: false,
    retry: false,
  });

export function perfSignedTone(value: number | null | undefined): 'dn-up' | 'dn-down' | '' {
  if (value == null || !Number.isFinite(value) || Math.abs(value) < 0.005) return '';
  return value > 0 ? 'dn-up' : 'dn-down';
}

export function formatPerfUsdt(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  if (Math.abs(value) < 0.005) return '0.00 U';
  const sign = value > 0 ? '+' : '−';
  return `${sign}${Math.abs(value).toFixed(2)} U`;
}

export function formatPerfPct(ratio: number | null | undefined): string | null {
  if (ratio == null || !Number.isFinite(ratio)) return null;
  const pct = ratio * 100;
  if (Math.abs(pct) < 0.05) return '0.0%';
  const sign = pct > 0 ? '+' : '−';
  return `${sign}${Math.abs(pct).toFixed(1)}%`;
}

export function formatPerfWinRate(winRate: number | null | undefined): string {
  if (winRate == null || !Number.isFinite(winRate)) return '—';
  return `${Math.round(winRate * 100)}%`;
}

export function formatPerfMetaLine(perf: LiveAutoPerformance): string {
  const parts: string[] = [];
  if (perf.since) {
    const md = beijing(perf.since, true).slice(0, 5);
    if (md && md !== '—') parts.push(`自 ${md} 起`);
  }
  parts.push(`已平 ${perf.closed_count} 笔`);
  parts.push(`手续费+资金费 ${formatPerfUsdt(perf.fees_funding)}`);
  if (perf.closed_count < PERF_SAMPLE_MIN) {
    parts.push('样本少');
  }
  return parts.join(' · ');
}

export function formatPctPoints(value: number): string {
  return Number(value.toFixed(2)).toString();
}

/** Format an already-percentage-point number (e.g. +32.5 -> "+32.5%", -10.2 -> "−10.2%"). */
export function formatSignedPctPoints(
  value: number | null | undefined,
  digits = 1,
): string {
  if (value == null || !Number.isFinite(value)) return '—';
  const sign = value > 0 ? '+' : value < 0 ? '−' : '';
  return `${sign}${Math.abs(value).toFixed(digits)}%`;
}

export function disarmReasonLabel(
  reason: string | null | undefined,
  dailyLossPct?: number | null,
): string {
  if (!reason) return '';
  if (reason === 'daily_stop') {
    const pct = dailyLossPct != null ? formatPctPoints(dailyLossPct * 100) : '3';
    return `日亏 ${pct}%`;
  }
  const map: Record<string, string> = {
    key_invalid: '密钥校验失败',
    key_changed: '密钥已变更',
    exchange_errors: '连续下单失败',
    user_stop: '手动停止',
  };
  return map[reason] ?? reason;
}

export function formatLiveLeverageLabel(
  live: Pick<LiveAutoStatusResponse, 'auto_leverage' | 'long_leverage' | 'short_leverage'>,
): string {
  const fallback = live.auto_leverage && live.auto_leverage > 0 ? live.auto_leverage : 1;
  const longLev = live.long_leverage && live.long_leverage > 0 ? live.long_leverage : fallback;
  const shortLev = live.short_leverage && live.short_leverage > 0 ? live.short_leverage : fallback;
  return longLev === shortLev ? `${longLev}x` : `多 ${longLev}x · 空 ${shortLev}x`;
}

export function liveSubLabel(live: LiveAutoStatusResponse): string {
  const maxPos = resolveMaxPositions(live);
  const dailyStr = formatPctPoints((live.daily_loss_pct ?? 0.03) * 100);
  const levLabel = formatLiveLeverageLabel(live);
  const base = `实盘 · ${levLabel} · 每仓 = 总权益 ÷ ${maxPos} · 日亏 ${dailyStr}% 自停`;
  if (!live.armed && live.disarm_reason) {
    if (live.disarm_reason === 'user_stop') {
      return `${base} · 已手动停`;
    }
    return `已自动停：${disarmReasonLabel(live.disarm_reason, live.daily_loss_pct)} · ${base}`;
  }
  return base;
}

export interface NormalizedOrderPosition {
  id: number;
  symbol: string;
  side: PickDirection;
  status: string;
  entryTime: string | null;
  entryPx: number | null;
  currentPx: number | null;
  size: number | null;
  slPx: number | null;
  heldMinutes: number;
  pnlUsdt: number | null;
  returnPct: number | null;
}

export interface NormalizedClosedTrade {
  id: number;
  symbol: string;
  side: PickDirection;
  exitReason: string | null;
  exitSignal: string | null;
  exitSignalLabel: string | null;
  pnlUsdt: number | null;
  returnPct: number | null;
}

export function normalizeLivePosition(
  pos: LiveAutoPosition,
  nowMs: number,
): NormalizedOrderPosition {
  return {
    id: pos.id,
    symbol: pos.symbol,
    side: pos.side,
    status: pos.status,
    entryTime: pos.entry_time,
    entryPx: pos.entry_px,
    currentPx: pos.current_px,
    size: pos.size,
    slPx: pos.sl_px,
    heldMinutes: elapsedMinutesSince(pos.entry_time, nowMs),
    pnlUsdt: pos.pnl_usdt,
    returnPct: pos.return_pct,
  };
}

export function normalizeLiveClosed(tr: LiveAutoClosedTrade): NormalizedClosedTrade {
  return {
    id: tr.id,
    symbol: tr.symbol,
    side: tr.side,
    exitReason: tr.exit_reason,
    exitSignal: tr.exit_signal ?? null,
    exitSignalLabel: tr.exit_signal_label ?? null,
    pnlUsdt: tr.pnl_usdt,
    returnPct: tr.return_pct,
  };
}
