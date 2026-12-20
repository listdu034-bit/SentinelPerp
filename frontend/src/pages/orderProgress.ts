import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import { LIVE_AUTO_ENDPOINT, LIVE_AUTO_QUERY_KEY } from '../components/LiveAutoCard';
import type {
  LiveAutoClosedTrade,
  LiveAutoPerformance,
  LiveAutoPosition,
  LiveAutoStatusResponse,
  PickDirection,
  PickSlotItem,
} from '../types';
import type { OpenCycle, OpenCyclesResponse } from '../signal/directionalCycles';
import { libraryGet } from '../signal/library';
import { beijing, price, riseTypeLabel, signedPercent } from './deskData';
import { elapsedMinutesSince, formatHeldMinutes } from './slotsData';

const HOLD_LIMIT_MINUTES = 48 * 60;
export const DEFAULT_MAX_POSITIONS = 5;
export const LIVE_AUTO_REFETCH_MS = 5_000;
export const PERF_SAMPLE_MIN = 30;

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

export const useOpenCyclesForPositions = (enabled: boolean) =>
  useQuery<OpenCyclesResponse>({
    queryKey: ['library', 'cycles', 'open', 'v1', ''],
    queryFn: ({ signal }) => libraryGet<OpenCyclesResponse>('/cycles/open', signal),
    enabled,
    refetchInterval: enabled ? 60_000 : false,
    refetchIntervalInBackground: false,
    retry: false,
  });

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
  exitStatus: 'none' | 'warning' | 'triggered';
  exitSignal: string | null;
  exitSignalLabel: string | null;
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
    exitStatus: pos.exit_status ?? 'none',
    exitSignal: pos.exit_signal ?? null,
    exitSignalLabel: pos.exit_signal_label ?? null,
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

const RISE_CODE_LABELS: Record<string, string> = {
  s1_slow: 'S1 慢逼空',
  s2_rocket: 'S2 火箭逼空',
  s3_retail_long: 'S3 负费率·散户偏多',
  s3_short_crowd: 'S3 散户逼空',
  s4_build: 'S4 加仓拉升',
};

export function ruleStageLabel(
  riseType: string | null | undefined,
  poolSlot?: PickSlotItem,
): string {
  if (poolSlot?.rule_tags?.length) {
    return poolSlot.rule_tags[0].split('·')[0];
  }
  if (!riseType) return riseTypeLabel(null);
  if (Object.hasOwn(RISE_CODE_LABELS, riseType)) {
    return RISE_CODE_LABELS[riseType];
  }
  return riseTypeLabel(null);
}

export interface ProgressStop {
  key: string;
  badge: string;
  title: string;
  detail: string;
  detailSub?: string;
  state: 'passed' | 'current' | 'future';
  isExitEnd?: boolean;
}

export interface PositionProgressModel {
  side: PickDirection;
  stops: ProgressStop[];
  activeIndex: number;
  ariaLabel: string;
  heldText: string;
  heldRatio: number;
  slLine: string;
  noCycleNote?: string;
}

function formatSlDistance(
  currentPx: number | null,
  slPx: number | null,
): string {
  if (
    currentPx == null
    || slPx == null
    || !Number.isFinite(currentPx)
    || !Number.isFinite(slPx)
    || currentPx <= 0
  ) {
    return '—';
  }
  return formatSignedPctPoints(((slPx - currentPx) / currentPx) * 100);
}

export function buildPositionProgress(
  pos: NormalizedOrderPosition,
  cycle: OpenCycle | undefined,
  poolSlot?: PickSlotItem,
): PositionProgressModel {
  const heldMinutes = Math.max(0, pos.heldMinutes);
  const heldRatio = Math.min(1, heldMinutes / HOLD_LIMIT_MINUTES);
  const heldText = `持仓 ${formatHeldMinutes(heldMinutes)}/48h`;
  const effectiveCurrentPx = pos.currentPx ?? cycle?.current_price ?? null;
  const slDist = formatSlDistance(effectiveCurrentPx, pos.slPx);
  const slLine = pos.side === 'long'
    ? `止损 −10%：${price(pos.slPx)} (${slDist})`
    : `止损：${price(pos.slPx)} (${slDist})`;

  // Stop ④ lights STRICTLY on pos.exitStatus === 'triggered' (never cycle.exit_signal).
  const isTriggered = pos.exitStatus === 'triggered';
  const trigLabel = pos.exitSignalLabel || pos.exitSignal || (pos.side === 'long' ? '见顶' : '止损');

  if (pos.side === 'short') {
    const nearStop = !isTriggered
      && effectiveCurrentPx != null
      && pos.slPx != null
      && pos.slPx > 0
      && effectiveCurrentPx >= pos.slPx * 0.95;
    const activeIndex = isTriggered ? 3 : nearStop ? 2 : 1;
    const moveRatio =
      effectiveCurrentPx != null && pos.entryPx != null && pos.entryPx > 0
        ? (effectiveCurrentPx - pos.entryPx) / pos.entryPx
        : null;
    const moveText = moveRatio != null ? signedPercent(moveRatio) : '—';
    const stopDetail = isTriggered
      ? `触发：${trigLabel} · 平仓中`
      : '止损 / 48h';
    const rawStops: Omit<ProgressStop, 'state'>[] = [
      { key: 'entry', badge: '①', title: '进场', detail: 'T4 多头拥挤见顶' },
      { key: 'move', badge: '②', title: '下跌中', detail: `较入场 ${moveText}` },
      {
        key: 'warn',
        badge: '③',
        title: '接近止损',
        detail: nearStop ? `距止损 ${slDist}` : '距止损 ≤5%',
      },
      { key: 'exit', badge: '④', title: '离场', detail: stopDetail, isExitEnd: true },
    ];
    const stops: ProgressStop[] = rawStops.map((s, idx) => ({
      ...s,
      state: idx < activeIndex ? 'passed' : idx === activeIndex ? 'current' : 'future',
    }));
    const cur = stops[activeIndex];
    return {
      side: 'short',
      stops,
      activeIndex,
      ariaLabel: `阶段：${cur.title}（${cur.detail}），离场条件：止损或48h`,
      heldText,
      heldRatio,
      slLine,
    };
  }

  // LONG track
  const entryRule = ruleStageLabel(cycle?.rise_type, poolSlot);
  const exitDetail = isTriggered
    ? `触发：${trigLabel} · 平仓中`
    : '见顶信号 → 卖出';

  if (!cycle) {
    const activeIndex = isTriggered ? 1 : 0;
    const stops: ProgressStop[] = [
      {
        key: 'entry',
        badge: '①',
        title: '进场',
        detail: poolSlot?.rule_tags?.[0] ? entryRule : '做多进场',
        state: activeIndex === 0 ? 'current' : 'passed',
      },
      {
        key: 'exit',
        badge: '④',
        title: '见顶离场',
        detail: exitDetail,
        state: activeIndex === 1 ? 'current' : 'future',
        isExitEnd: true,
      },
    ];
    return {
      side: 'long',
      stops,
      activeIndex,
      ariaLabel: `阶段：${stops[activeIndex].title}（无进行中周期数据），离场条件：见顶信号`,
      heldText,
      heldRatio,
      slLine,
      noCycleNote: '无进行中周期数据',
    };
  }

  const drawdownWarn =
    cycle.drawdown_from_high_pct != null && cycle.drawdown_from_high_pct <= -10;
  const isWarning =
    !isTriggered
    && (pos.exitStatus === 'warning' || Boolean(cycle.t3_platform_warning) || drawdownWarn);
  const activeIndex = isTriggered ? 3 : isWarning ? 2 : 1;

  const currentRiseLabel = ruleStageLabel(cycle.rise_type);
  const riseGainSub =
    cycle.rise_now_pct != null
      ? `周期 ${formatSignedPctPoints(cycle.rise_now_pct)}`
      : undefined;

  let warnDetail = '见顶预警';
  if (pos.exitStatus === 'warning' && (pos.exitSignalLabel || pos.exitSignal)) {
    warnDetail = `警告：${pos.exitSignalLabel || pos.exitSignal}`;
  } else if (cycle.t3_platform_warning) {
    warnDetail = 'T3 平台';
  } else if (drawdownWarn) {
    warnDetail = `距高点 ${formatSignedPctPoints(cycle.drawdown_from_high_pct)}`;
  }

  const rawStops: Omit<ProgressStop, 'state'>[] = [
    { key: 'entry', badge: '①', title: '进场', detail: entryRule },
    { key: 'rise', badge: '②', title: '上涨中', detail: currentRiseLabel, detailSub: riseGainSub },
    { key: 'warn', badge: '③', title: '见顶预警', detail: warnDetail },
    { key: 'exit', badge: '④', title: '见顶离场', detail: exitDetail, isExitEnd: true },
  ];
  const stops: ProgressStop[] = rawStops.map((s, idx) => ({
    ...s,
    state: idx < activeIndex ? 'passed' : idx === activeIndex ? 'current' : 'future',
  }));
  const cur = stops[activeIndex];
  const curDetail = cur.detailSub ? `${cur.detail}，${cur.detailSub}` : cur.detail;
  return {
    side: 'long',
    stops,
    activeIndex,
    ariaLabel: `阶段：${cur.title}（${curDetail}），离场条件：见顶信号`,
    heldText,
    heldRatio,
    slLine,
  };
}
