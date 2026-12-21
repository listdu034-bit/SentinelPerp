import type { LivePhaseKey } from '../signal/phase';
import type { PipelineStatus } from '../signal/pipeline';
import type { LiveAutoPosition, LiveAutoStatusResponse } from '../types';

export type SqueezeKind = 'pump' | 'fall';
export type SqueezeType = 's1_slow' | 's2_rocket' | 's3_retail_long';
export type RiseType = 's1_slow' | 's2_rocket' | 's3_retail_long' | 's4_build';
export type TopType = 't1_blowoff' | 't2_post_short' | 't3_platform' | 't4_long_crowd';
export type StarColor =
  | 'lit'
  | 'top_signal'
  | 'squeeze'
  | 'squeeze_rocket'
  | 'squeeze_s3'
  | 'avoid'
  | 'squeeze_fall'
  | 'top_watch'
  | 'rally'
  | 'other';

export interface SqueezeMetrics {
  hours_up?: number | null;
  rise_pct?: number | null;
  oi_chg_pct?: number | null;
  pump_funding_bps?: number | null;
  min_hourly_funding_bps?: number | null;
  ls_start?: number | null;
  ls_min?: number | null;
  ls_now?: number | null;
  short_liq_usd?: number | null;
  long_liq_usd?: number | null;
  liq_dom?: boolean | null;
}

export interface TopMetrics {
  elapsed_h?: number | null;
  drawdown_pct?: number | null;
  vol_ratio?: number | null;
  short_liq_h_usd?: number | null;
  long_liq_h_usd?: number | null;
  is_climax?: boolean | null;
  oi_chg_from_h_pct?: number | null;
  fall_funding_bps?: number | null;
  fall_funding_minutes?: number | null;
  min_low_ratio?: number | null;
  ls_at_h?: number | null;
  funding_at_h_bps?: number | null;
  after_short_liq_usd?: number | null;
  after_long_liq_usd?: number | null;
}
export type FeedKind =
  | 'lit'
  | 'cleared'
  | 'top_watch'
  | 'squeeze_on'
  | 'squeeze_off'
  | 'fall_on'
  | 'fall_off'
  | 'rocket'
  | 'rocket_blocked'
  | 'liq_burst';
export type PhaseSegment = 'pre' | 'rise' | 'after_top';

export type DeskBotState = 'running' | 'paused' | 'disarmed';
export type DeskBotDirections = '多空' | '只做多' | '只做空';

export interface DeskHeaderData {
  venue?: 'okx' | 'binance';
  data_since?: string | null;
  history_hours?: number | null;
  trading_disabled_reason?: string | null;
  contracts: number;
  latest_final_minute: string | null;
  open_up_cycles: number;
  squeeze_count: number;
  fall_squeeze_count?: number;
  avoid_count?: number;
  lit_count: number;
  top_watch_24h_count: number;
  bot_enabled: boolean;
  bot_paused: boolean;
  bot_state?: DeskBotState;
  bot_directions?: DeskBotDirections | null;
  bot_disarm_reason?: string | null;
  pipeline?: Partial<PipelineStatus>;
}

export interface StarCoin {
  symbol: string;
  live_phase: LivePhaseKey;
  color_band: StarColor;
  vol_x: number | null;
  rank: number | null;
  price: number | null;
  change_24h: number | null;
  cycle_rise: number | null;
  drawdown_from_high?: number | null;
  high_source?: 'cycle' | 'low30' | null;
  oi_coins_multiple: number | null;
  ls: number | null;
  tp: number | null;
  funding: number | null;
  oi: number | null;
  oi_coins: number | null;
  squeeze_kind?: SqueezeKind | null;
  squeeze_type?: SqueezeType | null;
  squeeze_metrics?: SqueezeMetrics | null;
  rise_type?: RiseType | null;
  rise_metrics?: SqueezeMetrics | null;
  top_type?: TopType | null;
  top_metrics?: TopMetrics | null;
  squeeze_funding_bps: number | null;
  pump_funding_bps?: number | null;
  fall_funding_bps?: number | null;
  top_watch_at: string | null;
  is_lit: boolean;
  is_past_top?: boolean;
  hint_avoid?: boolean;
  has_open_cycle: boolean;
}

export interface FeedItem {
  id: string;
  time: string;
  symbol: string;
  kind: FeedKind;
  fact: string;
}

export interface HeatRow {
  symbol: string;
  cells: number[];
  total: number;
}

export interface TopWatchPaper {
  window_days: number;
  n: number;
  settled: number;
  win: number;
  lose: number;
  neither: number;
  mean_short_return_24h: number | null;
}

export interface RocketPaper {
  window_days: number;
  n: number;
  settled: number;
  blocked_n: number;
  mean_x1: number | null;
  mean_x2: number | null;
  mean_rand_x1: number | null;
  mean_rand_x2: number | null;
  win_share_x1: number | null;
}

export interface PaperResults {
  top_watch: TopWatchPaper;
  rocket: RocketPaper;
}

export interface DeskData {
  header: DeskHeaderData;
  generated_at?: string | null;
  market_minute_at?: string | null;
  slow_cached_at?: string | null;
  default_symbol: string | null;
  stars: StarCoin[];
  extra_coins?: Record<string, StarCoin>;
  feed: FeedItem[];
  heat_mode: 'squeeze' | 'top_liq';
  heat_end: string;
  heat: HeatRow[];
  paper: PaperResults;
}

export interface LiveCoinData {
  symbol: string;
  as_of: string;
  price: number | null;
  price_at: string | null;
  price_age_seconds: number | null;
  price_source: 'trade' | 'minute' | null;
  funding: number | null;
  funding_at: string | null;
  funding_age_seconds: number | null;
  ls: number | null;
  ls_at: string | null;
  ls_age_seconds: number | null;
  tp: number | null;
  tp_at: string | null;
  tp_age_seconds: number | null;
}

export const AVOID_EXCLUDED_SYMBOLS = new Set(['BTC-USDT-SWAP', 'ETH-USDT-SWAP']);
export const AVOID_MAX_FUNDING_RATE = -0.0010;
export const AVOID_MIN_RETAIL_LS = 1.2;

export function evaluateHintAvoid(
  symbol: string,
  isPastTop: boolean,
  funding: number | null,
  ls: number | null,
): boolean {
  if (AVOID_EXCLUDED_SYMBOLS.has(symbol) || !isPastTop) return false;
  if (funding == null || ls == null) return false;
  return funding <= AVOID_MAX_FUNDING_RATE && ls >= AVOID_MIN_RETAIL_LS;
}

export function mergeLiveCoin(
  selected: StarCoin | undefined,
  live: LiveCoinData | undefined,
): StarCoin | undefined {
  if (!selected || !live || live.symbol !== selected.symbol) return selected;
  const price = live.price ?? selected.price;
  const funding = live.funding ?? selected.funding;
  const ls = live.ls ?? selected.ls;
  const tp = live.tp ?? selected.tp;
  const hasLiveHintInputs = live.funding != null || live.ls != null;
  const hint_avoid = hasLiveHintInputs
    ? evaluateHintAvoid(selected.symbol, Boolean(selected.is_past_top && !selected.is_lit), funding, ls)
    : selected.hint_avoid;
  return { ...selected, price, funding, ls, tp, hint_avoid };
}

export const chartBars = ['1H', '4H', '1D'] as const;
export type Bar = typeof chartBars[number];

export interface Bucket {
  time: string;
  open: number | null;
  high: number | null;
  low: number | null;
  close: number | null;
  oi: number | null;
  oi_coins: number | null;
  funding: number | null;
}

export interface PhasePoint {
  hour: string;
  close: number;
  oi_coins: number;
  segment: PhaseSegment;
}

export interface PhasePortrait {
  cycle_id: number;
  status: 'open' | 'complete';
  start_at: string;
  trigger_at: string;
  top_at: string;
  points: PhasePoint[];
}

export interface ChartData {
  symbol: string;
  bar: Bar;
  buckets: Bucket[];
  watch_line: number | null;
  phase_portrait: PhasePortrait | null;
}

export const starColorHex: Record<StarColor, string> = {
  lit: '#FFB020',
  top_signal: '#FF6B4A',
  squeeze: '#FF3B6B',
  squeeze_rocket: '#FF4FD8',
  squeeze_s3: '#7C93AA',
  avoid: '#B794F6',
  squeeze_fall: '#FF8A3D',
  top_watch: '#FFD23F',
  rally: '#39FF88',
  other: '#2EE6D6',
};

export const starColorLabel: Record<StarColor, string> = {
  lit: '红灯亮',
  top_signal: '见顶形态(T1–T4)',
  squeeze: '逼空·慢(BICO型)',
  squeeze_rocket: '逼空·火箭',
  squeeze_s3: '负费率·散户偏多',
  avoid: '别碰',
  squeeze_fall: '空头拥挤',
  top_watch: '见顶观察',
  rally: '拉升中',
  other: '其他合约',
};

export function squeezeTypeLabel(type: SqueezeType | null | undefined): string {
  if (type === 's1_slow') return '逼空·慢(BICO型)';
  if (type === 's2_rocket') return '逼空·火箭';
  if (type === 's3_retail_long') return '负费率·散户偏多';
  return '逼空中';
}

export function riseTypeLabel(type: RiseType | null | undefined): string {
  if (type === 's1_slow') return '逼空·慢(BICO型)';
  if (type === 's2_rocket') return '逼空·火箭';
  if (type === 's3_retail_long') return '负费率·散户偏多';
  if (type === 's4_build') return '加仓拉升';
  return '普通上涨';
}

export function topTypeLabel(type: TopType | null | undefined): string {
  if (type === 't1_blowoff') return '爆空尖顶';
  if (type === 't2_post_short') return '空头拥挤·加仓';
  if (type === 't3_platform') return '高位平台(派发中)';
  if (type === 't4_long_crowd') return '多头拥挤见顶';
  return '见顶形态';
}

function fmtUsdShort(value: number): string {
  if (value >= 1_000_000) return `$${(value / 1_000_000).toFixed(2)}M`;
  if (value >= 1_000) return `$${(value / 1_000).toFixed(1)}k`;
  return `$${Math.round(value)}`;
}

export function squeezeMetricsTooltip(
  metrics: SqueezeMetrics | null | undefined,
  fundingBps: number | null | undefined,
): string {
  const parts: string[] = [];
  if (metrics?.hours_up != null) {
    parts.push(`用时 ${metrics.hours_up.toFixed(1).replace(/\.0$/, '')}h`);
  }
  if (metrics?.rise_pct != null) {
    const sign = metrics.rise_pct >= 0 ? '+' : '−';
    parts.push(`涨 ${sign}${Math.abs(metrics.rise_pct).toFixed(0)}%`);
  }
  if (metrics?.oi_chg_pct != null) {
    const sign = metrics.oi_chg_pct >= 0 ? '+' : '−';
    parts.push(`币持仓 ${sign}${Math.abs(metrics.oi_chg_pct).toFixed(0)}%`);
  }
  const fBps = metrics?.pump_funding_bps ?? fundingBps ?? null;
  if (fBps != null) {
    parts.push(`拉升资金费 ${bpsPercent(fBps, 2)}`);
  }
  if (metrics?.ls_min != null || metrics?.ls_now != null) {
    const minStr = metrics?.ls_min != null ? metrics.ls_min.toFixed(2) : '—';
    const nowStr = metrics?.ls_now != null ? metrics.ls_now.toFixed(2) : '—';
    parts.push(`散户最低 ${minStr} / 现 ${nowStr}`);
  }
  if (metrics?.short_liq_usd != null || metrics?.long_liq_usd != null) {
    const sStr = fmtUsdShort(metrics?.short_liq_usd ?? 0);
    const lStr = fmtUsdShort(metrics?.long_liq_usd ?? 0);
    parts.push(`爆空 ${sStr} / 爆多 ${lStr}`);
  }
  return parts.join(' · ');
}

export function squeezeChipMeta(
  type: SqueezeType | null | undefined,
  fundingBps: number | null | undefined,
  metrics?: SqueezeMetrics | null,
): { title: string; body: string; className: string; tooltip: string } {
  const tooltip = squeezeMetricsTooltip(metrics, fundingBps);
  if (type === 's1_slow') {
    return {
      title: '逼空·慢(BICO型)',
      body: `拉升期资金费平均 ${bpsPercent(fundingBps ?? null)}，散户偏空且持仓加仓，不要做空`,
      className: 'dn-squeeze-chip is-s1',
      tooltip,
    };
  }
  if (type === 's2_rocket') {
    const segs = ['爆空占优'];
    if (metrics?.rise_pct != null) {
      segs.push(`涨 +${Math.round(metrics.rise_pct)}%`);
    }
    if (metrics?.hours_up != null) {
      segs.push(`用时 ${metrics.hours_up.toFixed(1).replace(/\.0$/, '')}h`);
    }
    return {
      title: '逼空·火箭',
      body: segs.join(' · '),
      className: 'dn-squeeze-chip is-rocket',
      tooltip,
    };
  }
  if (type === 's3_retail_long') {
    return {
      title: '负费率·散户偏多',
      body: `拉升期资金费平均 ${bpsPercent(fundingBps ?? null)}，但散户持续偏多（非散户逼空对照），禁追空`,
      className: 'dn-squeeze-chip is-s3',
      tooltip,
    };
  }
  return {
    title: '逼空中 · 禁空',
    body: `拉升期资金费平均 ${bpsPercent(fundingBps ?? null)}，空头拥挤，不要做空`,
    className: 'dn-squeeze-chip',
    tooltip,
  };
}

export function topMetricsTooltip(
  type: TopType,
  metrics: TopMetrics | null | undefined,
  riseType?: RiseType | null,
  riseMetrics?: SqueezeMetrics | null,
): string {
  const parts: string[] = [];
  if (metrics?.elapsed_h != null) {
    parts.push(`距高点 ${metrics.elapsed_h.toFixed(1).replace(/\.0$/, '')}h`);
  }
  if (metrics?.drawdown_pct != null) {
    const sign = metrics.drawdown_pct > 0 ? '+' : metrics.drawdown_pct < 0 ? '−' : '';
    parts.push(`回撤 ${sign}${Math.abs(metrics.drawdown_pct).toFixed(1)}%`);
  }
  if (type === 't1_blowoff') {
    if (metrics?.vol_ratio != null) {
      parts.push(`高点量 ×${metrics.vol_ratio.toFixed(1)}`);
    }
    if (metrics?.short_liq_h_usd != null || metrics?.long_liq_h_usd != null) {
      parts.push(
        `高点爆空 ${fmtUsdShort(metrics?.short_liq_h_usd ?? 0)} / 爆多 ${fmtUsdShort(metrics?.long_liq_h_usd ?? 0)}`,
      );
    }
  } else if (type === 't2_post_short') {
    if (metrics?.fall_funding_bps != null) {
      parts.push(`高点后资金费 ${bpsPercent(metrics.fall_funding_bps, 2)}`);
    }
    if (metrics?.oi_chg_from_h_pct != null) {
      const sign = metrics.oi_chg_from_h_pct >= 0 ? '+' : '−';
      parts.push(`高点后币持仓 ${sign}${Math.abs(metrics.oi_chg_from_h_pct).toFixed(0)}%`);
    }
  } else if (type === 't3_platform') {
    if (metrics?.min_low_ratio != null) {
      parts.push(`平台最低 ${(metrics.min_low_ratio * 100).toFixed(1)}%H`);
    }
    if (metrics?.oi_chg_from_h_pct != null) {
      const sign = metrics.oi_chg_from_h_pct >= 0 ? '+' : '−';
      parts.push(`高点后币持仓 ${sign}${Math.abs(metrics.oi_chg_from_h_pct).toFixed(0)}%`);
    }
  } else if (type === 't4_long_crowd') {
    if (metrics?.ls_at_h != null) {
      parts.push(`高点散户 ${metrics.ls_at_h.toFixed(2)}`);
    }
    if (metrics?.funding_at_h_bps != null) {
      parts.push(`高点资金费 ${bpsPercent(metrics.funding_at_h_bps, 2)}`);
    }
    if (metrics?.after_long_liq_usd != null || metrics?.after_short_liq_usd != null) {
      parts.push(
        `高点后爆多 ${fmtUsdShort(metrics?.after_long_liq_usd ?? 0)} / 爆空 ${fmtUsdShort(metrics?.after_short_liq_usd ?? 0)}`,
      );
    }
  }
  if (riseType != null) {
    const oiSuffix = riseMetrics?.oi_chg_pct != null
      ? `（币持仓 ${riseMetrics.oi_chg_pct >= 0 ? '+' : '−'}${Math.abs(riseMetrics.oi_chg_pct).toFixed(0)}%）`
      : '';
    parts.push(`涨法：${riseTypeLabel(riseType)}${oiSuffix}`);
  }
  return parts.join(' · ');
}

export function topChipMeta(
  type: TopType,
  metrics?: TopMetrics | null,
  riseType?: RiseType | null,
  riseMetrics?: SqueezeMetrics | null,
): { title: string; body: string; className: string; tooltip: string } {
  const tooltip = topMetricsTooltip(type, metrics, riseType, riseMetrics);
  if (type === 't1_blowoff') {
    const segs: string[] = [];
    if (metrics?.vol_ratio != null) segs.push(`高点量 ×${metrics.vol_ratio.toFixed(1)}`);
    if (metrics?.drawdown_pct != null) segs.push(`已回撤 ${Math.abs(metrics.drawdown_pct).toFixed(0)}%`);
    segs.push('爆空冲顶回落，勿接飞刀');
    return {
      title: '爆空尖顶',
      body: segs.join(' · '),
      className: 'dn-top-chip is-t1',
      tooltip,
    };
  }
  if (type === 't2_post_short') {
    const segs: string[] = [];
    if (metrics?.fall_funding_bps != null) {
      segs.push(`高点后资金费 ${bpsPercent(metrics.fall_funding_bps, 2)}`);
    }
    if (metrics?.oi_chg_from_h_pct != null) {
      const sign = metrics.oi_chg_from_h_pct >= 0 ? '+' : '−';
      segs.push(`币持仓 ${sign}${Math.abs(metrics.oi_chg_from_h_pct).toFixed(0)}%`);
    }
    segs.push('顶后空头加仓，禁追空');
    return {
      title: '空头拥挤·加仓',
      body: segs.join(' · '),
      className: 'dn-top-chip is-t2',
      tooltip,
    };
  }
  if (type === 't3_platform') {
    const segs: string[] = [];
    if (metrics?.elapsed_h != null) segs.push(`高位横盘 ${Math.floor(metrics.elapsed_h)}h`);
    segs.push('低点守 90%H 且未见爆量，疑似派发');
    return {
      title: '高位平台(派发中)',
      body: segs.join(' · '),
      className: 'dn-top-chip is-t3',
      tooltip,
    };
  }
  const segs: string[] = [];
  if (metrics?.ls_at_h != null) segs.push(`高点散户 ${metrics.ls_at_h.toFixed(2)}`);
  segs.push('高点后爆多占优，谨防继续回落');
  return {
    title: '多头拥挤见顶',
    body: segs.join(' · '),
    className: 'dn-top-chip is-t4',
    tooltip,
  };
}

export function starTags(item: StarCoin): string[] {
  const tags: string[] = [];
  const squeezeKind = item.squeeze_kind ?? (item.squeeze_funding_bps != null ? 'pump' : null);
  if (item.is_lit) tags.push('红灯亮');
  if (item.top_type) {
    tags.push(topTypeLabel(item.top_type));
  } else if (squeezeKind === 'pump') {
    tags.push(squeezeTypeLabel(item.squeeze_type));
  }
  if (item.hint_avoid) tags.push('别碰');
  if (squeezeKind === 'fall' && item.top_type !== 't2_post_short') tags.push('空头拥挤');
  if (item.top_watch_at) tags.push('见顶观察');
  return tags.length > 0 ? tags : [starColorLabel[item.color_band]];
}

export const starRingRadius: Record<LivePhaseKey, number> = {
  range: 230,
  ended: 230,
  unknown: 230,
  decline: 190,
  launch: 145,
  rally: 100,
  pullback: 60,
};

export const starRings = [
  { r: 230, label: '横盘' },
  { r: 190, label: '下跌' },
  { r: 145, label: '起爆' },
  { r: 100, label: '拉升' },
  { r: 60, label: '回调' },
] as const;

export const feedKindMeta: Record<FeedKind, { label: string; color: string }> = {
  lit: { label: '红灯亮', color: '#FFB020' },
  cleared: { label: '红灯熄', color: '#6E8399' },
  top_watch: { label: '见顶观察', color: '#FFD23F' },
  squeeze_on: { label: '逼空中', color: '#FF3B6B' },
  squeeze_off: { label: '逼空解', color: '#6E8399' },
  fall_on: { label: '空头拥挤', color: '#FFB020' },
  fall_off: { label: '拥挤解', color: '#6E8399' },
  rocket: { label: '火箭回落', color: '#39FF88' },
  rocket_blocked: { label: '已拦截·逼空中', color: '#FF3B6B' },
  liq_burst: { label: '爆仓', color: '#2EE6D6' },
};

const bjFmt = new Intl.DateTimeFormat('en-US', {
  timeZone: 'Asia/Shanghai',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});
const utcTimeFmt = new Intl.DateTimeFormat('en-GB', {
  timeZone: 'UTC', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
});

function bjParts(date: Date) {
  const parts: Record<string, string> = {};
  for (const part of bjFmt.formatToParts(date)) {
    if (part.type !== 'literal') parts[part.type] = part.value;
  }
  return {
    dayKey: `${parts.year}-${parts.month}-${parts.day}`,
    md: `${parts.month}-${parts.day}`,
    hm: `${parts.hour}:${parts.minute}`,
  };
}

export const coin = (symbol: string) => symbol.replace(/-USDT-SWAP$/, '');

export const beijing = (time: string | null, withDay = false) => {
  if (time == null) return '—';
  const { md, hm } = bjParts(new Date(time));
  return withDay ? `${md} ${hm}` : hm;
};

export function feedTime(time: string, nowMs: number): string {
  const target = bjParts(new Date(time));
  const now = bjParts(new Date(nowMs));
  return target.dayKey === now.dayKey ? target.hm : target.md;
}

export const utcClock = (nowMs: number) => `${utcTimeFmt.format(new Date(nowMs))} UTC`;

export const beijingClock = (nowMs: number) => bjParts(new Date(nowMs)).hm;

export function lagSource(header: DeskHeaderData | undefined): string | null {
  return header?.pipeline?.latest_minute ?? header?.latest_final_minute ?? null;
}

export function lagClock(latestMinute: string | null, nowMs: number): string {
  if (latestMinute == null) return '—';
  const sec = Math.max(0, Math.floor((nowMs - Date.parse(latestMinute)) / 1000));
  const mins = Math.floor(sec / 60);
  const rem = sec % 60;
  return `${mins}:${String(rem).padStart(2, '0')}`;
}

export function lagTone(
  latestMinute: string | null,
  nowMs: number,
): '' | 'dn-counter-amber' | 'dn-counter-red' {
  if (latestMinute == null) return '';
  const sec = Math.max(0, Math.floor((nowMs - Date.parse(latestMinute)) / 1000));
  if (sec > 600) return 'dn-counter-red';
  if (sec > 300) return 'dn-counter-amber';
  return '';
}

export function formatAge(timestamp: string | null | undefined, nowMs: number): string | null {
  if (!timestamp) return null;
  const parsed = Date.parse(timestamp);
  if (Number.isNaN(parsed)) return null;
  const sec = Math.max(0, Math.floor((nowMs - parsed) / 1000));
  if (sec < 60) return `${sec} 秒前`;
  if (sec < 3600) return `${Math.floor(sec / 60)} 分钟前`;
  return `${Math.floor(sec / 3600)} 小时前`;
}

export const number = (value: number | null, digits = 2) =>
  value == null ? '—' : value.toFixed(digits);

export const price = (value: number | null) =>
  value == null ? '—' : value.toLocaleString('en-US', { useGrouping: false, maximumSignificantDigits: 6 });

export const signedPercent = (value: number | null, digits = 1) =>
  value == null
    ? '—'
    : `${value < 0 ? '−' : value > 0 ? '+' : ''}${Math.abs(value * 100).toFixed(digits)}%`;

export const fundingPercent = (value: number | null, digits = 3) =>
  value == null
    ? '—'
    : `${value < 0 ? '−' : value > 0 ? '+' : ''}${Math.abs(value * 100).toFixed(digits)}%`;

export const bpsPercent = (bps: number | null, digits = 2) =>
  bps == null
    ? '—'
    : `${bps < 0 ? '−' : bps > 0 ? '+' : ''}${Math.abs(bps / 100).toFixed(digits)}%`;

export const multiple = (value: number | null, digits = 2) =>
  value == null ? '—' : `×${value.toFixed(digits)}`;

export const compactCoins = (value: number | null) => {
  if (value == null) return '—';
  const abs = Math.abs(value);
  if (abs >= 1e9) return `${(value / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `${(value / 1e6).toFixed(2)}M`;
  if (abs >= 1e3) return `${(value / 1e3).toFixed(1)}k`;
  return value.toFixed(abs >= 100 ? 0 : 1);
};

export function heatCellColor(usd: number): string {
  if (usd <= 0) return '#0E1822';
  const alpha = Math.min(1, 0.25 + Math.log10(usd + 1) / 3.5);
  return `rgba(255,210,63,${alpha.toFixed(2)})`;
}

export function stableHash(input: string): number {
  let hash = 2166136261;
  for (let i = 0; i < input.length; i++) {
    hash = Math.imul(hash ^ input.charCodeAt(i), 16777619);
  }
  return hash >>> 0;
}

export interface StarLayoutPoint {
  coin: StarCoin;
  x: number;
  y: number;
  r: number;
  glow: number;
  color: string;
  opacity: number;
  tx: number;
  ty: number;
  showLabel: boolean;
}

const bandPriority: Record<StarColor, number> = {
  lit: 0,
  top_signal: 1,
  squeeze: 2,
  squeeze_rocket: 3,
  avoid: 4,
  squeeze_s3: 5,
  squeeze_fall: 6,
  top_watch: 7,
  rally: 8,
  other: 9,
};

export function layoutStars(stars: StarCoin[], selectedSymbol?: string): {
  dust: StarLayoutPoint[];
  active: StarLayoutPoint[];
} {
  const dust: StarLayoutPoint[] = [];
  const active: StarLayoutPoint[] = [];

  for (const item of stars) {
    const h1 = stableHash(item.symbol);
    const h2 = stableHash(`${item.symbol}#r`);
    const angle = (h1 / 2 ** 32) * Math.PI * 2;
    const jitter = ((h2 / 2 ** 32) * 2 - 1) * 12;
    const baseRadius = starRingRadius[item.live_phase] ?? 230;
    const radius = Math.max(24, Math.min(246, baseRadius + jitter));
    const x = 260 + Math.cos(angle) * radius;
    const y = 260 + Math.sin(angle) * radius;
    const color = starColorHex[item.color_band];
    const volFactor = item.vol_x != null && item.vol_x > 0 ? Math.log10(item.vol_x + 1) : 0.45;

    if (item.color_band === 'other') {
      const r = Math.min(2.4, Math.max(1.1, 1.1 + volFactor * 0.8));
      const opacity = item.live_phase === 'unknown' ? 0.14 : 0.28;
      dust.push({ coin: item, x, y, r, glow: 0, color, opacity, tx: x + 6, ty: y - 4, showLabel: false });
    } else {
      const r = Math.min(7.0, Math.max(3.5, 3.3 + volFactor * 2.1));
      active.push({
        coin: item, x, y, r, glow: r * 2.1, color, opacity: 1,
        tx: x + r + 4, ty: y - 4, showLabel: false,
      });
    }
  }

  active.sort((a, b) => {
    const pa = bandPriority[a.coin.color_band] - bandPriority[b.coin.color_band];
    if (pa !== 0) return pa;
    const va = (b.coin.vol_x ?? 0) - (a.coin.vol_x ?? 0);
    if (va !== 0) return va;
    return a.coin.symbol.localeCompare(b.coin.symbol);
  });

  // Label up to 16 coloured dots (prioritizing the selected coin if coloured).
  const candidates: StarLayoutPoint[] = [];
  if (selectedSymbol) {
    const chosen = active.find(pt => pt.coin.symbol === selectedSymbol);
    if (chosen) candidates.push(chosen);
  }
  for (const pt of active) {
    if (candidates.length >= 16) break;
    if (pt.coin.symbol !== selectedSymbol) candidates.push(pt);
  }

  // Place labels without overlaps: try preferred side, opposite side, and vertical nudges;
  // hide the label if no collision-free slot exists (pill row below still lists it).
  const placed: { x: number; y: number; w: number }[] = [];
  const overlaps = (x: number, y: number, w: number) => {
    if (x < 6 || x + w > 514 || y < 16 || y > 508) return true;
    // Avoid covering the center marker at (260, 260).
    if (x < 270 && x + w > 250 && y > 250 && y - 12 < 270) return true;
    // Avoid covering any coloured dot.
    for (const dot of active) {
      const nx = Math.max(x, Math.min(dot.x, x + w));
      const ny = Math.max(y - 10, Math.min(dot.y, y + 2));
      if (Math.hypot(dot.x - nx, dot.y - ny) < dot.r + 5) return true;
    }
    return placed.some(
      other => !(x + w + 5 <= other.x || other.x + other.w + 5 <= x || y + 13 <= other.y || other.y + 13 <= y),
    );
  };

  for (const pt of candidates) {
    const labelText = coin(pt.coin.symbol);
    const w = Math.max(24, labelText.length * 7.2 + 6);
    const rightX = pt.x + pt.r + 6;
    const leftX = pt.x - pt.r - 6 - w;
    const centerX = pt.x - w / 2;
    const primaryX = pt.x > 360 ? leftX : rightX;
    const altX = pt.x > 360 ? rightX : leftX;
    const offsets = [0, -13, 13, -26, 26];
    const tries: [number, number][] = [
      ...offsets.map((dy): [number, number] => [primaryX, pt.y + 3 + dy]),
      ...offsets.map((dy): [number, number] => [altX, pt.y + 3 + dy]),
      [centerX, pt.y - pt.r - 7],
      [centerX, pt.y + pt.r + 16],
    ];
    const found = tries.find(([cx, cy]) => !overlaps(cx, cy, w));
    if (found) {
      pt.tx = found[0];
      pt.ty = found[1];
      pt.showLabel = true;
      placed.push({ x: found[0], y: found[1], w });
    } else {
      pt.showLabel = false;
    }
  }

  return { dust, active };
}

export function resolveCoin(data: DeskData | undefined, selection: string | undefined): StarCoin | undefined {
  if (!data) return undefined;
  const find = (sym: string | null | undefined) => {
    if (!sym) return undefined;
    return data.stars.find(item => item.symbol === sym) ?? data.extra_coins?.[sym];
  };
  return find(selection) ?? find(data.default_symbol) ?? data.stars[0];
}

export interface TickerEntry {
  id: string;
  text: string;
  color: string;
}

export function buildTickerItems(feed: FeedItem[]): TickerEntry[] {
  return feed.slice(0, 12).map(item => {
    const meta = feedKindMeta[item.kind];
    return {
      id: item.id,
      text: `${coin(item.symbol)} ${meta.label} · ${item.fact}`,
      color: meta.color,
    };
  });
}

const BOT_DISARM_REASON_LABELS: Record<string, string> = {
  daily_stop: '日亏停机',
  exchange_errors: '交易所连续报错',
  key_invalid: '密钥失效',
};

export interface BotChipDisplay {
  label: string;
  tone: DeskBotState;
  active: boolean;
}

const LIVE_DATA_CUTOFF_MS = Date.parse('2026-12-21T00:00:00Z');

export function formatFreshStartNotice(
  header: DeskHeaderData | undefined,
  nowMs: number,
): string | null {
  if (!header) return null;
  if (header.venue !== 'binance' && !header.data_since) return null;
  const since = header.data_since ?? '2026-12-21T08:42:00Z';
  const mdMatch = /^(\d{4})-(\d{2})-(\d{2})/.exec(since);
  const md = mdMatch ? `${mdMatch[2]}-${mdMatch[3]}` : '12-21';
  const parsedSince = Date.parse(since);
  if (Number.isFinite(parsedSince) && parsedSince < LIVE_DATA_CUTOFF_MS) {
    return `数据自 ${md} 起 · 12-21 前无爆仓和盘口数据`;
  }
  const hours =
    typeof header.history_hours === 'number' && Number.isFinite(header.history_hours)
      ? Math.max(0, header.history_hours)
      : Number.isFinite(parsedSince)
        ? Math.max(0, (nowMs - parsedSince) / 3_600_000)
        : null;
  if (hours == null) return `数据自 ${md} 起重新积累`;
  if (hours < 1) return `数据自 ${md} 起重新积累 · < 1 小时`;
  const formatted = hours >= 24 ? `${Math.round(hours)}` : `${Number(hours.toFixed(1))}`;
  return `数据自 ${md} 起重新积累 · ${formatted} 小时`;
}

export const FRESH_START_SHORT_HOURS = 24;
export const FRESH_START_PHASE_HOURS = 600;
export const FRESH_START_FULL_HOURS = 720;

export function isFreshStartAccumulating(
  header: DeskHeaderData | undefined,
  thresholdHours: number = FRESH_START_FULL_HOURS,
): boolean {
  if (!header) return false;
  if (header.venue !== 'binance' && !header.data_since) return false;
  return (
    typeof header.history_hours === 'number'
    && Number.isFinite(header.history_hours)
    && header.history_hours < thresholdHours
  );
}

export function isDeskTradingDisabled(live?: LiveAutoStatusResponse): boolean {
  return Boolean(live?.trading_disabled || live?.venue === 'binance');
}

export function deskLivePositions(live?: LiveAutoStatusResponse): LiveAutoPosition[] {
  if (!live || isDeskTradingDisabled(live)) return [];
  return live.positions ?? [];
}

export function deskLiveState(
  live: LiveAutoStatusResponse | undefined,
): LiveAutoStatusResponse | undefined {
  if (!live || !isDeskTradingDisabled(live)) return live;
  return {
    ...live,
    open_count: 0,
    today_realized: 0,
    unrealized_pnl: null,
    performance: undefined,
    positions: [],
    closed_trades: [],
  };
}

export function botChipState(header: DeskHeaderData | undefined): BotChipDisplay {
  if (!header) return { label: '自动交易 —', tone: 'paused', active: false };
  if (header.trading_disabled_reason?.trim()) {
    return { label: '交易已停用', tone: 'paused', active: false };
  }
  const state: DeskBotState =
    header.bot_state ??
    (header.bot_paused ? 'paused' : header.bot_enabled ? 'running' : 'paused');
  if (state === 'running') {
    const dir = header.bot_directions;
    return {
      label: dir ? `自动交易 运行中 · ${dir}` : '自动交易 运行中',
      tone: 'running',
      active: true,
    };
  }
  if (state === 'disarmed') {
    const raw = header.bot_disarm_reason?.trim() ?? '';
    const reason = raw ? (BOT_DISARM_REASON_LABELS[raw] ?? raw) : '异常';
    return { label: `自动停止 · ${reason}`, tone: 'disarmed', active: false };
  }
  return { label: '自动交易 已暂停', tone: 'paused', active: false };
}
