import type { PipelineStatus } from '../signal/pipeline';
import type { LiveAutoPosition, LiveAutoStatusResponse } from '../types';

export type DeskBotState = 'running' | 'paused' | 'disarmed';
export type DeskBotDirections = '多空' | '只做多' | '只做空';

export interface DeskHeaderData {
  venue?: 'okx' | 'binance';
  data_since?: string | null;
  history_hours?: number | null;
  trading_disabled_reason?: string | null;
  breadth_up?: number;
  breadth_down?: number;
  breadth_median_24h?: number | null;
  btc_change_24h?: number | null;
  contracts: number;
  latest_final_minute: string | null;
  bot_enabled: boolean;
  bot_paused: boolean;
  bot_state?: DeskBotState;
  bot_directions?: DeskBotDirections | null;
  bot_disarm_reason?: string | null;
  pipeline?: Partial<PipelineStatus>;
}

export interface StarCoin {
  symbol: string;
  vol_x: number | null;
  price: number | null;
  change_24h: number | null;
  ls: number | null;
  tp: number | null;
  ta?: number | null;
  funding: number | null;
  oi: number | null;
  oi_coins: number | null;
  tags?: string[];
}

export interface HeatRow {
  symbol: string;
  cells: number[];
  total: number;
}

export interface DeskData {
  header: DeskHeaderData;
  generated_at?: string | null;
  market_minute_at?: string | null;
  slow_cached_at?: string | null;
  stale?: boolean;
  default_symbol: string | null;
  stars: StarCoin[];
  extra_coins?: Record<string, StarCoin>;
  heat_mode: 'top_liq';
  heat_end: string;
  heat: HeatRow[];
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
  ta?: number | null;
  ta_at?: string | null;
  ta_age_seconds?: number | null;
}

export function mergeLiveCoin(
  selected: StarCoin | undefined,
  live: LiveCoinData | undefined,
): StarCoin | undefined {
  if (!selected || !live || live.symbol !== selected.symbol) return selected;
  const nextPrice = live.price ?? selected.price;
  const funding = live.funding ?? selected.funding;
  const ls = live.ls ?? selected.ls;
  const tp = live.tp ?? selected.tp;
  const ta = live.ta ?? selected.ta;
  return ta === undefined
    ? { ...selected, price: nextPrice, funding, ls, tp }
    : { ...selected, price: nextPrice, funding, ls, tp, ta };
}

export const balanceRanges = [
  { key: '24h', label: '24小时' },
  { key: '7d', label: '7天' },
  { key: '30d', label: '30天' },
] as const;
export type BalanceRange = typeof balanceRanges[number]['key'];

export interface BalancePoint {
  time: string;
  wallet: number | null;
  upl: number | null;
  equity: number | null;
  available: number | null;
}

export interface ExchangeBalanceItem {
  id: string;
  name: string;
  configured: boolean;
  equity: number | null;
  available: number | null;
  upl: number | null;
  time: string | null;
  status: string;
  error?: string | null;
}

export interface DeskBalanceData {
  exchange: 'all';
  range: BalanceRange;
  status: string;
  configured: boolean;
  latest: BalancePoint | null;
  lo?: number | null;
  hi?: number | null;
  change_usdt: number | null;
  change_pct: number | null;
  points: BalancePoint[];
  exchanges: ExchangeBalanceItem[];
}

export interface AIAgentState {
  name: string;
  status: string;
}

export interface AIProviderStatus {
  id: 'claude' | 'gemini' | 'deepseek';
  name: string;
  subtitle: string;
  roles: string[];
  models: string[];
  state: string;
  state_label: string;
  quota_text: string;
  calls_today: number | null;
  last_call_at: string | null;
  last_success_at: string | null;
  last_limit_at: string | null;
  last_limit_reset: string | null;
  agents: AIAgentState[];
  balance: number | null;
  currency: string | null;
  updated_at: string | null;
  detail: string | null;
}

export interface DeskAIStatusData {
  as_of: string;
  providers: AIProviderStatus[];
}

export function formatBalanceAmount(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  return value.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

export function formatBalanceUsdt(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  return `${formatBalanceAmount(value)} USDT`;
}

export function formatSignedBalanceUsdt(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  if (Math.abs(value) < 0.005) return '0.00 USDT';
  const sign = value > 0 ? '+' : '−';
  return `${sign}${formatBalanceAmount(Math.abs(value))} USDT`;
}

export function formatExchangeBalanceChip(
  item: ExchangeBalanceItem,
): { text: string; tone: 'ok' | 'err' | 'muted' } {
  if (!item.configured || item.status === 'unconfigured') {
    return { text: `${item.name} 未连接`, tone: 'muted' };
  }
  if (item.status === 'error') {
    const last = item.time ? `，最后一次 ${beijing(item.time)}` : '';
    return { text: `${item.name} 读取失败${last}`, tone: 'err' };
  }
  if (item.equity != null && Number.isFinite(item.equity)) {
    return { text: `${item.name} ${formatBalanceAmount(item.equity)}`, tone: 'ok' };
  }
  return { text: `${item.name} 等待记录`, tone: 'muted' };
}

function scale(
  values: (number | null)[],
  top: number,
  bottom: number,
  bounds?: { lo: number; hi: number },
) {
  const known = values.filter((value): value is number => value != null);
  if (!known.length) return () => (top + bottom) / 2;
  const low = bounds ? Math.min(bounds.lo, ...known) : Math.min(...known);
  const high = bounds ? Math.max(bounds.hi, ...known) : Math.max(...known);
  const spread = high - low;
  return (value: number) => spread === 0 ? (top + bottom) / 2 :
    bottom - (value - low) / spread * (bottom - top);
}

export function linePath(
  values: (number | null)[],
  x: (index: number) => number,
  top: number,
  bottom: number,
  bounds?: { lo: number; hi: number },
) {
  const y = scale(values, top, bottom, bounds);
  return values.map((value, index) => value == null ? '' :
    `${index > 0 && values[index - 1] != null ? 'L' : 'M'}${x(index).toFixed(1)} ${y(value).toFixed(1)}`).join(' ');
}

export type ScanStatus = 'ok' | 'late' | 'failed' | 'not_scanned';
export type DeskPicksStatus = 'ok' | 'empty' | 'late' | 'failed' | 'stale' | 'never_ran';
export type V8TradeState = 'pending_entry' | 'open' | 'pending_exit' | 'closed' | 'cancelled';
export type V8ExitReason = 'take_profit' | 'rebound_broken';
export type V8CheckpointStatus = 'pending' | 'passed' | 'failed';
export type V8OkxStatus = 'ok' | 'not_on_okx' | 'unknown';

export interface V8ScanSummary {
  bar_time: string;
  decided_at: string;
  rule_version: number;
  code_commit: string | null;
  status: ScanStatus;
  coins: number;
  prefiltered: number;
  entries: number;
  reason_counts: Record<string, number>;
  duration_ms: number | null;
  error: string | null;
}

export interface V8NearMissItem {
  symbol: string;
  pump_ratio?: number | null;
  rise_pct?: number | null;
  off_high_pct?: number | null;
  oi_24h_pct?: number | null;
  oi_1h_pct?: number | null;
  close?: number | null;
  high_48h?: number | null;
  failed_conditions: string[];
  primary_reason?: string | null;
  missing_text: string;
  okx_status?: V8OkxStatus;
  okx_symbol?: string | null;
  okx_price_mult?: number | null;
}

export interface V8FundingSettlementItem {
  time: string;
  rate: number;
  pct: number;
  source: string;
}

export interface V8TradeSummary {
  id: number;
  symbol: string;
  side: 'short';
  rule_version: number;
  code_commit: string | null;
  state: V8TradeState;
  decision_bar: string;
  decided_at: string;
  decision_close: number | null;
  entry_bar: string | null;
  entry_price: number | null;
  cancel_reason: string | null;
  high_48h: number;
  high_48h_bar: string;
  low_72h: number;
  low_72h_bar: string;
  pump_ratio: number;
  weak_k_bar: string;
  rebound_high: number;
  rebound_gap_pct: number | null;
  shadow_rebound_high: number;
  reason_text: string;
  story_words: string[];
  okx_status?: V8OkxStatus;
  okx_symbol?: string | null;
  okx_price_mult?: number | null;
  entry_features: Record<string, unknown>;
  last_checked_bar: string | null;
  last_price: number | null;
  latest_close: number | null;
  latest_close_bar: string | null;
  max_close_held: number | null;
  min_close_held: number | null;
  last_unknown_reasons: string[];
  live_return_pct: number | null;
  result_pct: number | null;
  exit_signal_bar: string | null;
  exit_reason: V8ExitReason | null;
  exit_late: boolean;
  exit_bar: string | null;
  exit_price: number | null;
  exit_delay_bars: number;
  hold_minutes: number | null;
  gross_return_pct: number | null;
  fee_pct: number;
  funding_pct: number | null;
  funding_resolved: boolean;
  funding_settlements: V8FundingSettlementItem[];
  net_return_pct: number | null;
  market_median_ratio: number | null;
  market_coin_count: number | null;
  market_short_return_pct: number | null;
  excess_return_pct: number | null;
  shadow_state: string;
  shadow_exit_signal_bar: string | null;
  shadow_exit_reason: V8ExitReason | null;
  shadow_exit_bar: string | null;
  shadow_exit_price: number | null;
  shadow_gross_return_pct: number | null;
  shadow_net_return_pct: number | null;
  entry_cycle_id: number | null;
  entry_cycle_status: string | null;
  entry_cycle_phase: string | null;
  cycle_id: number | null;
  cycle_status: string | null;
  cycle_phase: string | null;
  created_at: string;
  updated_at: string;
}

export interface V8CheckpointItem {
  target: 25 | 50 | 100;
  status: V8CheckpointStatus;
  label: string;
  sample_count: number;
  win_rate_pct?: number | null;
  mean_net_pct?: number | null;
  mean_without_best3_pct?: number | null;
  excess_over_market_pct?: number | null;
  big_losses_over_30_count?: number;
  reasons: string[];
}

export interface V8OkxOnlyScorecard {
  trades: number;
  win_rate_pct: number | null;
  mean_net_pct: number | null;
  mean_without_best3_pct: number | null;
  worst_pct: number | null;
}

export interface V8Scorecard {
  rule_version: number;
  trades: number;
  unresolved_funding_count: number;
  wins: number;
  losses: number;
  win_rate_pct: number | null;
  mean_net_pct: number | null;
  mean_without_best3_pct: number | null;
  median_loss_pct: number | null;
  worst_pct: number | null;
  excess_over_market_pct: number | null;
  checkpoint_failed: boolean;
  verdict_label: string;
  checkpoints: V8CheckpointItem[];
  okx_only?: V8OkxOnlyScorecard;
}

export interface DeskPicksResponse {
  as_of: string;
  rule_version: number;
  status: DeskPicksStatus;
  stale: boolean;
  scan_age_seconds: number | null;
  scan_age_minutes: number | null;
  latest_scan: V8ScanSummary | null;
  open_trades: V8TradeSummary[];
  recent_closed: V8TradeSummary[];
  near_misses: V8NearMissItem[];
  scorecard: V8Scorecard;
}

export interface DeskPickDetailResponse {
  trade: V8TradeSummary;
}

export function isValidDeskPicksResponse(
  data: DeskPicksResponse | null | undefined,
): data is DeskPicksResponse {
  if (!data || typeof data !== 'object') return false;
  return (
    Array.isArray(data.open_trades)
    && Array.isArray(data.recent_closed)
    && Array.isArray(data.near_misses)
    && data.scorecard != null
    && typeof data.scorecard === 'object'
    && Array.isArray(data.scorecard.checkpoints)
  );
}

export type CoinTagKind = 'cycle';

export interface ParsedCoinTag {
  raw: string;
  kind: CoinTagKind;
  label: string;
  title: string;
}

export function parseCoinTag(raw: string): ParsedCoinTag | null {
  const tag = raw.trim();
  if (!tag) return null;
  if (tag.startsWith('cycle:')) {
    const stage = tag.slice('cycle:'.length).trim();
    if (!stage) return null;
    return { raw: tag, kind: 'cycle', label: stage, title: `上涨周期 · ${stage}` };
  }
  return null;
}

export function parseCoinTags(tags: readonly string[] | undefined): ParsedCoinTag[] {
  if (!tags?.length) return [];
  const out: ParsedCoinTag[] = [];
  for (const raw of tags) {
    const parsed = parseCoinTag(raw);
    if (parsed) out.push(parsed);
  }
  return out;
}

export function searchDeskStars(stars: readonly StarCoin[], query: string): StarCoin[] {
  const q = query.trim().toUpperCase();
  if (!q) return [];
  const matchFullSymbol = q.includes('-');
  const matched = stars.filter(item =>
    matchFullSymbol
      ? item.symbol.toUpperCase().includes(q)
      : coin(item.symbol).toUpperCase().includes(q),
  );
  matched.sort((a, b) => {
    const aStarts = coin(a.symbol).toUpperCase().startsWith(q) ? 0 : 1;
    const bStarts = coin(b.symbol).toUpperCase().startsWith(q) ? 0 : 1;
    if (aStarts !== bStarts) return aStarts - bStarts;
    return a.symbol.localeCompare(b.symbol);
  });
  return matched;
}

export function v8OkxStatusDisplay(
  status: V8OkxStatus | string | null | undefined,
): { label: string; tone: 'green' | 'muted' | 'warn' } {
  if (status === 'ok') return { label: 'OKX 能做', tone: 'green' };
  if (status === 'not_on_okx') return { label: 'OKX 没有', tone: 'muted' };
  return { label: 'OKX 未知', tone: 'warn' };
}

export function v8StateDisplay(
  trade: Pick<V8TradeSummary, 'state' | 'exit_reason'>,
): { label: string; tone: 'cyan' | 'green' | 'red' | 'warn' | 'muted' } {
  if (trade.state === 'pending_entry') return { label: '待成交', tone: 'cyan' };
  if (trade.state === 'open') return { label: '持仓中', tone: 'green' };
  if (trade.state === 'pending_exit') return { label: '待平仓', tone: 'warn' };
  if (trade.state === 'cancelled') return { label: '已取消', tone: 'muted' };
  if (trade.exit_reason === 'take_profit') return { label: '已止盈', tone: 'green' };
  if (trade.exit_reason === 'rebound_broken') return { label: '破认错线', tone: 'red' };
  return { label: '已平仓', tone: 'muted' };
}

export function v8ExitReasonLabel(reason: V8ExitReason | null | undefined, cancelReason?: string | null): string {
  if (reason === 'take_profit') return '止盈（出现买盘创 3 小时新高）';
  if (reason === 'rebound_broken') return '破认错线';
  if (cancelReason === 'entry_missing') return '下一根缺数据，未成交';
  return '—';
}

export function v8ShadowStateLabel(state: string | null | undefined): string {
  if (state === 'open') return '跟踪中';
  if (state === 'pending_exit') return '待平仓';
  if (state === 'closed') return '已平仓';
  if (state === 'cancelled') return '已取消';
  return '待成交';
}

export function v8CycleStatusLabel(status: string | null | undefined): string {
  if (status === 'complete') return '已完成';
  if (status === 'open') return '进行中';
  if (status === 'rejected') return '已放弃';
  return '未归入周期';
}

export function v8CyclePhaseLabel(phase: string | null | undefined): string {
  if (phase === 'before') return '起涨前';
  if (phase === 'rising') return '拉升期';
  if (phase === 'top') return '顶部区';
  if (phase === 'falling') return '回落期';
  if (phase === 'after') return '周期后';
  return '—';
}

export function formatPickPct(value: number | null | undefined, digits = 1): string {
  if (value == null || !Number.isFinite(value)) return '—';
  const sign = value < 0 ? '−' : value > 0 ? '+' : '';
  return `${sign}${Math.abs(value).toFixed(digits)}%`;
}

export function formatPickDuration(startIso: string | null | undefined, endMs: number): string {
  if (!startIso) return '';
  const startMs = Date.parse(startIso);
  if (Number.isNaN(startMs)) return '';
  const mins = Math.max(0, Math.round((endMs - startMs) / 60_000));
  if (mins < 1) return '不到 1 分钟';
  if (mins < 60) return `${mins} 分钟`;
  const h = Math.floor(mins / 60);
  const m = mins % 60;
  return m === 0 ? `${h} 小时` : `${h} 小时 ${m} 分`;
}

export function formatMonthDay(time: string | null | undefined): string {
  if (!time) return '';
  const parsed = new Date(time);
  if (Number.isNaN(parsed.getTime())) return '';
  return bjParts(parsed).md;
}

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

export function retTone(value: number | null | undefined): string {
  if (value == null) return 'dn-muted';
  if (value > 0) return 'dn-up';
  if (value < 0) return 'dn-down';
  return '';
}

export function heatCellColor(usd: number): string {
  if (usd <= 0) return '#0E1822';
  const alpha = Math.min(1, 0.25 + Math.log10(usd + 1) / 3.5);
  return `rgba(255,210,63,${alpha.toFixed(2)})`;
}

export function resolveCoin(data: DeskData | undefined, selection: string | undefined): StarCoin | undefined {
  if (!data) return undefined;
  const find = (sym: string | null | undefined) => {
    if (!sym) return undefined;
    return data.stars.find(item => item.symbol === sym) ?? data.extra_coins?.[sym];
  };
  return find(selection) ?? find(data.default_symbol) ?? data.stars[0];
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
