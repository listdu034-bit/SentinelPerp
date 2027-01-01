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

export interface DeskBalanceData {
  exchange: 'binance';
  range: BalanceRange;
  status: string;
  configured: boolean;
  latest: BalancePoint | null;
  change_usdt: number | null;
  change_pct: number | null;
  points: BalancePoint[];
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

export function formatBalanceUsdt(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  return `${value.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })} USDT`;
}

export function formatSignedBalanceUsdt(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  if (Math.abs(value) < 0.005) return '0.00 USDT';
  const sign = value > 0 ? '+' : '−';
  return `${sign}${Math.abs(value).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })} USDT`;
}

function scale(values: (number | null)[], top: number, bottom: number) {
  const known = values.filter((value): value is number => value != null);
  if (!known.length) return () => (top + bottom) / 2;
  const low = Math.min(...known);
  const spread = Math.max(...known) - low;
  return (value: number) => spread === 0 ? (top + bottom) / 2 :
    bottom - (value - low) / spread * (bottom - top);
}

export function linePath(
  values: (number | null)[],
  x: (index: number) => number,
  top: number,
  bottom: number,
) {
  const y = scale(values, top, bottom);
  return values.map((value, index) => value == null ? '' :
    `${index > 0 && values[index - 1] != null ? 'L' : 'M'}${x(index).toFixed(1)} ${y(value).toFixed(1)}`).join(' ');
}

export type PipClass = 'rise' | 'failed' | 'top' | 'fall' | 'normal';
export type PickState = 'pending' | 'holding' | 'left';
export type ExitReason =
  | 'wrong_buy'
  | 'sell_top_fall'
  | 'split'
  | 'extended'
  | 'entry_missing';
export type ScanStatus = 'ok' | 'late' | 'failed' | 'not_scanned';
export type DeskPicksStatus = 'ok' | 'empty' | 'late' | 'failed' | 'stale' | 'never_ran';

export interface LivePickNeighbourLater {
  change_pct?: number | null;
  hours?: number | null;
}

export interface LivePickNeighbour {
  rank: number;
  symbol: string;
  cycle_id?: number | null;
  class: PipClass;
  ref_at?: string | null;
  leg?: string | null;
  distance?: number | null;
  later?: LivePickNeighbourLater | null;
}

export interface LivePickPath {
  live: (number | null)[];
  best: (number | null)[];
  now_index: number;
}

export interface LivePickScanSummary {
  bar_time: string;
  decided_at: string;
  library_version: string | null;
  code_commit: string | null;
  coins_scanned: number;
  skipped_count: number;
  skipped: Array<{ symbol?: string; reason?: string }>;
  qualified: number;
  duration_ms: number | null;
  status: ScanStatus;
  error: string | null;
}

export interface NearMissItem {
  symbol: string;
  n_rise: number;
  closeness: number | null;
  missing: string | null;
  counts?: { rise?: number; failed?: number; top_fall?: number; k?: number } | null;
  neighbours?: LivePickNeighbour[];
}

export interface LivePickSummary {
  id: number;
  symbol: string;
  decision_bar: string;
  decided_at: string;
  entry_bar: string | null;
  entry_price: number | null;
  library_version: string | null;
  code_commit: string | null;
  median_distance: number | null;
  threshold: number | null;
  closeness: number | null;
  has_spot: boolean;
  missing: string[];
  state: PickState;
  counts: { rise?: number; failed?: number; top_fall?: number; k?: number };
  pips: PipClass[];
  top_neighbour: LivePickNeighbour | null;
  last_checked_bar: string | null;
  last_price: number | null;
  latest_close: number | null;
  latest_close_bar: string | null;
  change_pct: number | null;
  exit_bar: string | null;
  exit_price: number | null;
  exit_change_pct: number | null;
  exit_reason: ExitReason | null;
  created_at: string;
  updated_at: string;
}

export interface DeskPicksResponse {
  as_of: string;
  status: DeskPicksStatus;
  stale: boolean;
  scan_age_seconds: number | null;
  scan_age_minutes: number | null;
  latest_scan: LivePickScanSummary | null;
  scan_picks: LivePickSummary[];
  open_picks: LivePickSummary[];
  recent_left: LivePickSummary[];
  near_misses: NearMissItem[];
}

export interface LivePickCheckItem {
  bar_time: string;
  counts: { rise?: number; failed?: number; top_fall?: number; k?: number };
  action: string;
  price: number | null;
  neighbours: LivePickNeighbour[];
}

export interface DeskPickDetailResponse {
  pick: LivePickSummary;
  neighbours: LivePickNeighbour[];
  path: LivePickPath | null;
  checks: LivePickCheckItem[];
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

export function pickStateDisplay(
  pick: Pick<LivePickSummary, 'state' | 'exit_reason'>,
): { label: string; tone: 'cyan' | 'green' | 'red' | 'muted' } {
  if (pick.state === 'pending') return { label: '选中', tone: 'cyan' };
  if (pick.state === 'holding') return { label: '拿着', tone: 'green' };
  if (pick.exit_reason === 'wrong_buy') return { label: '买错，走', tone: 'red' };
  if (pick.exit_reason === 'sell_top_fall' || pick.exit_reason === 'extended') {
    return { label: '卖', tone: 'red' };
  }
  return { label: '走', tone: 'muted' };
}

export function pickExitReasonLabel(reason: ExitReason | null | undefined): string {
  if (reason === 'wrong_buy') return '更像没涨成的';
  if (reason === 'sell_top_fall') return '更像到顶或下跌的';
  if (reason === 'extended') return '拿久重比不再像涨';
  if (reason === 'split') return '说法不一';
  if (reason === 'entry_missing') return '连续缺数，未成交';
  return '';
}

const PICK_RATIO_LABELS: Record<string, string> = {
  account_ls: '账户多空比',
  top_account_ls: '大户账户多空比',
  top_position_ls: '大户持仓多空比',
};

const PICK_RATIO_RE = /^(account_ls|top_account_ls|top_position_ls):(\d+)bars$/;

export function formatPickMissing(missing: readonly string[] | null | undefined): string[] {
  if (!missing?.length) return [];
  const codes = missing.map(raw => String(raw).trim()).filter(Boolean);
  if (!codes.length) return [];

  const ratioMatches = new Map<string, string>();
  let ratioCount = 0;
  for (const code of codes) {
    const match = PICK_RATIO_RE.exec(code);
    if (match) {
      ratioCount += 1;
      ratioMatches.set(match[1], match[2]);
    }
  }

  const allThreeSameN =
    ratioCount === 3 &&
    ratioMatches.size === 3 &&
    ratioMatches.get('account_ls') === ratioMatches.get('top_account_ls') &&
    ratioMatches.get('account_ls') === ratioMatches.get('top_position_ls')
      ? ratioMatches.get('account_ls')!
      : null;

  const out: string[] = [];
  let emittedCombined = false;
  for (const code of codes) {
    if (code === 'spot') {
      out.push('没有现货');
      continue;
    }
    if (code === 'basis') {
      out.push('最新一根没有基差');
      continue;
    }
    const match = PICK_RATIO_RE.exec(code);
    if (match) {
      if (allThreeSameN != null) {
        if (!emittedCombined) {
          out.push(`三种多空比最近 ${allThreeSameN} 根还没公布`);
          emittedCombined = true;
        }
      } else {
        out.push(`${PICK_RATIO_LABELS[match[1]]}最近 ${match[2]} 根还没公布`);
      }
      continue;
    }
    out.push(code);
  }
  return out;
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

export function pipVisualTone(cls: PipClass): 'rise' | 'top-fall' | 'grey' {
  if (cls === 'rise') return 'rise';
  if (cls === 'top' || cls === 'fall') return 'top-fall';
  return 'grey';
}

export function summarizePips(pips: readonly PipClass[]): string {
  let rise = 0;
  let topFall = 0;
  let grey = 0;
  for (const cls of pips) {
    if (cls === 'rise') rise += 1;
    else if (cls === 'top' || cls === 'fall') topFall += 1;
    else grey += 1;
  }
  return `最像 ${pips.length} 段：${rise} 段接着涨，${grey} 段没成或平常，${topFall} 段到顶或下跌`;
}

export function nearMissPips(item: NearMissItem): PipClass[] {
  if (item.neighbours && item.neighbours.length > 0) {
    return item.neighbours.slice(0, 9).map(n => n.class);
  }
  const total = Math.min(9, Math.max(item.counts?.k ?? 9, item.n_rise));
  const rise = Math.min(total, Math.max(0, item.n_rise));
  const topFall = Math.min(total - rise, Math.max(0, item.counts?.top_fall ?? 0));
  const out: PipClass[] = [];
  for (let i = 0; i < rise; i++) out.push('rise');
  for (let i = 0; i < topFall; i++) out.push('top');
  while (out.length < total) out.push('failed');
  return out;
}

export function neighbourClassDisplay(cls: string): { label: string; tone: 'up' | 'down' | 'muted' } {
  if (cls === 'rise') return { label: '接着涨', tone: 'up' };
  if (cls === 'top') return { label: '快到顶', tone: 'down' };
  if (cls === 'fall') return { label: '已在跌', tone: 'down' };
  if (cls === 'failed') return { label: '没成', tone: 'muted' };
  return { label: '平常', tone: 'muted' };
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
