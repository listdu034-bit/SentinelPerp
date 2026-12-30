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

export interface SignalRecord {
  id: number;
  rule: 'R1' | 'R2' | 'R3';
  rule_label: string;
  symbol: string;
  triggered_at: string;
  trigger_price: number | null;
  current_price: number | null;
  now_pct: number | null;
  max_pct: number | null;
  min_pct: number | null;
  hours_elapsed: number;
  paper_status: 'open' | 'closed' | 'pending' | null;
  paper_exit_reason: string | null;
  version_a?: boolean | null;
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
  signals?: SignalRecord[];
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

export const chartBars = ['1H', '4H', '1D'] as const;
export type Bar = typeof chartBars[number];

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

export interface ChartData {
  symbol: string;
  bar: Bar;
  buckets: Bucket[];
}

export type MarketSortKey = 'change_desc' | 'change_asc' | 'vol_desc';
export type MarketStateFilter = 'all' | 'tagged';
export type CoinTagKind = 'r1' | 'r2' | 'r3' | 'cycle';

export interface ParsedCoinTag {
  raw: string;
  kind: CoinTagKind;
  label: string;
  title: string;
}

export function parseCoinTag(raw: string): ParsedCoinTag | null {
  const tag = raw.trim();
  if (!tag) return null;
  if (tag === 'r1') {
    return { raw: tag, kind: 'r1', label: 'R1', title: 'R1 做多进场（24h 内）' };
  }
  if (tag === 'r2') {
    return { raw: tag, kind: 'r2', label: 'R2', title: 'R2 做多离场（24h 内）' };
  }
  if (tag === 'r3') {
    return { raw: tag, kind: 'r3', label: 'R3', title: 'R3 上涨中散户转空+新空单（溢价，24h 内）' };
  }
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

export function filterMarketStars(
  stars: readonly StarCoin[],
  query: string,
  stateFilter: MarketStateFilter = 'all',
): StarCoin[] {
  const q = query.trim().toUpperCase();
  return stars.filter(item => {
    if (stateFilter === 'tagged' && !(item.tags && item.tags.length > 0)) {
      return false;
    }
    if (!q) return true;
    return coin(item.symbol).toUpperCase().includes(q) || item.symbol.toUpperCase().includes(q);
  });
}

const SIGNAL_EXIT_REASON_LABELS: Record<string, string> = {
  r2_exit: 'R2 离场',
  trail15: '15% 止损',
  timeout_72h: '72h 到期',
  stopped_by_user: '模拟单已停',
};

export function formatSignalPaperStatus(
  sig: Pick<SignalRecord, 'rule' | 'paper_status' | 'paper_exit_reason'>,
): string {
  if (sig.rule !== 'R1' || !sig.paper_status || sig.paper_status === 'pending') return '—';
  if (sig.paper_status === 'open') return '持有中';
  if (sig.paper_exit_reason) {
    return SIGNAL_EXIT_REASON_LABELS[sig.paper_exit_reason] ?? sig.paper_exit_reason;
  }
  return '已平仓';
}

export function formatSignalVersion(
  sig: Pick<SignalRecord, 'rule' | 'version_a'>,
): 'A版' | 'B版' | null {
  if (sig.rule !== 'R3' || typeof sig.version_a !== 'boolean') return null;
  return sig.version_a ? 'A版' : 'B版';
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

export function sortMarketStars(
  stars: readonly StarCoin[],
  sortKey: MarketSortKey,
): StarCoin[] {
  const copy = [...stars];
  const compareNullable = (a: number | null, b: number | null, desc: boolean): number => {
    const aOk = a != null && Number.isFinite(a);
    const bOk = b != null && Number.isFinite(b);
    if (!aOk && !bOk) return 0;
    if (!aOk) return 1;
    if (!bOk) return -1;
    return desc ? b - a : a - b;
  };
  copy.sort((a, b) => {
    let diff = 0;
    if (sortKey === 'change_desc') {
      diff = compareNullable(a.change_24h, b.change_24h, true);
    } else if (sortKey === 'change_asc') {
      diff = compareNullable(a.change_24h, b.change_24h, false);
    } else {
      diff = compareNullable(a.vol_x, b.vol_x, true);
    }
    if (diff !== 0) return diff;
    return a.symbol.localeCompare(b.symbol);
  });
  return copy;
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
