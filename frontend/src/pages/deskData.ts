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
  | 'back_below'
  | 'two_weak'
  | 'cycle_over'
  | 'wrong_buy'
  | 'wrong_buy_failed'
  | 'wrong_buy_never_moved'
  | 'exit_unlike_all'
  | 'sell_top_fall'
  | 'split'
  | 'extended'
  | 'entry_missing'
  | 'rule_changed';
export type ScanStatus = 'ok' | 'late' | 'failed' | 'not_scanned';
export type DeskPicksStatus = 'ok' | 'empty' | 'late' | 'failed' | 'stale' | 'never_ran';
export type VerdictStatus =
  | 'accumulating'
  | 'early_fail'
  | 'target_reached'
  | 'below_target_small_losses'
  | 'failed';

export interface KindComparisonItem {
  kind: string;
  coin_val?: number | null;
  cycle_val?: number | null;
  entry_dist?: number | null;
  post_dist?: number | null;
  b_ratio?: number | null;
  unit?: string | null;
}

export interface SwitchHistoryItem {
  bar_time?: string | null;
  hold_minutes?: number | null;
  from_cycle_id?: number | null;
  from_symbol?: string | null;
  to_cycle_id?: number | null;
  to_symbol?: string | null;
  to_point_at?: string | null;
  to_report_group?: string | null;
  d_whole?: number | null;
  t50_h?: number | null;
  b_raw?: number | null;
  c_line?: number | null;
  breach_kind?: string | null;
}

export interface StoryFactWindow {
  course?: string | null;
  payer?: string | null;
  funding_state?: string | null;
  handover?: boolean;
  unwind?: boolean;
  spot_dump?: boolean;
  funding_pct?: number | null;
  basis_bps?: number | null;
}

export interface StoryFactsSnapshot {
  window_1h?: StoryFactWindow | null;
  since_entry?: StoryFactWindow | null;
}

export interface ScorecardBucket {
  key: string;
  count: number;
  win_rate_pct: number | null;
  avg_net_pct: number | null;
  median_hold_minutes: number | null;
}

export interface PostExitSummary {
  count_1h: number;
  med_1h_pct: number | null;
  count_4h: number;
  med_4h_pct: number | null;
  count_24h: number;
  med_24h_pct: number | null;
}

export interface VerdictSampleStats {
  closed_count: number;
  distinct_coins: number;
  span_days: number;
  win_rate_pct: number | null;
  profit_factor: number | null;
  total_net_return_pct: number;
  first_half_net_pct: number | null;
  second_half_net_pct: number | null;
  decided_at: string | null;
}

export interface ScorecardStats {
  closed_count: number;
  distinct_coins: number;
  span_days: number;
  win_count: number;
  loss_count: number;
  win_rate_pct: number | null;
  win_rate_target_pct: number;
  profit_factor: number | null;
  fee_per_round_trip_pct: number;
  total_gross_return_pct: number;
  total_fee_pct: number;
  total_funding_pct: number;
  total_net_return_pct: number;
  net_without_best_pct: number | null;
  avg_win_pct: number | null;
  avg_loss_pct: number | null;
  payoff_ratio: number | null;
  wrong_buy_count: number;
  avg_loss_wrong_buy_pct: number | null;
  median_minutes_to_wrong_buy: number | null;
  first_30_net_pct: number | null;
  last_30_net_pct: number | null;
  verdict_status: VerdictStatus;
  verdict_label: string;
  verdict_reasons: string[];
  verdict_sample?: VerdictSampleStats | null;
  by_exit_reason: ScorecardBucket[];
  by_worst_kind: ScorecardBucket[];
  by_report_group: ScorecardBucket[];
  by_route?: ScorecardBucket[];
  by_tag?: ScorecardBucket[];
  by_story_fact: Record<string, ScorecardBucket[]>;
  post_exit_summary: PostExitSummary;
}

export interface LivePickWatchItem {
  symbol: string;
  mark_bar: string;
  mark_price: number;
  watch_low: number;
  mark_oi: number;
  mark_spot_delta?: number | null;
  mark_story: string;
  dip_seen: boolean;
  dip_bar?: string | null;
  last_checked_bar: string;
  last_state?: string | null;
  last_story?: string | null;
  last_block_reason?: string | null;
  last_missing?: string[];
  latest_close?: number | null;
  updated_at?: string | null;
}

export interface LivePickScorecard {
  rule_version: number;
  max_concurrent: number | null;
  max_concurrent_source: string;
  all_picks: ScorecardStats;
  capped_picks: ScorecardStats | null;
}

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
  rule_version?: number;
  coins_scanned: number;
  rise_gate_passed?: number;
  skipped_count: number;
  skipped: Array<{ symbol?: string; reason?: string }>;
  missing_kinds?: string[];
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
  worst_kind?: string | null;
  matched_cycle?: {
    symbol?: string;
    cycle_id?: number | null;
    point_at?: string | null;
    stage?: string | null;
    report_group?: string | null;
  } | null;
  top3_matches?: LivePickNeighbour[];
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
  rule_version?: number;
  scan_rank?: number | null;
  median_distance: number | null;
  threshold: number | null;
  closeness: number | null;
  entry_dist?: number | null;
  entry_t50?: number | null;
  entry_worst_kind?: string | null;
  entry_kind_dists?: Record<string, number | null>;
  kind_comparisons?: KindComparisonItem[];
  top3_matches?: Array<{
    rank?: number;
    symbol: string;
    cycle_id?: number | null;
    point_at?: string | null;
    stage?: string | null;
    distance?: number | null;
    report_group?: string | null;
  }>;
  story_facts?: StoryFactsSnapshot;
  matched_cycle_id?: number | null;
  matched_symbol?: string | null;
  matched_point_at?: string | null;
  matched_stage?: string | null;
  matched_report_group?: string | null;
  switch_count?: number;
  switch_history?: SwitchHistoryItem[];
  latest_b_value?: number | null;
  latest_b_raw?: number | null;
  latest_w_eff?: number | null;
  latest_c_line?: number | null;
  latest_c_whole?: number | null;
  latest_b_kind?: string | null;
  latest_d_whole?: number | null;
  latest_t75_h?: number | null;
  latest_lag_value?: number | null;
  latest_lag_tau?: number | null;
  latest_lag_behind_count?: number | null;
  latest_lag_behind_kinds?: string[];
  latest_lag_e_k?: Record<string, number | null>;
  line_missing_warning?: boolean;
  hold_minutes?: number | null;
  gross_return_pct?: number | null;
  funding_rate_sum?: number;
  net_return_pct?: number | null;
  post_exit_price_1h?: number | null;
  post_exit_price_4h?: number | null;
  post_exit_price_24h?: number | null;
  post_exit_1h_pct?: number | null;
  post_exit_4h_pct?: number | null;
  post_exit_24h_pct?: number | null;
  watch_route?: string | null;
  watch_tag?: string | null;
  mark_bar?: string | null;
  mark_price?: number | null;
  mark_low?: number | null;
  entry_low?: number | null;
  mark_story?: string | null;
  buy_story?: string | null;
  dip_seen?: boolean;
  cycle_over_reached?: boolean;
  cycle_ended?: boolean;
  exit_delay_bars?: number;
  latest_v7_state?: string | null;
  latest_v7_story?: string | null;
  latest_v7_missing?: string[];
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
  watching?: LivePickWatchItem[];
  scan_picks: LivePickSummary[];
  open_picks: LivePickSummary[];
  recent_left: LivePickSummary[];
  near_misses: NearMissItem[];
  scorecard?: LivePickScorecard;
}

export interface LivePickCheckItem {
  bar_time: string;
  counts: { rise?: number; failed?: number; top_fall?: number; k?: number };
  action: string;
  price: number | null;
  neighbours: LivePickNeighbour[];
  hold_minutes?: number | null;
  current_cycle_id?: number | null;
  current_symbol?: string | null;
  current_report_group?: string | null;
  matched_phase?: string | null;
  d_whole?: number | null;
  t75_h?: number | null;
  w_eff?: number | null;
  c_whole?: number | null;
  worst_whole_kind?: string | null;
  b_value?: number | null;
  b_raw?: number | null;
  c_line?: number | null;
  b_breach_kind?: string | null;
  post_kind_dists?: Record<string, { d_post?: number; m_k?: number; ratio?: number }>;
  kind_comparisons?: KindComparisonItem[];
  post_breach_kinds?: string[];
  lag_value?: number | null;
  lag_tau?: number | null;
  lag_e_k?: Record<string, number | null>;
  lag_behind_kinds?: string[];
  story_facts?: StoryFactsSnapshot;
  v7_state?: string | null;
  v7_story?: string | null;
  v7_active?: boolean | null;
  v7_missing?: string[];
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
  if (
    pick.exit_reason === 'back_below'
    || pick.exit_reason === 'two_weak'
    || pick.exit_reason === 'wrong_buy'
    || pick.exit_reason === 'wrong_buy_failed'
    || pick.exit_reason === 'wrong_buy_never_moved'
  ) {
    return { label: '买错，走', tone: 'red' };
  }
  if (
    pick.exit_reason === 'cycle_over'
    || pick.exit_reason === 'sell_top_fall'
    || pick.exit_reason === 'extended'
  ) {
    return { label: '卖', tone: 'red' };
  }
  if (pick.exit_reason === 'rule_changed') {
    return { label: '换规关', tone: 'muted' };
  }
  return { label: '走', tone: 'muted' };
}

export function pickExitReasonLabel(reason: ExitReason | null | undefined): string {
  if (reason === 'back_below') return '跌破买入前低点';
  if (reason === 'two_weak') return '连续转弱创新低';
  if (reason === 'cycle_over') return '周期到头又转弱';
  if (reason === 'wrong_buy') return '更像没涨成的';
  if (reason === 'wrong_buy_failed') return '更像拉升失败';
  if (reason === 'wrong_buy_never_moved') return '更像没动过的';
  if (reason === 'exit_unlike_all') return '偏离且不像库里任何段';
  if (reason === 'sell_top_fall') return '更像到顶或下跌的';
  if (reason === 'extended') return '拿久重比不再像涨';
  if (reason === 'split') return '说法不一';
  if (reason === 'entry_missing') return '连续缺数，未成交';
  if (reason === 'rule_changed') return '规则切换自动平仓';
  return '';
}

export function v7RouteLabel(route: string | null | undefined): string {
  if (route === 'straight') return '直冲';
  if (route === 'recovered') return '回踩再上';
  return '';
}

export function v7TagLabel(tag: string | null | undefined): string {
  if (tag === 'discount') return '负基差负费率';
  if (tag === 'crowd_short') return '散户偏空';
  if (tag === 'other') return '普通';
  return '';
}

export function v7StoryLabel(story: string | null | undefined): string {
  if (story === 'NEW_MONEY') return '新钱进来';
  if (story === 'SQUEEZE') return '空头被逼';
  if (story === 'LONGS_LEAVE') return '多头在撤';
  if (story === 'LIQUIDATION') return '持仓急掉';
  return '';
}

export function v7StateLabel(state: string | null | undefined): string {
  if (state === 'demand') return '有人在推';
  if (state === 'weakness') return '转弱';
  if (state === 'neutral') return '没有新变化';
  if (state === 'unknown') return '缺数据';
  return '';
}

const V7_MISSING_INPUT_LABELS: Record<string, string> = {
  oi: '持仓',
  oi_pull75: '持仓',
  funding: '资金费',
  basis: '价差',
  account_ls: '账户多空比',
  top_account_ls: '大户多空比',
  top_position_ls: '大户持仓比',
  spot: '现货',
  spot_price: '现货',
  activity: '成交活跃度',
  activity_t: '成交活跃度',
  price: '价格',
  taker_delta: '主动买卖',
  taker_flow: '主动买卖',
  entry_low: '买入前低点',
  missing_bar: '价格',
  matched_cycle: '匹配周期',
  no_history: '历史数据',
  no_48h_history: '历史数据',
};

const HAS_CJK_RE = /[\u4e00-\u9fff]/;

export function formatV7MissingNames(raw: string): string {
  const parts = raw
    .split(',')
    .map(s => s.trim().replace(/^prev:/, ''))
    .filter(Boolean);
  const labels = Array.from(
    new Set(parts.map(k => V7_MISSING_INPUT_LABELS[k]).filter((v): v is string => Boolean(v))),
  );
  return labels.length > 0 ? `缺数据：${labels.join('、')}` : '缺数据';
}

export function v7WatchBlockLabel(reason: string | null | undefined): string {
  const r = (reason ?? '').trim();
  if (!r || r === 'wait_confirm') return '等第二次买盘';
  if (r === 'oi_below_mark') return '持仓低于盯住时';
  if (r === 'buyback_cooldown') return '8小时冷却中';
  if (r === 'rise_gate_failed') return '涨得还不够';
  if (r.startsWith('missing:')) return formatV7MissingNames(r.slice('missing:'.length));
  if (r.startsWith('incomplete:')) return '缺数据';
  if (r === 'missing_bar' || r === 'heavy_gaps' || r === 'no_history' || r === 'late') {
    return '缺数据';
  }
  if (r === 'unclear_no_thresh' || r.startsWith('unclear_no_thresh:')) {
    return '周期库缺门槛';
  }
  if (r === 'no_buy' || r === 'library_no_match') return '周期库不像';
  if (HAS_CJK_RE.test(r)) return `周期库不像：${r}`;
  return '周期库不像';
}

export const V6_KIND_LABELS: Record<string, string> = {
  price: '价格',
  oi: '持仓量',
  turnover: '成交额',
  activity: '活跃度',
  taker_flow: '主动买卖',
  trades: '成交额',
  funding: '资金费',
  basis: '基差',
  account_ls: '账户多空',
  top_account_ls: '大户账户',
  top_position_ls: '大户持仓',
  split: '大户/散户差',
  spot: '现货',
  no_48h_history: '不足48h历史',
};

export function pickKindLabel(kind: string | null | undefined): string {
  if (!kind) return '—';
  return V6_KIND_LABELS[kind] ?? kind;
}

export function pickStageLabel(stage: string | null | undefined): string {
  if (stage === 'rising') return '还在涨';
  if (stage === 'top') return '到顶区';
  if (stage === 'falling') return '下跌';
  if (stage === 'failed') return '未涨成';
  if (stage === 'never_moved') return '未动';
  return stage ?? '—';
}

export function formatMissingKinds(kinds: readonly string[] | null | undefined): string {
  if (!kinds?.length) return '';
  return Array.from(new Set(kinds.map(k => pickKindLabel(k)))).join('、');
}

export function formatKindValue(val: number | null | undefined, unit: string | null | undefined): string {
  if (val == null || !Number.isFinite(val)) return '—';
  if (unit === '%') {
    const sign = val > 0 ? '+' : val < 0 ? '−' : '';
    return `${sign}${Math.abs(val).toFixed(val !== 0 && Math.abs(val) < 0.1 ? 3 : 1)}%`;
  }
  if (unit === 'x24h') return `${val.toFixed(1)}x`;
  if (unit === 'bp') return `${val > 0 ? '+' : ''}${val.toFixed(1)}bp`;
  return val.toFixed(2);
}

export function formatPayerLabel(payer: string | null | undefined): string {
  if (payer === 'shorts_pay') return '空头付费';
  if (payer === 'longs_pay') return '多头付费';
  if (payer === 'neutral') return '中性';
  return '未知';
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
