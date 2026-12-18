// Mirrors backend/api/schemas.py and fastapi-pagination response envelopes.
export interface EventResponse {
  time: string;
  symbol: string;
  exchange: string;
}
export interface InstrumentResponse extends EventResponse {}
export interface CandleResponse extends EventResponse {
  interval: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
}
export interface TradeResponse extends EventResponse {
  trade_id: string;
  trade_count: number;
  price: number;
  quantity: number;
  side: "buy" | "sell";
  receipt_timestamp: string;
}
export interface FundingRateResponse extends EventResponse {
  funding_rate: number;
  next_funding_time: string | null;
}
export interface OpenInterestResponse extends EventResponse {
  open_interest: number;
}
export interface LiquidationResponse extends EventResponse {
  liquidation_id: string;
  side: "buy" | "sell";
  price: number;
  quantity: number;
}
export interface QualityLogResponse extends EventResponse {
  event_id: string;
  data_type: string;
  issue_type: string;
  severity: "warning" | "error";
  details: Record<string, unknown>;
}
export interface SystemStatusResponse {
  time: string;
  collection: Record<string, { count: number; latest_time: string | null }>;
  redis: { keys?: number; used_memory?: number };
  database: { table_bytes?: Record<string, number>; connections?: number };
  quality_score: number | null;
  quality_window: string;
}
export interface Page<T> {
  items: T[];
  total: number;
  page: number;
  size: number;
  pages: number;
}
export interface QualitySummary {
  by_symbol: Record<string, number>;
  by_issue_type: Record<string, number>;
}
export interface MarketRow {
  last_price: number | null;
  volume_24h: number | null;
  symbol: string;
  change_percent: number | null;
  ranking: "gainer" | "loser";
}
export interface MarketSnapshot {
  type: "market";
  time: string;
  gainers: MarketRow[];
  losers: MarketRow[];
  status: SystemStatusResponse;
}
export type Interval = "1m" | "5m" | "1h" | "1d";

export type PickDirection = "long" | "short";
export type PickAiStatus = "pending" | "ok" | "failed" | "skipped";
export type PickFirstTouch = "tp10" | "sl5" | "both" | "none";
export type PickHistoryDays = 7 | 14 | 30;
export type PickTrack =
  | "r1"
  | "s1-slow"
  | "s3-retail-long"
  | "h2-squeeze"
  | "h3-bico"
  | "h1-funding";
export type PickTrackKind = "rule" | "hypothesis";

export interface PickTrackInfo {
  rules_version: PickTrack;
  label: string;
  kind: PickTrackKind;
  active?: boolean;
}

export interface CoinPick {
  id: number;
  symbol: string;
  direction: PickDirection;
  picked_at: string;
  rules_version: string;
  rank: number;
  score: number;
  rule_reasons: string[];
  ai_reason: string | null;
  ai_status: PickAiStatus;
  price_at_pick: number | null;
  entry_price: number | null;
  ret_1h: number | null;
  ret_4h: number | null;
  ret_24h: number | null;
  alt_ret_24h: number | null;
  excess_24h: number | null;
  mfe_24h: number | null;
  mae_24h: number | null;
  first_touch: PickFirstTouch | null;
  censored: boolean;
}

export interface PicksCurrentResponse {
  generated_at: string;
  rules_version: string;
  last_run_at: string | null;
  last_run_status: "ok" | "failed" | null;
  picks: CoinPick[];
  tracks?: PickTrackInfo[];
  hypothesis_count?: number;
}

export interface PicksSummary {
  n: number;
  n_24h: number;
  hit_rate_24h: number | null;
  avg_ret_24h: number | null;
  avg_excess_24h: number | null;
  tp10: number;
  sl5: number;
  both: number;
  none: number;
  censored: number;
}

export interface PicksHistoryResponse {
  days: number;
  summary: {
    all: PicksSummary;
    long: PicksSummary;
    short: PicksSummary;
  };
  picks: CoinPick[];
  tracks?: PickTrackInfo[];
}

export type DemoOrderSource = "rule_top2" | "jev";

export interface JevChosenPick {
  symbol: string;
  direction: PickDirection;
  key: string;
  source?: PickSlotSource;
  rule_tier?: number | null;
  ref_high?: number | null;
  stop_price?: number | null;
  prob: number | null;
  pnet?: number | null;
  tp_prob: number | null;
  confidence: number | null;
}

export interface JevV3ArmStats {
  n: number;
  raw_n?: number;
  days?: number;
  wins: number;
  win_rate: number | null;
  mean_net: number | null;
  mean_alt_net: number | null;
  mean_excess: number | null;
  censored: number;
  skipped: number;
  sample_insufficient: boolean;
  badge: string | null;
}

export interface JevV3DirectionScoreboard {
  jev: JevV3ArmStats;
  rule_top2: JevV3ArmStats;
  random2: JevV3ArmStats;
  t4_both?: JevV3ArmStats | null;
}

export interface JevV3Scoreboard {
  schema_version: string;
  min_n: number;
  min_days?: number;
  long: JevV3DirectionScoreboard;
  short: JevV3DirectionScoreboard;
}

export interface JevShadowScoreboard {
  n: number;
  tp10: number;
  hit_rate: number | null;
  avg_ret_24h: number | null;
  bracket_avg_ret?: number | null;
  signal_exit_avg_ret?: number | null;
  signal_exit_win_rate?: number | null;
  signal_exit_count?: number;
  uncapped_avg_ret?: number | null;
  gate_hit_rate: number;
  gate_min_n: number;
  gate_passed: boolean;
  random_n: number;
  random_hit_rate: number | null;
  random_avg_ret_24h: number | null;
  random_bracket_avg_ret?: number | null;
  random_signal_avg_ret?: number | null;
  rule_top2_n: number;
  rule_top2_hit_rate: number | null;
  rule_top2_avg_ret_24h: number | null;
  rule_top2_bracket_avg_ret?: number | null;
  rule_top2_signal_avg_ret?: number | null;
  v3?: JevV3Scoreboard;
}

export type PickSlotSource = "feature" | "case" | "both";
export type PickSlotCaseHint = "support" | "unsupport";

export interface PickSlotSampleCounts {
  long: number;
  short: number;
}

export interface PickSlotItem {
  slot_index: number;
  symbol: string;
  direction: PickDirection;
  source?: PickSlotSource;
  case_disagree?: boolean;
  case_hint?: PickSlotCaseHint | null;
  rule_tier: number;
  rule_sources: string[];
  rule_tags: string[];
  strength: number;
  badge: string | null;
  sample_n: number;
  entered_at: string;
  price_at_enter: number | null;
  current_price: number | null;
  ret_since_entry: number | null;
  rise_pct?: number | null;
  funding_bps?: number | null;
  oi_chg_pct?: number | null;
  ls?: number | null;
  tp?: number | null;
  vol_24h_usd?: number | null;
  ref_high?: number | null;
  stop_price?: number | null;
  jev_chosen: boolean;
  jev_prob: number | null;
  jev_tp_prob: number | null;
}

export interface PickSlotsResponse {
  generated_at: string;
  updated_at: string | null;
  max_slots: number;
  max_short?: number;
  sample_n?: PickSlotSampleCounts;
  slots: PickSlotItem[];
  jev: {
    configured: boolean;
    status: string | null;
    decided_at: string | null;
    model_id: string | null;
    picks: JevChosenPick[];
    scoreboard: JevShadowScoreboard;
  };
}

export interface JevBotPosition {
  id: number;
  symbol: string;
  direction: PickDirection;
  status: string;
  entry_time: string | null;
  entry_price: number | null;
  current_price: number | null;
  size: number | null;
  tp_price: number | null;
  sl_price: number | null;
  real_ret: number | null;
  demo_pnl_usdt: number | null;
  demo_ret: number | null;
  held_minutes: number;
  source?: string;
  decision_id: number | null;
  exit_status?: "none" | "warning" | "triggered";
  exit_signal?: string | null;
  exit_signal_label?: string | null;
}

export interface JevBotClosedTrade {
  id: number;
  symbol: string;
  direction: PickDirection;
  entry_time: string | null;
  closed_at: string | null;
  entry_price: number | null;
  exit_price: number | null;
  exit_reason: string | null;
  exit_signal?: string | null;
  exit_signal_label?: string | null;
  real_ret: number | null;
  real_kind: string | null;
  demo_pnl_usdt: number | null;
  demo_ret: number | null;
}

export type JevEmptyReason = "no_jev_key" | "bot_disabled" | "below_threshold" | null;

export interface JevBotStatusResponse {
  enabled: boolean;
  order_source?: DemoOrderSource;
  label: string;
  exits_note?: string;
  env: "demo";
  pct: number;
  max_positions: number;
  daily_loss_pct: number;
  stopped_reason: string | null;
  last_run: string | null;
  open_count: number;
  today_pnl: number;
  key_configured: boolean;
  demo_key_configured: boolean;
  empty_reason: JevEmptyReason;
  last_decision_status: string | null;
  last_decision_at: string | null;
  positions: JevBotPosition[];
  closed_trades: JevBotClosedTrade[];
  scoreboard: JevShadowScoreboard;
}

export interface JevKeyStatus {
  configured: boolean;
  masked_api_key: string | null;
  base_url: string | null;
  model: string | null;
}

export interface LiveAutoPosition {
  id: number;
  symbol: string;
  side: "long" | "short";
  status: string;
  entry_time: string | null;
  entry_px: number | null;
  current_px: number | null;
  size: number | null;
  sl_px: number | null;
  pnl_usdt: number | null;
  return_pct: number | null;
  source: DemoOrderSource;
  exit_status: "none" | "warning" | "triggered";
  exit_signal: string | null;
  exit_signal_label: string | null;
}

export interface LiveAutoClosedTrade {
  id: number;
  symbol: string;
  side: "long" | "short";
  entry_time: string | null;
  closed_at: string | null;
  entry_px: number | null;
  exit_px: number | null;
  sl_px: number | null;
  exit_reason: string | null;
  exit_signal: string | null;
  exit_signal_label: string | null;
  pnl_usdt: number | null;
  return_pct: number | null;
  source: DemoOrderSource;
}

export type LiveAutoLeverage = 1 | 2 | 3;

export interface LiveAutoStatusResponse {
  armed: boolean;
  allow_long: boolean;
  allow_short: boolean;
  order_source: DemoOrderSource;
  auto_leverage: LiveAutoLeverage;
  pct: number;
  max_notional_usdt: number;
  max_positions: number;
  daily_loss_pct: number;
  consecutive_errors: number;
  disarm_reason: string | null;
  armed_at: string | null;
  disarmed_at: string | null;
  last_run: string | null;
  key_configured: boolean;
  jev_key_configured: boolean;
  open_count: number;
  today_realized: number;
  unrealized_pnl: number | null;
  positions: LiveAutoPosition[];
  closed_trades: LiveAutoClosedTrade[];
}

export type PaperShortGroupKey = "t4" | "t2_e1a" | "t2_e1b";

export interface PaperShortGroup {
  key: PaperShortGroupKey;
  label: string;
  n: number;
  win_rate: number | null;
  mean_net: number | null;
  mean_excess: number | null;
  censored: number;
  skipped: number;
  pending: number;
  sample_insufficient: boolean;
  badge: string | null;
}

export interface PaperShortSummaryResponse {
  review_date: string;
  min_n: number;
  groups: PaperShortGroup[];
}

export interface SlotX2Summary {
  n: number;
  win_rate: number | null;
  mean_net: number | null;
  mean_alt_net: number | null;
  mean_excess: number | null;
  sl_count: number;
  top_exit_count: number;
  time_count: number;
  censored: number;
  pending: number;
  sample_insufficient: boolean;
  badge: string | null;
  baseline_label: string;
}

export interface SlotLegacy24hSummary {
  n: number;
  n_24h: number;
  hit_rate_24h: number | null;
  avg_ret_24h: number | null;
  avg_excess_24h: number | null;
  tp10: number;
  sl5: number;
  both: number;
  none: number;
  censored: number;
}

export interface SlotShortE1aSummary {
  n: number;
  win_rate: number | null;
  mean_net: number | null;
  mean_alt_net: number | null;
  mean_excess: number | null;
  sl_count: number;
  time_count: number;
  censored: number;
  pending: number;
  sample_insufficient: boolean;
  badge: string | null;
  baseline_label: string;
}

export interface SlotJournalBySource {
  long_x2: Record<PickSlotSource, SlotX2Summary>;
  short_e1a: Record<PickSlotSource, SlotShortE1aSummary>;
}

export interface SlotJournalSummaryResponse {
  review_date: string;
  min_n: number;
  x2: SlotX2Summary;
  short_e1a?: SlotShortE1aSummary;
  by_source?: SlotJournalBySource;
  legacy_24h: SlotLegacy24hSummary;
}

export interface CaseBasisStats {
  matured_fires_n: number;
  win_rate: number | null;
  mean_net: number | null;
  mean_excess: number | null;
  sample_insufficient: boolean;
  badge: string | null;
}

export interface CaseSideSummary {
  side: "long" | "short";
  scored_n: number;
  fires_n: number;
  live_1m: CaseBasisStats;
  hourly_backfill: CaseBasisStats;
}

export interface CaseSignalsSummaryResponse {
  review_date: string;
  min_n: number;
  k: number;
  min_pool_cycles: number;
  long: CaseSideSummary;
  short: CaseSideSummary;
}
