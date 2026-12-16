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
