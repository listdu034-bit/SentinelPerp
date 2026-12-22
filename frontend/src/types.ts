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

export type AutoOrderSource = "rule_top2" | "jev";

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
  source: AutoOrderSource;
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
  source: AutoOrderSource;
}

export type LiveAutoLeverage = number;

export interface LiveAutoSafeLeverage {
  long: number;
  short: number;
}

export interface LiveAutoPerformance {
  total_realized: number;
  closed_count: number;
  wins: number;
  losses: number;
  win_rate: number | null;
  unrealized: number | null;
  total: number | null;
  today_realized: number;
  fees_funding: number;
  since: string | null;
  equity: number | null;
  total_pct: number | null;
}

export interface LiveAutoStatusResponse {
  venue?: "okx" | "binance" | string | null;
  trading_disabled?: boolean;
  trading_disabled_reason?: string | null;
  armed: boolean;
  allow_long: boolean;
  allow_short: boolean;
  order_source: AutoOrderSource;
  auto_leverage: LiveAutoLeverage;
  long_leverage?: LiveAutoLeverage;
  short_leverage?: LiveAutoLeverage;
  max_leverage?: number;
  safe_leverage?: LiveAutoSafeLeverage;
  sizing_mode?: "equal_split" | string;
  pct: number;
  max_notional_usdt?: number | null;
  max_positions?: number;
  jev_max_positions?: number;
  daily_loss_pct: number;
  cooldown_hours?: number;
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
  performance?: LiveAutoPerformance;
  positions: LiveAutoPosition[];
  closed_trades: LiveAutoClosedTrade[];
}
