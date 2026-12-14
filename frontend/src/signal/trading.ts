import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import { exchangePath, type ExchangePosition } from './exchanges';

export const botPath = `${exchangePath('okx')}/bot`;
export const botParams = { env: 'demo' };
export const botQuery = ['okx-demo-bot'] as const;
export const botPausedMessage = '已暂停：等待新的信号来源';
export const tradesQuery = ['okx-demo-trades'] as const;

export interface BotSettings {
  enabled: boolean;
  pct: number;
  max_positions: number;
  daily_loss_pct: number;
}

export interface BotStatus extends BotSettings {
  paused: boolean;
  stopped_reason: 'manual' | 'daily_stop' | null;
  last_run: string | null;
  open_count: number;
  today_pnl: number;
  non_bot_positions: ExchangePosition[] | null;
}

export type TradeOutcome = 'tp' | 'sl' | 'time';

export interface BotTrade {
  id: number;
  signal_hour: string;
  symbol: string;
  side: 'long' | 'short';
  condition_name: string | null;
  entry_px: number | null;
  tp_px: number | null;
  sl_px: number | null;
  exit_px: number | null;
  exit_reason: string | null;
  trigger_kind: 'tp' | 'sl' | null;
  trigger_px: number | null;
  funding_usdt: number | null;
  real_kind: TradeOutcome | null;
  real_px: number | null;
  real_at: string | null;
  real_ret: number | null;
  sig_trade_kind: TradeOutcome | null;
  sig_trade_ret: number | null;
  pnl_usdt: number | null;
  return_pct: number | null;
  ev: number | null;
  tp_rate: number | null;
  status: 'skipped' | 'pending' | 'open' | 'closed' | 'failed';
  skip_reason: string | null;
  error: string | null;
}

export interface OutcomeSummary {
  n: number;
  tp: number;
  sl: number;
  time: number;
  avg_ret: number | null;
}

export interface BotHistory {
  paused: boolean;
  trades: BotTrade[];
  summary: {
    n: number;
    win_rate: number | null;
    avg_return: number | null;
    total_pnl: number;
    tp: number;
    sl: number;
    time: number;
    real: OutcomeSummary;
    signals: OutcomeSummary;
  };
}

export function useBotStatus() {
  return useQuery({
    queryKey: botQuery,
    queryFn: async ({ signal }) => (await authHttp.get<BotStatus>(botPath, { signal, params: botParams })).data,
    refetchInterval: 30000,
    retry: false,
  });
}

export function useBotHistory() {
  return useQuery({
    queryKey: tradesQuery,
    queryFn: async ({ signal }) => (await authHttp.get<BotHistory>(`${botPath}/trades`, { signal, params: botParams })).data,
    refetchInterval: 30000,
    retry: false,
  });
}

export function signedAmount(value: number, decimalPlaces = 2) {
  const sign = value < 0 ? '−' : '+';
  return sign + Math.abs(value).toFixed(decimalPlaces);
}
