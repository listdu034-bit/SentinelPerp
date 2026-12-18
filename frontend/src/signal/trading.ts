import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import { exchangePath, type ExchangePosition } from './exchanges';

export const botPath = `${exchangePath('okx')}/bot`;
export const botParams = { env: 'demo' };
export const botQuery = ['okx-demo-bot'] as const;
export const botPausedMessage = '已暂停：等待新的信号来源';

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

export function useBotStatus() {
  return useQuery({
    queryKey: botQuery,
    queryFn: async ({ signal }) => (await authHttp.get<BotStatus>(botPath, { signal, params: botParams })).data,
    refetchInterval: 30000,
    retry: false,
  });
}

export function signedAmount(value: number, decimalPlaces = 2) {
  const sign = value < 0 ? '−' : '+';
  return sign + Math.abs(value).toFixed(decimalPlaces);
}
