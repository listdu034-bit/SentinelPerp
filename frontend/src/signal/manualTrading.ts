import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import { exchangePath } from './exchanges';

export type ManualSide = 'long' | 'short';
export type ManualAction = 'place' | 'amend' | 'cancel' | 'close' | 'amend_tpsl' | 'cancel_tpsl';
export type ManualStatus = 'preview' | 'ok' | 'rejected' | 'unknown' | 'expired' | 'sending';

export const manualPath = `${exchangePath('okx')}/manual`;
export const manualKey = (env: string) => ['okx-manual', env] as const;
const signalEnvKey = 'sentinel-consensus-order-env';

export function selectSignalOrderEnv(env: string) {
  sessionStorage.setItem(signalEnvKey, env);
}

export function signalOrderPath(symbol: string, side: ManualSide) {
  const env = sessionStorage.getItem(signalEnvKey) === 'live' ? 'live' : 'demo';
  return `/account?${new URLSearchParams({ env, order: symbol, side })}`;
}

export const manualActionLabels: Record<ManualAction, string> = {
  place: '下单', amend: '改单', cancel: '撤单', close: '平仓',
  amend_tpsl: '修改止盈止损', cancel_tpsl: '撤销止盈止损',
};

export interface ManualSettings {
  enabled: boolean;
  max_notional_usdt: string | number;
  max_positions: number;
  max_leverage: number;
  daily_loss_usdt: string | number;
}

export interface ManualContract {
  symbol: string;
  last: string | number;
  tick?: string | number;
  min_notional_usdt?: string | number;
  max_leverage?: number;
  tradable: boolean;
}

export interface ManualPreview {
  id: string;
  expires_at: string;
  summary: {
    symbol: string;
    side: ManualSide;
    size?: string | number;
    price?: string | number;
    notional_usdt?: string | number;
    margin_usdt?: string | number;
    leverage?: string | number;
    est_fee_usdt?: string | number;
    sl_px?: string | number;
    tp_px?: string | number;
    sl_distance_pct?: string | number;
    tp_distance_pct?: string | number;
    est_loss_usdt?: string | number;
    est_profit_usdt?: string | number;
    warnings: string[];
  };
}

export interface ManualResult {
  status: ManualStatus;
  ord_id: string | null;
  error: string | null;
}

export interface ManualAuditItem extends ManualResult {
  id: string;
  action: ManualAction;
  symbol: string;
  created_at: string;
}

export interface ManualTPSL {
  algo_id: string;
  symbol: string;
  side: ManualSide | null;
  sl_px: string | null;
  tp_px: string | null;
}

export function useManualQuery<T>(env: string, resource: string, symbol?: string) {
  return useQuery({
    queryKey: [...manualKey(env), resource, symbol],
    queryFn: async ({ signal }) => (await authHttp.get<T>(`${manualPath}/${resource}`, {
      signal, params: { env, symbol },
    })).data,
    enabled: resource !== 'contract' || !!symbol,
    placeholderData: undefined,
    refetchOnWindowFocus: resource !== 'contract',
    refetchOnReconnect: resource !== 'contract',
    retry: false,
  });
}
