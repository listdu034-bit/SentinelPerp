import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import { exchangePath } from './exchanges';

export type ManualSide = 'long' | 'short';
export type ManualAction = 'place' | 'amend' | 'cancel' | 'close' | 'amend_tpsl' | 'cancel_tpsl';
export type ManualStatus = 'preview' | 'ok' | 'rejected' | 'unknown' | 'expired' | 'sending';

export const MANUAL_ENV = 'live' as const;
export const manualPath = `${exchangePath('okx')}/manual`;
export const manualKey = () => ['okx-manual', MANUAL_ENV] as const;

export const manualActionLabels: Record<ManualAction, string> = {
  place: '下单', amend: '改单', cancel: '撤单', close: '平仓',
  amend_tpsl: '修改止盈止损', cancel_tpsl: '撤销止盈止损',
};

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

export function useManualQuery<T>(resource: string, enabled = true) {
  return useQuery({
    queryKey: [...manualKey(), resource],
    queryFn: async ({ signal }) => (await authHttp.get<T>(`${manualPath}/${resource}`, {
      signal, params: { env: MANUAL_ENV },
    })).data,
    enabled,
    placeholderData: undefined,
    refetchOnWindowFocus: true,
    refetchOnReconnect: true,
    retry: false,
  });
}
