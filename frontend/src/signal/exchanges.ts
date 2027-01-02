import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';

export const EXCHANGES_ENDPOINT = '/api/exchanges';
export const EXCHANGES_QUERY = ['exchanges'] as const;
export const exchangeAccountQuery = (exchange: string, env: string) => ['exchange-account', exchange, env] as const;
export const exchangeContractsQuery = (exchange: string, env: string) => ['exchange-contracts', exchange, env] as const;
export const exchangePath = (exchange: string) => `${EXCHANGES_ENDPOINT}/${encodeURIComponent(exchange)}`;
export const envLabel = (env: string) => env === 'live' ? '实盘' : env;

export interface ExchangeKeyStatus {
  configured: boolean;
  masked_api_key: string | null;
  perm: string | null;
  ip_bound: boolean | null;
  label: string | null;
  saved_at: string | null;
}

export interface ExchangeOrderSettings {
  max_orders: number;
  order_usdt: number;
  leverage: number;
  updated_at: string;
}

export interface ExchangeAutoOpenOrder {
  id: number;
  symbol: string;
  binance_symbol: string | null;
  status: string;
  size: number | null;
  filled_sz: number | null;
  entry_px: number | null;
  sl_px: number | null;
  liq_px: number | null;
  margin_usdt: number | null;
  requested_leverage: number | null;
  used_leverage: number | null;
  leverage_reason: string | null;
  leverage_reason_text: string | null;
  opened_at: string | null;
}

export interface ExchangeAutoSkipItem {
  id: number;
  symbol: string;
  binance_symbol: string | null;
  status?: 'skipped' | 'failed';
  skip_reason: string | null;
  skip_reason_text: string;
  created_at: string | null;
}

export interface ExchangeAutoOrderStatus {
  enabled: boolean;
  available: boolean;
  unavailable_reason: string | null;
  enabled_at: string | null;
  disabled_reason: string | null;
  service_ok: boolean;
  last_seen: string | null;
  activity_ok?: boolean;
  open_orders?: ExchangeAutoOpenOrder[];
  recent_skips?: ExchangeAutoSkipItem[];
}

export interface ExchangeConnection {
  id: string;
  name: string;
  supported: boolean;
  envs: string[];
  fields: { id: string; label: string }[];
  status: Record<string, ExchangeKeyStatus>;
  order_settings?: Record<string, ExchangeOrderSettings | null>;
  order_settings_available?: boolean;
  auto_order?: Record<string, ExchangeAutoOrderStatus>;
}

export function useExchanges(options?: { refetchInterval?: number | false }) {
  return useQuery({
    queryKey: EXCHANGES_QUERY,
    queryFn: async ({ signal }) => (await authHttp.get<ExchangeConnection[]>(EXCHANGES_ENDPOINT, { signal })).data,
    staleTime: 0,
    refetchInterval: options?.refetchInterval ?? false,
    refetchIntervalInBackground: false,
    retry: false,
  });
}

export interface ExchangePosition {
  inst_id: string | null;
  side: string | null;
  size: number | null;
  notional_usd: number | null;
  avg_px: number | null;
  mark_px: number | null;
  upl: number | null;
  upl_ratio: number | null;
  lever: number | null;
  liq_px: number | null;
  margin_mode: string | null;
}

export interface ExchangeOrder {
  ord_id?: string;
  entry?: boolean;
  inst_id: string | null;
  side: string | null;
  pos_side: string | null;
  ord_type: string | null;
  px: number | null;
  sz: number | null;
  filled: number | null;
  state: string | null;
  created_at: number | null;
}

export interface ExchangeFill {
  inst_id: string | null;
  side: string | null;
  pos_side: string | null;
  px: number | null;
  sz: number | null;
  fee: number | null;
  fee_ccy: string | null;
  ts: number | null;
}

export interface ExchangeAccount {
  env: string;
  fetched_at: string;
  config: { uid_tail: string | null; acct_lv: string | null; pos_mode: string | null };
  balance: { total_eq: number | null; avail_usdt: number | null; upl: number | null };
  positions: ExchangePosition[];
  orders: ExchangeOrder[];
  fills: ExchangeFill[];
}

interface ExchangeContracts {
  env: string;
  fetched_at: string;
  tracked: number;
  tradable: number;
  missing: string[];
}

export function useExchangeContracts(exchange: string, env: string) {
  return useQuery({
    queryKey: exchangeContractsQuery(exchange, env),
    queryFn: async ({ signal }) => (await authHttp.get<ExchangeContracts>(`${exchangePath(exchange)}/contracts`, {
      signal, params: { env },
    })).data,
    placeholderData: undefined,
    staleTime: 60 * 60 * 1000,
    gcTime: 60 * 60 * 1000,
    refetchInterval: false,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    retry: false,
  });
}
