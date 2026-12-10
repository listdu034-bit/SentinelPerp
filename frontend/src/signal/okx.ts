export const OKX_ENDPOINT = '/api/exchange/okx';
export const OKX_ACCOUNT_QUERY = ['okx', 'account', 'demo'] as const;

export interface OkxKeyStatus {
  configured: boolean;
  masked_api_key: string | null;
  perm: string | null;
  ip_bound: boolean | null;
  label: string | null;
  saved_at: string | null;
}

export interface OkxPosition {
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

export interface OkxOrder {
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

export interface OkxFill {
  inst_id: string | null;
  side: string | null;
  pos_side: string | null;
  px: number | null;
  sz: number | null;
  fee: number | null;
  fee_ccy: string | null;
  ts: number | null;
}

export interface OkxAccount {
  env: 'demo';
  fetched_at: string;
  config: { uid_tail: string | null; acct_lv: string | null; pos_mode: string | null };
  balance: { total_eq: number | null; avail_usdt: number | null; upl: number | null };
  positions: OkxPosition[];
  orders: OkxOrder[];
  fills: OkxFill[];
}
