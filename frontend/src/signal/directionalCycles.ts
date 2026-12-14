export type AnalysisStatus = 'pending' | 'running' | 'completed' | 'failed' | null;

export interface Cycle {
  id: number;
  symbol: string;
  status: 'complete';
  start_at: string;
  top_at: string;
  low_at: string;
  rise_pct: number;
  fall_pct: number;
  hours_up: number;
  hours_down: number;
  analysis_status: AnalysisStatus;
  has_legacy?: boolean;
}

export const phases = {
  pre: '蓄势', launch: '起爆', rise: '拉升', top: '见顶', fall: '下跌',
} as const;
export type Phase = keyof typeof phases;

export interface Hour {
  hour: string;
  open: number | null;
  high: number | null;
  low: number | null;
  close: number | null;
  volume_usd: number | null;
  oi_usd: number | null;
  funding_bps: number | null;
  account_ls_last: number | null;
  top_position_ls_last: number | null;
  long_liq_usd: number | null;
  short_liq_usd: number | null;
}

export interface CycleDetail extends Cycle {
  segments: Record<Phase, [string, string]>;
  profile: Record<Phase, Record<string, number | null>> | null;
  hourly: Hour[];
  analysis_text: string | null;
  analysis_error: string | null;
  legacy_analysis: { summary?: string; phases?: Record<string, string> } | null;
}

export const number = (value: number | null | undefined, digits = 2) =>
  value == null ? '—' : value.toLocaleString('zh-CN', { maximumFractionDigits: digits });
export const percent = (value: number | null | undefined, digits = 1) =>
  value == null ? '—' : `${number(value, digits)}%`;
export function duration(hours: number) {
  const whole = Math.round(hours);
  const days = Math.floor(whole / 24);
  const rest = whole % 24;
  return days ? `${days} 天${rest ? ` ${rest} 小时` : ''}` : `${rest} 小时`;
}
export const coin = (symbol: string) => symbol.split('-')[0];
