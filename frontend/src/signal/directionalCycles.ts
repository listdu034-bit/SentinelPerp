export type AnalysisStatus = 'pending' | 'running' | 'completed' | 'failed' | null;

export const cycleTypes = {
  squeeze: { label: '轧空型', rule: '拉升时散户多空比下降，且空头爆仓多于多头。' },
  new_money: { label: '新资金型', rule: '拉升时持仓量增加至少 20%，且未满足轧空型条件。' },
  other: { label: '其他', rule: '拉升数据未满足轧空型或新资金型条件，或数据缺失。' },
} as const;
export type CycleType = keyof typeof cycleTypes;

interface FallStats {
  count: number;
  median_fall_pct: number | null;
  median_hours_down: number | null;
}

export interface CycleStats {
  total: number;
  median_rise_pct: number | null;
  median_fall_pct: number | null;
  median_hours_up: number | null;
  median_hours_down: number | null;
  round_trip_pct: number | null;
  by_rise: (FallStats & { bucket: '<50' | '50–100' | '>=100' })[];
  by_type: (FallStats & {
    type: CycleType;
    median_rise_pct: number | null;
    round_trip_pct: number | null;
  })[];
  open: { total: number; topped_over_72h: number };
  stale: number;
  as_of: string;
}

export interface Cycle {
  id: number;
  symbol: string;
  status: 'complete';
  type: CycleType;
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
export function duration(hours: number | null) {
  if (hours == null) return '—';
  const whole = Math.round(hours);
  const days = Math.floor(whole / 24);
  const rest = whole % 24;
  return days ? `${days} 天${rest ? ` ${rest} 小时` : ''}` : `${rest} 小时`;
}
export const coin = (symbol: string) => symbol.split('-')[0];

export interface MatchCycle {
  id: number;
  symbol: string;
  top_at: string;
  type: CycleType;
  rise_pct: number | null;
  fall_pct: number | null;
  hours_up: number | null;
  hours_down: number | null;
  features: {
    volume_x_pre: number | null;
    oi_change_pct: number | null;
    retail_change: number | null;
    liquidation_log_ratio: number | null;
  };
}

export interface CycleMatch {
  hour: string;
  current: MatchCycle;
  matches: MatchCycle[];
  similar_median_fall_pct: number | null;
  similar_median_hours_down: number | null;
  bucket: {
    label: '<50' | '50–100' | '>=100';
    count: number;
    median_fall_pct: number | null;
    open_topped_over_72h: number;
  };
}

export const riseBucketLabels = { '<50': '<50%', '50–100': '50–100%', '>=100': '≥100%' } as const;
