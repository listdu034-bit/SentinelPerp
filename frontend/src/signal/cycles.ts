export interface Cycle {
  id: number;
  symbol: string;
  direction: 'up' | 'down';
  kind: 'fast' | 'multi';
  status: 'open' | 'closed';
  start_at: string;
  trigger_at: string;
  extreme_at: string;
  end_at: string | null;
  end_reason: 'retrace' | 'stale' | null;
  move_pct: number | null;
  sources: ('detector' | 'legacy')[];
  peers_6h: number;
  market_wide: boolean;
  btc_move_pct: number | null;
  eth_move_pct: number | null;
}

export type Measurements = Record<string, number | null>;
type HourMetric = 'close' | 'volume_usd' | 'oi_usd' | 'funding_avg' | 'account_ls_last' |
  'top_position_ls_last' | 'long_liq_usd' | 'short_liq_usd';
export type Hour = { hour: string } & Record<HourMetric, number | null>;
export interface CycleDetail extends Cycle {
  profile: Record<string, Measurements> | null;
  segments: Record<string, [string, string]>;
  hourly: Hour[];
}
export interface Comparison { higher_share: number | null; n: number }
export interface CycleSummary {
  cycles: number;
  segments: Record<string, { medians: Measurements; vs_pre?: Record<string, Comparison> }>;
}

const decimal = (n: number) => n.toFixed(2);
const signed = (n: number, unit: string) => `${n > 0 ? '+' : ''}${decimal(n)}${unit}`;
export const percent = (n: number) => signed(n, '%');
export const bps = (n: number) => signed(n, ' bps');
export const usd = (n: number) => n >= 1e8 ? `$${decimal(n / 1e8)}亿` :
  n >= 1e4 ? `$${decimal(n / 1e4)}万` : `$${decimal(n)}`;
export const value = (n: number | null | undefined, format = decimal) =>
  n == null ? '—' : format(n);
export const duration = (from: string | null, to: string | null) =>
  from && to ? `${Number(((Date.parse(to) - Date.parse(from)) / 3600000).toFixed(1))} 小时` : '—';

type Metric = [key: string, label: string, format: (n: number) => string];
export const groups: { label: string; metrics: Metric[] }[] = [
  { label: '价格与成交', metrics: [
    ['price_change_pct', '价格变化', percent], ['volume_per_minute', '每分钟成交额', usd],
    ['volume_x_pre', '成交额 / 前段', n => `${decimal(n)}×`], ['buy_sell_ratio', '主动买卖比', decimal],
  ] },
  { label: '持仓与资金费', metrics: [
    ['oi_change_pct', 'OI 变化', percent], ['funding_bps', '资金费', bps], ['basis_bps', '基差', bps],
  ] },
  { label: '多空比', metrics: [
    ['retail_ls_mean', '散户多空比', decimal], ['retail_ls_last', '散户多空比期末', decimal],
    ['top_account_ls_mean', '大户账户比', decimal], ['top_position_ls_mean', '大户持仓比', decimal],
  ] },
  { label: '盘口与强平', metrics: [
    ['obi_10bps_mean', '盘口失衡 10 bps', decimal],
    ['long_liq_per_minute', '每分钟多头强平', usd], ['short_liq_per_minute', '每分钟空头强平', usd],
  ] },
  { label: '大盘', metrics: [
    ['btc_price_change_pct', 'BTC 价格变化', percent], ['eth_price_change_pct', 'ETH 价格变化', percent],
  ] },
];

export const segmentLabels: Record<string, string> = {
  pre: '前段', rise1: '上涨一段', rise2: '上涨二段', top: '顶部', drop1: '下跌一段',
  drop2: '下跌二段', bottom: '底部', after: '极值后一小时', fall: '回撤', rebound: '反弹',
};
export const segmentNames = (direction: Cycle['direction']) => direction === 'up'
  ? ['pre', 'rise1', 'rise2', 'top', 'after', 'fall'] : ['pre', 'drop1', 'drop2', 'bottom', 'after', 'rebound'];

export function comparisonTone(comparison?: Comparison) {
  if (!comparison) return undefined;
  if (comparison.n < 20) return 'small';
  if (comparison.higher_share == null) return undefined;
  if (comparison.higher_share >= .7) return 'higher';
  if (comparison.higher_share <= .3) return 'lower';
}

export const share = (n: number) => `${Math.round(n * 100)}%`;
export function findings(summary: CycleSummary, segments: string[]) {
  return segments.flatMap(name => groups.slice(0, 4).flatMap(({ metrics }) => metrics.flatMap(([key, label]) => {
    const comparison = summary.segments[name]?.vs_pre?.[key];
    const tone = comparisonTone(comparison);
    if (!comparison || comparison.higher_share == null || (tone !== 'higher' && tone !== 'lower')) return [];
    const higher = comparison.higher_share;
    return [{
      strength: Math.abs(higher - .5),
      text: `${segmentLabels[name]}：${label}${tone === 'higher' ? '高于前段' : '未高于前段'}（${share(tone === 'higher' ? higher : 1 - higher)}，n=${comparison.n}）`,
    }];
  }))).sort((a, b) => b.strength - a.strength).slice(0, 8);
}
