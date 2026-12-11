/** Chinese reason text for one stored contribution.

`x` and `|x|` are the same feature. Callers merge them before rendering.
A null value keeps the short name, except a missing liquidation share.
*/

const MINUS = '−';

const SHORT: Record<string, string> = {
  r1: '1 小时',
  r6: '6 小时',
  r24: '24 小时',
  r72: '3 天',
  oi6: '持仓 6h',
  oi24: '持仓 24h',
  oi6_minus_r6: '持仓增速 − 涨幅',
  fund24: '资金费 24h 均',
  fund_last: '资金费',
  vratio6: '成交 6h',
  vratio24_7d: '7 天成交',
  dnorm6: '主动买卖差 6h',
  dnorm24: '主动买卖差 24h',
  basis6: '基差 6h',
  basis24: '基差 24h',
  obi6: '盘口失衡',
  liq_short_share24: '空头爆仓',
  liq24_over_vol: '爆仓 / 成交',
  excess24: '相对 BTC',
  ls_chg24: '多空比 24h',
  tls_chg24: '大户多空比 24h',
  range24: '24h 振幅',
  dist_low72: '离 3 天低点',
  log_vol24: '24h 成交',
};

export interface ContributionTerm {
  feature: string;
  rank: number | null;
  weight_times_value: number | null;
  value: number | null;
}

export interface Reason {
  feature: string;
  text: string;
  term: number;
  rank: number | null;
  negative: boolean;
}

export function featureKey(feature: string): string {
  return feature.startsWith('|') && feature.endsWith('|') && feature.length > 2
    ? feature.slice(1, -1)
    : feature;
}

function signed(value: number, digits: number, suffix = ''): string {
  const sign = value < 0 ? MINUS : '+';
  return `${sign}${Math.abs(value).toFixed(digits)}${suffix}`;
}

function percent(value: number, digits: number): string {
  return signed(value * 100, digits, '%');
}

function plainPercent(value: number, digits: number): string {
  return `${(value * 100).toFixed(digits)}%`;
}

function volumeText(log10: number): string {
  const usd = 10 ** log10;
  if (!Number.isFinite(usd)) return SHORT.log_vol24;
  if (usd >= 1e8) return `24h 成交 ${(usd / 1e8).toFixed(1)}亿`;
  if (usd >= 1e4) return `24h 成交 ${(usd / 1e4).toFixed(1)}万`;
  return `24h 成交 ${usd.toFixed(0)}`;
}

const CLAUSE_NAME: Record<string, string> = {
  dd_high24: '离 24h 高点',
  dd_high72: '离 72h 高点',
  r1: '价格 1h',
  r6: '价格 6h',
  r24: '价格 24h',
  r72: '价格 72h',
  oi6: '持仓 6h',
  oi24: '持仓 24h',
  oi6_minus_r6: '持仓增速 − 涨幅',
  fund24: '资金费 24h 均',
  fund_last: '资金费',
  vratio6: '成交 6h',
  vratio24_7d: '7 天成交',
  dnorm6: '主动买卖差 6h',
  dnorm24: '主动买卖差 24h',
  basis6: '基差 6h',
  basis24: '基差 24h',
  obi6: '盘口失衡',
  liq_short_share24: '空头爆仓占比',
  liq24_over_vol: '爆仓 / 成交',
  excess24: '相对 BTC',
  ls_chg24: '多空比 24h',
  tls_chg24: '大户多空比 24h',
  range24: '24h 振幅',
  dist_low72: '离 3 天低点',
  log_vol24: '24h 成交',
};

const COMPARE: Record<string, string> = { '>=': '≥', '<=': '≤' };

export interface Clause {
  feature: string;
  op: string;
  value: number;
}

function whole(value: number): boolean {
  return Math.abs(value - Math.round(value)) < 1e-6;
}

function adaptiveDigits(value: number): number {
  return whole(value * 100) ? 0 : 1;
}

function volumeAmount(log10: number): string {
  const usd = 10 ** log10;
  if (!Number.isFinite(usd)) return '—';
  if (usd >= 1e8) return `${(usd / 1e8).toFixed(1)}亿`;
  if (usd >= 1e4) return `${(usd / 1e4).toFixed(1)}万`;
  return usd.toFixed(0);
}

function multipleText(value: number): string {
  return whole(value) ? String(Math.round(value)) : value.toFixed(1);
}

/** The value half of a clause, without the feature name or the comparator. */
function boundText(feature: string, value: number): string {
  if (feature === 'fund24' || feature === 'fund_last') return percent(value, 3);
  if (feature === 'basis6' || feature === 'basis24') return percent(value, 2);
  if (feature === 'range24' || feature === 'liq_short_share24') return plainPercent(value, adaptiveDigits(value));
  if (feature === 'liq24_over_vol') return plainPercent(value, 2);
  if (feature === 'obi6') return signed(value, 2);
  if (feature === 'log_vol24') return volumeAmount(value);
  if (feature === 'vratio6' || feature === 'vratio24_7d') return `${multipleText(value)} 倍`;
  return percent(value, adaptiveDigits(value));
}

/** The clause's own feature label, e.g. `价格 24h`. */
export function clauseLabel(feature: string): string {
  if (feature === 'oi6_rank') return '6 小时持仓增幅';
  const base = feature.replace(/_rank$/, '');
  return CLAUSE_NAME[base] ?? base;
}

/** A raw value formatted like a clause bound, e.g. `+41%`. */
export function clauseValue(feature: string, value: number): string {
  if (feature.endsWith('_rank')) return rankPercentile(value, value >= 0.5);
  return boundText(feature, value);
}

function rankPercentile(value: number, high: boolean): string {
  const share = high ? 1 - value : value;
  return `${high ? '前' : '后'} ${plainPercent(share, adaptiveDigits(share))}`;
}

/** One raw-value clause, e.g. `持仓 24h ≥ +20%`. A lone `<= 0` reads `< 0`. */
export function clauseText(feature: string, op: string, value: number): string {
  const name = clauseLabel(feature);
  if (feature.endsWith('_rank')) return `${name} 全市场${rankPercentile(value, op === '>=')}`;
  if (op === '<=' && value === 0) return `${name} < 0`;
  if (feature === 'vratio6' && op === '<=' && value === 0.5) return '成交 6h < 前 18h 的一半';
  const compare = COMPARE[op] ?? op;
  if (feature === 'vratio6') return `成交 6h ${compare} 前 18h 的 ${multipleText(value)} 倍`;
  if (feature === 'vratio24_7d') return `7 天成交 ${compare} 此前 7 天 的 ${multipleText(value)} 倍`;
  return `${name} ${compare} ${boundText(feature, value)}`;
}

/** Collapse two opposite comparisons on one feature into `名称 在 低 ~ 高`. */
export function clauseChips(clauses: Clause[]): string[] {
  const order: string[] = [];
  const groups = new Map<string, Clause[]>();
  for (const clause of clauses) {
    const group = groups.get(clause.feature);
    if (group) group.push(clause);
    else {
      groups.set(clause.feature, [clause]);
      order.push(clause.feature);
    }
  }
  const chips: string[] = [];
  for (const feature of order) {
    const group = groups.get(feature) ?? [];
    const ops = new Set(group.map(clause => clause.op));
    if (group.length === 2 && ops.size === 2 && !feature.endsWith('_rank')) {
      const [left, right] = [...group].sort((a, b) => a.value - b.value);
      const name = CLAUSE_NAME[feature] ?? feature;
      chips.push(`${name} 在 ${boundText(feature, left.value)} ~ ${boundText(feature, right.value)}`);
    } else {
      for (const clause of group) chips.push(clauseText(clause.feature, clause.op, clause.value));
    }
  }
  return chips;
}

/** One feature, already stripped of `| |`. Null value → the short name. */
export function reasonText(feature: string, value: number | null): string {
  const key = featureKey(feature);
  if (key === 'liq_short_share24' && (value == null || !Number.isFinite(value))) return '无爆仓';
  if (value == null || !Number.isFinite(value)) return SHORT[key] ?? key;
  switch (key) {
    case 'r1': return `1 小时 ${percent(value, 1)}`;
    case 'r6': return `6 小时 ${percent(value, 1)}`;
    case 'r24': return `24 小时 ${percent(value, 0)}`;
    case 'r72': return `3 天 ${percent(value, 0)}`;
    case 'oi6': return `持仓 6h ${percent(value, 0)}`;
    case 'oi24': return `持仓 24h ${percent(value, 0)}`;
    case 'oi6_minus_r6': return `持仓增速 − 涨幅 ${percent(value, 1)}`;
    case 'fund24': return `资金费 24h 均 ${percent(value, 3)}`;
    case 'fund_last': return `资金费 ${percent(value, 3)}`;
    case 'vratio6': return `成交 6h 为前 18h 的 ${value.toFixed(1)} 倍`;
    case 'vratio24_7d': return value >= 1
      ? `成交是 7 天均值的 ${value.toFixed(1)} 倍`
      : `成交只有 7 天均值的 ${plainPercent(value, 0)}`;
    case 'dnorm6': return `主动买卖差 6h ${percent(value, 0)}`;
    case 'dnorm24': return `主动买卖差 24h ${percent(value, 0)}`;
    case 'basis6': return `基差 6h ${percent(value, 2)}`;
    case 'basis24': return `基差 24h ${percent(value, 2)}`;
    case 'obi6': return `盘口失衡 ${signed(value, 2)}`;
    case 'liq_short_share24': return `空头爆仓占 ${plainPercent(value, 0)}`;
    case 'liq24_over_vol': return `爆仓 / 成交 ${plainPercent(value, 2)}`;
    case 'excess24': return `${value < 0 ? '跑输' : '跑赢'} BTC ${plainPercent(Math.abs(value), 0)}`;
    case 'ls_chg24': return `多空比 24h ${percent(value, 0)}`;
    case 'tls_chg24': return `大户多空比 24h ${percent(value, 0)}`;
    case 'range24': return `24h 振幅 ${plainPercent(value, 0)}`;
    case 'dist_low72': return `离 3 天低点 ${percent(value, 0)}`;
    case 'log_vol24': return volumeText(value);
    default: return `${key} ${signed(value, 2)}`;
  }
}

/** Sum `x` with `|x|`, then sort by absolute term. */
export function mergeReasons(items: ContributionTerm[] | null | undefined): Reason[] {
  const merged = new Map<string, { term: number; rank: number | null; value: number | null }>();
  for (const item of items ?? []) {
    const feature = featureKey(item.feature);
    const current = merged.get(feature) ?? { term: 0, rank: null, value: null };
    current.term += item.weight_times_value ?? 0;
    if (item.rank != null && Number.isFinite(item.rank)) current.rank = item.rank;
    if (item.value != null && Number.isFinite(item.value)) current.value = item.value;
    merged.set(feature, current);
  }
  return [...merged.entries()]
    .map(([feature, row]) => ({
      feature,
      text: reasonText(feature, row.value),
      term: row.term,
      rank: row.rank,
      negative: row.term < 0,
    }))
    .sort((a, b) => Math.abs(b.term) - Math.abs(a.term) || a.feature.localeCompare(b.feature));
}

export function topReasons(items: ContributionTerm[] | null | undefined, count = 3): Reason[] {
  return mergeReasons(items).slice(0, count);
}

/** Percentile rank is high when the raw value is high. */
export function marketPlace(rank: number | null): string | null {
  if (rank == null || !Number.isFinite(rank)) return null;
  if (rank >= 0.5) return `全市场前 ${Math.max(1, Math.round((1 - rank) * 100))}%`;
  return `全市场后 ${Math.max(1, Math.round(rank * 100))}%`;
}

export function reasonWidths(reasons: Reason[]): number[] {
  const max = Math.max(0, ...reasons.map(reason => Math.abs(reason.term)));
  return reasons.map(reason => (max > 0 ? (Math.abs(reason.term) / max) * 100 : 0));
}
