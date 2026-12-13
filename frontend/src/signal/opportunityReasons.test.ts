import { expect, it } from 'vitest';
import { clauseChips, clauseText, marketPlace, mergeReasons, reasonText, topReasons, type ContributionTerm } from './opportunityReasons';

const cases: Array<[string, number | null, string]> = [
  ['r1', 0.012, '1 小时 +1.2%'],
  ['r1', -0.034, '1 小时 −3.4%'],
  ['r6', 0.056, '6 小时 +5.6%'],
  ['r24', 0.19, '24 小时 +19%'],
  ['r24', -0.267, '24 小时 −27%'],
  ['r72', -0.08, '3 天 −8%'],
  ['oi6', 0.12, '持仓 6h +12%'],
  ['oi24', -0.05, '持仓 24h −5%'],
  ['oi6_minus_r6', 0.012, '持仓增速 − 涨幅 +1.2%'],
  ['fund24', 0.0001, '资金费 24h 均 +0.010%'],
  ['fund_last', -0.00025, '资金费 −0.025%'],
  ['vratio6', 2.5, '成交 6h 为前 18h 的 2.5 倍'],
  ['vratio24_7d', 51.6, '成交是 7 天均值的 51.6 倍'],
  ['vratio24_7d', 1, '成交是 7 天均值的 1.0 倍'],
  ['vratio24_7d', 0.42, '成交只有 7 天均值的 42%'],
  ['dnorm6', 0.15, '主动买卖差 6h +15%'],
  ['dnorm24', -0.08, '主动买卖差 24h −8%'],
  ['basis6', 0.0012, '基差 6h +0.12%'],
  ['basis24', -0.0003, '基差 24h −0.03%'],
  ['obi6', 0.42, '盘口失衡 +0.42'],
  ['obi6', -0.08, '盘口失衡 −0.08'],
  ['liq_short_share24', 0.62, '空头爆仓占 62%'],
  ['liq_short_share24', null, '无爆仓'],
  ['liq24_over_vol', 0.03456, '爆仓 / 成交 3.46%'],
  ['excess24', 0.12, '跑赢 BTC 12%'],
  ['excess24', -0.08, '跑输 BTC 8%'],
  ['excess24', 0, '跑赢 BTC 0%'],
  ['ls_chg24', 0.08, '散户多空比（人数） 24h +8%'],
  ['tls_chg24', -0.03, '大户多空比（人数） 24h −3%'],
  ['range24', 0.46, '24h 振幅 46%'],
  ['dist_low72', 0.12, '离 3 天低点 +12%'],
  ['log_vol24', 8.2, '24h 成交 1.6亿'],
  ['log_vol24', 6, '24h 成交 100.0万'],
  ['r1', null, '1 小时'],
  ['range24', null, '24h 振幅'],
  ['|r24|', 0.19, '24 小时 +19%'],
];

it.each(cases)('formats %s %s', (feature, value, text) => {
  expect(reasonText(feature, value)).toBe(text);
});

it('merges x with |x|, keeps the top three, and marks a negative sum', () => {
  const items: ContributionTerm[] = [
    { feature: 'r24', rank: 0.2, weight_times_value: 0.2, value: -0.08 },
    { feature: '|r24|', rank: 0.2, weight_times_value: -0.5, value: -0.08 },
    { feature: 'range24', rank: 0.99, weight_times_value: 1.2, value: 0.46 },
    { feature: 'oi6', rank: 0.4, weight_times_value: 0.1, value: null },
    { feature: 'fund_last', rank: null, weight_times_value: -0.05, value: null },
  ];
  const merged = mergeReasons(items);
  expect(merged.map(reason => reason.feature)).toEqual(['range24', 'r24', 'oi6', 'fund_last']);
  expect(merged[1]).toMatchObject({ text: '24 小时 −8%', term: -0.3, negative: true, rank: 0.2 });
  expect(merged[2].text).toBe('持仓 6h');
  expect(topReasons(items).map(reason => reason.feature)).toEqual(['range24', 'r24', 'oi6']);
  expect(topReasons(null)).toEqual([]);
});

const clauseCases: Array<[string, string, number, string]> = [
  ['oi24', '>=', 0.2, '持仓 24h ≥ +20%'],
  ['oi6', '<=', -0.1, '持仓 6h ≤ −10%'],
  ['r24', '>=', 0.3, '价格 24h ≥ +30%'],
  ['r72', '>=', 0.5, '价格 72h ≥ +50%'],
  ['r1', '>=', 0.012, '价格 1h ≥ +1.2%'],
  ['fund24', '<=', 0, '资金费 24h 均 < 0'],
  ['fund24', '>=', 0.0001, '资金费 24h 均 ≥ +0.010%'],
  ['r24', '<=', 0, '价格 24h < 0'],
  ['vratio6', '>=', 3, '成交 6h ≥ 前 18h 的 3 倍'],
  ['vratio6', '<=', 0.5, '成交 6h < 前 18h 的一半'],
  ['vratio6', '<=', 2, '成交 6h ≤ 前 18h 的 2 倍'],
  ['vratio24_7d', '>=', 2, '7 天成交 ≥ 此前 7 天 的 2 倍'],
  ['basis24', '<=', -0.0003, '基差 24h ≤ −0.03%'],
  ['obi6', '>=', 0.42, '盘口失衡 ≥ +0.42'],
  ['range24', '>=', 0.46, '24h 振幅 ≥ 46%'],
  ['liq_short_share24', '>=', 0.62, '空头爆仓占比 ≥ 62%'],
  ['excess24', '<=', -0.08, '相对 BTC ≤ −8%'],
  ['log_vol24', '>=', 8, '24h 成交 ≥ 1.0亿'],
];

it.each(clauseCases)('reads clause %s %s %s', (feature, op, value, text) => {
  expect(clauseText(feature, op, value)).toBe(text);
});

it('joins a feature range and keeps a lone zero comparison outside it', () => {
  expect(clauseChips([
    { feature: 'oi24', op: '>=', value: 0.2 },
    { feature: 'r24', op: '<=', value: 0.05 },
    { feature: 'r24', op: '>=', value: -0.05 },
  ])).toEqual(['持仓 24h ≥ +20%', '价格 24h 在 −5% ~ +5%']);
  expect(clauseChips([
    { feature: 'r24', op: '>=', value: -0.05 },
    { feature: 'r24', op: '<=', value: 0 },
  ])).toEqual(['价格 24h 在 −5% ~ +0%']);
  expect(clauseText('fund24', '<=', 0)).toBe('资金费 24h 均 < 0');
});

it('reads a high percentile as the front of the market', () => {
  expect(marketPlace(0.99)).toBe('全市场前 1%');
  expect(marketPlace(1)).toBe('全市场前 1%');
  expect(marketPlace(0.9)).toBe('全市场前 10%');
  expect(marketPlace(0.05)).toBe('全市场后 5%');
  expect(marketPlace(null)).toBeNull();
});

it('formats rank bounds as market tails', () => {
  expect(clauseText('oi6_rank', '>=', 0.9)).toBe('持仓 6h 全市场前 10%');
  expect(clauseText('basis6_rank', '<=', 0.1)).toBe('基差 6h 全市场后 10%');
  expect(clauseChips([
    { feature: 'oi6_rank', op: '>=', value: 0.2 },
    { feature: 'oi6_rank', op: '<=', value: 0.8 },
  ])).toEqual(['持仓 6h 全市场前 80%', '持仓 6h 全市场后 80%']);
});
