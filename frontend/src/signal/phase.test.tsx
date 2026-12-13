// @vitest-environment jsdom
import { cleanup, render, screen } from '@testing-library/react';
import { afterEach, expect, it } from 'vitest';
import { PhaseChip } from './PhaseView';
import { phaseHistoryNote, phaseLabels, phaseLine, type PhaseRow } from './phase';

afterEach(cleanup);

const base: PhaseRow = {
  symbol: 'BICO-USDT-SWAP', bar_open: '2026-12-12T16:00:00Z',
  status: 'ready', phase: null,
  close: 1, base: null, price_x: null, launch_bar: null, day_in_cycle: null,
  peak_bar: null, peak_close: null, days_since_peak: null, drawdown: null,
  doubled: null, vol_x: null, range30: null, vshrink: null, oi30: null,
  oi_usd: null, oi_vs_launch: null, oi_vs_peak: null,
  ls: null, ls_pre: null, tp: null, tp_pre: null, fund_1d: null, fund_14d: null,
};

const quiet = { range30: .38, vshrink: .4, oi30: -.22, ls: 1.9, tp: .66 };
const rally = {
  day_in_cycle: 3, price_x: 2.1, vol_x: 26, oi_vs_launch: .93, ls_pre: 1.9, ls: .6,
  tp_pre: .7, tp: 1.4, fund_1d: -.0005, doubled: true,
};
const decline = { drawdown: -.53, days_since_peak: 1, oi_vs_peak: -.4, ls: .35, tp: 1.22 };

it.each([
  ['quiet', quiet, '30 天振幅 38% · 成交缩到前期 4 成 · OI 30 天 −22% · 散户 1.9 · 大户 0.66'],
  ['range', quiet, '30 天振幅 38% · 成交缩到前期 4 成 · OI 30 天 −22% · 散户 1.9 · 大户 0.66'],
  ['launch', { ...rally, doubled: false }, '起爆第 3 天 · 价格 2.1× 基准 · 成交 26× 死寂期 · OI 比起爆前 +93% · 散户 1.9→0.6 · 大户 0.7→1.4 · 资金费 −0.05%/天'],
  ['rally', rally, '起爆第 3 天 · 价格 2.1× 基准 · 成交 26× 死寂期 · OI 比起爆前 +93% · 散户 1.9→0.6 · 大户 0.7→1.4 · 资金费 −0.05%/天 · 已翻倍'],
  ['pullback', decline, '离最高点 −53% · 最高点 1 天前 · OI 比最高点 −40% · 散户 0.35 · 大户 1.22'],
  ['decline', decline, '离最高点 −53% · 最高点 1 天前 · OI 比最高点 −40% · 散户 0.35 · 大户 1.22'],
  [null, {}, '数据不足'],
] as const)('renders the joint numbers for %s', (phase, values, expected) => {
  const row = { ...base, ...values, phase };
  expect(phaseLine(row)).toBe(expected);
  render(<PhaseChip value={row} />);
  expect(screen.getByText(phaseLabels[phase ?? 'insufficient']).getAttribute('data-phase')).toBe(phase ?? 'insufficient');
  if (phase) expect(phaseHistoryNote(phase)).toMatch(/^历史参考：/);
});
