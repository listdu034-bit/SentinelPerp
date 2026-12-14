// @vitest-environment jsdom
import { cleanup, render, screen } from '@testing-library/react';
import { afterEach, expect, it } from 'vitest';
import { PhaseChip, PhaseStripCells } from './PhaseView';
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

const range = { ls: 1.9, tp: .66, fund_14d: -.005 };
const rally = {
  day_in_cycle: 3, price_x: 2.1, vol_x: 26, oi_vs_launch: .93, ls_pre: 1.9, ls: .6,
  tp_pre: .7, tp: 1.4, fund_1d: -.0005, doubled: true,
};
const decline = { drawdown: -.53, days_since_peak: 1, oi_vs_peak: -.4, ls: .35, tp: 1.22 };

it.each([
  ['range', range, '未起爆 · 散户 1.9 · 大户 0.66 · 资金费 14 天均（每期） −0.5%'],
  ['launch', { ...rally, doubled: false }, '起爆第 3 天 · 价格 2.1× 基准 · 成交 26× · OI 比起爆前 +93% · 散户 1.9→0.6 · 大户 0.7→1.4 · 每期资金费 −0.05%'],
  ['rally', rally, '起爆第 3 天 · 价格 2.1× 基准 · 成交 26× · OI 比起爆前 +93% · 散户 1.9→0.6 · 大户 0.7→1.4 · 每期资金费 −0.05% · 已翻倍'],
  ['pullback', decline, '离最高点 −53% · 最高点 1 天前 · OI 比最高点 −40% · 散户 0.35 · 大户 1.22'],
  ['decline', decline, '离最高点 −53% · 最高点 1 天前 · OI 比最高点 −40% · 散户 0.35 · 大户 1.22'],
  [null, {}, '数据不足'],
] as const)('renders the joint numbers for %s', (phase, values, expected) => {
  const row = { ...base, ...values, phase };
  expect(phaseLine(row)).toBe(expected);
  render(<PhaseChip value={row} />);
  expect(screen.getByText(phaseLabels[phase ?? 'insufficient']).getAttribute('data-phase')).toBe(phase ?? 'insufficient');
  if (phase && phase !== 'range') expect(phaseHistoryNote(phase)).toMatch(/^历史参考：/);
  else expect(phaseHistoryNote(phase)).toBeNull();
});

it('shows the intraday close and keeps the confirmed phase as secondary text', () => {
  const row: PhaseRow = {
    ...base, phase: 'rally',
    live: { phase: 'ended', price: .9, drawdown: -.57, x: .9, changed: true, at: base.bar_open },
  };
  render(<PhaseChip value={row} />);
  expect(screen.getByText('跌回原价').getAttribute('data-phase')).toBe('ended');
  expect(screen.getByText('盘中').className).toBe('phase-intraday');
  expect(screen.getByText('最近小时收盘：拉升中')).toBeTruthy();
  expect(phaseLine(row)).toBe('盘中：离最高点 −57% · 已跌回起爆前价格 · 最近小时收盘：拉升中');
});

it('uses the last Beijing hour for history and shows live only in today’s cell', () => {
  const day = Date.parse('2026-12-12T16:00:00Z');
  const today = Date.parse('2026-12-13T16:00:00Z');
  const last: PhaseRow = {
    ...base, bar_open: '2026-12-13T15:00:00Z', phase: 'rally',
    live: { phase: 'ended', price: .9, drawdown: -.57, x: .9, changed: true, at: '2026-12-13T16:03:00Z' },
  };
  const first: PhaseRow = { ...base, phase: 'range' };
  render(<PhaseStripCells rows={[last, first]} start={day} end={today} today={today} />);
  const [historical, current] = screen.getAllByRole('listitem');
  expect(historical.dataset.phase).toBe('rally');
  expect(historical.title).not.toContain('已跌回起爆前价格');
  expect(current.dataset.phase).toBe('ended');
  expect(current.title).toContain('已跌回起爆前价格');
});
