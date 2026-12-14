// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, useLocation, useSearchParams } from 'react-router-dom';
import { afterEach, expect, it, vi } from 'vitest';
import MockAdapter from 'axios-mock-adapter';
import { m2Http } from '../m2';
import type { ConsensusSignal, ConsensusSignalsResponse } from '../signal/consensusSignals';
import { actualChip, liveText, summaryText, thresholdText } from '../signal/consensusSignals';
import { PriceChart } from './Opportunities';
import ConsensusSignals from './ConsensusSignals';

const fixture = vi.hoisted(() => ({ width: 1200 }));
vi.mock('../signal/layout', () => ({
  useContainerWidth: () => ({ width: fixture.width, containerRef: () => {} }),
}));

const HOUR = '2026-12-07T14:00:00Z';

function signal(changes: Partial<ConsensusSignal>): ConsensusSignal {
  return {
    symbol: 'AAA-USDT-SWAP', condition_id: 'c1', name: '持仓暴增', side: 'long', enabled: true,
    enabled_at_scan: true, verdict: '偏多', agrees: true,
    history: { n: 40, up20: 0.3, down20: 0.1 }, live: { n: 12, up20: 0.25, down20: 0.083 },
    clauses: [{ feature: 'oi6', op: '>=', value: 0.2, actual: 0.27 }],
    streak_hours: 1, episode_start: true, backfill: false, rank: { kind: 'up', rank: 5 }, outcome: null,
    cases: [{ id: 'case-1', symbol: 'OLD-USDT-SWAP' }],
    ...changes,
  };
}

function body(changes: Partial<ConsensusSignalsResponse> = {}): ConsensusSignalsResponse {
  return {
    hour: HOUR, prev_hour: '2026-12-07T13:00:00Z', next_hour: null, scanned: true,
    run: { id: 'r1', created_at: HOUR, prompt_version: 'consensus-v2' },
    base: { up20: 0.1, down20: 0.1 }, enabled_count: 2, condition_count: 3,
    signals: [
      signal({}),
      signal({ symbol: 'BBB-USDT-SWAP', episode_start: false, streak_hours: 5, live: { n: 4, up20: 0.5, down20: 0 }, rank: null }),
      signal({
        symbol: 'CCC-USDT-SWAP', condition_id: 'c2', side: 'short', name: '冲高回落', episode_start: false, streak_hours: 2, backfill: true,
        clauses: [{ feature: 'dd_high24', op: '<=', value: -0.1, actual: -0.15 }],
        rank: { kind: 'move', rank: 12 }, trade: { kind: 'sl', ret: -0.053 },
      }),
      signal({ symbol: 'DDD-USDT-SWAP', condition_id: 'c3', enabled: false, name: '关着的条件' }),
    ],
    ...changes,
  };
}

function LegacyView() {
  const [params, setParams] = useSearchParams();
  function change(patch: Record<string, string | null>) {
    const next = new URLSearchParams(params);
    for (const [key, value] of Object.entries(patch)) {
      if (value) next.set(key, value);
      else next.delete(key);
    }
    setParams(next, { replace: true });
  }
  return <ConsensusSignals tier={fixture.width < 800 ? 'phone' : 'desktop'}
    hourParam={params.get('hour')} signalParam={params.get('signal')} Chart={PriceChart}
    onKind={kind => change({ kind })} onHour={hour => change({ hour, signal: null })}
    onSignal={signal => change({ signal })} />;
}

function Probe() {
  const location = useLocation();
  return <div data-testid="url">{location.pathname}{location.search}</div>;
}

let mock: MockAdapter;
afterEach(() => { cleanup(); fixture.width = 1200; mock?.restore(); });

function mount(data: ConsensusSignalsResponse, entry = '/opportunities?kind=consensus') {
  mock = new MockAdapter(m2Http);
  mock.onGet('/opportunity-model/consensus-signals').reply(200, data);
  mock.onGet(/\/opportunity-model\/symbols\//).reply(200, {
    symbol: 'AAA-USDT-SWAP', hour: HOUR, bars: [
      { hour: HOUR, close: 1, high: 1.1, low: 0.9 },
      { hour: '2026-12-09T14:00:00Z', close: 1.03, high: 1.05, low: 1 },
      { hour: '2026-12-09T15:00:00Z', close: 1.5, high: 1.55, low: 1.4 },
    ],
  });
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[entry]}><LegacyView /><Probe /></MemoryRouter></QueryClientProvider>);
}

it('formats the actual value next to the threshold', () => {
  const clause = { feature: 'oi6', op: '>=', value: 0.2, actual: 0.27 };
  expect(thresholdText(clause)).toBe('≥ +20%');
  expect(actualChip(clause)).toBe('持仓 6h +27%（≥ +20%）');
});

it('names the price clause by its own feature label', () => {
  expect(actualChip({ feature: 'r24', op: '>=', value: 0.3, actual: 0.41 })).toBe('价格 24h +41%（≥ +30%）');
  expect(actualChip({ feature: 'oi6', op: '>=', value: 0.2, actual: 0.27 })).toBe('持仓 6h +27%（≥ +20%）');
  expect(actualChip({ feature: 'r24', op: '<=', value: 0, actual: -0.05 })).toBe('价格 24h −5%（< 0）');
});

it('shows live rates only from ten finished episodes', () => {
  expect(liveText(signal({ live: { n: 9, up20: 1, down20: 0 } }))).toBe('累计中 · 9 次');
  expect(liveText(signal({ live: { n: 10, up20: 0.3, down20: 0.1 } }))).toBe('涨 30.0% / 跌 10.0% · 10 次');
});

it('lists enabled hits first with new, streak, backfill, and outcome', async () => {
  mount(body());
  const table = within(await screen.findByRole('region', { name: '共识信号' })).getByRole('table');
  expect(screen.getByText('已启用的共识条件，在这一小时触发的合约')).toBeTruthy();
  expect(screen.getByText(summaryText(body()))).toBeTruthy();
  expect(summaryText(body())).toBe('已启用 2 / 3 条条件 · 这一小时 3 个信号（新出现 1）');
  const rows = within(table).getAllByRole('row').slice(1);
  expect(rows.map(row => within(row).getAllByRole('cell')[0].textContent)).toEqual(['AAA', 'BBB', 'CCC']);
  expect(within(rows[0]).getByText('新')).toBeTruthy();
  expect(within(rows[1]).getByText('5 小时')).toBeTruthy();
  const cells = (row: HTMLElement) => within(row).getAllByRole('cell');
  expect(cells(rows[0])).toHaveLength(8);
  expect(within(rows[0]).getByRole('link', { name: '下单' }).getAttribute('href'))
    .toBe('/account?env=demo&order=AAA-USDT-SWAP&side=long');
  expect(within(cells(rows[1])[4]).getByText('实测 累计中 · 4 次')).toBeTruthy();
  expect(within(cells(rows[0])[4]).getByText('历史 涨 30.0% / 跌 10.0%')).toBeTruthy();
  expect(within(cells(rows[0])[1]).getByText('起涨前·找做多')).toBeTruthy();
  expect(within(cells(rows[2])[1]).getByText('见顶回落·找做空')).toBeTruthy();
  expect(within(cells(rows[2])[2]).getByText('离 24h 高点 −15%（≤ −10%）')).toBeTruthy();
  expect(within(rows[2]).getByText('回补')).toBeTruthy();
  expect(within(cells(rows[2])[5]).getByText('大波动 #12')).toBeTruthy();
  expect(within(table).getByRole('columnheader', { name: '48 小时交易' })).toBeTruthy();
  expect(within(cells(rows[2])[6]).getByText('止损 −5.3%')).toBeTruthy();
  expect(within(cells(rows[0])[5]).getByText('上涨 #5')).toBeTruthy();
  expect(within(cells(rows[0])[2]).getByText('持仓 6h +27%（≥ +20%）')).toBeTruthy();
  expect(cells(rows[1])[6].textContent).toBe('—');
});

it.each([1200, 390])('renders bracket records at width %i', async width => {
  fixture.width = width;
  mount(body({ signals: [
    signal({
      history: { n: 40, up20: 0.3, down20: 0.1, ev: 0.0028, tp_rate: 0.31 },
      live: { n: 12, up20: null, down20: null, ev: -0.0039, tp_rate: 0.24 },
      trade: { kind: 'tp', ret: 0.097 },
    }),
  ] }));
  expect((await screen.findAllByText(/期望 \+0\.28% · 先止盈 31\.0%/)).length).toBeGreaterThan(0);
  expect(screen.getAllByText(/期望 −0\.39% · 先止盈 24\.0%/).length).toBeGreaterThan(0);
  expect(screen.getAllByText('止盈 +9.7%').length).toBeGreaterThan(0);
});

it('keeps disabled hits in a collapsed section', async () => {
  mount(body());
  const summary = await screen.findByText('未启用条件的触发（1）');
  const details = summary.closest('details') as HTMLDetailsElement;
  expect(details.open).toBe(false);
  expect(within(details).getByText('关着的条件')).toBeTruthy();
});

it('says when no conditions exist', async () => {
  mount(body({ condition_count: 0, enabled_count: 0, signals: [] }));
  expect(await screen.findByText(/还没有共识条件/)).toBeTruthy();
  expect(screen.getByRole('link', { name: /共识条件/ }).getAttribute('href')).toBe('/library/cases?tab=consensus');
});

it('asks to enable conditions but still shows disabled hits', async () => {
  mount(body({ enabled_count: 0, signals: [signal({ enabled: false, name: '关着的条件' })] }));
  expect(await screen.findByText(/还没有启用的共识条件，到 特征库 → 共识条件 里启用/)).toBeTruthy();
  expect(screen.getByText('未启用条件的触发（1）')).toBeTruthy();
});

it('says when nothing fired', async () => {
  mount(body({ signals: [] }));
  expect(await screen.findByText('这一小时没有合约满足已启用的条件')).toBeTruthy();
});

it('steps hours with the endpoint neighbours and keeps the tab in the url', async () => {
  mount(body());
  await screen.findByRole('region', { name: '共识信号' });
  expect((screen.getByRole('button', { name: '下一小时' }) as HTMLButtonElement).disabled).toBe(true);
  fireEvent.click(screen.getByRole('button', { name: '上一小时' }));
  await waitFor(() => expect(screen.getByTestId('url').textContent).toContain('hour=2026-12-07T13%3A00%3A00Z'));
  expect(screen.getByTestId('url').textContent).toContain('kind=consensus');
});

it('opens the detail panel with chart request, clauses, rates, and case links', async () => {
  mount(body());
  const detail = await screen.findByRole('complementary', { name: /AAA-USDT-SWAP 详情/ });
  expect(within(detail).getByRole('link', { name: 'OLD' }).getAttribute('href')).toBe('/library/cases/case-1');
  expect(within(detail).getByText('40 次')).toBeTruthy();
  const longChart = await within(detail).findByRole('img', { name: /标准交易 48 小时/ });
  const takeProfit = within(longChart).getByText('止盈 +10%');
  const stopLoss = within(longChart).getByText('止损 −5%');
  expect(takeProfit.getAttribute('fill')).toBe('var(--sg-up)');
  expect(stopLoss.getAttribute('fill')).toBe('var(--sg-down)');
  expect(Number(takeProfit.getAttribute('y'))).toBeLessThan(Number(stopLoss.getAttribute('y')));
  const endX = Number(takeProfit.getAttribute('x'));
  const futurePath = longChart.querySelector('[data-part="future"]')?.getAttribute('d') ?? '';
  expect(futurePath.match(/L/g)).toHaveLength(1);
  expect(Number(futurePath.match(/L([\d.]+),/)?.[1])).toBeCloseTo(endX, 0);
  expect(mock.history.get.find(call => String(call.url).includes('/symbols/AAA-USDT-SWAP'))?.params)
    .toMatchObject({ kind: 'up', future_hours: 48 });
  fireEvent.click(screen.getByText('CCC').closest('tr') as HTMLElement);
  const shortChart = await screen.findByRole('img', { name: /CCC-USDT-SWAP.*标准交易 48 小时/ });
  const shortProfit = within(shortChart).getByText('止盈 −10%');
  const shortStop = within(shortChart).getByText('止损 +5%');
  expect(shortProfit.getAttribute('fill')).toBe('var(--sg-up)');
  expect(shortStop.getAttribute('fill')).toBe('var(--sg-down)');
  expect(Number(shortProfit.getAttribute('y'))).toBeGreaterThan(Number(shortStop.getAttribute('y')));
  expect(mock.history.get.find(call => String(call.url).includes('/symbols/CCC-USDT-SWAP'))?.params)
    .toMatchObject({ kind: 'move', future_hours: 48 });
});

it('renders cards on a phone and expands one inline', async () => {
  fixture.width = 390;
  mount(body());
  await screen.findByText('未启用条件的触发（1）');
  expect(screen.queryByRole('table')).toBeNull();
  const heads = screen.getAllByRole('button', { expanded: false });
  expect(heads.length).toBeGreaterThanOrEqual(3);
  fireEvent.click(heads[0]);
  expect(await screen.findByRole('complementary', { name: /详情/ })).toBeTruthy();
});

it('shows the launch label and the market percentile on v6 signals', async () => {
  mount(body({
    run: { id: 'r6', created_at: HOUR, prompt_version: 'consensus-v6' },
    signals: [signal({
      clauses: [{ feature: 'oi6_rank', op: '>=', value: 0.9, actual: 0.96 }],
    })],
  }));
  const table = within(await screen.findByRole('region', { name: '共识信号' })).getByRole('table');
  expect(within(table).getByText('启动·找做多')).toBeTruthy();
  expect(within(table).getByText('持仓 6h 前 4%（全市场前 10%）')).toBeTruthy();
});
