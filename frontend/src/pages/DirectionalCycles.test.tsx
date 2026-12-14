// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { LegacyCaseRedirect } from '../App';
import { m2Http } from '../m2';
import { segmentNames, type Cycle, type CycleDetail, type CycleSummary } from '../signal/cycles';
import DirectionalCycles from './DirectionalCycles';
import { CycleProfile } from './DirectionalCycleDetail';

const layout = vi.hoisted(() => ({ width: 1440 }));
vi.mock('../signal/layout', async importOriginal => ({
  ...await importOriginal<typeof import('../signal/layout')>(),
  useContainerWidth: () => ({ width: layout.width, containerRef: () => {} }),
}));

const cycle: Cycle = {
  id: 1, symbol: 'BLUR-USDT-SWAP', direction: 'up', kind: 'fast', status: 'closed',
  start_at: '2026-12-04T00:00:00Z', trigger_at: '2026-12-04T01:00:00Z',
  extreme_at: '2026-12-04T04:00:00Z', end_at: '2026-12-04T05:00:00Z',
  end_reason: 'retrace', move_pct: 39, sources: ['detector'], peers_6h: 10,
  market_wide: true, btc_move_pct: 3, eth_move_pct: null,
};

let mock: MockAdapter;
let client: QueryClient;
beforeEach(() => {
  layout.width = 1440;
  mock = new MockAdapter(m2Http);
  client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
});
afterEach(() => {
  cleanup();
  client.clear();
  mock.restore();
});

function Location() {
  const location = useLocation();
  return <output aria-label="位置">{location.pathname}{location.search}{location.hash}</output>;
}
function mount(path = '/library') {
  render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[path]}>
    <DirectionalCycles /><Location />
  </MemoryRouter></QueryClientProvider>);
}

it('loads URL filters, pages on the server, and resets paging when filters change', async () => {
  mock.onGet('/library/cycles').reply(200, { cycles: [cycle], total: 120 });
  mount('/library?direction=down&kind=multi&status=closed&market=market_wide&symbol=BLUR&page=2');
  const table = await screen.findByRole('table', { name: '周期' });
  expect(mock.history.get[0].params).toEqual({
    direction: 'down', kind: 'multi', status: 'closed', market: 'market_wide', symbol: 'BLUR', limit: 50, offset: 50,
  });
  expect((screen.getByLabelText('方向') as HTMLSelectElement).value).toBe('down');
  expect(within(table).getByRole('link', { name: cycle.symbol }).getAttribute('href')).toBe('/library/cycles/1');
  fireEvent.click(screen.getByRole('button', { name: '下一页' }));
  await screen.findByText(/第 3 \/ 3 页/);
  expect(mock.history.get.at(-1)?.params.offset).toBe(100);
  fireEvent.change(screen.getByLabelText('币种搜索'), { target: { value: 'ETH' } });
  await screen.findByText(/第 1 \/ 3 页/);
  expect(mock.history.get.at(-1)?.params).toMatchObject({ offset: 0, symbol: 'ETH' });
  expect(screen.getByLabelText('位置').textContent).toContain('symbol=ETH');
  expect(screen.getByLabelText('位置').textContent).not.toContain('page=');
});

it('shows phone cards with the same facts and no table', async () => {
  layout.width = 390;
  mock.onGet('/library/cycles').reply(200, { cycles: [cycle], total: 1 });
  mount();
  const card = await screen.findByRole('article');
  expect(screen.queryByRole('table')).toBeNull();
  for (const text of ['↑ 上涨', '已结束', '回吐 90%', '大盘联动', '+3.00%', '自动']) {
    expect(within(card).getByText(text)).toBeTruthy();
  }
});

it('shows the six detail segments, all groups, and null and coverage labels', () => {
  const detail: CycleDetail = {
    ...cycle, segments: { after: [cycle.extreme_at, cycle.end_at!] },
    profile: { after: { snapshot_minutes: 0, hourly_minutes: 60, buy_sell_ratio: null, funding_bps: 0 } },
    hourly: [],
  };
  render(<CycleProfile cycle={detail} names={segmentNames(cycle.direction)} />);
  const table = screen.getByRole('table', { name: '分段指标' });
  expect(within(table).getAllByRole('columnheader').length).toBeGreaterThanOrEqual(7);
  for (const label of ['价格与成交', '持仓与资金费', '多空比', '盘口与强平', '大盘', '仅分钟快照', '小时 60 分钟']) {
    expect(within(table).getByText(label)).toBeTruthy();
  }
  expect(within(table).getByText('0.00 bps')).toBeTruthy();
  expect(within(table).getAllByText('—').length).toBeGreaterThan(0);
});

it('uses the common defaults, highlights inclusive thresholds, and ranks statements', async () => {
  const report: CycleSummary = {
    cycles: 44, segments: { top: {
      medians: { retail_ls_mean: 1.3, funding_bps: 1.8 },
      vs_pre: {
        retail_ls_mean: { higher_share: .22, n: 44 },
        funding_bps: { higher_share: .7, n: 20 },
        basis_bps: { higher_share: .3, n: 20 },
        oi_change_pct: { higher_share: .95, n: 19 },
        price_change_pct: { higher_share: .69, n: 44 },
      },
    } },
  };
  mock.onGet('/library/cycles/summary').reply(200, report);
  mount('/library?tab=common');
  const table = await screen.findByRole('table', { name: '共同点' });
  expect(mock.history.get[0].params).toEqual({ direction: 'up', market: 'independent' });
  expect(table.querySelectorAll('[data-comparison=higher]')).toHaveLength(1);
  expect(table.querySelectorAll('[data-comparison=lower]')).toHaveLength(2);
  expect(table.querySelectorAll('[data-comparison=small]')).toHaveLength(1);
  const sentences = screen.getAllByRole('listitem');
  expect(sentences).toHaveLength(3);
  expect(sentences[0].textContent).toBe('顶部：散户多空比未高于前段（78%，n=44）');
});

it.each([
  ['/library/new?symbol=BLUR#top', '/library/cases/new?symbol=BLUR#top'],
  ['/library/6b56bc33-ca47-4d63-8123-1261d851dab5', '/library/cases/6b56bc33-ca47-4d63-8123-1261d851dab5'],
])('redirects %s to %s', (old, next) => {
  render(<MemoryRouter initialEntries={[old]}><Routes>
    <Route path="/library/new" element={<LegacyCaseRedirect />} />
    <Route path="/library/:id" element={<LegacyCaseRedirect />} />
    <Route path="/library/cases/:id" element={<Location />} />
  </Routes></MemoryRouter>);
  expect(screen.getByLabelText('位置').textContent).toBe(next);
});
