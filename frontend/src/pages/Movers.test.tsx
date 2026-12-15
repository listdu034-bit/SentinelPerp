// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { URL as NodeURL } from 'node:url';
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, expect, it, vi } from 'vitest';
import MockAdapter from 'axios-mock-adapter';
import { m2Http } from '../m2';
import { percent } from '../signal/library';
import type { CycleMatch } from '../signal/directionalCycles';
import Movers from './Movers';

const fixture = vi.hoisted(() => ({ width: 1440 }));
vi.mock('../signal/layout', () => ({
  useContainerWidth: () => ({ width: fixture.width, containerRef: () => {} }),
}));

const day = 86_400_000;
const lowAt = '2026-12-03T15:00:00Z';
const opened = '2026-12-03T23:00:00Z';
const peak = '2026-12-04T10:00:00Z';
const last = '2026-12-04T18:00:00Z';
const windowStart = '2026-12-03T03:00:00Z';
const windowEnd = '2026-12-05T06:00:00Z';
const spark: [string, number][] = [[windowStart, 1], [peak, 1.38], [last, 1.28]];
const soon = new Date(Date.now() + 5.5 * day).toISOString();
const fresh = {
  id: 1, cycle_id: 10, cycle_state: 'falling', symbol: 'O-USDT-SWAP', status: 'falling' as const, opened_at: opened, low_at: lowAt, low_price: 1,
  peak_at: peak, rise: 0.38, hours_to_peak: 19, drawdown_now: 0.07, giveback: 0.35, back_at: null,
  last_at: last, case_id: null, spark, window_start: windowStart, window_end: windowEnd,
  data_expires_at: new Date(Date.now() + 59 * day).toISOString(), saveable: true,
};
const saved = {
  ...fresh, id: 2, cycle_id: 20, cycle_state: 'complete', symbol: 'MEME-USDT-SWAP', status: 'rising' as const, case_id: 'case-1',
  data_expires_at: soon, saveable: true,
};
const expired = {
  ...fresh, id: 3, cycle_id: null, cycle_state: null, symbol: 'H-USDT-SWAP', status: 'ended' as const, case_id: null,
  data_expires_at: new Date(Date.now() - day).toISOString(), saveable: false,
};
const summary = {
  days: 30, count: 110, per_day_mean: 4, per_day_median: 4, per_day_max: 9,
  median_rise: 0.45, median_hours_to_peak: 26.5, peak_within_60h: 82,
  ended: 74, giveback_half: 67, ended_back: 37,
};

let mock: MockAdapter;
afterEach(() => { cleanup(); fixture.width = 1440; mock?.restore(); });

function mount(entry = '/movers', match?: CycleMatch) {
  mock = new MockAdapter(m2Http);
  mock.onGet('/movers/summary').reply(config => [200, { ...summary, days: Number(config.params?.days) }]);
  mock.onGet('/movers').reply(200, [fresh, saved, expired]);
  if (match) mock.onGet('/library/cycles/10/match').reply(200, match);
  else mock.onGet('/library/cycles/10/match').reply(404);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[entry]}><Movers /></MemoryRouter></QueryClientProvider>);
  return view;
}
const lastParams = (url: string) => mock.history.get.filter(request => request.url === url).at(-1)?.params;

it('renders the desktop list, tiles, expiry, and the library link', async () => {
  const view = mount();
  const row = await screen.findByRole('row', { name: /^O\s*-USDT-SWAP/ });
  expect(within(row).getByText('回落中')).toBeTruthy();
  expect(view.container.querySelector('.mv-scroll')).toBeTruthy();
  expect(screen.getByRole('table')).toBeTruthy();
  expect(screen.getByText('30 天异动')).toBeTruthy();
  expect(screen.getByText('110')).toBeTruthy();
  expect(screen.getByText('日均 4.0 · 中位 4 · 最多 9')).toBeTruthy();
  expect(screen.getByText(percent(0.45))).toBeTruthy();
  expect(screen.getByText('26.5 时')).toBeTruthy();
  expect(screen.getByText('75% 在 60 时内到顶')).toBeTruthy();
  expect(screen.getByText('67/74')).toBeTruthy();
  expect(screen.getByText('已结束事件 · 37 个回到起点')).toBeTruthy();
  const cycleLink = (element: HTMLElement) => within(element).getByRole('link', { name: '已入库' }).getAttribute('href');
  expect(within(row).getByText('下跌中')).toBeTruthy();
  const savedRow = screen.getByRole('row', { name: /^MEME\s*-USDT-SWAP/ });
  expect(cycleLink(savedRow)).toBe('/library/cycles/20');
  const days = Math.ceil((Date.parse(soon) - Date.now()) / day);
  expect(within(savedRow).getByText(`${days} 天`).className).toContain('is-warn');
  const old = screen.getByRole('row', { name: /^H\s*-USDT-SWAP/ });
  expect(within(old).queryByRole('link', { name: '已入库' })).toBeNull();
  const detail = screen.getByRole('region', { name: '异动详情' });
  expect(within(detail).getByRole('link', { name: '打开合约' }).getAttribute('href')).toBe('/markets/O-USDT-SWAP');
  fireEvent.click(savedRow);
  expect(cycleLink(screen.getByRole('region', { name: '异动详情' }))).toBe('/library/cycles/20');
});

it('shows the open cycle, three historical matches, and their outcomes', async () => {
  const current = {
    id: 10, symbol: fresh.symbol, top_at: peak, rise_pct: 63, fall_pct: 8,
    hours_up: 18, hours_down: null, type: 'squeeze' as const,
    features: { volume_x_pre: 6.2, oi_change_pct: 21, retail_change: -.1, liquidation_log_ratio: Math.log(2) },
  };
  mount('/movers', {
    hour: last, current,
    matches: ['SOL', 'ETH', 'BICO'].map((coin, i) => ({
      ...current, id: i + 21, symbol: `${coin}-USDT-SWAP`, fall_pct: 50 + i, hours_down: 48,
    })),
    similar_median_fall_pct: 51, similar_median_hours_down: 48,
    bucket: { label: '50–100', count: 19, median_fall_pct: 42, open_topped_over_72h: 3 },
  });
  const table = await screen.findByRole('table', { name: '相似历史周期对比' });
  expect(within(table).getAllByRole('row')).toHaveLength(5);
  expect(within(table).getByRole('rowheader', { name: '当前 · O' })).toBeTruthy();
  expect(within(table).getByRole('link', { name: 'SOL' }).getAttribute('href')).toBe('/library/cycles/21');
  expect(screen.queryByText(/个相似周期后来跌幅中位数/)).toBeNull();
  expect(screen.getByText('同涨幅段（50–100%）已完成 19 个，跌幅中位数 42%；另有 3 个见顶超过 3 天仍未完成下跌。')).toBeTruthy();
  expect(screen.getByText('相似周期只作对照阅读。回测显示按相似周期估计跌幅不比按同涨幅段估计更准，所以不给相似周期的预测数。不构成交易建议。')).toBeTruthy();
});

it('shows the empty comparison state before a match exists', async () => {
  mount();
  expect(await screen.findByText('还没有足够数据对比')).toBeTruthy();
});

it('changes the list query from the status, day, and uncased filters', async () => {
  mount();
  await screen.findByRole('row', { name: /^O\s*-USDT-SWAP/ });
  expect(lastParams('/movers')).toEqual({ status: 'all', days: 30, uncased: false, limit: 100 });
  expect(lastParams('/movers/summary')).toEqual({ days: 30 });
  fireEvent.click(screen.getByRole('radio', { name: '上涨中' }));
  await waitFor(() => expect(lastParams('/movers')).toEqual({ status: 'rising', days: 30, uncased: false, limit: 100 }));
  expect(lastParams('/movers/summary')).toEqual({ days: 30 });
  fireEvent.click(screen.getByRole('button', { name: '7 天' }));
  await waitFor(() => {
    expect(lastParams('/movers/summary')).toEqual({ days: 7 });
    expect(lastParams('/movers')).toEqual({ status: 'rising', days: 7, uncased: false, limit: 100 });
  });
  fireEvent.click(screen.getByRole('checkbox', { name: '只看未入库' }));
  await waitFor(() => expect(lastParams('/movers')).toEqual({ status: 'rising', days: 7, uncased: true, limit: 100 }));
  expect(lastParams('/movers/summary')).toEqual({ days: 7 });
  await waitFor(() => expect(screen.getByText('7 天异动')).toBeTruthy());
});

it('opens a linked event on the 60 day window', async () => {
  mount('/movers?event=2&days=60');
  await screen.findByRole('row', { name: /^MEME\s*-USDT-SWAP/ });
  expect(lastParams('/movers')).toEqual({ status: 'all', days: 60, uncased: false, limit: 100 });
  expect(lastParams('/movers/summary')).toEqual({ days: 60 });
  const detail = screen.getByRole('region', { name: '异动详情' });
  expect(within(detail).getByRole('heading', { name: /MEME-USDT-SWAP/ })).toBeTruthy();
  expect(within(detail).getByRole('link', { name: '已入库' }).getAttribute('href')).toBe('/library/cycles/20');
});

it('ignores a day count outside 7, 30, and 60 and falls back when the event is absent', async () => {
  mount('/movers?days=14&event=99');
  await screen.findByRole('row', { name: /^O\s*-USDT-SWAP/ });
  expect(lastParams('/movers')).toEqual({ status: 'all', days: 30, uncased: false, limit: 100 });
  expect(screen.getByText('30 天异动')).toBeTruthy();
  expect(within(screen.getByRole('region', { name: '异动详情' })).getByRole('heading', { name: /O-USDT-SWAP/ })).toBeTruthy();
});

it('uses cards on a phone width and does not mount the scrolling table', async () => {
  fixture.width = 390;
  const view = mount();
  await waitFor(() => expect(view.container.querySelector('.mv-cards')).toBeTruthy());
  expect(view.container.querySelector('.mv-scroll')).toBeNull();
  expect(view.container.querySelector('table')).toBeNull();
  expect(view.container.querySelector('.mv-cards')?.textContent).toContain('O');
  // Vite rewrites the global URL against import.meta.url in the jsdom client
  // environment. Node's URL keeps the file path, as the chart test does.
  const css = readFileSync(new NodeURL('../signal/movers.css', import.meta.url), 'utf8');
  expect(css).toMatch(/\.mv-page\s*\{[^}]*overflow-x:\s*clip/);
  expect(css).toMatch(/\.mv-scroll\s*\{[^}]*overflow-x:\s*auto/);
});

it('shows the squeeze_danger badge next to the coin on /movers when active', async () => {
  mock = new MockAdapter(m2Http);
  mock.onGet('/movers/summary').reply(200, summary);
  mock.onGet('/movers').reply(200, [{ ...fresh, squeeze_danger: true }, saved]);
  mock.onGet('/library/cycles/10/match').reply(404);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(<QueryClientProvider client={client}><MemoryRouter initialEntries={['/movers']}><Movers /></MemoryRouter></QueryClientProvider>);
  const row = await screen.findByRole('row', { name: /^O\s*-USDT-SWAP/ });
  expect(within(row).getByText('逼空中·禁空').className).toContain('sg-tag-warning');
  const savedRow = screen.getByRole('row', { name: /^MEME\s*-USDT-SWAP/ });
  expect(within(savedRow).queryByText('逼空中·禁空')).toBeNull();
  const detail = screen.getByRole('region', { name: '异动详情' });
  expect(within(detail).getByText('逼空中·禁空')).toBeTruthy();
});
