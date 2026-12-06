// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, expect, it, vi } from 'vitest';
import MockAdapter from 'axios-mock-adapter';
import { m2Http } from '../m2';
import { aucText, dayLabel, leadText, rateText, type BandStats, type LiveModel, type OpportunityModel, type PrecisionSlice } from '../signal/opportunityModel';
import OpportunityModelPage from './OpportunityModel';

const fixture = vi.hoisted(() => ({ width: 1100 }));
vi.mock('../signal/layout', () => ({
  useContainerWidth: () => ({ width: fixture.width, containerRef: () => {} }),
}));

const slice = (rate: number | null, base: number | null, count: number | null, hours: number | null = null): PrecisionSlice => ({ rate, base, count, hours });
const band = (changes: Partial<BandStats>): BandStats => ({
  band: null, count: null, up20: null, down20: null, up_first: null,
  median_max_up: null, median_max_down: null, either20: null, ...changes,
});

const up: OpportunityModel = {
  version: 'up-v1-202612060600', kind: 'up', label: 'up_first',
  trained_from: '2026-10-01T00:00:00Z', trained_until: '2026-12-01T00:00:00Z', created_at: '2026-12-06T06:00:00Z',
  backtest: {
    auc: 0.774,
    fold_auc: [{ start: '2026-11-01T00:00:00Z', end: '2026-11-08T00:00:00Z', auc: 0.71, test: 12 }],
    precision: { top1: slice(0.4, 0.1, 8), top3: slice(0.33, 0.1, 24), top10: slice(0.28, 0.1, 80) },
    bands: [
      band({ band: '1-3', count: 40, up_first: 0.31, up20: 0.4, down20: 0.2 }),
      band({ band: '4-10', count: 20, up_first: 0.2, up20: 0.25, down20: 0.15 }),
      band({ band: '11-30', count: 10, up_first: 0.1, up20: 0.12, down20: 0.11 }),
      band({ band: '31+', count: 5, up_first: 0.04, up20: 0.05, down20: 0.08 }),
    ],
    base: band({ count: 100, up_first: 0.12, up20: 0.14, down20: 0.1 }),
    mover_recall: { events: 40, hits: 12, share: 0.3, median_lead_hours: 6.3 },
    symbols_per_day: 3.5,
  },
};
const move: OpportunityModel = {
  ...up,
  version: 'move-v1-202612060600', kind: 'move', label: 'up20_or_down20',
  backtest: {
    ...up.backtest,
    auc: 0.812,
    bands: [band({ band: '1-3', count: 50, either20: 0.44, up_first: 0.2, up20: 0.3, down20: 0.2 })],
    base: band({ count: 90, either20: 0.22, up_first: 0.1, up20: 0.12, down20: 0.11 }),
    precision: { top1: slice(0.5, 0.22, 9), top3: slice(0.4, 0.22, 20), top10: slice(0.3, 0.22, 40) },
  },
};
const liveUp: LiveModel = {
  version: up.version, kind: 'up', label: 'up_first', scored_hours: 60,
  last_scored_hour: '2026-12-06T11:00:00Z', labelled_hours: 48, pending_rows: 12,
  bands: [
    band({ band: '1-3', count: 80, up_first: 0.184, up20: 0.2, down20: 0.1 }),
    band({ band: '4-10', count: 12, up_first: 0.41, up20: 0.5, down20: 0.25 }),
    band({ band: '11-30', count: 0 }),
    band({ band: '31+', count: 40, up_first: 0.05, up20: 0.06, down20: 0.2 }),
  ],
  base: band({ count: 200, up_first: 0.09, up20: 0.1, down20: 0.08 }),
  precision: { top1: slice(0.5, 0.09, 48, 48), top3: slice(0.33, 0.09, 90, 48), top10: slice(0.22, 0.09, 200, 48) },
  daily: [{ day: '2026-11-29', labelled_rows: 6, top10_rate: 0.25, base_rate: 0.1, top10_count: 30, base_count: 90 }],
  mover_recall: { events: 8, hits: 2, share: 0.25, median_lead_hours: 4.5 },
};
const liveMove: LiveModel = {
  version: move.version, kind: 'move', label: 'up20_or_down20', scored_hours: 24,
  last_scored_hour: '2026-12-06T11:00:00Z', labelled_hours: 0, pending_rows: 576,
  bands: ['1-3', '4-10', '11-30', '31+'].map(name => band({ band: name, count: 0 })),
  base: band({ count: 0 }),
  precision: { top1: slice(null, null, 0, 0), top3: slice(null, null, 0, 0), top10: slice(null, null, 0, 0) },
  daily: [],
  mover_recall: { events: 0, hits: 0, share: null, median_lead_hours: null },
};

let mock: MockAdapter;
afterEach(() => { cleanup(); fixture.width = 1100; mock?.restore(); });

function liveBody(days = 7) {
  return { days, start: '2026-11-29T00:00:00Z', as_of: '2026-12-06T00:00:00Z', models: [liveMove, liveUp] };
}
function mount(models: OpportunityModel[] = [move, up]) {
  mock = new MockAdapter(m2Http);
  mock.onGet('/opportunity-model/models').reply(200, models);
  mock.onGet('/opportunity-model/live').reply(config => [200, liveBody(Number(config.params?.days ?? 7))]);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={client}><MemoryRouter><OpportunityModelPage /></MemoryRouter></QueryClientProvider>);
}

it('formats rates without a sign and keeps utc day labels', () => {
  expect(rateText(0.184)).toBe('18.4%');
  expect(rateText(null)).toBe('—');
  expect(aucText(0.774)).toBe('0.774');
  expect(leadText(6.3)).toBe('6.3 小时');
  expect(dayLabel('2026-11-29')).toBe('11-29');
});

it('renders the up model first, then the waiting move model', async () => {
  const view = mount();
  expect(await screen.findByRole('heading', { name: '机会模型 · 回测与实测' })).toBeTruthy();
  expect(screen.getAllByRole('heading', { level: 1 })).toHaveLength(1);
  expect(screen.getByRole('radio', { name: '上涨模型' }).getAttribute('aria-checked')).toBe('true');
  expect(screen.getByText('up-v1-202612060600')).toBeTruthy();
  expect(screen.getByText('0.774').getAttribute('title')).toContain('AUC 0.710');
  expect(screen.getByText(/48 小时已有结果 · 12 条等待中/)).toBeTruthy();
  expect(screen.getAllByText('基准 9.0%')).toHaveLength(3);
  expect(screen.getByText('回测 40.0%')).toBeTruthy();
  expect(screen.getAllByText('样本 48 小时')).toHaveLength(3);
  const top = screen.getByRole('row', { name: /第 1–3 名/ });
  expect(within(top).getByText('18.4%')).toBeTruthy();
  expect(within(top).queryByText(/样本不足/)).toBeNull();
  const thin = screen.getByRole('row', { name: /第 4–10 名/ });
  expect(within(thin).getByText('样本不足 12')).toBeTruthy();
  expect(screen.getByText('回测 12/40（30.0%）· 中位提前 6.3 小时')).toBeTruthy();
  expect(screen.getByText('11-29')).toBeTruthy();
  expect(screen.getByRole('table', { name: '每日实测' })).toBeTruthy();
  expect(view.container.querySelector('.om-table')).toBeTruthy();
  expect(view.container.querySelector('.om-card')).toBeNull();
  expect(screen.getByText(/24 项指标/)).toBeTruthy();
  expect(screen.queryByText(/25 项指标/)).toBeNull();
  expect(screen.getByText('仅供研究，不构成交易建议。')).toBeTruthy();

  fireEvent.click(screen.getByRole('radio', { name: '大波动模型' }));
  expect(await screen.findAllByText('等待首批结果（评分满 24 小时后填入）')).toHaveLength(2);
  expect(screen.getByText(/0 小时已有结果 · 576 条等待中/)).toBeTruthy();
  expect(screen.getByText('0.812')).toBeTruthy();
  expect(screen.getAllByRole('columnheader', { name: '涨或跌 20%' }).length).toBeGreaterThan(0);
  expect(screen.queryByText('18.4%')).toBeNull();
});

it('uses one card per band below 760 and the table from 760', async () => {
  fixture.width = 759;
  const phone = mount();
  await screen.findByText('18.4%');
  const cards = phone.container.querySelectorAll('.om-card');
  expect(phone.container.querySelector('.om-phone')).toBeTruthy();
  expect(cards).toHaveLength(5);
  expect(phone.container.querySelector('.om-table')).toBeNull();
  expect(cards[0]?.textContent).toContain('18.4%');
  expect(cards[1]?.textContent).toContain('样本不足');
  phone.unmount();
  mock.restore();

  fixture.width = 760;
  const desktop = mount();
  await screen.findByText('18.4%');
  expect(desktop.container.querySelector('.om-phone')).toBeNull();
  expect(desktop.container.querySelector('.om-table')).toBeTruthy();
  expect(desktop.container.querySelector('.om-card')).toBeNull();
});

it('stacks tiles in the narrow page class and refetches when the window changes', async () => {
  fixture.width = 200;
  const view = mount();
  await screen.findByText('18.4%');
  expect(view.container.querySelector('.om-narrow')).toBeTruthy();
  fireEvent.mouseEnter(view.container.querySelector('[data-day="2026-11-29"]')!);
  expect(screen.getByRole('tooltip').textContent).toContain('30 条');
  fireEvent.click(screen.getByRole('radio', { name: '14 天' }));
  await waitFor(() => {
    const days = mock.history.get.filter(request => request.url === '/opportunity-model/live').map(request => request.params?.days);
    expect(days.map(String)).toContain('14');
  });
});

it('shows an empty catalog without a live failure', async () => {
  mount([]);
  expect(await screen.findByText('暂无已激活的模型')).toBeTruthy();
  expect(screen.queryByRole('alert')).toBeNull();
});

it('reports an api error and retries both requests', async () => {
  mock = new MockAdapter(m2Http);
  mock.onGet('/opportunity-model/models').reply(500, { error: { message: '模型暂时不可用' } });
  mock.onGet('/opportunity-model/live').reply(500, { error: { message: '模型暂时不可用' } });
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(<QueryClientProvider client={client}><MemoryRouter><OpportunityModelPage /></MemoryRouter></QueryClientProvider>);
  expect((await screen.findByRole('alert')).textContent).toContain('模型暂时不可用');
  const before = mock.history.get.length;
  fireEvent.click(screen.getByRole('button', { name: '重试' }));
  await waitFor(() => expect(mock.history.get.length).toBeGreaterThan(before));
});

it('keeps the page off ant design', () => {
  const source = readFileSync(new URL('./OpportunityModel.tsx', import.meta.url), 'utf8');
  expect(source).not.toMatch(/from\s+['"](?:antd|@ant-design)/);
  expect(source).not.toContain('QueryNotice');
});
