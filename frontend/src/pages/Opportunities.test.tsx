// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider, type UseQueryOptions } from '@tanstack/react-query';
import { MemoryRouter, useLocation } from 'react-router-dom';
import { afterEach, expect, it, vi } from 'vitest';
import MockAdapter from 'axios-mock-adapter';
import { m2Http } from '../m2';
import type { BandStats } from '../signal/opportunityModel';
import { chartAxisLeft, chartTextWidth, chartTickShow, clockText, hourLabel, priceText, type RankingResponse } from '../signal/opportunities';
import Opportunities from './Opportunities';

const fixture = vi.hoisted(() => ({ width: 1200 }));
vi.mock('../signal/layout', () => ({
  useContainerWidth: () => ({ width: fixture.width, containerRef: () => {} }),
}));

const HOUR = '2026-12-07T14:00:00Z';
const PREV = '2026-12-07T13:00:00Z';
const OLD = '2026-12-06T14:00:00Z';

const band = (changes: Partial<BandStats>): BandStats => ({
  band: null, count: null, up20: null, down20: null, up_first: null,
  median_max_up: null, median_max_down: null, either20: null, ...changes,
});

function rankingBody(kind = 'up', hour: string | null = null, limit = '30'): RankingResponse {
  const atLatest = hour == null || hour === HOUR;
  const resolved = hour ?? HOUR;
  const rows: RankingResponse['rows'] = Array.from({ length: 13 }, (_, index) => ({
    rank: index + 1,
    symbol: index === 0 ? 'WOO-USDT-SWAP' : index === 1 ? 'LAB-USDT-SWAP' : `S${index}-USDT-SWAP`,
    score: 1,
    other_rank: 15,
    r24: index === 8 ? -0.267 : 0.195,
    range24: 0.46,
    closes: [1, 1.1, 1.2, 1.4],
    rank_hist: [null, 2, 8, 20, 40],
    contributions: [
      { feature: 'range24', rank: 0.99, weight_times_value: 1.2, value: 0.46 },
      { feature: '|vratio24_7d|', rank: 0.99, weight_times_value: 0.8, value: 51.6 },
      { feature: 'excess24', rank: 0.2, weight_times_value: -0.3, value: -0.08 },
    ],
    mover: index === 0 ? { id: 7, opened_at: '2026-12-06T20:49:00Z', status: 'ended' } : null,
  }));
  if (limit === 'all') rows.push({ ...rows[0], rank: 40, symbol: 'TAIL-USDT-SWAP', contributions: null, other_rank: null, mover: null });
  return {
    hour: resolved,
    prev_hour: atLatest ? PREV : OLD,
    next_hour: atLatest ? null : HOUR,
    model: {
      version: kind === 'move' ? 'move-v1-202612060600' : 'up-v1-202612060600',
      kind, trained_from: '2026-11-07T00:00:00Z', trained_until: '2026-12-06T00:00:00Z',
      fold_start: '2026-11-21T00:00:00Z', fold_end: '2026-12-05T00:00:00Z',
    },
    next_score_at: '2026-12-07T15:13:30Z',
    ranked: 280,
    already_moving: ['AZTEC-USDT-SWAP'],
    bands: [
      band({ band: '1-3', count: 40, up_first: 0.145, up20: 0.176, down20: 0.134, either20: kind === 'move' ? 0.44 : null, median_max_up: 0.074, median_max_down: -0.087 }),
      band({ band: '4-10', count: 70, up_first: 0.09, up20: 0.12, down20: 0.11, either20: kind === 'move' ? 0.3 : null }),
      band({ band: '11-30', count: 200, up_first: 0.04, up20: 0.06, down20: 0.08, either20: kind === 'move' ? 0.2 : null }),
      band({ band: '31+', count: 800, up_first: 0.02, up20: 0.03, down20: 0.05, either20: kind === 'move' ? 0.12 : null }),
    ],
    base: band({ count: 4000, up_first: 0.021, up20: 0.04, down20: 0.03, either20: kind === 'move' ? 0.08 : null }),
    rows,
  };
}

function symbolBody(symbol: string, hour: string) {
  const future = hour === OLD;
  return {
    symbol, hour, rank: 1, other_rank: 15, score: 1,
    contributions: rankingBody().rows[0].contributions,
    band: rankingBody().bands[0],
    base: rankingBody().base,
    rank_hist: { up: [1, 2, null], move: [15, null] },
    movers: symbol === 'WOO-USDT-SWAP' ? [{ id: 7, opened_at: '2026-12-06T20:49:00Z', status: 'ended' }] : [],
    bars: [
      { hour: '2026-12-05T15:00:00Z', close: 0.008, high: 0.0082, low: 0.0078 },
      { hour, close: 0.00829, high: 0.009, low: 0.008 },
      ...(future ? [{ hour: '2026-12-06T20:00:00Z', close: 0.01, high: 0.011, low: 0.009 }] : []),
    ],
    outcome: future ? { max_up: 0.195, max_down: -0.087, up20: true, down20: false, up_first: true, filled_at: hour } : null,
  };
}

const lookbackBody = {
  hour: OLD, prev_hour: '2026-12-06T13:00:00Z', next_hour: '2026-12-06T15:00:00Z',
  rows: [1, 2].map(rank => ({
    rank, symbol: rank === 1 ? 'WOO-USDT-SWAP' : 'LAB-USDT-SWAP',
    max_up: null, max_down: null, up20: null, down20: null, up_first: null, change_24h: null, hit: null, pending: true,
  })),
  movers: [{ id: 3, symbol: 'WOO-USDT-SWAP', opened_at: '2026-12-06T20:49:00Z', status: 'ended', best_rank: 4, lead_hours: 2 }],
  counts: { total: 41, best_le_10: 11, best_11_30: 14, worse_or_never: 16 },
};

const liveBody = {
  days: 7, start: '2026-11-30T00:00:00Z', as_of: HOUR,
  models: [{
    version: 'up-v1-202612060600', kind: 'up', label: 'up_first', scored_hours: 1, last_scored_hour: HOUR,
    labelled_hours: 0, pending_rows: 10, bands: [], base: band({}),
    precision: { top1: { rate: null, base: null, count: 0, hours: 0 }, top3: { rate: null, base: null, count: 0, hours: 0 }, top10: { rate: null, base: null, count: 0, hours: 0 } },
    daily: [], mover_recall: { events: 0, hits: 0, share: null, median_lead_hours: null },
  }],
};

function Probe() {
  const location = useLocation();
  return <div data-testid="url">{location.pathname}{location.search}</div>;
}

let mock: MockAdapter;
afterEach(() => { cleanup(); fixture.width = 1200; mock?.restore(); });

function chartBox(width: number, hour = HOUR) {
  const yLabel = priceText(0.00829);
  const padL = chartAxisLeft([yLabel]);
  const plotW = Math.max(1, width - padL - 12);
  const xSlot = (slot: number) => padL + (slot * plotW) / 71;
  const xT = xSlot(47);
  const xEnd = xSlot(71);
  const startText = hourLabel(new Date(Date.parse(hour) - 47 * 3600000).toISOString());
  const scoreText = `评分 ${clockText(hour)}`;
  const endText = hourLabel(new Date(Date.parse(hour) + 24 * 3600000).toISOString());
  const ticks = chartTickShow({
    padL, xT, xEnd,
    startWidth: chartTextWidth(startText),
    scoreWidth: chartTextWidth(scoreText),
    endWidth: chartTextWidth(endText),
  });
  return { padL, plotW, xT, xEnd, yLabel, startText, scoreText, endText, ticks };
}

function mount(mode: 'ok' | 'no-model' | 'no-hour' = 'ok', entry = '/opportunities') {
  mock = new MockAdapter(m2Http);
  mock.onGet('/opportunity-model/ranking').reply(config => {
    if (mode === 'no-model') return [200, { ...rankingBody(), hour: null, prev_hour: null, next_hour: null, model: null, ranked: 0, rows: [], bands: [], base: null, already_moving: [] }];
    if (mode === 'no-hour') return [200, { ...rankingBody(), hour: null, ranked: 0, rows: [] }];
    const params = config.params ?? {};
    return [200, rankingBody(params.kind ?? 'up', params.hour ?? null, String(params.limit ?? '30'))];
  });
  mock.onGet(/\/opportunity-model\/symbols\//).reply(config => {
    const path = String(config.url).split('?')[0];
    const symbol = decodeURIComponent(path.split('/').pop() || '');
    return [200, symbolBody(symbol, String(config.params?.hour ?? HOUR))];
  });
  mock.onGet('/opportunity-model/lookback').reply(200, lookbackBody);
  mock.onGet('/opportunity-model/live').reply(200, liveBody);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[entry]}><Opportunities /><Probe /></MemoryRouter></QueryClientProvider>);
  return { ...view, client };
}

it('renders the up ranking, the emphasized band, the mover, and a pending lookback', async () => {
  mount();
  expect(await screen.findByRole('heading', { name: '机会' })).toBeTruthy();
  expect(screen.getByText(/先涨 20%、期间没跌到 −10%/)).toBeTruthy();
  const bandRow = await screen.findByRole('row', { name: /第 1–3 名/ });
  expect(within(bandRow).getByText('先涨 20% 14.5%').className).toContain('op-target');
  expect(within(bandRow).getByText('涨过 20% 17.6%').className).toContain('op-up');
  expect(within(bandRow).getByText('跌过 20% 13.4%').className).toContain('op-down');
  expect(screen.getByText(/前 3 名里跌过 20% 的也有 13.4%/)).toBeTruthy();
  expect(screen.getByText('10 / 10 月')).toBeTruthy();
  expect(screen.getByText(/4\.9–8\.3 倍/)).toBeTruthy();
  expect(screen.getByText('等待中')).toBeTruthy();
  expect(screen.getByText('评分满 24 小时后填入')).toBeTruthy();
  const ranking = screen.getByRole('region', { name: '机会排名' });
  expect(within(ranking).getByRole('link', { name: /异动 \d{2}-\d{2}/ }).getAttribute('href')).toBe('/movers');
  expect(within(ranking).getAllByText('#15').length).toBeGreaterThan(0);
  expect(within(ranking).queryByText(/大波动 #/)).toBeNull();
  expect(within(ranking).queryByRole('columnheader', { name: '详情' })).toBeNull();
  expect(within(ranking).queryByRole('link', { name: '查看合约' })).toBeNull();
  expect(ranking.querySelector('.op-spark svg')?.getAttribute('width')).toBe('96');
  expect(ranking.querySelector('.op-heat-caption')?.textContent).toBe('前30 3/24时');
  const symbol = ranking.querySelector('td.op-col-symbol') as HTMLElement;
  expect(symbol.querySelector('b')?.textContent).toBe('WOO');
  expect(symbol.querySelector('small')?.textContent).toBe('-USDT-SWAP');
  expect(bandRow.querySelector('.op-band-stats')?.textContent?.endsWith('回测检验期 40 个样本')).toBe(true);
  expect((screen.getByRole('button', { name: '下一小时' }) as HTMLButtonElement).disabled).toBe(true);
  expect(screen.getAllByText('等待结果').length).toBeGreaterThan(0);
  const waiting = screen.getByText('等待结果（评分满 24 小时后填入）');
  expect(waiting.className).toContain('op-muted');
  const look = screen.getByRole('region', { name: '回看' });
  const blanks = within(look).getAllByText('—');
  expect(blanks.some(cell => cell.className.includes('op-up') || cell.className.includes('op-down'))).toBe(false);
  expect(blanks.some(cell => cell.className.includes('op-muted'))).toBe(true);
  expect(screen.getByText(/11 次进过前 10/)).toBeTruthy();
  const chart = await screen.findByRole('img', { name: /WOO-USDT-SWAP 过去 48 小时走势/ });
  const box = chartBox(400);
  expect(chart.getAttribute('width')).toBe('400');
  expect(chart.getAttribute('height')).toBe('220');
  expect(Number(chart.querySelector('rect')?.getAttribute('width'))).toBeCloseTo((24 / 71) * box.plotW, 5);
  expect(chart.getAttribute('data-future')).toBe('0');
  expect(chart.querySelector('[data-part="future"]')).toBeNull();
  const texts = [...chart.querySelectorAll('text')];
  const caption = texts.find(node => node.textContent === '结果窗口 24 小时');
  expect(caption?.getAttribute('text-anchor')).toBe('start');
  expect(caption?.getAttribute('font-size')).toBe('10.5');
  expect(Number(caption?.getAttribute('x'))).toBeCloseTo(box.xT, 3);
  expect(Number(caption?.getAttribute('y'))).toBeLessThan(22);
  const dashed = [...chart.querySelectorAll('line')].filter(node => node.getAttribute('stroke-dasharray'));
  const up = texts.find(node => node.textContent?.startsWith('+20%'));
  const down = texts.find(node => node.textContent?.startsWith('−10%'));
  const upLine = Number(dashed[0]?.getAttribute('y1'));
  const downLine = Number(dashed[1]?.getAttribute('y1'));
  expect(Number(up?.getAttribute('y'))).toBeGreaterThan(upLine);
  expect(Number(up?.getAttribute('y'))).toBeLessThan(downLine);
  expect(Number(down?.getAttribute('y'))).toBeLessThan(downLine);
  expect(Number(down?.getAttribute('y'))).toBeGreaterThan(upLine);
  expect(up?.getAttribute('text-anchor')).toBe('end');
  expect(down?.getAttribute('text-anchor')).toBe('end');
  const axis = texts.find(node => node.textContent === box.yLabel);
  expect(Number(axis?.getAttribute('x'))).toBeCloseTo(box.padL - 6, 3);
  expect(texts.some(node => node.textContent === box.scoreText)).toBe(true);
  expect(texts.some(node => node.textContent === box.startText)).toBe(box.ticks.start);
  expect(texts.some(node => node.textContent === box.endText)).toBe(box.ticks.end);
});

it('fits the ranking table in the card at 1440', async () => {
  fixture.width = 1440;
  mount();
  const ranking = await screen.findByRole('region', { name: '机会排名' });
  const scroll = ranking.querySelector('.op-scroll') as HTMLElement;
  expect(scroll.scrollWidth).toBeLessThanOrEqual(scroll.clientWidth);
  expect(within(ranking).queryByRole('link', { name: '查看合约' })).toBeNull();
});

it('keeps the analysis link on tablet and phone', async () => {
  fixture.width = 900;
  mount();
  const ranking = await screen.findByRole('region', { name: '机会排名' });
  expect(within(ranking).getAllByRole('link', { name: '查看合约' }).length).toBeGreaterThan(0);
  cleanup();
  mock.restore();
  fixture.width = 390;
  mount();
  expect(await screen.findByRole('button', { name: '显示第 13–30 名' })).toBeTruthy();
  expect(screen.getAllByRole('link', { name: '查看合约' }).length).toBeGreaterThan(0);
});

it('keeps the kind and the selected symbol in the url', async () => {
  mount();
  await screen.findByRole('region', { name: '机会排名' });
  fireEvent.click(screen.getByRole('radio', { name: '大波动' }));
  await waitFor(() => expect(decodeURIComponent(screen.getByTestId('url').textContent || '')).toContain('kind=move'));
  const moved = await screen.findByRole('row', { name: /第 1–3 名/ });
  expect(within(moved).getByText('涨或跌 20% 44.0%').className).toContain('op-target');
  const moveChart = await screen.findByRole('img', { name: /WOO-USDT-SWAP 过去 48 小时走势/ });
  const moveDown = [...moveChart.querySelectorAll('text')].find(node => node.textContent?.startsWith('−20%'));
  const moveLines = [...moveChart.querySelectorAll('line')].filter(node => node.getAttribute('stroke-dasharray'));
  expect(Number(moveDown?.getAttribute('y'))).toBeLessThan(Number(moveLines[1]?.getAttribute('y1')));
  expect(Number(moveDown?.getAttribute('y'))).toBeGreaterThan(Number(moveLines[0]?.getAttribute('y1')));
  expect(screen.getByText(/全市场齐涨齐跌时不准/)).toBeTruthy();
  expect(screen.getByText(/4\.0–10\.4 倍/)).toBeTruthy();
  const ranking = screen.getByRole('region', { name: '机会排名' });
  fireEvent.click(within(ranking).getByRole('row', { name: /LAB/ }));
  await waitFor(() => expect(decodeURIComponent(screen.getByTestId('url').textContent || '')).toContain('symbol=LAB-USDT-SWAP'));
  const lab = within(ranking).getByRole('row', { name: /LAB/ });
  expect(lab.getAttribute('aria-selected')).toBe('true');
  const third = within(ranking).getByRole('row', { name: /S2-USDT-SWAP/ });
  expect(third.getAttribute('title')).toBe('跑输 BTC 8%');
  third.focus();
  fireEvent.keyDown(third, { key: 'Enter' });
  await waitFor(() => expect(decodeURIComponent(screen.getByTestId('url').textContent || '')).toContain('symbol=S2-USDT-SWAP'));
  expect(third.getAttribute('aria-selected')).toBe('true');
});

it('steps to the previous hour and stops at the latest', async () => {
  mount();
  await screen.findByRole('region', { name: '机会排名' });
  expect((screen.getByRole('button', { name: '下一小时' }) as HTMLButtonElement).disabled).toBe(true);
  fireEvent.click(screen.getByRole('button', { name: '上一小时' }));
  await waitFor(() => expect(decodeURIComponent(screen.getByTestId('url').textContent || '')).toContain(PREV));
  await waitFor(() => expect((screen.getByRole('button', { name: '下一小时' }) as HTMLButtonElement).disabled).toBe(false));
  fireEvent.click(screen.getByRole('button', { name: '下一小时' }));
  await waitFor(() => expect(decodeURIComponent(screen.getByTestId('url').textContent || '')).toContain(HOUR));
  await waitFor(() => expect((screen.getByRole('button', { name: '下一小时' }) as HTMLButtonElement).disabled).toBe(true));
});

it('shows every rank and leaves reasons blank past 30', async () => {
  mount();
  await screen.findByRole('region', { name: '机会排名' });
  fireEvent.click(screen.getByRole('button', { name: '显示全部排名' }));
  const tail = await screen.findByRole('row', { name: /TAIL/ });
  expect(within(tail).getAllByText('—').length).toBeGreaterThan(0);
  expect(within(tail).queryByText(/24h 振幅/)).toBeNull();
});

it('draws future bars and the outcome on an old hour', async () => {
  mount('ok', `/opportunities?hour=${encodeURIComponent(OLD)}`);
  const chart = await screen.findByRole('img', { name: /WOO-USDT-SWAP 过去 48 小时走势/ });
  expect(chart.getAttribute('data-future')).toBe('1');
  expect(chart.querySelector('[data-part="future"]')).toBeTruthy();
  expect(screen.getByText('之后 24 小时：最大涨 +19.5% / 最大跌 −8.7% · 先涨 20% ✓')).toBeTruthy();
});

it('expands a phone card and reveals ranks 13 to 30', async () => {
  fixture.width = 390;
  mount();
  expect(await screen.findByRole('button', { name: '显示第 13–30 名' })).toBeTruthy();
  expect(document.querySelectorAll('.op-card')).toHaveLength(12);
  const amplitude = within(document.querySelector('.op-card') as HTMLElement).getByText('· 振幅 46%');
  expect(amplitude.className).toContain('op-muted');
  expect(amplitude.className.includes('op-up')).toBe(false);
  expect(screen.getByText('等待结果（评分满 24 小时后填入）').className).toContain('op-muted');
  expect(screen.queryByRole('button', { name: /S12/ })).toBeNull();
  fireEvent.click(screen.getByRole('button', { name: /LAB/ }));
  const phoneChart = await screen.findByRole('img', { name: /LAB-USDT-SWAP 过去 48 小时走势/ });
  const phoneBox = chartBox(320);
  expect(phoneChart.getAttribute('width')).toBe('320');
  expect(phoneChart.getAttribute('height')).toBe('170');
  expect(phoneBox.ticks.end).toBe(false);
  expect(phoneBox.ticks.start).toBe(true);
  const phoneTexts = [...phoneChart.querySelectorAll('text')];
  expect(phoneTexts.some(node => node.textContent === phoneBox.scoreText)).toBe(true);
  expect(phoneTexts.some(node => node.textContent === phoneBox.startText)).toBe(true);
  expect(phoneTexts.some(node => node.textContent === phoneBox.endText)).toBe(false);
  expect(Number(phoneTexts.find(node => node.textContent === '结果窗口 24 小时')?.getAttribute('y'))).toBeLessThan(22);
  expect(screen.queryByRole('img', { name: /WOO-USDT-SWAP 过去 48 小时走势/ })).toBeNull();
  fireEvent.click(screen.getByRole('button', { name: '显示第 13–30 名' }));
  expect(await screen.findByRole('button', { name: /S12/ })).toBeTruthy();
});

it('polls the latest ranking and leaves a pinned hour still', async () => {
  const latest = mount();
  await screen.findByRole('region', { name: '机会排名' });
  const live = latest.client.getQueryCache().findAll({ queryKey: ['opportunity-ranking'] });
  expect(live).toHaveLength(1);
  const liveOptions = live[0].options as UseQueryOptions;
  expect(liveOptions.refetchInterval).toBe(60000);
  expect(liveOptions.refetchOnWindowFocus).toBe(true);
  cleanup();
  mock.restore();
  const pinned = mount('ok', `/opportunities?hour=${encodeURIComponent(OLD)}`);
  await screen.findByRole('region', { name: '机会排名' });
  const past = pinned.client.getQueryCache().findAll({ queryKey: ['opportunity-ranking'] });
  expect(past).toHaveLength(1);
  const pastOptions = past[0].options as UseQueryOptions;
  expect(pastOptions.refetchInterval).toBe(false);
  expect(pastOptions.refetchOnWindowFocus).toBe(false);
});

it('shows the no-model and no-hour states', async () => {
  mount('no-model');
  expect(await screen.findByText('暂无已激活的模型')).toBeTruthy();
  cleanup();
  mock.restore();
  mount('no-hour');
  expect(await screen.findByText('这个小时没有评分')).toBeTruthy();
});

const topWarnings = {
  bar_close: '2026-12-12T03:16:45Z',
  run: { status: 'stale', next_at: '2026-12-12T03:17:45Z' },
  lit: [{
    symbol: 'SOL-USDT-SWAP', date: '2026-12-12', lit_at: '2026-12-12T03:16:00Z', first: true, rise: 3.12,
    ls_min: 0.32, ls: 1.07, ls_multiple: 3.3, tp_max: 1.34, tp: 0.91,
    tp_drop: 0.32, since: -0.084, close: 3,
  }],
  watch: [{
    symbol: 'WOO-USDT-SWAP', date: '2026-12-12', state: 'half', rise: 1.5, close: 1,
    retail: { current: 0.99, needed: 1, met: false },
    top: { current: 0.7, needed: 0.7, met: true },
  }],
  history: [{
    symbol: 'LINK-USDT-SWAP', date: '2026-12-08', lit_at: '2026-12-08T01:42:00Z', cleared_at: null, close: 1,
    change_1d: 0.04, change_3d: -0.08, change_7d: null,
  }],
};

const emptyTopWatch = {
  signals: [],
  tally: { n: 0, resolved: 0, win: 0, lose: 0, neither: 0, mean_short_return_24h: null },
};

const emptyCycleWatch = {
  active_squeeze: [],
  rockets: [],
  tally: {
    n: 0, scored: 0, mean_x1: null, mean_x2: null,
    mean_rand_x1: null, mean_rand_x2: null, win_share_x1: null,
  },
  blocked_tally: {
    n: 0, scored: 0, mean_x1: null, mean_x2: null,
    mean_rand_x1: null, mean_rand_x2: null, win_share_x1: null,
  },
};

it.each([1200, 390])('renders the top warning tab at %i px', async width => {
  fixture.width = width;
  mount();
  mock.onGet('/opportunity-model/top-warnings').reply(200, topWarnings);
  mock.onGet('/opportunity-model/top-watch').reply(200, emptyTopWatch);
  mock.onGet('/opportunity-model/cycle-watch').reply(200, emptyCycleWatch);
  fireEvent.click(await screen.findByRole('radio', { name: '见顶红灯' }));
  expect(await screen.findByText('红灯 · 首次')).toBeTruthy();
  const last = screen.getByText('· 最近一次 12-12 11:16');
  const next = screen.getByText('· 下次 12-12 11:17');
  expect(last.tagName).toBe('SPAN');
  expect(next.tagName).toBe('SPAN');
  expect(last.nextElementSibling).toBe(next);
  expect(next.parentElement?.classList.contains('tw-lead')).toBe(true);
  expect(screen.getByText('数据未更新')).toBeTruthy();
  expect(screen.getByText('散户多空比（人数） 0.32 → 1.07（×3.3）')).toBeTruthy();
  expect(screen.getByText('−8.4%', { exact: false })).toBeTruthy();
  expect(screen.getByRole('link', { name: 'SOL' }).getAttribute('href')).toBe('/markets/SOL-USDT-SWAP');
  expect(screen.getByText('散户多空比（人数）= 全部账户里做多人数 ÷ 做空人数；大户持仓比（金额）= 持仓最大的账户里多单金额 ÷ 空单金额。')).toBeTruthy();
  expect(screen.getByText('大户持仓比（金额）')).toBeTruthy();
  expect(screen.getByLabelText('达标')).toBeTruthy();
  expect(screen.getByText('未到')).toBeTruthy();
  expect(screen.getByText('半亮')).toBeTruthy();
  expect(screen.queryAllByRole('table')).toHaveLength(width === 390 ? 0 : 2);

  if (width === 390) {
    const watchCoin = screen.getByRole('link', { name: 'WOO' });
    const historyCoin = screen.getByRole('link', { name: 'LINK' });
    expect(watchCoin.closest('header')?.querySelector('strong a')).toBe(watchCoin);
    const historyTitle = historyCoin.closest('header');
    expect(historyTitle?.querySelector('strong a')).toBe(historyCoin);
    expect(historyTitle?.querySelector('time')?.textContent).toBe('12-08 09:42');
    expect(screen.queryByText('币', { exact: true })).toBeNull();
    expect(screen.queryByText('亮灯时间', { exact: true })).toBeNull();
  } else {
    for (const table of screen.getAllByRole('table')) {
      const columns = within(table).getAllByRole('columnheader');
      const cells = within(table).getAllByRole('cell');
      columns.forEach((column, index) => {
        const numeric = !['币', '亮灯时间'].includes(column.textContent ?? '');
        expect(column.classList.contains('tw-num')).toBe(numeric);
        expect(cells[index].classList.contains('tw-num')).toBe(numeric);
      });
    }
  }
});

it('shows an error, retries, and renders the empty warning states', async () => {
  mount('ok', '/opportunities?kind=top');
  mock.onGet('/opportunity-model/top-watch').reply(200, emptyTopWatch);
  mock.onGet('/opportunity-model/cycle-watch').reply(200, emptyCycleWatch);
  mock.onGet('/opportunity-model/top-warnings').replyOnce(503);
  mock.onGet('/opportunity-model/top-warnings').reply(200, {
    ...topWarnings, lit: [], watch: [], history: [],
  });
  expect(screen.getByText('读取见顶红灯…')).toBeTruthy();
  expect(await screen.findByRole('alert')).toBeTruthy();
  fireEvent.click(screen.getByRole('button', { name: '重试' }));
  expect(await screen.findByText('当前没有红灯')).toBeTruthy();
  expect(screen.getByText('现在没有处于拉升中的币')).toBeTruthy();
  expect(await screen.findByText('近 30 天没有见顶观察信号')).toBeTruthy();
  expect(await screen.findByText('当前没有逼空中合约')).toBeTruthy();
  expect(screen.getByText('近 60 天没有火箭回落信号')).toBeTruthy();
  expect(mock.history.get.filter(call => call.url === '/opportunity-model/top-warnings')).toHaveLength(2);
});

it('renders active squeeze_danger and rocket_fade paper observer sections', async () => {
  mount('ok', '/opportunities?kind=top');
  mock.onGet('/opportunity-model/top-warnings').reply(200, {
    ...topWarnings, lit: [], watch: [], history: [],
  });
  mock.onGet('/opportunity-model/top-watch').reply(200, emptyTopWatch);
  mock.onGet('/opportunity-model/cycle-watch').reply(200, {
    active_squeeze: [{
      id: 1, symbol: 'BICO-USDT-SWAP', cycle_id: 99, kind: 'pump', on_at: '2026-12-15T10:16:52Z',
      funding_bps: -12.4, retail_ls: 0.72, basis_bps: -18.5,
    }, {
      id: 2, symbol: 'EDEN-USDT-SWAP', cycle_id: 102, kind: 'fall', on_at: '2026-12-15T12:16:52Z',
      funding_bps: -42.0, retail_ls: 1.45, basis_bps: -22.0,
    }],
    rockets: [{
      id: 10, cycle_id: 100, symbol: 'SOL-USDT-SWAP', anchor_at: '2026-12-12T10:00:00Z',
      fill_at: '2026-12-12T10:18:00Z', price: 120.5, rise_pct: 64.2, hours_up: 2,
      funding_bps: 1.5, retail_ls: 1.2, oi_change_pct: 25.0, blocked: false,
      status: 'scored', x1_ret: 0.145, x1_exit_at: '2026-12-15T10:18:00Z',
      x1_reason: 'time', x1_censored: false, x2_ret: 0.11, x2_censored: false,
      max_up_72h: 0.04, max_down_72h: -0.2, rand_x1_ret: 0.01, rand_x2_ret: 0.005,
      rand_forced: 0, scored_at: '2026-12-15T10:25:00Z',
    }, {
      id: 11, cycle_id: 101, symbol: 'BICO-USDT-SWAP', anchor_at: '2026-12-13T10:00:00Z',
      fill_at: '2026-12-13T10:18:00Z', price: 0.5, rise_pct: 80.0, hours_up: 1,
      funding_bps: -9.5, retail_ls: 0.7, oi_change_pct: 30.0, blocked: true,
      status: 'filled', x1_ret: null, x1_exit_at: null, x1_reason: null, x1_censored: false,
      x2_ret: null, x2_censored: false, max_up_72h: null, max_down_72h: null,
      rand_x1_ret: null, rand_x2_ret: null, rand_forced: null, scored_at: null,
    }],
    tally: {
      n: 1, scored: 1, mean_x1: 0.145, mean_x2: 0.11,
      mean_rand_x1: 0.01, mean_rand_x2: 0.005, win_share_x1: 1,
    },
    blocked_tally: {
      n: 1, scored: 0, mean_x1: null, mean_x2: null,
      mean_rand_x1: null, mean_rand_x2: null, win_share_x1: null,
    },
  });
  expect(await screen.findByRole('heading', { name: '逼空中 · 禁空' })).toBeTruthy();
  expect(screen.getByText(/标记「空头拥挤 · 禁追空」/)).toBeTruthy();
  expect(screen.getByRole('heading', { name: '火箭回落（纸面）' })).toBeTruthy();
  expect(screen.getByText('只记录不下单，2027-02 前不做结论')).toBeTruthy();
  expect(await screen.findByText('-0.124%')).toBeTruthy();
  expect(screen.getByText('-0.185%')).toBeTruthy();
  expect(screen.getByText('空头拥挤 · 禁追空')).toBeTruthy();
  expect(screen.getByText('已结算')).toBeTruthy();
  expect(screen.getByText('禁空')).toBeTruthy();
  expect(screen.getByText(/止损20%\/72小时 平均/)).toBeTruthy();
  expect(screen.getByText(/禁空拦截 1 条/)).toBeTruthy();
});
