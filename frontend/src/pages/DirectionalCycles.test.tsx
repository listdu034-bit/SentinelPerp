// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { LegacyCaseRedirect } from '../App';
import { m2Http } from '../m2';
import { phases, type Cycle, type CycleDetail, type CycleStats, type OpenCycle } from '../signal/directionalCycles';
import DirectionalCycles from './DirectionalCycles';
import DirectionalCycleDetail from './DirectionalCycleDetail';

const cycle: Cycle = {
  id: 1, symbol: 'BICO-USDT-SWAP', status: 'complete', type: 'squeeze',
  start_at: '2026-12-04T00:00:00Z', top_at: '2026-12-05T00:00:00Z',
  low_at: '2026-12-13T00:00:00Z', rise_pct: 116, fall_pct: 60,
  hours_up: 24, hours_down: 192, analysis_status: 'completed',
  fall_type: 'f2_stairstep', fall_type_basis: 'full',
  rise_type: 's1_slow', top_type: 't1_blowoff', top_clear_reason: 'cycle_end',
  fall_metrics: {
    bounces_ge8: 2, squeeze_bounces: 0, max_bounce_pct: 14.6,
    leg1_depth_pct: 31.2, leg1_hours: 18, fall_funding_bps: -0.9,
    oi_chg_pct: -42.5, short_carry_pct: -0.16,
  },
};
const priceOnlyCycle: Cycle = {
  ...cycle,
  id: 2,
  symbol: 'SOL-USDT-SWAP',
  fall_type: 'f1_waterfall',
  fall_type_basis: 'price_only',
  rise_type: null,
  top_type: null,
  top_clear_reason: null,
};
const stats: CycleStats = {
  total: 5, median_rise_pct: 92, median_fall_pct: 47,
  median_hours_up: 31, median_hours_down: 52, round_trip_pct: 40,
  by_rise: [{ bucket: '50–100', count: 2, median_fall_pct: 55, median_hours_down: 52 }],
  by_type: [{ type: 'squeeze', count: 3, median_rise_pct: 92,
    median_fall_pct: 47, median_hours_down: 52, round_trip_pct: 33.3 }],
  open: { total: 4, topped_over_72h: 2 }, stale: 1,
  as_of: '2026-12-13T00:00:00Z',
};

let mock: MockAdapter;
let client: QueryClient;
beforeEach(() => {
  mock = new MockAdapter(m2Http);
  mock.onGet('/library/cycles/stats').reply(200, stats);
  client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
});
afterEach(() => { cleanup(); client.clear(); mock.restore(); });

function Location() {
  const location = useLocation();
  return <output aria-label="位置">{location.pathname}{location.search}</output>;
}

function mount(path: string, element: React.ReactNode) {
  render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[path]}>
    <Routes><Route path="*" element={<>{element}<Location /></>} /></Routes>
  </MemoryRouter></QueryClientProvider>);
}

it('shows the completed-cycle columns and searches by coin', async () => {
  mock.onGet('/library/cycles').reply(200, { cycles: [cycle], total: 120 });
  mount('/library?symbol=BICO&page=1', <DirectionalCycles />);
  const table = await screen.findByRole('table', { name: '已完成周期' });
  expect(within(table).getByRole('link', { name: 'BICO' }).getAttribute('href')).toBe('/library/cycles/1');
  expect(within(table).getByText('116%')).toBeTruthy();
  expect(within(table).getByText('60%')).toBeTruthy();
  expect(screen.queryByText('共同点')).toBeNull();
  expect(mock.history.get.find(request => request.url === '/library/cycles')?.params).toEqual({ symbol: 'BICO', limit: 50, offset: 50 });
  fireEvent.change(screen.getByRole('searchbox'), { target: { value: 'SOL' } });
  await waitFor(() => expect(mock.history.get.at(-1)?.params).toEqual({ symbol: 'SOL', limit: 50, offset: 0 }));
});

it('renders global stats and tags, and resets paging when the type changes', async () => {
  mock.onGet('/library/cycles').reply(200, { cycles: [cycle], total: 120 });
  mount('/library?symbol=BICO&page=2', <DirectionalCycles />);
  const section = await screen.findByRole('region', { name: '全部已完成周期' });
  expect(within(section).getByText('40%')).toBeTruthy();
  const byRise = within(section).getByRole('table', { name: '按涨幅' });
  const byType = within(section).getByRole('table', { name: '按类型' });
  expect(within(byRise).getByRole('rowheader', { name: '50–100%' })).toBeTruthy();
  expect(within(byType).getByRole('columnheader', { name: '跌回起涨价' }).title).toBe('跌回起涨价');
  expect(within(section).getByRole('link', { name: '还在跟踪 4 个' }).getAttribute('href')).toBe('/library?tab=open');
  expect(within(section).getByText('（其中 2 个见顶超过 3 天还没跌够），未计入上面统计。').closest('a')).toBeNull();
  expect(within(section).getByText(/1 个见顶 30 天未回落已放弃/)).toBeTruthy();
  expect(screen.getByText('类型只做描述：回测中按类型做空没有优势，不能用来判断方向。')).toBeTruthy();
  const table = await screen.findByRole('table', { name: '已完成周期' });
  expect(within(table).getByText('轧空型').title).toBe('拉升时散户多空比下降，且空头爆仓多于多头。');
  fireEvent.change(screen.getByRole('combobox', { name: '周期类型' }), { target: { value: 'squeeze' } });
  await waitFor(() => {
    expect(mock.history.get.filter(request => request.url === '/library/cycles').at(-1)?.params)
      .toEqual({ symbol: 'BICO', type: 'squeeze', limit: 50, offset: 0 });
    expect(screen.getByLabelText('位置').textContent).toBe('/library?symbol=BICO&type=squeeze');
  });
  fireEvent.change(screen.getByRole('searchbox'), { target: { value: 'SOL' } });
  await waitFor(() => expect(screen.getByLabelText('位置').textContent).toBe('/library?symbol=SOL&type=squeeze'));
  expect(mock.history.get.filter(request => request.url === '/library/cycles/stats')).toHaveLength(1);
});

it('renders fall-type chips with price_only marker and filters by fall_type', async () => {
  mock.onGet('/library/cycles').reply(200, { cycles: [cycle, priceOnlyCycle], total: 2 });
  mount('/library?page=2', <DirectionalCycles />);
  const table = await screen.findByRole('table', { name: '已完成周期' });
  expect(within(table).getByText('F2 阶梯阴跌')).toBeTruthy();
  expect(within(table).getByText('F1 一泻到底')).toBeTruthy();
  expect(within(table).getByText('仅价格')).toBeTruthy();

  fireEvent.change(screen.getByRole('combobox', { name: '下跌形态' }), {
    target: { value: 'f2_stairstep' },
  });
  await waitFor(() => {
    expect(mock.history.get.filter(request => request.url === '/library/cycles').at(-1)?.params)
      .toEqual({ symbol: '', fall_type: 'f2_stairstep', limit: 50, offset: 0 });
    expect(screen.getByLabelText('位置').textContent).toBe('/library?fall_type=f2_stairstep');
  });
});

it('switches to the open cycles tab, links rows to /markets/:symbol, and shows S -> T + exit chip', async () => {
  const openCycles: OpenCycle[] = [
    {
      id: 201,
      symbol: 'BLUR-USDT-SWAP',
      start_at: '2026-12-16T12:00:00Z',
      start_price: 0.1,
      trigger_at: '2026-12-17T02:00:00Z',
      extreme_at: '2026-12-17T06:00:00Z',
      extreme_price: 0.17,
      running_high: 0.175,
      current_price: 0.168,
      price_at: '2026-12-17T07:58:00Z',
      rise_now_pct: 68.0,
      drawdown_from_high_pct: -4.0,
      hours_since_trigger: 6.0,
      rise_type: 's1_slow',
      top_type: 't3_platform',
      top_clear_reason: 'broke',
      exit_signal: 'top_watch',
      exit_signal_label: '见顶观察',
      exit_signal_at: '2026-12-17T07:45:00Z',
      t3_platform_warning: false,
    },
    {
      id: 202,
      symbol: 'BICO-USDT-SWAP',
      start_at: '2026-12-17T04:00:00Z',
      start_price: 0.2,
      trigger_at: '2026-12-17T07:30:00Z',
      extreme_at: '2026-12-17T07:45:00Z',
      extreme_price: 0.26,
      running_high: 0.26,
      current_price: 0.26,
      price_at: '2026-12-17T07:59:00Z',
      rise_now_pct: 30.0,
      drawdown_from_high_pct: 0.0,
      hours_since_trigger: 0.5,
      rise_type: 's4_build',
      top_type: 't3_platform',
      top_clear_reason: null,
      exit_signal: null,
      exit_signal_label: null,
      exit_signal_at: null,
      t3_platform_warning: true,
    },
  ];
  mock.onGet('/library/cycles').reply(200, { cycles: [cycle], total: 1 });
  mock.onGet('/library/cycles/open').reply(200, {
    cycles: openCycles,
    total: openCycles.length,
    as_of: '2026-12-17T08:00:00Z',
  });
  mount('/library', <DirectionalCycles />);
  await screen.findByRole('table', { name: '已完成周期' });
  expect(mock.history.get.filter(request => request.url === '/library/cycles/open')).toHaveLength(0);

  fireEvent.click(screen.getByRole('tab', { name: '进行中' }));
  const openTable = await screen.findByRole('table', { name: '进行中周期' });
  expect(screen.getByLabelText('位置').textContent).toBe('/library?tab=open');
  expect(within(openTable).getByRole('link', { name: 'BLUR' }).getAttribute('href'))
    .toBe('/markets/BLUR-USDT-SWAP');
  expect(within(openTable).getByText('+68%')).toBeTruthy();
  expect(within(openTable).getByText('-4%')).toBeTruthy();
  expect(within(openTable).getByText('S1 慢逼空')).toBeTruthy();
  expect(within(openTable).getByText('T3 平台破位')).toBeTruthy();
  expect(within(openTable).getByText('见顶观察')).toBeTruthy();
  expect(within(openTable).getByText('<1 小时')).toBeTruthy();
  expect(within(openTable).getByText('T3 高位平台')).toBeTruthy();

  fireEvent.change(screen.getByRole('searchbox', { name: '搜索币种' }), { target: { value: 'BLUR' } });
  await waitFor(() => expect(
    mock.history.get.filter(request => request.url === '/library/cycles/open').at(-1)?.params
  ).toEqual({ symbol: 'BLUR' }));

  fireEvent.click(screen.getByRole('tab', { name: '已完成' }));
  await screen.findByRole('table', { name: '已完成周期' });
  expect(screen.getByLabelText('位置').textContent).toBe('/library?symbol=BLUR');
});

const detail: CycleDetail = {
  ...cycle, analysis_text: null, analysis_error: null, legacy_analysis: null,
  profile: null, hourly: [],
  segments: { pre: [cycle.start_at, cycle.start_at], launch: [cycle.start_at, cycle.top_at],
    rise: [cycle.start_at, cycle.top_at], top: [cycle.top_at, cycle.top_at], fall: [cycle.top_at, cycle.low_at] },
};

function mountDetail() {
  return render(<QueryClientProvider client={client}><MemoryRouter initialEntries={['/library/cycles/1']}>
    <Routes><Route path="/library/cycles/:id" element={<DirectionalCycleDetail />} /></Routes>
  </MemoryRouter></QueryClientProvider>);
}

it('renders the five phases, legacy narrative and the regenerate action', async () => {
  mock.onGet('/library/cycles/1').reply(200, {
    ...detail, analysis_status: 'failed', analysis_error: '生成失败',
    legacy_analysis: { summary: '旧版复盘正文' },
  });
  mock.onPost('/library/cycles/1/analysis').reply(202);
  mountDetail();
  await screen.findByRole('heading', { name: 'BICO：涨 116% → 跌 60%，9 天' });
  expect(screen.getByText('轧空型').title).toContain('散户多空比下降');
  const table = screen.getByRole('table', { name: '阶段数据' });
  for (const name of Object.values(phases)) expect(within(table).getByRole('rowheader', { name })).toBeTruthy();
  expect(screen.getByText('旧版复盘正文')).toBeTruthy();
  fireEvent.click(screen.getByRole('button', { name: '重试' }));
  await waitFor(() => expect(mock.history.post).toHaveLength(1));
});

it('renders the S -> T -> F strip with T3 broke label, metrics, and empty fallbacks', async () => {
  mock.onGet('/library/cycles/1').reply(200, {
    ...detail,
    rise_type: 's1_slow',
    top_type: 't3_platform',
    top_clear_reason: 'broke',
    fall_type: 'f2_stairstep',
    fall_type_basis: 'full',
  });
  mountDetail();
  const strip = await screen.findByRole('region', { name: '周期链路' });
  expect(within(strip).getByText('S1 慢逼空')).toBeTruthy();
  expect(within(strip).getByText('T3 平台破位')).toBeTruthy();
  expect(within(strip).getByText('F2 阶梯阴跌')).toBeTruthy();
  expect(within(strip).getByText('2 次')).toBeTruthy();
  expect(within(strip).getByText('14.6%')).toBeTruthy();
  expect(within(strip).getByText('-0.9 bps')).toBeTruthy();
  expect(within(strip).getByText('-42.5%')).toBeTruthy();
  expect(within(strip).getByText('-0.16%')).toBeTruthy();

  cleanup();
  client.clear();
  mock.onGet('/library/cycles/1').reply(200, {
    ...detail,
    rise_type: null,
    top_type: null,
    top_clear_reason: null,
    fall_type: null,
    fall_type_basis: null,
    fall_metrics: null,
  });
  mountDetail();
  const emptyStrip = await screen.findByRole('region', { name: '周期链路' });
  expect(within(emptyStrip).getAllByText('—')).toHaveLength(3);
});

it.each([false, true])('renders stored story paragraphs (structured: %s)', async structured => {
  const labels = Object.values(phases);
  const intro = 'BICO 先涨 116%，再跌 60%。';
  const paragraphs = structured ? [intro, ...labels.map(label => `${label}：阶段正文。`)] : [intro];
  mock.onGet('/library/cycles/1').reply(200, { ...detail, analysis_text: paragraphs.join('\n\n') });
  const { container } = mountDetail();
  await screen.findByText(intro);
  const rendered = Array.from(container.querySelectorAll('.cycle-story p'));
  expect(rendered.map(node => node.textContent)).toEqual(paragraphs);
  expect(rendered.map(node => node.querySelector('strong')?.textContent).filter(Boolean))
    .toEqual(structured ? labels.map(label => `${label}：`) : []);
});

const caseId = '6b56bc33-ca47-4d63-8123-1261d851dab5';
it.each([
  [`/library/cases/${caseId}`, 200, '/library/cycles/1'],
  [`/library/${caseId}`, 200, '/library/cycles/1'],
  [`/library/${caseId}`, 404, '/library'],
])('redirects %s with lookup status %i to %s', async (old, status, next) => {
  mock.onGet(`/library/cycles/by-case/${caseId}`).reply(status, status === 200 ? { id: 1 } : {});
  render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[old]}>
    <Routes>
      <Route path="/library/:id" element={<LegacyCaseRedirect />} />
      <Route path="/library/cases/:id" element={<LegacyCaseRedirect />} />
      <Route path="/library/cycles/:id" element={<Location />} />
      <Route path="/library" element={<Location />} />
    </Routes>
  </MemoryRouter></QueryClientProvider>);
  await waitFor(() => expect(screen.getByLabelText('位置').textContent).toBe(next));
});
