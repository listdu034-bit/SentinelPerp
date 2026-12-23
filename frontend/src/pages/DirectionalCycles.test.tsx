// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

const chartMocks = vi.hoisted(() => ({
  instances: [] as {
    setData: ReturnType<typeof vi.fn>[];
    setMarkers: ReturnType<typeof vi.fn>;
    fitContent: ReturnType<typeof vi.fn>;
    applyTimeOptions: ReturnType<typeof vi.fn>;
    remove: ReturnType<typeof vi.fn>;
  }[],
}));

vi.mock('lightweight-charts', () => ({
  ColorType: { Solid: 'solid' },
  TickMarkType: { Year: 0, Month: 1, DayOfMonth: 2, Time: 3, TimeWithSeconds: 4 },
  createChart: () => {
    const setDataCalls: ReturnType<typeof vi.fn>[] = [];
    const setMarkers = vi.fn();
    const fitContent = vi.fn();
    const applyTimeOptions = vi.fn();
    const remove = vi.fn();
    chartMocks.instances.push({
      setData: setDataCalls,
      setMarkers,
      fitContent,
      applyTimeOptions,
      remove,
    });
    const makeSeries = (withMarkers = false) => {
      const setData = vi.fn();
      setDataCalls.push(setData);
      return withMarkers ? { setData, setMarkers } : { setData };
    };
    return {
      addCandlestickSeries: () => makeSeries(true),
      addHistogramSeries: () => makeSeries(),
      addLineSeries: () => makeSeries(),
      priceScale: () => ({ applyOptions: vi.fn() }),
      timeScale: () => ({
        fitContent,
        applyOptions: applyTimeOptions,
        setVisibleLogicalRange: vi.fn(),
        subscribeVisibleLogicalRangeChange: vi.fn(),
        unsubscribeVisibleLogicalRangeChange: vi.fn(),
      }),
      subscribeCrosshairMove: vi.fn(),
      unsubscribeCrosshairMove: vi.fn(),
      setCrosshairPosition: vi.fn(),
      clearCrosshairPosition: vi.fn(),
      applyOptions: vi.fn(),
      remove,
    };
  },
}));

import { LegacyCaseRedirect } from '../App';
import { m2Http } from '../m2';
import {
  phases,
  riseTypeLabels,
  topTypeLabels,
  type BarTf,
  type Cycle,
  type CycleBarsResponse,
  type CycleDetail,
  type CycleStats,
  type LibraryRulesResponse,
  type OpenCycle,
} from '../signal/directionalCycles';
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

function makeBarsResponse(
  overrides: Partial<CycleBarsResponse> = {},
): CycleBarsResponse {
  const tf: BarTf = overrides.tf ?? '1h';
  const t0 = Math.floor(Date.parse('2026-11-20T08:00:00Z') / 1000);
  const t1 = Math.floor(Date.parse('2026-12-04T00:00:00Z') / 1000);
  const t2 = Math.floor(Date.parse('2026-12-05T00:00:00Z') / 1000);
  const t3 = Math.floor(Date.parse('2026-12-13T00:00:00Z') / 1000);
  const t4 = Math.floor(Date.parse('2026-12-20T08:00:00Z') / 1000);
  return {
    cycle_id: 1,
    symbol: 'BICO-USDT-SWAP',
    status: 'complete',
    tf,
    window_start: '2026-11-20T08:00:00Z',
    window_end: '2026-12-20T08:00:00Z',
    data_days: 30,
    marks: {
      start_at: cycle.start_at,
      top_at: cycle.top_at,
      low_at: cycle.low_at,
    },
    count: 5,
    bars: {
      t: [t0, t1, t2, t3, t4],
      o: [0.9, 0.95, 1.2, 1.05, 1.02],
      h: [0.95, 1.05, 1.5, 1.12, 1.08],
      l: [0.88, 0.92, 1.1, 0.98, 1.0],
      c: [0.92, 1.02, 1.4, 1.01, 1.05],
      volume_usd: [100000, 150000, 200000, 140000, 120000],
      buy_volume_usd: [55000, 80000, 110000, 68000, 62000],
      sell_volume_usd: [45000, 70000, 90000, 72000, 58000],
      oi_usd: [400000, 440000, 500000, 450000, 420000],
      funding_bps: [1.0, 1.5, 2.0, -0.2, -0.5],
      account_ls: [1.1, 1.05, 1.0, 1.08, 1.1],
      top_position_ls: [1.0, 1.06, 1.1, 1.04, 1.0],
      long_liq_usd: [0, 200, 1200, 500, 0],
      short_liq_usd: [0, 800, 3400, 100, 0],
      is_final: [true, true, true, true, true],
    },
    ...overrides,
  };
}

let mock: MockAdapter;
let client: QueryClient;
beforeEach(() => {
  chartMocks.instances.length = 0;
  mock = new MockAdapter(m2Http);
  mock.onGet('/library/cycles/stats').reply(200, stats);
  mock.onGet('/library/cycles/1/bars').reply(config => {
    const tf = (config.params?.tf as BarTf | undefined) ?? '1h';
    return [200, makeBarsResponse({ tf })];
  });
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
  expect(within(openTable).getByText('S4 加仓拉升')).toBeTruthy();
  expect(within(openTable).getByText('T3 平台派发')).toBeTruthy();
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

it('shows 判错了 button only on Binance complete detail and submits optional note', async () => {
  // OKX / no venue: button must not render
  mock.onGet('/library/cycles/1').reply(200, detail);
  mountDetail();
  await screen.findByRole('heading', { name: 'BICO：涨 116% → 跌 60%，9 天' });
  expect(screen.queryByRole('button', { name: '判错了' })).toBeNull();

  // Binance complete detail: open note box, submit note, show toast + flagged badge
  cleanup();
  client.clear();
  mock.reset();
  mock.onGet('/library/cycles/1/bars').reply(200, makeBarsResponse());
  mock.onGet('/library/cycles/1').replyOnce(200, {
    ...detail,
    venue: 'binance',
    user_flagged: false,
  });
  mock.onGet('/library/cycles/1').reply(200, {
    ...detail,
    venue: 'binance',
    user_flagged: true,
    user_feedback_note: '25% 震荡不算周期',
  });
  mock.onPost('/library/cycles/1/feedback').reply(200, {
    id: 10,
    cycle_id: 1,
    user_flagged: true,
    note: '25% 震荡不算周期',
    updated: false,
  });
  mountDetail();
  const flagBtn = await screen.findByRole('button', { name: '判错了' });
  fireEvent.click(flagBtn);
  const textarea = screen.getByLabelText('补充说明（可选，最多 300 字）') as HTMLTextAreaElement;
  expect(textarea.maxLength).toBe(300);
  fireEvent.change(textarea, { target: { value: '25% 震荡不算周期' } });
  fireEvent.click(screen.getByRole('button', { name: '确认提交' }));

  await screen.findByText('已记下，会重新判断');
  await screen.findByText('已标记，等待重新判断');
  expect(screen.queryByRole('button', { name: '判错了' })).toBeNull();
  const feedbackPost = mock.history.post.find(r => r.url === '/library/cycles/1/feedback');
  expect(feedbackPost).toBeTruthy();
  expect(JSON.parse(feedbackPost?.data ?? '{}')).toEqual({ note: '25% 震荡不算周期' });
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

const rulesPayload: LibraryRulesResponse = {
  as_of: '2026-12-17T08:00:00Z',
  banner: '规则均处于前瞻验证期，仅作历史结构与前瞻统计参考',
  badges: {
    hindsight: '事后归类 · 仅看结构，非下单依据',
    forward: '前瞻实测 · 2026-12-16 起',
    sample_insufficient: '样本不足',
  },
  denominators: {
    st_full: 120,
    st_insufficient: 18,
    st_unlabeled: 0,
    fall_labeled: 138,
    fall_unlabeled: 0,
    excludes_majors: true,
    excluded_symbols: ['BTC-USDT-SWAP', 'ETH-USDT-SWAP'],
  },
  sections: [
    {
      id: 'rise',
      title: '涨法 · S1–S5',
      subtitle: '拉升段（起点 → 最高点）特征归类',
      filter_param: 'rise_type',
      denominator: 120,
      excluded_insufficient: 18,
      rules: [
        {
          key: 's1_slow',
          code: 'S1',
          label: 'S1 慢逼空',
          condition: '拉升 > 6h + 资金费负压 + 散户多空比低点 < 1.0 + 币本位 OI ≥ +30%',
          role_badge: '做多观察 Tier 1',
          role_tone: 'long',
          role_detail: '同步写入实时涨法事件与特征库前瞻统计',
          filter_param: 'rise_type',
          filter_value: 's1_slow',
          hindsight: {
            n: 24,
            share_pct: 20.0,
            median_rise_pct: 112.0,
            median_fall_pct: 54.0,
            median_hours_up: 36.0,
            median_hours_down: 72.0,
            round_trip_pct: 45.8,
          },
          forward: {
            kind: 'slot_x2',
            available: true,
            review_date: '2027-01-25',
            min_n: 30,
            sample_insufficient: true,
            note: null,
            slot_x2: {
              n: 0,
              pending: 0,
              censored: 0,
              win_rate: null,
              mean_net: null,
              mean_excess: null,
              min_n: 30,
              sample_insufficient: true,
              badge: '样本不足',
              review_date: '2027-01-25',
            },
            type_events: {
              total: 4,
              pending: 1,
              n_24h: 3,
              mean_ret_24h: 0.05,
              n_72h: 2,
              mean_ret_72h: 0.02,
              n_new_high_72h: 2,
              new_high_72h_rate: 0.5,
              sample_insufficient: true,
            },
          },
        },
        {
          key: 's2_rocket',
          code: 'S2',
          label: 'S2 火箭拉升',
          condition: '拉升 ≤ 6h + 涨幅 ≥ +30% + 空头爆仓 > 多头爆仓',
          role_badge: '火箭回落纸面空',
          role_tone: 'paper',
          role_detail: '由 rocket_fade 做纸面做空前瞻跟踪',
          filter_param: 'rise_type',
          filter_value: 's2_rocket',
          hindsight: {
            n: 12,
            share_pct: 10.0,
            median_rise_pct: 86.0,
            median_fall_pct: 49.0,
            median_hours_up: 4.0,
            median_hours_down: 48.0,
            round_trip_pct: 66.7,
          },
          forward: {
            kind: 'rocket_fade',
            available: true,
            review_date: '2027-02',
            min_n: 30,
            sample_insufficient: true,
            note: null,
            rocket: {
              n: 4,
              scored: 2,
              mean_x1: 0.08,
              mean_x2: 0.05,
              mean_rand_x1: 0.01,
              mean_rand_x2: 0.01,
              win_share_x1: 0.5,
            },
            type_events: {
              total: 2,
              pending: 0,
              n_24h: 2,
              mean_ret_24h: -0.06,
              n_72h: 2,
              mean_ret_72h: -0.11,
              n_new_high_72h: 2,
              new_high_72h_rate: 0.0,
              sample_insufficient: true,
            },
          },
        },
      ],
    },
    {
      id: 'top',
      title: '见顶 · T1–T5',
      subtitle: '高点与顶后 24h 特征归类',
      filter_param: 'top_type',
      denominator: 120,
      excluded_insufficient: 18,
      rules: [
        {
          key: 't1_blowoff',
          code: 'T1',
          label: 'T1 爆空尖顶',
          condition: '高点成交额 ≥ 3 倍 7 日均量 + 空头爆仓 > 多头爆仓',
          role_badge: '多单离场参考',
          role_tone: 'exit',
          role_detail: '仅作已持仓多单离场参考',
          filter_param: 'top_type',
          filter_value: 't1_blowoff',
          hindsight: {
            n: 18,
            share_pct: 15.0,
            median_rise_pct: 104.0,
            median_fall_pct: 52.0,
            median_hours_up: 20.0,
            median_hours_down: 54.0,
            round_trip_pct: 61.1,
          },
          forward: {
            kind: 'top_rejected_short',
            available: true,
            review_date: null,
            min_n: 30,
            sample_insufficient: true,
            note: '做空回测未通过（仅作多单离场）',
            type_events: {
              total: 2,
              pending: 0,
              n_24h: 2,
              mean_ret_24h: -0.04,
              n_72h: 2,
              mean_ret_72h: -0.09,
              n_new_high_72h: 2,
              new_high_72h_rate: 0.0,
              sample_insufficient: true,
            },
          },
        },
      ],
    },
    {
      id: 'fall',
      title: '下跌 · F1–F5',
      subtitle: '下跌段事后路径形态归类',
      filter_param: 'fall_type',
      denominator: 138,
      excluded_insufficient: 0,
      rules: [
        {
          key: 'f1_waterfall',
          code: 'F1',
          label: 'F1 一泻到底',
          condition: '跌幅 ≥ 30% + 下跌用时 ≤ 24h + 期间无 ≥ 8% 反弹',
          role_badge: '事后形态 · 仅标注',
          role_tone: 'muted',
          role_detail: '仅在周期完成后用于下跌路径归类',
          filter_param: 'fall_type',
          filter_value: 'f1_waterfall',
          hindsight: {
            n: 30,
            share_pct: 21.7,
            median_rise_pct: 80.0,
            median_fall_pct: 48.0,
            median_hours_up: 18.0,
            median_hours_down: 16.0,
            round_trip_pct: 70.0,
          },
          forward: {
            kind: 'none',
            available: false,
            review_date: null,
            min_n: 30,
            sample_insufficient: false,
            note: '仅作事后结构归类，无前瞻下单轨道',
          },
        },
      ],
    },
  ],
};

it('unifies rise and top labels to RULES.md names and filters by rise_type and top_type', async () => {
  expect(riseTypeLabels).toEqual({
    s1_slow: 'S1 慢逼空',
    s2_rocket: 'S2 火箭拉升',
    s3_retail_long: 'S3 负费率·散户偏多',
    s4_build: 'S4 加仓拉升',
    s5_other: 'S5 普通上涨',
  });
  expect(topTypeLabels).toEqual({
    t1_blowoff: 'T1 爆空尖顶',
    t2_post_short: 'T2 顶后空头拥挤',
    t3_platform: 'T3 平台派发',
    t4_long_crowd: 'T4 多头拥挤回落',
    t5_other: 'T5 其他/混合见顶',
  });

  mock.onGet('/library/cycles').reply(200, { cycles: [cycle], total: 1 });
  mount('/library', <DirectionalCycles />);
  await screen.findByRole('table', { name: '已完成周期' });

  fireEvent.change(screen.getByRole('combobox', { name: '涨法' }), {
    target: { value: 's4_build' },
  });
  await waitFor(() => {
    expect(mock.history.get.filter(r => r.url === '/library/cycles').at(-1)?.params)
      .toEqual({ symbol: '', rise_type: 's4_build', limit: 50, offset: 0 });
    expect(screen.getByLabelText('位置').textContent).toBe('/library?rise_type=s4_build');
  });

  fireEvent.change(screen.getByRole('combobox', { name: '见顶' }), {
    target: { value: 't4_long_crowd' },
  });
  await waitFor(() => {
    expect(mock.history.get.filter(r => r.url === '/library/cycles').at(-1)?.params)
      .toEqual({ symbol: '', rise_type: 's4_build', top_type: 't4_long_crowd', limit: 50, offset: 0 });
    expect(screen.getByLabelText('位置').textContent).toBe('/library?rise_type=s4_build&top_type=t4_long_crowd');
  });
});

it('renders the rules tab with banner, 3 sections, 3-layer honest badges, and filtered links', async () => {
  mock.onGet('/library/cycles').reply(200, { cycles: [cycle], total: 1 });
  mock.onGet('/library/cycles/rules').reply(200, rulesPayload);
  mount('/library', <DirectionalCycles />);
  await screen.findByRole('table', { name: '已完成周期' });

  fireEvent.click(screen.getByRole('tab', { name: '规则' }));
  await screen.findByText('规则均处于前瞻验证期，仅作历史结构与前瞻统计参考');
  expect(screen.getByText('规则沿用原阈值，尚未用币安数据验证')).toBeTruthy();
  expect(screen.queryByText('槽位 X2')).toBeNull();
  expect(screen.getByLabelText('位置').textContent).toBe('/library?tab=rules');
  expect(screen.getByRole('heading', { name: '涨法 · S1–S5' })).toBeTruthy();
  expect(screen.getByRole('heading', { name: '见顶 · T1–T5' })).toBeTruthy();
  expect(screen.getByRole('heading', { name: '下跌 · F1–F5' })).toBeTruthy();
  expect(screen.getAllByText('事后归类 · 仅看结构，非下单依据').length).toBe(4);
  expect(screen.getAllByText('前瞻实测 · 2026-12-16 起').length).toBe(4);
  expect(screen.getAllByText('样本不足 (n < 30)').length).toBe(3);
  expect(screen.getByText('复查 2027-01-25')).toBeTruthy();
  expect(screen.getByText('复查 2027-02')).toBeTruthy();
  expect(screen.getByText('做空回测未通过（仅作多单离场）')).toBeTruthy();
  expect(screen.getByRole('link', { name: '查看 24 个周期 →' }).getAttribute('href'))
    .toBe('/library?rise_type=s1_slow');
});

it('shows live vs hindsight source badges on the cycle detail S -> T strip', async () => {
  mock.onGet('/library/cycles/1').reply(200, {
    ...detail,
    rise_type: 's1_slow',
    rise_type_source: 'live',
    top_type: 't4_long_crowd',
    top_type_source: 'hindsight',
    top_clear_reason: null,
  });
  mountDetail();
  const strip = await screen.findByRole('region', { name: '周期链路' });
  expect(within(strip).getByText('S1 慢逼空')).toBeTruthy();
  expect(within(strip).getByText('实时')).toBeTruthy();
  expect(within(strip).getByText('T4 多头拥挤回落')).toBeTruthy();
  expect(within(strip).getByText('事后')).toBeTruthy();
});

it('renders empty fresh-start library cleanly with accumulating notice', async () => {
  mock.onGet('/library/cycles/stats').reply(200, {
    total: 0,
    median_rise_pct: null,
    median_fall_pct: null,
    median_hours_up: null,
    median_hours_down: null,
    round_trip_pct: null,
    by_rise: [
      { bucket: '<50', count: 0, median_fall_pct: null, median_hours_down: null },
      { bucket: '50–100', count: 0, median_fall_pct: null, median_hours_down: null },
      { bucket: '>=100', count: 0, median_fall_pct: null, median_hours_down: null },
    ],
    by_type: [
      { type: 'squeeze', count: 0, median_rise_pct: null, median_fall_pct: null, median_hours_down: null, round_trip_pct: null },
    ],
    open: { total: 0, topped_over_72h: 0 },
    stale: 0,
    as_of: '2026-12-21T12:42:00Z',
  });
  mock.onGet('/library/cycles').reply(200, { cycles: [], total: 0 });
  mount('/library', <DirectionalCycles />);
  expect(await screen.findByText('数据积累中，暂无已完成周期。')).toBeTruthy();
  expect(screen.getByRole('region', { name: '全部已完成周期' })).toBeTruthy();
});

it('shows pre-live note for pre-live Binance cycles with NULL type and S/T/fall types', async () => {
  const preLiveCompleted: Cycle = {
    ...cycle,
    id: 301,
    symbol: 'HOME-USDT-SWAP',
    type: null,
    start_at: '2026-12-21T08:00:00Z',
    rise_type: null,
    top_type: null,
    top_clear_reason: null,
    fall_type: null,
    fall_type_basis: null,
    fall_metrics: null,
    type_insufficient: true,
  };
  const preLiveOpen: OpenCycle = {
    id: 302,
    symbol: 'HOME-USDT-SWAP',
    start_at: '2026-12-21T08:00:00Z',
    start_price: 0.003003,
    trigger_at: '2026-12-21T09:00:00Z',
    extreme_at: '2026-12-21T11:00:00Z',
    extreme_price: 0.005978,
    running_high: 0.005978,
    current_price: 0.005852,
    price_at: '2026-12-21T11:59:00Z',
    rise_now_pct: 94.87,
    drawdown_from_high_pct: -2.11,
    hours_since_trigger: 3.0,
    type: null,
    rise_type: null,
    top_type: null,
    top_clear_reason: null,
    type_insufficient: true,
    exit_signal: null,
    exit_signal_label: null,
    exit_signal_at: null,
    t3_platform_warning: false,
  };
  mock.onGet('/library/cycles').reply(200, { cycles: [preLiveCompleted], total: 1 });
  mock.onGet('/library/cycles/open').reply(200, {
    cycles: [preLiveOpen],
    total: 1,
    as_of: '2026-12-21T12:00:00Z',
  });
  mount('/library', <DirectionalCycles />);
  const completeTable = await screen.findByRole('table', { name: '已完成周期' });
  expect(within(completeTable).getByText('12-21 前无爆仓和盘口数据')).toBeTruthy();

  fireEvent.click(screen.getByRole('tab', { name: '进行中' }));
  const openTable = await screen.findByRole('table', { name: '进行中周期' });
  expect(within(openTable).getByText('12-21 前无爆仓和盘口数据')).toBeTruthy();

  cleanup();
  client.clear();
  mock.onGet('/library/cycles/1').reply(200, {
    ...detail,
    symbol: 'HOME-USDT-SWAP',
    type: null,
    rise_type: null,
    top_type: null,
    top_clear_reason: null,
    fall_type: null,
    fall_type_basis: null,
    fall_metrics: null,
    type_insufficient: true,
  });
  mountDetail();
  const strip = await screen.findByRole('region', { name: '周期链路' });
  expect(within(strip).getByRole('note').textContent).toBe('12-21 前无爆仓和盘口数据');
  expect(screen.getAllByText('12-21 前无爆仓和盘口数据')).toHaveLength(2);
});

it('shows 等待补足 7 天 badge on open tab rows with padding_until only', async () => {
  const paddingRow: OpenCycle = {
    id: 401,
    symbol: 'INIT-USDT-SWAP',
    start_at: '2026-12-21T10:00:00Z',
    start_price: 0.177,
    trigger_at: '2026-12-21T12:00:00Z',
    extreme_at: '2026-12-21T20:00:00Z',
    extreme_price: 0.364,
    running_high: 0.364,
    current_price: 0.17,
    price_at: '2026-12-22T06:00:00Z',
    rise_now_pct: -3.95,
    drawdown_from_high_pct: -53.3,
    hours_since_trigger: 18.0,
    rise_type: 's2_rocket',
    top_type: 't1_blowoff',
    top_clear_reason: null,
    exit_signal: null,
    exit_signal_label: null,
    exit_signal_at: null,
    t3_platform_warning: false,
    padding_until: '2026-12-28T10:00:00+00:00',
  };
  const normalOpen: OpenCycle = {
    ...paddingRow,
    id: 402,
    symbol: 'BLUR-USDT-SWAP',
    padding_until: null,
  };
  mock.onGet('/library/cycles/open').reply(200, {
    cycles: [paddingRow, normalOpen],
    total: 2,
    as_of: '2026-12-22T06:00:00Z',
  });
  mount('/library?tab=open', <DirectionalCycles />);
  const openTable = await screen.findByRole('table', { name: '进行中周期' });
  const rows = within(openTable).getAllByRole('row').slice(1);
  expect(rows).toHaveLength(2);
  expect(within(rows[0]).getByRole('link', { name: 'INIT' })).toBeTruthy();
  expect(within(rows[0]).getByText('等待补足 7 天')).toBeTruthy();
  expect(within(rows[1]).getByRole('link', { name: 'BLUR' })).toBeTruthy();
  expect(within(rows[1]).queryByText('等待补足 7 天')).toBeNull();
});

it('renders CycleBarsChart timeframe buttons, switches tf, and displays the Beijing date line', async () => {
  mock.onGet('/library/cycles/1').reply(200, { ...detail, venue: 'binance' });
  let resolve1m!: (value: [number, CycleBarsResponse]) => void;
  mock.onGet('/library/cycles/1/bars').reply(config => {
    const tf = (config.params?.tf as BarTf | undefined) ?? '1h';
    if (tf === '1m') {
      return new Promise(resolve => { resolve1m = resolve; });
    }
    if (tf === '1d') {
      return [
        200,
        makeBarsResponse({
          tf: '1d',
          window_start: '2026-12-08T08:00:00Z',
          window_end: '2026-12-20T08:00:00Z',
          data_days: 12,
        }),
      ];
    }
    return [200, makeBarsResponse({ tf })];
  });

  mountDetail();

  // Default 1小时 selected and full 30-day Beijing range shown
  const btn1h = await screen.findByRole('button', { name: '1小时' });
  expect(btn1h.getAttribute('aria-pressed')).toBe('true');
  expect(screen.getByRole('button', { name: '1分钟' }).getAttribute('aria-pressed')).toBe('false');
  expect(screen.getByRole('button', { name: '15分钟' }).getAttribute('aria-pressed')).toBe('false');
  expect(screen.getByRole('button', { name: '1天' }).getAttribute('aria-pressed')).toBe('false');

  const rangeLine = await screen.findByLabelText('图表时间范围');
  expect(rangeLine.textContent).toBe('2026-11-20 16:00 → 2026-12-20 16:00（北京时间，共 30 天）');

  expect(
    mock.history.get.filter(r => r.url === '/library/cycles/1/bars').map(r => r.params),
  ).toEqual([{ tf: '1h' }]);
  expect(chartMocks.instances).toHaveLength(5);
  const markerTexts = (chartMocks.instances[0].setMarkers.mock.calls.at(-1)?.[0] ?? [])
    .map((m: { text: string }) => m.text);
  expect(markerTexts).toEqual(['起涨', '见顶', '跌完']);

  // Switch to 15分钟
  fireEvent.click(screen.getByRole('button', { name: '15分钟' }));
  await waitFor(() => {
    expect(screen.getByRole('button', { name: '15分钟' }).getAttribute('aria-pressed')).toBe('true');
    expect(
      mock.history.get.filter(r => r.url === '/library/cycles/1/bars').at(-1)?.params,
    ).toEqual({ tf: '15m' });
  });

  // Switch to 1天 -> displays fewer-days Beijing caption
  fireEvent.click(screen.getByRole('button', { name: '1天' }));
  await waitFor(() => {
    expect(screen.getByLabelText('图表时间范围').textContent).toBe(
      '2026-12-08 16:00 → 2026-12-20 16:00（北京时间，数据只有 12 天）',
    );
  });

  // Switch to 1分钟 -> shows dedicated 1m loading message while pending
  fireEvent.click(screen.getByRole('button', { name: '1分钟' }));
  expect(await screen.findByText('正在加载 1 分钟数据…')).toBeTruthy();
  resolve1m([200, makeBarsResponse({ tf: '1m' })]);
  await waitFor(() => {
    expect(screen.queryByText('正在加载 1 分钟数据…')).toBeNull();
    expect(
      mock.history.get.filter(r => r.url === '/library/cycles/1/bars').at(-1)?.params,
    ).toEqual({ tf: '1m' });
  });
});
