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
      long_rule_signals: [
        { code: 'R1', label: '空头点火 · 做多进场', tone: 'long', t: '2026-12-17T07:30:00Z' },
      ],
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
      long_rule_signals: [
        { code: 'R2', label: '杀空结束 · 做多离场', tone: 'exit', t: '2026-12-17T07:50:00Z' },
      ],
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
  expect(within(openTable).getByText('空头点火 · 做多进场')).toBeTruthy();
  expect(within(openTable).getByText('杀空结束 · 做多离场')).toBeTruthy();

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
  venue: 'binance',
  as_of: '2026-12-24T12:00:00Z',
  badges: {
    forward: '前瞻实测 · 2026-12-24 起',
    sample_insufficient: '样本不足',
  },
  review_date: '2027-01-25',
  rules: [
    {
      key: 'r1_short_keg_ignition',
      code: 'R1',
      label: 'R1 空头拥挤点火',
      role_badge: '做多进场',
      role_tone: 'long',
      condition: '15 分钟涨幅首次 ≥ +3%，且起涨前 15 分钟处于空头拥挤（小时资金费 < −0.5 bps/h + 散户多空比 7 日分位 ≤ 20% + 24h 币本位 OI > +3%）',
      role_detail: '每币 24h 最多触发 1 次（排除 BTC / ETH 与观察列表）；每笔 R1 自动配对 1 笔纸面多单',
      pass_rule: '2027-01-25 复查：n ≥ 30、≥ 15 币、≥ 10 天；纯价格毛收益 > 0；净收益跑赢普通拉升对照',
      forward_badge: '前瞻实测 · 2026-12-24 起',
      review_date: '2027-01-25',
      min_n: 30,
      sample_insufficient: true,
      sample_badge: '样本不足',
      triggers: { count: 6, coins: 4, days: 3, pending: 1 },
      horizon_vs_control: {
        control_label: '普通拉升对照',
        h24: { n: 5, mean_ret: 0.068, control_n: 20, control_mean_ret: 0.011, diff: 0.057 },
        h48: { n: 4, mean_ret: 0.084, control_n: 18, control_mean_ret: 0.004, diff: 0.08 },
        h72: { n: 3, mean_ret: 0.072, control_n: 15, control_mean_ret: -0.012, diff: 0.084 },
      },
      paired_trade: {
        n: 4,
        open: 2,
        win_rate: 0.75,
        mean_ret: 0.091,
        mean_carry: 0.008,
        mean_net: 0.096,
        mean_hold_hours: 18.0,
        exit_reasons: { r2_exit: 2, trail15: 1, timeout_72h: 1 },
      },
      exit_metrics: null,
      recent_triggers: [
        {
          symbol: 'BLUR-USDT-SWAP',
          t: '2026-12-24T11:30:00Z',
          status: 'open',
          exit_reason: null,
          outcome_ret: 0.042,
          hold_hours: null,
          dn10_48h: null,
          p24h: null,
          p48h: null,
          p72h: null,
        },
        {
          symbol: 'BICO-USDT-SWAP',
          t: '2026-12-23T08:00:00Z',
          status: 'closed',
          exit_reason: 'r2_exit',
          outcome_ret: 0.145,
          hold_hours: 14.0,
          dn10_48h: null,
          p24h: 0.12,
          p48h: 0.06,
          p72h: 0.02,
        },
      ],
    },
    {
      key: 'r2_squeeze_exhaustion',
      code: 'R2',
      label: 'R2 高位杀空结束',
      role_badge: '做多离场 / 别追高',
      role_tone: 'exit',
      condition: '30 日价格分位 ≥ 85% + 7 日涨幅 > +30% + 散户多空比 7 日分位 ≤ 20% + 小时资金费 < 0',
      role_detail: '每币 24h 最多触发 1 次（排除 BTC / ETH 与观察列表）；高位防追高并触发多单离场',
      pass_rule: '2027-01-25 复查：n ≥ 25、≥ 15 币、≥ 10 天；48h 含费总收益低于对照 ≤ −5 pp 且 dn10 ≥ 65%',
      forward_badge: '前瞻实测 · 2026-12-24 起',
      review_date: '2027-01-25',
      min_n: 25,
      sample_insufficient: true,
      sample_badge: '样本不足',
      triggers: { count: 5, coins: 4, days: 3, pending: 1 },
      horizon_vs_control: {
        control_label: '高位非拥挤对照',
        h24: { n: 4, mean_ret: -0.052, control_n: 14, control_mean_ret: 0.009, diff: -0.061 },
        h48: { n: 4, mean_ret: -0.098, control_n: 14, control_mean_ret: -0.011, diff: -0.087 },
        h72: { n: 4, mean_ret: -0.132, control_n: 14, control_mean_ret: -0.025, diff: -0.107 },
      },
      paired_trade: null,
      exit_metrics: {
        n_48h: 4,
        dn10_48h_rate: 0.75,
        missed_up10_48h_rate: 0.25,
        mean_tot48h: -0.098,
        control_mean_tot48h: -0.011,
        exit_now_tot: 0.0,
        exit_trail8_tot: -0.041,
        exit_trail15_tot: -0.088,
      },
      recent_triggers: [
        {
          symbol: 'AZTEC-USDT-SWAP',
          t: '2026-12-22T10:00:00Z',
          status: 'closed',
          exit_reason: null,
          outcome_ret: -0.142,
          hold_hours: null,
          dn10_48h: true,
          p24h: -0.08,
          p48h: -0.15,
          p72h: -0.19,
        },
      ],
    },
    {
      key: 'r3_premium_flip',
      code: 'R3',
      label: 'R3 上涨中散户转空+新空单（溢价）',
      role_badge: '做多记录 · 仅观察',
      role_tone: 'r3',
      condition: '15 分钟收盘较近 6 小时最低点（至少 1 小时前）涨幅 ≥ +10%，期间散户多空比下降 ≥ 15% 且币本位持仓量上升 ≥ +3%，同时当前资金费 > 0 且合约溢价（基差 > 0）',
      role_detail: '每币 24h 最多触发 1 次（排除 BTC / ETH 与观察列表，按突破起算冷却）；不设成交额门槛，按 24h 成交额 ≥ $2M 标记 A版 / B版',
      note: '离场：动态离场设计中，暂只记录',
      pass_rule: '2027-02-10 复查（上线后 45 天）：n ≥ 40；同步对比 A版与 B版，动态离场方案另行设计',
      forward_badge: '前瞻实测 · 2026-12-27 起',
      review_date: '2027-02-10',
      min_n: 40,
      sample_insufficient: true,
      sample_badge: '样本不足',
      triggers: { count: 2, coins: 2, days: 1, pending: 2 },
      version_counts: { a: 1, b: 1 },
      horizon_vs_control: null,
      paired_trade: null,
      exit_metrics: null,
      recent_triggers: [
        {
          symbol: 'STRK-USDT-SWAP',
          t: '2026-12-27T04:00:00Z',
          status: 'pending',
          exit_reason: null,
          outcome_ret: 0.065,
          hold_hours: null,
          dn10_48h: null,
          p24h: null,
          p48h: null,
          p72h: null,
          version_a: true,
        },
        {
          symbol: 'RIVER-USDT-SWAP',
          t: '2026-12-27T02:00:00Z',
          status: 'pending',
          exit_reason: null,
          outcome_ret: -0.012,
          hold_hours: null,
          dn10_48h: null,
          p24h: null,
          p48h: null,
          p72h: null,
          version_a: false,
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

it('renders the rules tab with ONLY R1 & R2 cards, forward badges, paired trade, dn10, and recent triggers', async () => {
  mock.onGet('/library/cycles').reply(200, { cycles: [cycle], total: 1 });
  mock.onGet('/library/cycles/rules').reply(200, rulesPayload);
  mount('/library', <DirectionalCycles />);
  await screen.findByRole('table', { name: '已完成周期' });

  fireEvent.click(screen.getByRole('tab', { name: '规则' }));
  await screen.findByRole('heading', { name: 'R1 空头拥挤点火' });
  expect(screen.getByRole('heading', { name: 'R2 高位杀空结束' })).toBeTruthy();
  expect(screen.getByRole('heading', { name: 'R3 上涨中散户转空+新空单（溢价）' })).toBeTruthy();
  expect(screen.getByLabelText('位置').textContent).toBe('/library?tab=rules');

  // Old S/T/F sections, old banner, threshold note, and shadow wording must be gone
  expect(screen.queryByRole('heading', { name: '涨法 · S1–S5' })).toBeNull();
  expect(screen.queryByRole('heading', { name: '见顶 · T1–T5' })).toBeNull();
  expect(screen.queryByRole('heading', { name: '下跌 · F1–F5' })).toBeNull();
  expect(screen.queryByText('规则沿用原阈值，尚未用币安数据验证')).toBeNull();
  expect(screen.queryByText(/shadow/i)).toBeNull();

  // Forward badges, sample insufficient thresholds, review dates
  expect(screen.getAllByText('前瞻实测 · 2026-12-24 起')).toHaveLength(2);
  expect(screen.getByText('前瞻实测 · 2026-12-27 起')).toBeTruthy();
  expect(screen.getByText('样本不足 (n < 30)')).toBeTruthy();
  expect(screen.getByText('样本不足 (n < 25)')).toBeTruthy();
  expect(screen.getByText('样本不足 (n < 40)')).toBeTruthy();
  expect(screen.getAllByText('复查 2027-01-25')).toHaveLength(2);
  expect(screen.getByText('复查 2027-02-10')).toBeTruthy();
  expect(screen.getByText('离场：动态离场设计中，暂只记录')).toBeTruthy();
  expect(screen.getByText('A版 · 仅记录')).toBeTruthy();
  expect(screen.getByText('B版 · 仅记录')).toBeTruthy();

  // R1 paired trade & exit reasons + R2 dn10 rate + recent triggers
  expect(screen.getByText('配对纸面多单')).toBeTruthy();
  expect(screen.getByText('胜率 75%')).toBeTruthy();
  expect(screen.getByText('均净 +9.6%')).toBeTruthy();
  expect(screen.getByText('R2 离场 2')).toBeTruthy();
  expect(screen.getByText('15% 移动止损 1')).toBeTruthy();
  expect(screen.getByText('72h 到期 1')).toBeTruthy();
  expect(screen.getByText('跌 10% 率 75% (n=4)')).toBeTruthy();
  expect(screen.getByRole('link', { name: 'BLUR' }).getAttribute('href'))
    .toBe('/markets/BLUR-USDT-SWAP');
  expect(screen.getByRole('link', { name: 'AZTEC' }).getAttribute('href'))
    .toBe('/markets/AZTEC-USDT-SWAP');
  expect(screen.getByText('+14.5%')).toBeTruthy();
  expect(screen.getByText('-14.2%')).toBeTruthy();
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
  expect(screen.getByRole('button', { name: '5分钟' }).getAttribute('aria-pressed')).toBe('false');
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

  // Switch to 5分钟
  fireEvent.click(screen.getByRole('button', { name: '5分钟' }));
  await waitFor(() => {
    expect(screen.getByRole('button', { name: '5分钟' }).getAttribute('aria-pressed')).toBe('true');
    expect(
      mock.history.get.filter(r => r.url === '/library/cycles/1/bars').at(-1)?.params,
    ).toEqual({ tf: '5m' });
  });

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
  // Pre-live bars without top_account_ls display "大户账户多空比 未采集"
  expect(screen.getByLabelText('当前读数').textContent).toContain('大户账户多空比 未采集');
});

it('displays 大户账户多空比 numeric value in CycleBarsChart when data exists', async () => {
  mock.onGet('/library/cycles/1').reply(200, { ...detail, venue: 'binance' });
  const liveResp = makeBarsResponse({ tf: '1h' });
  liveResp.bars.top_account_ls = [null, null, 1.32, 1.41, 1.48];
  mock.onGet('/library/cycles/1/bars').reply(200, liveResp);

  mountDetail();

  const readout = await screen.findByLabelText('当前读数');
  expect(readout.textContent).toContain('大户账户多空比 1.48');
  expect(readout.textContent).not.toContain('大户账户多空比 未采集');
});

it('renders DeepReportView (passed & flagged) and submits report-feedback', async () => {
  const sampleReport = {
    version: 1,
    status: 'passed' as const,
    feedback_pending: false,
    mode: 'full' as const,
    updated_at: '2026-12-25T08:00:00Z',
    writer_model: 'claude-opus-5-5',
    auditor_model: 'claude-sonnet-5-5',
    data_quality: ['full_1m', 'no_tacc'],
    data_gaps: {
      has_1m: true,
      has_liq: true,
      liq_first_at_bj: '12-04 08:00',
      liq_partial: false,
      has_book: true,
      book_first_at_bj: '12-04 08:00',
      book_partial: false,
      has_top_account_ls: false,
    },
    reviewed_cohort_count: 151,
    one_liner: '多头主动追买推动 116% 拉升，随后获利盘集中兑现回落。',
    phases: [
      {
        id: 'P1',
        start_bj: '12-04 08:00',
        end_bj: '12-05 07:59',
        hours: 24,
        title: '放量拉升',
        price_summary: '0.95→2.05（+116.0%），高 2.08 / 低 0.94',
        oi_coin_summary: '10.0→14.2M，+42.0%',
        narrative: '主动买盘与空头平仓叠加，持仓(币)增加 42.0%。',
        who_buys: '主动追买资金',
        who_sells: '早期低位多头逢高派发',
        evidence: [{ ref: 'P1.oi_coin.chg_pct', value: '+42.0%' }],
      },
    ],
    anomalies: [
      { metric: '峰值持仓(币)', summary: '本周期峰值持仓处于 151 个周期前 10%。' },
    ],
    tags: {
      rise_driver: ['active_chase_buy'],
      top_signal: ['abrupt_dump'],
      fall_driver: ['voluntary_unwind'],
      crowd_pattern: 'broad_consensus_long',
    },
    tag_labels: {
      active_chase_buy: '主动追买',
      abrupt_dump: '突然出货',
      voluntary_unwind: '主动平仓',
      broad_consensus_long: '全市场顺势偏多',
    },
    hypotheses: ['推测有外部现货配合，但合约数据无法证实。'],
    watch: ['观察持仓(币)是否继续回落至起涨前水平。'],
    data_gaps_note: '缺少大户账户多空比（top_account_ls）及现货数据。',
    audit_faults: [],
    audit_summary: '审核通过',
    markdown: '# BICO 周期深度报告',
    user_feedback: null,
  };

  mock.onGet('/library/cycles/1').reply(200, {
    ...detail,
    venue: 'binance',
    deep_report: sampleReport,
    deep_report_status: 'passed',
  });
  mock.onPost('/library/cycles/1/report-feedback').reply(200, {
    cycle_id: 1,
    status: 'pending',
    user_feedback: {
      note: '第一段卖方判断需要细化',
      submitted_at: '2026-12-25T08:05:00Z',
      resolved_at: null,
    },
  });

  mountDetail();
  await screen.findByText(sampleReport.one_liner);
  // Old reports without `volume` or `patch_notes` stay readable and hide empty blocks
  expect(screen.queryByRole('heading', { name: '成交额' })).toBeNull();
  expect(screen.queryByRole('heading', { name: '修补记录' })).toBeNull();
  const table = screen.getByRole('table', { name: '逐段走势' });
  expect(within(table).getByText('P1 放量拉升')).toBeTruthy();
  expect(screen.getByText('主动追买')).toBeTruthy();
  expect(screen.getByText('突然出货')).toBeTruthy();
  expect(screen.getByText('主动平仓')).toBeTruthy();
  expect(screen.getByText('全市场顺势偏多')).toBeTruthy();
  expect(screen.getByText('推测有外部现货配合，但合约数据无法证实。')).toBeTruthy();
  expect(screen.getByText('观察持仓(币)是否继续回落至起涨前水平。')).toBeTruthy();
  expect(screen.queryByRole('button', { name: '重新生成' })).toBeNull();

  // Submit report feedback
  fireEvent.click(screen.getByRole('button', { name: '报告有问题' }));
  fireEvent.change(screen.getByLabelText('报告哪里写错了（可选，最多 300 字）'), {
    target: { value: '第一段卖方判断需要细化' },
  });
  fireEvent.click(screen.getByRole('button', { name: '确认提交' }));
  await waitFor(() => {
    const post = mock.history.post.find(r => r.url === '/library/cycles/1/report-feedback');
    expect(post).toBeTruthy();
    expect(JSON.parse(post!.data)).toEqual({ note: '第一段卖方判断需要细化' });
  });
  expect(await screen.findByText('已记下，会按你的说明重写报告')).toBeTruthy();

  // Flagged report with new `volume` field renders 成交额 block + warning banner
  cleanup();
  client.clear();
  mock.onGet('/library/cycles/1').reply(200, {
    ...detail,
    venue: 'binance',
    deep_report: {
      ...sampleReport,
      volume: '起涨前2h中位 4.0M，主升峰值 89.0M，冲顶 28.0M（比值 0.31），属缩量新高。',
      patch_notes: [
        {
          location: 'P1.liquidations',
          old: '原报告称主升段几乎无爆仓',
          new: '12-04 10:00 空头爆仓 180k（12 笔）',
          reason: 'v2.1 小时数据包补齐原始爆仓笔数与强度',
        },
      ],
      status: 'flagged',
      feedback_pending: true,
      audit_faults: [
        { category: 'oi_drop_overclaim', location: 'P1', detail: '持仓下降未结合 delta' },
      ],
    },
    deep_report_status: 'flagged',
  });
  mountDetail();
  expect(
    await screen.findByText('该报告未通过自动复核，部分解读可能与数据包存在偏差，请结合原始数据核对。'),
  ).toBeTruthy();
  expect(screen.getByRole('heading', { name: '成交额' })).toBeTruthy();
  expect(screen.getByText(/属缩量新高/)).toBeTruthy();
  expect(screen.getByRole('heading', { name: '修补记录' })).toBeTruthy();
  expect(screen.getByText(/P1\.liquidations/)).toBeTruthy();
  expect(screen.getByText(/12-04 10:00 空头爆仓 180k/)).toBeTruthy();
  expect(screen.getByText(/持仓下降未结合 delta/)).toBeTruthy();
  expect(screen.getByText('已反馈，等待重写')).toBeTruthy();

  // Open cycles render no report / AI 分析 section at all
  cleanup();
  client.clear();
  mock.onGet('/library/cycles/1').reply(200, {
    ...detail,
    status: 'open',
    venue: 'binance',
    deep_report: sampleReport,
    deep_report_status: 'passed',
  });
  mountDetail();
  await screen.findByRole('heading', { name: 'BICO：涨 116% → 跌 60%，9 天' });
  expect(screen.queryByRole('heading', { name: 'AI 分析' })).toBeNull();
  expect(screen.queryByRole('table', { name: '逐段走势' })).toBeNull();
  expect(screen.queryByRole('button', { name: '报告有问题' })).toBeNull();
});

it('renders ProgramReportView (passed, archived v4 toggle, flagged, feedback_pending)', async () => {
  const archivedV4 = {
    format: 'ai' as const,
    version: 1,
    status: 'passed' as const,
    feedback_pending: false,
    mode: 'full' as const,
    updated_at: '2026-12-25T08:00:00Z',
    data_quality: ['full_1m'],
    one_liner: '旧版 AI 一句话总结：多头追买拉升后获利回落。',
    phases: [
      {
        id: 'P1',
        start_bj: '12-04 08:00',
        end_bj: '12-05 07:59',
        hours: 24,
        title: '旧版拉升段',
        price_summary: '0.95→2.05（+116.0%）',
        oi_coin_summary: '+42.0%',
        narrative: '旧版逐段描述。',
        who_buys: '买方',
        who_sells: '卖方',
        evidence: [],
      },
    ],
    anomalies: [],
    tags: {
      rise_driver: ['active_chase_buy'],
      top_signal: ['abrupt_dump'],
      fall_driver: ['voluntary_unwind'],
      crowd_pattern: 'broad_consensus_long',
    },
    hypotheses: [],
    watch: [],
    data_gaps_note: '',
    audit_faults: [],
  };

  const programReport = {
    format: 'program' as const,
    prompt_version: 'program-v1',
    has_archived_v4: true,
    version: 2,
    status: 'passed' as const,
    feedback_pending: false,
    mode: 'full' as const,
    updated_at: '2026-12-29T10:00:00Z',
    auditor_model: 'claude-sonnet-5-5',
    data_quality: [],
    one_liner: '',
    phases: [],
    anomalies: [],
    watch: [],
    data_gaps_note: '',
    audit_faults: [],
    synthesis: '本轮由多头追买与空头回补共同拉升 116%，顶前挂单吸收后持仓回落完成下跌。',
    hypotheses: ['外部现货买盘可能同步参与，仅凭合约无法单独证实。'],
    tags: {
      rise_driver: ['hybrid_buy_squeeze'],
      top_signal: ['distribution_absorption'],
      fall_driver: ['long_liq_cascade'],
      crowd_pattern: 'whale_retail_diverge',
    },
    tag_labels: {
      hybrid_buy_squeeze: '追买 + 逼空混合',
      distribution_absorption: '挂单吸收派发',
      long_liq_cascade: '多头强平冲击',
      whale_retail_diverge: '大户与账户分化',
    },
    ai_hidden: false,
    ai_hidden_notice: null,
    report_md: [
      '# BICO 周期 5 分钟程序报告',
      '',
      '## 逐段走势',
      '| 段 | 时间 | 价格 | 持仓（币） |',
      '|---|---|---|---|',
      '| L1 主升 | 11-30 08:00–12-03 08:00（72.0h） | 0.113→0.244（+116.0%） | +47.0% |',
      '',
      '## 每一段谁在买谁在卖',
      '',
      '**L1 主升** 11-30 08:00–12-03 08:00，0.113→0.244（+116.0%）',
      '- 买方：合约主动净买 +12.50M',
      '- 卖方：高位挂单承接',
    ].join('\n'),
  };

  mock.onGet('/library/cycles/1').reply(200, {
    ...detail,
    venue: 'binance',
    deep_report: programReport,
    deep_report_status: 'passed',
  });
  mock.onGet('/library/cycles/1/archived-report').reply(200, archivedV4);
  mock.onPost('/library/cycles/1/report-feedback').reply(200, {
    cycle_id: 1,
    status: 'pending',
    user_feedback: {
      note: '综合判断漏掉顶前分歧',
      submitted_at: '2026-12-29T10:05:00Z',
      resolved_at: null,
    },
  });

  mountDetail();
  await screen.findByRole('heading', { name: '综合判断' });
  expect(screen.getByText(programReport.synthesis)).toBeTruthy();
  expect(screen.getByText(programReport.hypotheses[0])).toBeTruthy();
  expect(screen.getByText('追买 + 逼空混合')).toBeTruthy();
  expect(screen.getByText('挂单吸收派发')).toBeTruthy();
  expect(screen.getByText('多头强平冲击')).toBeTruthy();
  expect(screen.getByText('大户与账户分化')).toBeTruthy();

  const progTable = screen.getByRole('table', { name: '逐段走势' });
  expect(within(progTable).getByText('L1 主升')).toBeTruthy();
  expect(screen.getByText(/合约主动净买 \+12\.50M/)).toBeTruthy();

  // Toggle archived v4 report on & off
  fireEvent.click(screen.getByRole('button', { name: '查看旧的 AI 报告' }));
  expect(await screen.findByText(archivedV4.one_liner)).toBeTruthy();
  expect(screen.getByText('P1 旧版拉升段')).toBeTruthy();
  // Read-only archived view does not add a second 报告有问题 button
  expect(screen.getAllByRole('button', { name: '报告有问题' })).toHaveLength(1);
  fireEvent.click(screen.getByRole('button', { name: '收起旧的 AI 报告' }));
  expect(screen.queryByText(archivedV4.one_liner)).toBeNull();

  // Submit feedback on program report
  fireEvent.click(screen.getByRole('button', { name: '报告有问题' }));
  fireEvent.change(screen.getByLabelText('报告哪里写错了（可选，最多 300 字）'), {
    target: { value: '综合判断漏掉顶前分歧' },
  });
  fireEvent.click(screen.getByRole('button', { name: '确认提交' }));
  expect(await screen.findByText('已记下，会按你的说明重新生成综合判断')).toBeTruthy();

  // Flagged program report hides synthesis/hypotheses/tags, shows notice + markdown
  cleanup();
  client.clear();
  mock.onGet('/library/cycles/1').reply(200, {
    ...detail,
    venue: 'binance',
    deep_report: {
      ...programReport,
      status: 'flagged',
      feedback_pending: true,
      has_archived_v4: false,
      ai_hidden: true,
      ai_hidden_notice: '综合判断未通过自动核对，已隐藏',
      synthesis: null,
      hypotheses: [],
      tags: { rise_driver: [], top_signal: [], fall_driver: [], crowd_pattern: null },
    },
    deep_report_status: 'flagged',
  });
  mountDetail();
  expect(await screen.findByText('综合判断未通过自动核对，已隐藏')).toBeTruthy();
  expect(screen.queryByRole('heading', { name: '综合判断' })).toBeNull();
  expect(screen.queryByRole('heading', { name: '原因标签' })).toBeNull();
  expect(screen.queryByRole('button', { name: '查看旧的 AI 报告' })).toBeNull();
  expect(screen.getByText('已反馈，等待重新判断')).toBeTruthy();
  expect(screen.getByRole('table', { name: '逐段走势' })).toBeTruthy();
});
