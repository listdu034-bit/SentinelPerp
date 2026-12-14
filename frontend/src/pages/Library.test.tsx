// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { useState } from 'react';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import { afterEach, expect, it, vi } from 'vitest';
import MockAdapter from 'axios-mock-adapter';
import { m2Http } from '../m2';
import { CaseList, DeleteCase, LibraryDetail, LibraryList, LibraryNew, MarkerEditor } from './Library';
import { NarrativeCard, PhaseCompare } from '../signal/caseAnalysis';
import LibraryChart from '../signal/LibraryChart';
import {
  analysisMeta, cstMinute, cumulativeDelta, evidenceText, integerPercent, isHealthyStatus, judgementText, qualityText, emptyPoints, formError, percentSeries, periodDuration, priceAxisFormat, suggestedPoints, utcValue, windowError,
  type CaseAnalysis, type CaseAnalysisView, type CaseDigest, type CaseMetric, type CasePhase, type LibraryCase, type Points, type Preview,
} from '../signal/library';

const fixture = vi.hoisted(() => ({
  width: 1440,
  click: undefined as ((event: { time?: number }) => void) | undefined,
  setMarkers: vi.fn(),
  chartOptions: vi.fn(),
  resize: vi.fn(),
  fitContent: vi.fn(),
  lineSeries: [] as { setData: ReturnType<typeof vi.fn> }[],
  histograms: [] as { setData: ReturnType<typeof vi.fn> }[],
}));
vi.mock('../signal/layout', () => ({
  useContainerWidth: () => ({ width: fixture.width, containerRef: () => {} }),
}));
vi.mock('lightweight-charts', () => ({
  ColorType: { Solid: 'solid' },
  LineStyle: { Solid: 0, Dotted: 1, Dashed: 2 },
  createChart: (host: HTMLElement, options: unknown) => {
    fixture.chartOptions(host, options);
    return {
      addLineSeries: () => {
        const series = { setData: vi.fn(), setMarkers: fixture.setMarkers };
        fixture.lineSeries.push(series);
        return series;
      },
      addHistogramSeries: () => {
        const series = { setData: vi.fn() };
        fixture.histograms.push(series);
        return series;
      },
      priceScale: () => ({ applyOptions: vi.fn() }),
      subscribeClick: (callback: typeof fixture.click) => { fixture.click = callback; },
      timeScale: () => ({ fitContent: fixture.fitContent }),
      resize: fixture.resize,
      remove: vi.fn(),
    };
  },
}));

const start = '2026-11-19T08:00:00Z';
const end = '2026-11-19T09:00:00Z';
const symbol = 'BLUR-USDT-SWAP';
const series = [null, 10, 20, 15].map((close, i) => ({ time: `2026-11-19T08:0${i}:00Z`, close }));
const points = { bottom_at: series[1].time, top_at: series[2].time, end_bottom_at: series[3].time };
const report = { minutes_expected: 60, minutes_present: 4, gap_minutes: 56, non_final: 0, status_counts: {} };
const preview: Preview = {
  ...report, series, oldest_start: start, latest_final: end, suggested_markers: points, missing_markers: [],
};
const item: LibraryCase = {
  ...points, id: 'case-1', symbol, title: 'BLUR 11-19 周期', tags: ['观察'], notes: null,
  window_start: start, window_end: end, context_symbols: [], created_at: end, updated_at: end,
  summary: { ...report, bottom_close: 10, top_close: 20, end_bottom_close: 15, rise_pct: 1, fall_pct: -.25, rise_minutes: 1, fall_minutes: 1 },
};

afterEach(() => {
  cleanup();
  fixture.width = 1440;
  fixture.setMarkers.mockClear();
  fixture.chartOptions.mockClear();
  fixture.resize.mockClear();
  fixture.fitContent.mockClear();
  fixture.lineSeries.length = 0;
  fixture.histograms.length = 0;
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

it.each([0, 1280])('sizes the chart at mount width %i and follows its host on resize', initialWidth => {
  let width = initialWidth;
  vi.spyOn(Element.prototype, 'clientWidth', 'get').mockImplementation(() => width);
  const observe = vi.fn();
  const disconnect = vi.fn();
  let notifyResize: (() => void) | undefined;
  vi.stubGlobal('ResizeObserver', class {
    constructor(callback: () => void) { notifyResize = callback; }
    observe = observe;
    disconnect = disconnect;
  });

  const view = render(<LibraryChart series={{ [symbol]: series }} symbol={symbol} points={points}/>);
  const host = screen.getByLabelText('窗口收盘价');
  expect(fixture.chartOptions).toHaveBeenCalledWith(host, expect.objectContaining({
    autoSize: false, width: initialWidth, height: 310,
  }));
  expect(observe).toHaveBeenCalledWith(host);
  expect(fixture.fitContent).toHaveBeenCalledTimes(initialWidth ? 1 : 0);
  width = 920;
  notifyResize?.();
  expect(fixture.resize).toHaveBeenCalledWith(920, 310, true);
  expect(fixture.fitContent).toHaveBeenCalledTimes(1);
  width = 340;
  notifyResize?.();
  notifyResize?.();
  expect(fixture.resize.mock.calls).toEqual([[920, 310, true], [340, 310, true]]);
  expect(fixture.histograms).toHaveLength(0);
  expect(fixture.lineSeries).toHaveLength(1);
  view.unmount();
  expect(disconnect).toHaveBeenCalledTimes(1);
});

it.each([
  [4320, '3 天'],
  [3600, '2.5 天'],
  [3660, '2.5 天'],
  [1450, '1.0 天'],
  [1080, '18 小时'],
  [90, '1.5 小时'],
] as const)('formats a %i-minute period as %s', (minutes, label) => {
  expect(periodDuration(minutes)).toBe(label);
});

it.each([
  [1000, 2, .01],
  [1, 4, .0001],
  [.25, 4, .0001],
  [.025, 5, .00001],
  [.0000025, 8, 1e-8],
  [0, 4, .0001],
] as const)('uses matching precision and minMove for a window with magnitude %s', (close, precision, minMove) => {
  const rows = [{ time: start, close: null }, { time: end, close }, { time: end, close: close / 10 }];
  expect(priceAxisFormat(rows)).toEqual({ type: 'price', precision, minMove });
});

it('copies suggestions for edits and normalizes close changes while retaining whitespace', () => {
  expect(suggestedPoints(preview)).toEqual(points);
  expect(suggestedPoints(preview)).not.toBe(points);
  expect(suggestedPoints({ ...preview, suggested_markers: { ...points, bottom_at: null }, missing_markers: ['bottom_at'] }).bottom_at).toBeNull();
  expect(percentSeries(series).map(row => row.close)).toEqual([null, 0, 100, 50]);
  expect(percentSeries([{ ...series[0], close: 0 }])[0].close).toBeNull();
});

it('validates exact UTC windows, metadata and marker closes', () => {
  expect(windowError(start, end)).toBe('');
  expect(windowError(start, '2026-11-19T09:00:02Z')).toContain('整分钟');
  expect(windowError(start, series[3].time)).toContain('60 分钟');
  expect(windowError(start, '2026-12-19T08:00:00Z')).toContain('14 天');
  expect(utcValue('2026-11-19T08:03')).toBe(points.end_bottom_at);
  expect(formError(item, points, series, start, end)).toBe('');
  expect(formError({ ...item, title: '' }, points, series, start, end)).toContain('标题');
  expect(formError({ ...item, tags: ['x'.repeat(21)] }, points, series, start, end)).toContain('标签');
  expect(formError(item, { ...points, top_at: points.bottom_at }, series, start, end)).toContain('依次');
  expect(formError(item, { ...points, bottom_at: series[0].time }, series, start, end)).toContain('收盘价');
});

it('sets the armed marker on chart click, then resets to suggestions', () => {
  const data = { [symbol]: series };
  function Editor() {
    const [value, setValue] = useState<Points>(emptyPoints);
    return <MarkerEditor points={value} change={setValue} series={data} symbol={symbol} preview={preview}/>;
  }
  render(<Editor/>);
  const bottom = screen.getByLabelText('起涨底部（UTC）') as HTMLInputElement;
  expect(bottom.value).toBe('');
  fireEvent.click(screen.getByRole('button', { name: '标记起涨底部' }));
  // A native DOM click in the chart calls the library subscription.
  const host = screen.getByLabelText('窗口收盘价');
  host.addEventListener('click', () => fixture.click?.({ time: Date.parse(series[0].time) / 1000 }), { once: true });
  fireEvent.click(host);
  expect(screen.getByRole('alert').textContent).toContain('收盘价');
  host.addEventListener('click', () => fixture.click?.({ time: Date.parse(series[3].time) / 1000 }), { once: true });
  fireEvent.click(host);
  expect(bottom.value).toBe('2026-11-19T08:03');
  expect(fixture.setMarkers.mock.lastCall?.[0][0].text).toBe('底');
  fireEvent.click(screen.getByRole('button', { name: '使用建议点' }));
  expect(bottom.value).toBe('2026-11-19T08:01');
});

it('shows the empty-state explanation and creation link', () => {
  render(<MemoryRouter><CaseList cases={[]}/></MemoryRouter>);
  expect(screen.getByRole('heading', { level: 2, name: '还没有保存的案例' })).toBeTruthy();
  expect(readFileSync(resolve(__dirname, '../signal/library.css'), 'utf8')).toMatch(/\.lib-empty h2 \{ margin:0; font:600 14px\/1\.2 var\(--sg-font\); color:var\(--sg-text\); \}/);
  expect(screen.getByText(/不受 60 天数据保留影响/)).toBeTruthy();
  expect(screen.getByRole('link', { name: '新建案例' }).getAttribute('href')).toBe('/library/cases/new');
});

it('reuses mapped list data while the cases reference remains the same', () => {
  const summary = vi.fn(() => item.summary);
  const cases = [{ ...item, get summary() { return summary(); } }];
  const view = render(<MemoryRouter><CaseList cases={cases}/></MemoryRouter>);
  view.rerender(<MemoryRouter><CaseList cases={cases}/></MemoryRouter>);
  expect(summary).toHaveBeenCalledTimes(1);
  expect(within(screen.getByRole('table')).getByRole('link', { name: 'BLUR-USDT-SWAP' }).getAttribute('href')).toBe('/library/cases/case-1');
});

it('renders case cards instead of a table at a 390 px content width', () => {
  fixture.width = 390;
  render(<MemoryRouter><CaseList cases={[item]}/></MemoryRouter>);
  expect(screen.queryByRole('table')).toBeNull();
  expect(within(screen.getByRole('article')).getByRole('link', { name: 'BLUR-USDT-SWAP' })).toBeTruthy();
});

it('names the case and requires explicit deletion confirmation', () => {
  const remove = vi.fn();
  render(<DeleteCase title={item.title} busy={false} remove={remove}/>);
  const trigger = screen.getByRole('button', { name: '删除' });
  fireEvent.click(trigger);
  const dialog = screen.getByRole('dialog', { name: '删除案例' });
  expect(dialog.textContent).toContain(item.title);
  fireEvent.click(within(dialog).getByRole('button', { name: '取消' }));
  expect(remove).not.toHaveBeenCalled();
  fireEvent.click(trigger);
  fireEvent.click(within(screen.getByRole('dialog')).getByRole('button', { name: '确认删除' }));
  expect(remove).toHaveBeenCalledTimes(1);
});

it.each([null,'INCOMPLETE_DAY','NOT_COLLECTED'])('does not mark CVD %s as a library gap',state=>{
  expect(isHealthyStatus('cvd_status',state)).toBe(true);
  expect(isHealthyStatus('book_status',null)).toBe(false);
  const counts={cvd_status:{[state??'NULL']:1},book_status:{MISSING:1}};
  expect(qualityText({...report,gap_minutes:1,minutes_expected:1,minutes_present:1,status_counts:counts})).toBe('盘口缺失 1 分钟');
});

it('reads start from the query and sends mover_event_id when the case is saved', async () => {
  const mock = new MockAdapter(m2Http);
  const start = '2026-11-21T00:00:00Z';
  const end = '2026-11-21T01:00:00Z';
  const symbol = 'SOL-USDT-SWAP';
  const series = [0, 1, 2].map(i => ({ time: new Date(Date.parse(start) + i * 60_000).toISOString(), close: 10 + i }));
  const points = { bottom_at: series[0].time, top_at: series[1].time, end_bottom_at: series[2].time };
  const report = { minutes_expected: 60, minutes_present: 3, gap_minutes: 57, non_final: 0, status_counts: {} };
  mock.onGet('/library/preview').reply(200, {
    ...report, series, oldest_start: start, latest_final: series[2].time, suggested_markers: points, missing_markers: [],
  });
  mock.onPost('/library/cases').reply(200, {
    id: 'case-9', symbol, title: 'SOL 周期', tags: [], notes: null, ...points,
    window_start: start, window_end: end, context_symbols: [], created_at: end, updated_at: end,
    summary: { ...report, bottom_close: 10, top_close: 11, end_bottom_close: 12, rise_pct: 0.1, fall_pct: -0.1, rise_minutes: 1, fall_minutes: 1 },
  });
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  try {
    render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[`/library/cases/new?symbol=${symbol}&start=${encodeURIComponent(start)}&end=${encodeURIComponent(end)}&mover=7`]}><LibraryNew /></MemoryRouter></QueryClientProvider>);
    expect((screen.getByLabelText('开始（UTC）') as HTMLInputElement).value).toBe('2026-11-21T00:00');
    await waitFor(() => expect((screen.getByRole('button', { name: '保存到特征库' }) as HTMLButtonElement).disabled).toBe(false));
    fireEvent.click(screen.getByRole('button', { name: '保存到特征库' }));
    await waitFor(() => expect(mock.history.post.length).toBe(1));
    const raw = mock.history.post[0].data;
    const body = typeof raw === 'string' ? JSON.parse(raw) as { mover_event_id: number; window_start: string; window_end: string } : raw;
    expect(body.mover_event_id).toBe(7);
    expect(body.window_start).toBe(start);
    expect(body.window_end).toBe(end);
  } finally {
    client.clear();
    mock.restore();
  }
});

function metric(id: string, label: string, display: string | null): CaseMetric {
  return { id, label, value: display === null ? null : 1, display, ...(display === null ? { reason: '没有可用数据' } : {}) };
}
function phase(name: string, price: string, oi: string): CasePhase {
  return {
    start: '2026-11-28T14:00:00Z', end: '2026-11-29T14:00:00Z', hours: 24,
    metrics: [
      metric(`${name}.price`, '价格', price),
      metric(`${name}.oi`, '持仓量 (USD)', oi),
      metric(`${name}.funding_avg`, '资金费均值', '0.0011%'),
      metric(`${name}.funding_max`, '资金费最高', '0.0050%'),
      metric(`${name}.delta`, '主动买卖差合计', '-$0.01M'),
      metric(`${name}.vol_per_hour`, '每小时成交额', '$0.08M'),
      metric(`${name}.vol_ratio`, '相对起涨前成交', name === 'pre' ? null : '×1.8'),
      metric(`${name}.basis_avg`, '基差均值', '-5.80 bps'),
      metric(`${name}.obi_avg`, '盘口失衡 10bps', '+0.010'),
      metric(`${name}.liq_long`, '爆仓多', '$4.0K'),
      metric(`${name}.liq_short`, '爆仓空', '$0.00'),
      metric(`${name}.ls_end`, '散户多空比期末', '1.21'),
      metric(`${name}.top_ls_end`, '大户多空比期末', '1.40'),
    ],
  };
}
const sampleDigest: CaseDigest = {
  symbol, fingerprint: 'a'.repeat(64), tags_version: 'case-tags-v1',
  tags: [{ tag: '持仓随涨大增', rule: '上涨期持仓量增加至少 30%', metrics: ['rise.oi'] }],
  phases: { pre: phase('pre', '-5.60%', '-5.80%'), rise: phase('rise', '+28.80%', '+78.50%'), fall: phase('fall', '-28.80%', '-37.10%') },
  context: { btc: { symbol: 'BTC-USDT-SWAP', phases: {
    pre: { metrics: [metric('btc.pre.price', '价格', '-1.40%'), metric('btc.pre.oi', '持仓量 (USD)', '+0.90%')] },
    rise: { metrics: [metric('btc.rise.price', '价格', '-6.10%'), metric('btc.rise.oi', '持仓量 (USD)', '+8.70%')] },
    fall: { metrics: [metric('btc.fall.price', '价格', '-22.20%'), metric('btc.fall.oi', '持仓量 (USD)', '-29.10%')] },
  } } },
  hourly: [{ hour: '2026-11-28T14:00:00Z', close: 1, oi_usd: 2, funding_avg: 0.0001, delta_usd: 3, volume_usd: 4, liq_long: 0, liq_short: 0, context: { btc: 1 } }],
};
function withDisplays(displays: Record<string, string>): CaseDigest {
  return {
    ...sampleDigest,
    phases: Object.fromEntries(Object.entries(sampleDigest.phases).map(([name, row]) => [name, {
      ...row,
      metrics: row.metrics?.map(item => displays[item.id] === undefined ? item : { ...item, display: displays[item.id] }),
    }])),
  };
}
const narrative = {
  summary: 'BTC 同期下跌，ALLO 独立上涨。', driver: 'leverage', driver_evidence: ['rise.oi'],
  phases: { pre: '起涨前没有提前建仓。', rise: '新开仓是主要动力。', fall: '多头集中离场。' },
  signals: [{ text: '上涨启动后持仓量才增加。', evidence: ['pre.oi', 'rise.oi', 'btc.rise.price'] }],
  data_gaps: ['持仓量过期 3 分钟'],
};
function completedView(overrides: Partial<CaseAnalysis> = {}): CaseAnalysisView {
  return {
    fingerprint: sampleDigest.fingerprint, configured: true,
    analysis: {
      id: 'row-1', status: 'completed', error_kind: null, error: null, model: 'deepseek-v4-pro', prompt_version: 'case-v1',
      created_at: '2026-12-05T15:12:00Z', duration_ms: 9000, driver: 'leverage', result: narrative, stale: false, ...overrides,
    },
  };
}
function renderCase(view: CaseAnalysisView = completedView(), caseItem: LibraryCase = item) {
  const mock = new MockAdapter(m2Http);
  mock.onGet(/library\/cases\/case-1/).reply(config => {
    const url = config.url ?? '';
    if (url.endsWith('/digest')) return [200, sampleDigest];
    if (url.endsWith('/series')) return [200, { [symbol]: series }];
    if (url.endsWith('/analysis')) return [200, view];
    return [200, caseItem];
  });
  mock.onPost('/library/cases/case-1/analysis').reply(202, { status: 'pending' });
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const rendered = render(<QueryClientProvider client={client}><MemoryRouter initialEntries={['/library/cases/case-1']}><Routes><Route path="/library/cases/:id" element={<LibraryDetail/>}/></Routes></MemoryRouter></QueryClientProvider>);
  return { mock, client, ...rendered };
}

it('keeps a running delta through gaps and names each judgement', () => {
  expect(cumulativeDelta([1, null, -0.5, null])).toEqual([1, 1, 0.5, 0.5]);
  expect(cumulativeDelta([null, null])).toEqual([null, null]);
  expect(judgementText({})).toBe('—');
  expect(judgementText({ analysis_status: 'pending' })).toBe('生成中…');
  expect(judgementText({ analysis_status: 'running' })).toBe('生成中…');
  expect(judgementText({ analysis_status: 'failed' })).toBe('失败');
  expect(judgementText({ analysis_status: 'stale', driver: 'leverage' })).toBe('已过期');
  expect(judgementText({ analysis_status: 'completed', driver: 'short_squeeze' })).toBe('空头挤压');
  expect(judgementText({ analysis_status: 'completed', driver: 'taker_buying' })).toBe('主动买盘推动');
  expect(judgementText({ analysis_status: 'completed', driver: 'market_beta' })).toBe('跟随大盘');
  expect(judgementText({ analysis_status: 'completed', driver: 'unclear' })).toBe('无法判断');
  expect(judgementText({ analysis_status: 'none' })).toBe('—');
  expect(judgementText({ analysis_status: 'unknown', driver: 'leverage' })).toBe('—');
  expect(judgementText({ analysis_status: 'queued' })).toBe('排队中');
  expect(integerPercent(1.74)).toBe('+174%');
  expect(integerPercent(-0.69)).toBe('−69%');
  expect(integerPercent(null)).toBe('—');
  expect(cstMinute('2026-11-29T23:07:00Z')).toBe('11-30 07:07');
  expect(cstMinute(null)).toBe('—');
  expect(analysisMeta({ model: 'deepseek-v4-pro', prompt_version: 'case-v1', created_at: '2026-12-05T15:12:00Z', duration_ms: 9000 })).toBe('deepseek-v4-pro · 提示词 case-v1 · 生成于 12-05 15:12 · 用时 9 秒');
  expect(analysisMeta({ model: 'deepseek-v4-pro', prompt_version: 'case-v1', created_at: '2026-12-05T15:12:00Z', duration_ms: 9000 }, true)).toBe('deepseek-v4-pro · case-v1 · 12-05 15:12');
  expect(evidenceText(sampleDigest, 'btc.rise.price')).toBe('上涨 · BTC -6.10%');
  expect(evidenceText(sampleDigest, 'rise.oi')).toBe('上涨 · 持仓量 +78.50%');
});

it('draws phase shading and the three strips only when hourly rows are passed', () => {
  const hourly = [
    { hour: series[0].time, close: 10, oi_usd: 100, funding_avg: 0.0001, delta_usd: 5, volume_usd: 10, liq_long: 0, liq_short: 0, context: {} },
    { hour: series[1].time, close: 11, oi_usd: null, funding_avg: null, delta_usd: null, volume_usd: null, liq_long: null, liq_short: null, context: {} },
    { hour: series[2].time, close: 12, oi_usd: 80, funding_avg: null, delta_usd: -2, volume_usd: 4, liq_long: null, liq_short: null, context: {} },
  ];
  render(<LibraryChart series={{ [symbol]: series }} symbol={symbol} points={points} relative hourly={hourly} phases={{
    pre: { start: series[0].time, end: series[1].time },
    rise: { start: series[1].time, end: series[2].time },
    fall: { start: series[2].time, end: series[3].time },
  }}/>);
  const host = screen.getByLabelText('窗口收盘价变化与阶段指标');
  expect(host.className).toContain('strips');
  expect(fixture.chartOptions).toHaveBeenCalledTimes(4);
  expect(fixture.chartOptions).toHaveBeenCalledWith(host, expect.objectContaining({
    height: 236,
    layout: expect.objectContaining({ background: expect.objectContaining({ color: 'transparent' }) }),
  }));
  const panes = fixture.chartOptions.mock.calls.map(call => call[1] as { height: number; timeScale?: { visible?: boolean } });
  expect(panes.map(pane => pane.height)).toEqual([236, 74, 74, 100]);
  expect(panes.map(pane => pane.timeScale?.visible)).toEqual([false, false, false, true]);
  expect(fixture.lineSeries).toHaveLength(4);
  expect(fixture.histograms).toHaveLength(1);
  const legend = screen.getByLabelText('合约图例');
  expect(legend.textContent).toContain(symbol);
  expect(legend.textContent).not.toContain('持仓量');
  expect(legend.textContent).not.toContain('资金费');
  expect(legend.textContent).not.toContain('累计主动买卖差');
  expect(screen.getByText('持仓量 (USD)').className).toContain('lib-pane-label');
  expect(screen.getByText('资金费').className).toContain('lib-pane-label');
  expect(screen.getByText('累计主动买卖差').className).toContain('lib-pane-label');
  const pane = host.parentElement;
  expect(pane?.querySelector('[data-phase="pre"]')?.getAttribute('data-start')).toBe(series[0].time);
  expect(pane?.querySelector('[data-phase="pre"]')?.getAttribute('data-end')).toBe(series[1].time);
  expect(pane?.querySelector('[data-phase="rise"]')?.getAttribute('data-end')).toBe(series[2].time);
  expect(pane?.querySelector('[data-phase="fall"]')?.getAttribute('data-end')).toBe(series[3].time);
  expect([...pane!.querySelectorAll('[data-phase]')].some(node => node.getAttribute('data-start') === series[3].time)).toBe(false);
  expect(pane?.querySelectorAll('[data-divider]')).toHaveLength(3);
  expect(document.querySelectorAll('[data-phase="rise"]')).toHaveLength(4);
  const css = readFileSync(resolve(__dirname, '../signal/library.css'), 'utf8');
  expect(css).toMatch(/\.lib-band-pre\s*\{[^}]*var\(--sg-text-3\) 8%/);
  expect(css).toMatch(/\.lib-band-rise\s*\{[^}]*var\(--sg-up\) 8%/);
  expect(css).toMatch(/\.lib-band-fall\s*\{[^}]*var\(--sg-down\) 8%/);
  expect(css).toMatch(/\.lib-divider\s*\{[^}]*dashed var\(--sg-line-2\)/);
  const delta = fixture.lineSeries[3].setData.mock.calls[0][0] as { time: number; value?: number }[];
  const valueAt = (time: string) => delta.find(point => point.time === Date.parse(time) / 1000)?.value;
  expect(delta).toHaveLength(series.length);
  expect([series[0].time, series[1].time, series[2].time].map(valueAt)).toEqual([5, 5, 3]);
  expect(valueAt(series[3].time)).toBeUndefined();
});

it('shows phase metrics, the BTC line and the rule that fired', () => {
  const view = render(<PhaseCompare digest={sampleDigest} phone={false}/>);
  const table = screen.getByRole('table', { name: '阶段对比' });
  expect(within(table).getByRole('rowheader', { name: '大户多空比（人数） 期末' })).toBeTruthy();
  expect(table.textContent).toContain('+28.80%');
  expect(table.textContent).toContain('BTC -6.10%');
  const volume = within(table).getByRole('row', { name: /每小时成交额/ });
  expect(within(volume).getAllByRole('cell').map(cell => cell.textContent)).toEqual(['$0.08M', '$0.08M · ×1.8', '$0.08M · ×1.8']);
  const tag = screen.getByText('持仓随涨大增');
  expect(tag.className).toContain('lib-chip');
  expect(tag.className).not.toContain('sg-tag');
  expect(tag.getAttribute('title')).toContain('上涨期持仓量增加至少 30%');
  expect(tag.getAttribute('title')).toContain('持仓量 +78.50%');
  expect(within(table).getByText('+28.80%').className).toContain('lib-up');
  expect(within(table).getByText('-5.60%').className).toContain('lib-down');
  expect(within(table).getByText('-28.80%').className).toContain('lib-down');
  expect(within(table).getByText('+78.50%').className).toContain('lib-up');
  expect(within(table).getByText('-5.80%').className).toContain('lib-down');
  expect(within(table).getByText('-37.10%').className).toContain('lib-down');
  const btc = within(table).getByText('BTC -6.10%');
  expect(btc.className).toContain('lib-btc');
  expect(btc.className).not.toContain('lib-down');
  expect(btc.className).not.toContain('lib-up');
  for (const node of within(table).getAllByText('0.0011%')) {
    expect(node.className).not.toContain('lib-down');
    expect(node.className).not.toContain('lib-up');
  }
  for (const node of within(table).getAllByText('-$0.01M')) expect(node.className).not.toContain('lib-down');
  for (const node of within(table).getAllByText('-5.80 bps')) expect(node.className).not.toContain('lib-down');
  const css = readFileSync(resolve(__dirname, '../signal/library.css'), 'utf8');
  expect(css).toMatch(/\.lib-chip\s*\{[^}]*padding:4px 9px[^}]*border-radius:999px[^}]*var\(--sg-raised\)[^}]*font:500 12px/);
  expect(css).toMatch(/\.lib-chip::before\s*\{[^}]*width:6px[^}]*var\(--sg-accent\)/);
  expect(css).toMatch(/\.lib-chip-warn::before\s*\{[^}]*var\(--sg-warn\)/);
  expect(css).toMatch(/\.lib-up\s*\{[^}]*var\(--sg-up\)/);
  expect(css).toMatch(/\.lib-down\s*\{[^}]*var\(--sg-down\)/);
  view.rerender(<PhaseCompare digest={withDisplays({
    'pre.price': '−5.60%',
    'pre.funding_avg': '−0.0100%',
    'rise.funding_avg': '-0.0200%',
    'fall.funding_avg': '－0.0300%',
  })} phone={false}/>);
  const signedTable = within(screen.getByRole('table', { name: '阶段对比' }));
  expect(signedTable.getByText('−5.60%').className).toContain('lib-down');
  expect(signedTable.getByText('−0.0100%').className).toContain('lib-down');
  expect(signedTable.getByText('-0.0200%').className).toContain('lib-down');
  expect(signedTable.getByText('－0.0300%').className).toContain('lib-down');
  for (const node of signedTable.getAllByText('0.0050%')) expect(node.className).not.toContain('lib-down');
});

it('turns the phase table into five-row cards on a phone', () => {
  render(<PhaseCompare digest={sampleDigest} phone/>);
  expect(screen.queryByRole('table')).toBeNull();
  expect(screen.queryByText('基差 均值')).toBeNull();
  expect(screen.queryByText('大户多空比（人数） 期末')).toBeNull();
  const rise = screen.getByRole('article', { name: '上涨' });
  expect(rise.textContent).toContain('+28.80%');
  expect(rise.textContent).toContain('BTC -6.10%');
  expect(rise.textContent).toContain('爆仓 多 / 空');
  expect(rise.textContent).not.toContain('每小时成交额');
  expect(screen.getAllByRole('article')).toHaveLength(3);
});

it('renders the narrative, a failure, a stale result and an unconfigured AI', () => {
  const regenerate = vi.fn();
  const retry = vi.fn();
  const props = { digest: sampleDigest, phone: false, busy: false, regenerate, retry };
  const { rerender } = render(<NarrativeCard view={completedView()} {...props}/>);
  expect(screen.getByText('deepseek-v4-pro · 提示词 case-v1 · 生成于 12-05 15:12 · 用时 9 秒')).toBeTruthy();
  expect(screen.getByText(narrative.summary).className).toContain('lib-lead');
  const riseCard = screen.getByText('新开仓是主要动力。').closest('.lib-story-card');
  expect(riseCard?.querySelector('h4')?.className).toContain('lib-story-rise');
  expect(riseCard?.querySelector('h4')?.textContent).toBe('上涨');
  expect(screen.getByText('起涨前没有提前建仓。').closest('.lib-story-card')?.querySelector('h4')?.className).toContain('lib-story-pre');
  expect(screen.getByText('多头集中离场。').closest('.lib-story-card')?.querySelector('h4')?.className).toContain('lib-story-fall');
  expect(riseCard?.parentElement?.className).toBe('lib-story');
  expect(screen.queryAllByRole('article')).toHaveLength(0);
  const css = readFileSync(resolve(__dirname, '../signal/library.css'), 'utf8');
  expect(css).toMatch(/\.lib-lead\s*\{[^}]*max-width:1080px[^}]*font:500 15px\/1\.65/);
  expect(css).toMatch(/\.lib-story\s*\{[^}]*display:flex[^}]*gap:12px/);
  expect(css).toMatch(/\.lib-story-card\s*\{[^}]*var\(--sg-raised\)/);
  expect(css).toMatch(/\.lib-story-card\s*\{[^}]*var\(--sg-line\)/);
  expect(css).toMatch(/\.lib-story-pre\s*\{[^}]*var\(--sg-text-2\)/);
  expect(css).toMatch(/\.lib-story-rise\s*\{[^}]*var\(--sg-up\)/);
  expect(css).toMatch(/\.lib-story-fall\s*\{[^}]*var\(--sg-down\)/);
  expect(screen.getByText('杠杆推动').className).toContain('lib-chip-warn');
  const evidence = screen.getByText('上涨 · BTC -6.10%');
  expect(evidence.className).toContain('sg-tag');
  expect(evidence.className).not.toContain('lib-chip');
  expect(screen.getByText('事后回看：这里只说明这一次发生了什么，单个案例不代表规律。')).toBeTruthy();
  fireEvent.click(screen.getByRole('button', { name: '重新生成' }));
  rerender(<NarrativeCard view={completedView()} {...props} phone/>);
  expect(screen.getByText('事后回看：单个案例不代表规律。')).toBeTruthy();
  expect(screen.getByText('新开仓是主要动力。').closest('.lib-story')?.className).toContain('lib-story-stack');
  expect(screen.queryAllByRole('article')).toHaveLength(0);
  rerender(<NarrativeCard view={completedView({ status: 'running', result: null, driver: null })} {...props}/>);
  expect(screen.getByRole('status').textContent).toContain('阶段对比和规则标签不用等 AI');
  expect(screen.queryByRole('button')).toBeNull();
  rerender(<NarrativeCard view={completedView({ status: 'failed', result: null, driver: null, error: '模型返回的结构不符合要求。', error_kind: 'schema' })} {...props}/>);
  expect(screen.getByRole('alert').textContent).toBe('模型返回的结构不符合要求。');
  fireEvent.click(screen.getByRole('button', { name: '重试' }));
  expect(retry).toHaveBeenCalledTimes(1);
  rerender(<NarrativeCard view={completedView({ status: 'failed', result: null, driver: null, error: 'AI 账户余额不足，请充值后重试。', error_kind: 'provider_error' })} {...props}/>);
  expect(screen.getByRole('alert').textContent).toBe('AI 账户余额不足，请充值后重试。');
  rerender(<NarrativeCard view={completedView({ stale: true })} {...props}/>);
  expect(screen.getByRole('status').textContent).toContain('已过期');
  expect(screen.getByText(narrative.summary)).toBeTruthy();
  rerender(<NarrativeCard view={{ fingerprint: sampleDigest.fingerprint, configured: false, analysis: null }} {...props}/>);
  expect(screen.getByText('没有配置 AI 时只显示阶段对比和规则标签，不影响保存案例。')).toBeTruthy();
  expect(screen.queryByRole('button')).toBeNull();
  rerender(<NarrativeCard view={{ fingerprint: sampleDigest.fingerprint, configured: true, analysis: null }} {...props}/>);
  expect(screen.getByText('还没有周期解读。')).toBeTruthy();
  fireEvent.click(screen.getByRole('button', { name: '重新生成' }));
  expect(regenerate).toHaveBeenCalledTimes(2);
});

it('shows the judgement, integer moves, and rule tags on a kept case', () => {
  render(<MemoryRouter><CaseList cases={[{ ...item, analysis_status: 'completed', driver: 'leverage', rule_tags: ['持仓随涨大增', '独立于大盘', '回落放量'] }]}/></MemoryRouter>);
  const table = screen.getByRole('table', { name: '案例' });
  for (const label of ['合约', '来源', '起涨前最低点', '顶点', '结束', '涨幅', '回落', '回到起点', 'AI 判断', '查看']) {
    expect(within(table).getByRole('columnheader', { name: label })).toBeTruthy();
  }
  expect(within(table).queryByRole('columnheader', { name: '规则标签' })).toBeNull();
  expect(within(table).queryByRole('columnheader', { name: '标签' })).toBeNull();
  expect(within(table).getByText('杠杆推动').className).toContain('lib-chip-warn');
  expect(within(table).getByText('持仓随涨大增').className).toContain('lib-chip');
  expect(within(table).getByText('+1')).toBeTruthy();
  expect(within(table).queryByText('观察')).toBeNull();
  expect(table.textContent).not.toContain('回落放量');
  expect(within(table).getByText('手动')).toBeTruthy();
  expect(within(table).getByText('已保留')).toBeTruthy();
  expect(within(table).getByText('11-19 16:01').className).toContain('lib-when');
  expect(within(table).getByText('+100%').className).toContain('lib-num');
  expect(within(table).getByText('−25%').className).toContain('lib-down');
  expect(within(table).getByText('BLUR 11-19 周期').className).toContain('lib-case-title');
  expect(screen.getByText('时间为北京时间（UTC+8）')).toBeTruthy();
  const css = readFileSync(resolve(__dirname, '../signal/library.css'), 'utf8');
  expect(css).toMatch(/\.lib-num\s*\{[^}]*white-space:nowrap/);
  expect(css).toMatch(/\.lib-segment button\[aria-checked="true"\]\s*\{[^}]*var\(--sg-text\)[^}]*var\(--sg-bg\)/);
  expect(css).toMatch(/\.lib-source-mover\s*\{[^}]*#7AA2FF/);
  expect(css).toMatch(/\.lib-queued\s*\{[^}]*var\(--sg-mono\)/);
  expect(css).not.toMatch(/\.lib-row-link::after/);
});

it('shows the judgement on a phone card', () => {
  fixture.width = 390;
  render(<MemoryRouter><CaseList cases={[{ ...item, analysis_status: 'running', rule_tags: ['回落放量'] }]}/></MemoryRouter>);
  const card = screen.getByRole('article');
  expect(screen.queryByRole('table')).toBeNull();
  expect(within(card).getByText('生成中…').className).not.toContain('lib-chip');
  expect(within(card).getByText('回落放量').className).toContain('lib-chip');
  expect(within(card).queryByText('观察')).toBeNull();
  expect(within(card).getByText('BLUR 11-19 周期').className).toContain('lib-case-title');
  const css = readFileSync(resolve(__dirname, '../signal/library.css'), 'utf8');
  expect(css).toMatch(/\.lib-narrow \.lib-review \.sg-button\s*\{[^}]*min-height:44px/);
  expect(css).toMatch(/\.lib-narrow \.lib-segment\s*\{[^}]*grid-template-columns:repeat\(3,minmax\(0,1fr\)\)/);
  expect(css).not.toMatch(/\.lib-narrow \.lib-filter-row\s*\{[^}]*overflow-x:\s*auto/);
  expect(css).toMatch(/\.lib-case-card \.lib-source\s*\{[^}]*justify-self:start[^}]*width:fit-content/);
  expect(css).toMatch(/\.lib-case-title\s*\{[^}]*11\.5px/);
});

it('hides cases the source filter excludes', () => {
  render(<MemoryRouter initialEntries={['/library/cases?source=mover']}><CaseList cases={[item]}/></MemoryRouter>);
  expect(screen.getByText('没有符合筛选的案例')).toBeTruthy();
  expect(screen.queryByRole('heading', { name: '还没有保存的案例' })).toBeNull();
  expect(screen.getByRole('radio', { name: '异动自动 0' }).getAttribute('aria-checked')).toBe('true');
  expect(screen.getByRole('radio', { name: '全部 1' }).getAttribute('aria-checked')).toBe('false');
  expect(screen.getByRole('radio', { name: '全部' }).getAttribute('aria-checked')).toBe('true');
});

it('filters mover cases from the URL and confirms keeping or deleting one', async () => {
  const mock = new MockAdapter(m2Http);
  const mover: LibraryCase = {
    ...item, id: 'case-m', symbol: 'RIVER-USDT-SWAP', title: 'RIVER 11-30', source: 'mover', review: 'pending',
    analysis_status: 'queued', rule_tags: ['回落放量'], mover_event_id: 9, back_at: end,
    summary: { ...item.summary, rise_pct: 1.74, fall_pct: -0.69 },
  };
  mock.onGet('/library/cases').reply(200, { cases: [mover, item], skipped_no_fall: 2 });
  mock.onGet('/library/consensus').reply(200, { run: null, running: false, base: null, conditions: [], new_cases_since_run: 0, failure: null });
  mock.onPatch('/library/cases/case-m').reply(200, { ...mover, review: 'kept' });
  mock.onDelete('/library/cases/case-m').reply(204);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  function Search() {
    const location = useLocation();
    return <div data-testid="search">{location.search}</div>;
  }
  try {
    render(<QueryClientProvider client={client}><MemoryRouter initialEntries={['/library/cases?source=mover&review=pending']}><Routes><Route path="/library/cases" element={<><LibraryList/><Search/></>}/></Routes></MemoryRouter></QueryClientProvider>);
    const table = await screen.findByRole('table', { name: '案例' });
    expect(within(table).getByText('RIVER')).toBeTruthy();
    expect(within(table).queryByText('BLUR')).toBeNull();
    expect(within(table).getByText('排队中').className).toContain('lib-queued');
    expect(within(table).getByText('回落放量').className).toContain('lib-chip');
    expect(within(table).getByText('✓').className).toContain('lib-up');
    expect(within(table).getByText('+174%')).toBeTruthy();
    expect(within(table).getByText('−69%')).toBeTruthy();
    expect(within(table).queryByText('观察')).toBeNull();
    expect(screen.getByText(/2 个异动从顶点回落不到 20%，行情没走完，不自动存/)).toBeTruthy();
    expect(screen.getByText(/时间为北京时间（UTC\+8）/)).toBeTruthy();
    expect(screen.getByRole('radio', { name: '异动自动 1' }).getAttribute('aria-checked')).toBe('true');
    expect(screen.getByRole('radio', { name: '待查看 1' }).getAttribute('aria-checked')).toBe('true');
    fireEvent.click(screen.getByRole('radio', { name: '手动 1' }));
    expect(screen.getByTestId('search').textContent).toContain('source=manual');
    expect(screen.getByTestId('search').textContent).toContain('review=pending');
    expect(screen.queryByRole('table')).toBeNull();
    expect(screen.getByText('没有符合筛选的案例')).toBeTruthy();
    fireEvent.click(screen.getByRole('radio', { name: '全部' }));
    expect(screen.getByTestId('search').textContent).not.toContain('review=');
    fireEvent.click(screen.getByRole('radio', { name: '全部 2' }));
    expect(screen.getByTestId('search').textContent).toBe('');
    const riverRow = () => within(screen.getByRole('table', { name: '案例' })).getByText('RIVER').closest('tr') as HTMLElement;
    const manualTitle = within(screen.getByRole('table', { name: '案例' })).getByText('BLUR 11-19 周期');
    expect(manualTitle.className).toContain('lib-case-title');
    expect(manualTitle.closest('tr')?.querySelector('.lib-tags')).toBeNull();
    expect(within(riverRow()).queryByText('RIVER 11-30')).toBeNull();
    fireEvent.click(within(riverRow()).getByRole('button', { name: '保留' }));
    await waitFor(() => expect(mock.history.patch.length).toBe(1));
    const raw = mock.history.patch[0].data;
    expect(typeof raw === 'string' ? JSON.parse(raw) : raw).toEqual({ review: 'kept' });
    expect(mock.history.patch[0].url).toContain('/library/cases/case-m');
    fireEvent.click(within(riverRow()).getByRole('button', { name: '删除' }));
    const dialog = screen.getByRole('dialog', { name: '删除案例' });
    expect(dialog.textContent).toContain('RIVER 11-30');
    fireEvent.click(within(dialog).getByRole('button', { name: '取消' }));
    expect(mock.history.delete).toHaveLength(0);
    fireEvent.click(within(riverRow()).getByRole('button', { name: '删除' }));
    fireEvent.click(within(screen.getByRole('dialog')).getByRole('button', { name: '确认删除' }));
    await waitFor(() => expect(mock.history.delete.length).toBe(1));
    expect(mock.history.delete[0].url).toContain('/library/cases/case-m');
  } finally {
    client.clear();
    mock.restore();
  }
});

it('shows a list keep error and disables both review buttons while one is pending', async () => {
  const mock = new MockAdapter(m2Http);
  const mover: LibraryCase = {
    ...item, id: 'case-m', symbol: 'RIVER-USDT-SWAP', title: 'RIVER 11-30', source: 'mover', review: 'pending',
  };
  let finish!: (value: [number, unknown]) => void;
  mock.onGet('/library/cases').reply(200, { cases: [mover], skipped_no_fall: 0 });
  mock.onGet('/library/consensus').reply(200, { run: null, running: false, base: null, conditions: [], new_cases_since_run: 0, failure: null });
  mock.onPatch('/library/cases/case-m').reply(() => new Promise(resolve => { finish = resolve; }));
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  try {
    render(<QueryClientProvider client={client}><MemoryRouter><LibraryList/></MemoryRouter></QueryClientProvider>);
    const keep = await screen.findByRole('button', { name: '保留' }) as HTMLButtonElement;
    const remove = screen.getByRole('button', { name: '删除' }) as HTMLButtonElement;
    fireEvent.click(keep);
    await waitFor(() => expect(keep.disabled).toBe(true));
    expect(remove.disabled).toBe(true);
    await act(async () => { finish([500, { error: { message: '未能保留' } }]); });
    const row = screen.getByText('RIVER').closest('tr') as HTMLElement;
    expect((await within(row).findByRole('alert')).textContent).toBe('未能保留');
    expect(keep.disabled).toBe(false);
    expect(remove.disabled).toBe(false);
  } finally {
    client.clear();
    mock.restore();
  }
});

it('shows a failed analysis reason and retries without force', async () => {
  const reason = 'AI 账户余额不足，请充值后重试。';
  const { mock, client } = renderCase(completedView({
    status: 'failed', result: null, driver: null, error: reason, error_kind: 'provider_error',
  }));
  try {
    expect(await screen.findByText(reason)).toBeTruthy();
    expect(screen.getByText(/提示词 case-v1/)).toBeTruthy();
    fireEvent.click(screen.getByRole('button', { name: '重试' }));
    await waitFor(() => expect(mock.history.post).toHaveLength(1));
    expect(mock.history.post[0].url).toContain('/analysis');
    expect(mock.history.post[0].params?.force).toBeUndefined();
  } finally {
    client.clear();
    mock.restore();
  }
});

it('loads the phase table and asks to regenerate the narrative', async () => {
  const { mock, client } = renderCase();
  try {
    await waitFor(() => expect(screen.getByRole('table', { name: '阶段对比' })).toBeTruthy());
    expect(screen.queryByText('来源：异动自动')).toBeNull();
    expect(screen.queryByRole('button', { name: '保留' })).toBeNull();
    expect(screen.getByRole('table', { name: '阶段对比' }).textContent).toContain('+28.80%');
    expect(screen.getByLabelText('窗口收盘价变化与阶段指标').className).toContain('strips');
    expect(screen.getByText('逐小时 · UTC · 阶段由三个标记划分')).toBeTruthy();
    fireEvent.click(screen.getByRole('button', { name: '重新生成' }));
    await waitFor(() => expect(mock.history.post.length).toBe(1));
    expect(mock.history.post[0].url).toContain('/analysis');
    expect(mock.history.post[0].params).toEqual({ force: true });
  } finally {
    client.clear();
    mock.restore();
  }
});

it('links a pending automatic case to its mover and keeps it', async () => {
  const mover: LibraryCase = { ...item, source: 'mover', review: 'pending', mover_event_id: 42, back_at: end };
  const { mock, client } = renderCase(completedView(), mover);
  mock.onPatch('/library/cases/case-1').reply(200, { ...mover, review: 'kept' });
  try {
    expect(await screen.findByText('来源：异动自动')).toBeTruthy();
    expect(screen.getByRole('link', { name: '查看异动' }).getAttribute('href')).toBe('/movers?event=42&days=60');
    fireEvent.click(screen.getByRole('button', { name: '保留' }));
    await waitFor(() => expect(mock.history.patch.length).toBe(1));
    const raw = mock.history.patch[0].data;
    expect(typeof raw === 'string' ? JSON.parse(raw) : raw).toEqual({ review: 'kept' });
    await waitFor(() => expect(screen.queryByRole('button', { name: '保留' })).toBeNull());
  } finally {
    client.clear();
    mock.restore();
  }
});

it('stacks phase cards on a narrow case page', async () => {
  fixture.width = 390;
  const { mock, client } = renderCase();
  try {
    await waitFor(() => expect(screen.getAllByRole('article')).toHaveLength(3));
    expect(screen.queryByRole('table', { name: '阶段对比' })).toBeNull();
    expect(screen.getByRole('article', { name: '上涨' }).textContent).not.toContain('基差');
    expect(screen.getByText('事后回看：单个案例不代表规律。')).toBeTruthy();
  } finally {
    client.clear();
    mock.restore();
  }
});

const idleConsensus = { run: null, running: false, base: null, conditions: [], new_cases_since_run: 0, failure: null };
const consensusBase = { up20: 0.024, down20: 0.034, hours: 104, from: '2026-11-05T00:00:00Z', to: '2026-12-08T00:00:00Z', symbols: 286 };
const consensusRun = {
  id: 'aa000000-0000-4000-8000-000000000001', created_at: '2026-12-08T07:40:00Z', status: 'completed', trigger: 'manual',
  case_count: 106, prompt_version: 'consensus-v2', model: 'DeepSeek',
  skipped: { long: { missing: 2, with_data: 104, skipped: null }, short: { missing: 0, with_data: 106, skipped: null } },
};
const longCondition = {
  id: 'cc000000-0000-4000-8000-000000000001', name: '持仓悄悄堆积', side: 'long',
  clauses: [
    { feature: 'oi24', op: '>=', value: 0.2 },
    { feature: 'r24', op: '>=', value: -0.05 },
    { feature: 'r24', op: '<=', value: 0.05 },
  ],
  rationale: '多个案例起涨前一天持仓明显增加、价格却几乎不动。',
  support: { count: 7, total: 184, cases: [{ id: 'case-1', symbol: 'BLUR-USDT-SWAP' }] },
  stats: { n: 275, symbols: 157, up20: 0.065, down20: 0.036 },
  verdict: '偏多', agrees: true, unstable: false, enabled: true,
};
const opposedCondition = {
  id: 'cc000000-0000-4000-8000-000000000005', name: '超跌反弹', side: 'long',
  clauses: [{ feature: 'r24', op: '<=', value: -0.2 }],
  rationale: '价格一天大跌后出现。',
  support: { count: 5, total: 184, cases: [{ id: 'case-1', symbol: 'BLUR-USDT-SWAP' }] },
  stats: { n: 60, symbols: 30, up20: 0.031, down20: 0.13 },
  verdict: '偏空', agrees: false, unstable: false, enabled: false,
};
const shortCondition = {
  id: 'cc000000-0000-4000-8000-000000000004', name: '三天大涨后缩量', side: 'short',
  clauses: [{ feature: 'dd_high24', op: '<=', value: -0.1 }, { feature: 'vratio6', op: '<=', value: 0.5 }],
  rationale: '连续大涨后成交萎缩。',
  support: { count: 4, total: 184, cases: [{ id: 'case-1', symbol: 'BLUR-USDT-SWAP' }] },
  stats: { n: 40, symbols: 18, up20: 0.1, down20: 0.1 },
  verdict: '方向不明', agrees: false, unstable: true, enabled: false,
};
const consensusReady = {
  run: consensusRun, running: false, base: consensusBase, conditions: [longCondition, opposedCondition, shortCondition],
  new_cases_since_run: 0, failure: { error: '模型超时，请重试。', error_kind: 'timeout' },
};

function mountLibrary(path: string, consensusBody: unknown, cases: LibraryCase[] = [item]) {
  const mock = new MockAdapter(m2Http);
  mock.onGet('/library/cases').reply(200, { cases, skipped_no_fall: 0 });
  mock.onGet('/library/consensus').reply(200, consensusBody);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  function Search() {
    const location = useLocation();
    return <div data-testid="search">{location.search}</div>;
  }
  const view = render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[path]}><Routes>
    <Route path="/library/cases" element={<><LibraryList/><Search/></>}/>
  </Routes></MemoryRouter></QueryClientProvider>);
  return { mock, client, view };
}

it('keeps case filters when switching tabs and hides a consensus error on the cases tab', async () => {
  const mock = new MockAdapter(m2Http);
  const mover: LibraryCase = { ...item, id: 'case-m', symbol: 'RIVER-USDT-SWAP', title: 'RIVER 11-30', source: 'mover', review: 'pending' };
  mock.onGet('/library/cases').reply(200, { cases: [mover, item], skipped_no_fall: 0 });
  mock.onGet('/library/consensus').reply(500, { error: { message: '共识读取失败' } });
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  function Search() {
    const location = useLocation();
    return <div data-testid="search">{location.search}</div>;
  }
  try {
    render(<QueryClientProvider client={client}><MemoryRouter initialEntries={['/library/cases?source=mover&review=pending']}><Routes>
      <Route path="/library/cases" element={<><LibraryList/><Search/></>}/>
    </Routes></MemoryRouter></QueryClientProvider>);
    expect(await screen.findByRole('table', { name: '案例' })).toBeTruthy();
    await waitFor(() => expect(mock.history.get.some(row => String(row.url).includes('/library/consensus'))).toBe(true));
    expect(screen.queryByText('共识读取失败')).toBeNull();
    expect(screen.getByRole('tab', { name: '案例 2' }).getAttribute('aria-selected')).toBe('true');
    expect(screen.getByRole('tab', { name: '共识条件' }).getAttribute('aria-selected')).toBe('false');
    expect(screen.getByTestId('search').textContent).not.toContain('tab=');
    fireEvent.click(screen.getByRole('tab', { name: '共识条件' }));
    expect(screen.getByTestId('search').textContent).toContain('tab=consensus');
    expect(screen.getByTestId('search').textContent).toContain('source=mover');
    expect(screen.getByTestId('search').textContent).toContain('review=pending');
    expect((await screen.findByRole('alert')).textContent).toBe('共识读取失败');
    expect(screen.queryByRole('table', { name: '案例' })).toBeNull();
    expect(screen.queryByRole('link', { name: '新建案例' })).toBeNull();
    fireEvent.click(screen.getByRole('tab', { name: '案例 2' }));
    expect(screen.getByTestId('search').textContent).not.toContain('tab=');
    expect(screen.getByTestId('search').textContent).toContain('source=mover');
    expect(screen.getByTestId('search').textContent).toContain('review=pending');
    expect(screen.queryByText('共识读取失败')).toBeNull();
    expect(screen.getByRole('table', { name: '案例' })).toBeTruthy();
  } finally {
    client.clear();
    mock.restore();
  }
});

it('renders standard trade stats and verdicts', async () => {
  const stats = {
    ...longCondition.stats, ev: 0.0028, base_ev: 0.0067, excess: -0.0039,
    per_day: 8.3, tp_rate: 0.25, sl_rate: 0.45, time_rate: 0.3,
    first: { ev: -0.0025 }, second: { ev: 0.0064 },
  };
  const { mock, client } = mountLibrary('/library/cases?tab=consensus', {
    ...consensusReady, run: { ...consensusRun, prompt_version: 'consensus-v5' },
    conditions: [
      { ...shortCondition, verdict: '可交易', unstable: false, stats },
      { ...longCondition, verdict: '比随机好但仍亏', stats: { ...stats, ev: -0.0028 } },
      { ...opposedCondition, verdict: '不如随机 · 触发过多', stats: { ...stats, per_day: 45.2, too_many: true } },
    ],
  });
  try {
    const pile = within(await screen.findByRole('article', { name: shortCondition.name }));
    expect(pile.getByText('可交易', { exact: true }).closest('.cc-badge-ok')?.textContent).toBe('✓可交易');
    expect(screen.getAllByText('可交易', { exact: true }).map(label =>
      label.closest('.cc-badge-ok')?.textContent)).toEqual(['✓可交易', '✓可交易']);
    expect(pile.getByText('触发 8.3 次/天')).toBeTruthy();
    expect(pile.getByText('标准交易（止盈 10% / 止损 5% / 48h）')).toBeTruthy();
    expect(pile.getByText('先止盈 25.0%')).toBeTruthy();
    expect(pile.getByText('先止损 45.0%')).toBeTruthy();
    expect(pile.getByText('到期 30.0%')).toBeTruthy();
    expect(pile.getByText('每笔期望 +0.28%')).toBeTruthy();
    expect(pile.getByText('超额 −0.39%')).toBeTruthy();
    expect(pile.getByText('前半段 −0.25% · 后半段 +0.64%')).toBeTruthy();
    expect(pile.getByText(/24h 涨 20%/)).toBeTruthy();
    expect(pile.getByText('随机做空 +0.67%')).toBeTruthy();
    const long = within(screen.getByRole('article', { name: longCondition.name }));
    expect(long.getByText('比随机好但仍亏').closest('.cc-badge-mixed')).toBeTruthy();
    const frequent = within(screen.getByRole('article', { name: opposedCondition.name }));
    expect(frequent.getByText('⚠ 触发过多')).toBeTruthy();
    expect(frequent.getByText('不如随机 · 触发过多').closest('.cc-badge-muted')).toBeTruthy();
  } finally {
    client.clear();
    mock.restore();
  }
});

it('renders condition cards and patches the enable switch', async () => {
  const { mock, client } = mountLibrary('/library/cases?tab=consensus', consensusReady);
  mock.onPatch('/library/consensus/conditions/cc000000-0000-4000-8000-000000000001').reply(200, { ...longCondition, enabled: false });
  try {
    const pile = await screen.findByRole('article', { name: '持仓悄悄堆积' });
    expect(pile.className).toContain('cc-on');
    expect(within(pile).getByText('持仓 24h ≥ +20%')).toBeTruthy();
    expect(within(pile).getByText('价格 24h 在 −5% ~ +5%')).toBeTruthy();
    expect(within(pile).getByText('偏多', { exact: true })).toBeTruthy();
    expect(within(pile).getByText('6.5%')).toBeTruthy();
    expect(within(pile).getByText('2.7×')).toBeTruthy();
    expect(within(pile).getByText(/184 个案例中/).textContent).toContain('7');
    expect(pile.querySelector('.cc-counts')?.textContent).toBe('出现 275 次 · 157 个币 · 之后 24 小时');
    expect(within(pile).getByRole('link', { name: 'BLUR' }).getAttribute('href')).toBe('/library/cases/case-1');
    expect(screen.getByText('2 个案例缺少数据')).toBeTruthy();
    expect(screen.getByText('12-08 15:40', { exact: false })).toBeTruthy();
    expect(screen.getByText(/DeepSeek consensus-v2/)).toBeTruthy();
    expect(screen.getByText(/检验数据 11-05 → 12-08，286 个山寨合约/)).toBeTruthy();
    expect(screen.getByText('新增 5 个案例后会在每天 10:40（北京时间）自动重新提取')).toBeTruthy();
    expect(screen.getByText('条件由 AI 从案例里提取；涨跌比例由系统在全部山寨合约的历史数据上计算，AI 不写数字。这些条件本来就是从这些行情里找出来的，历史比例会偏乐观，真正的检验要看启用后的实测。')).toBeTruthy();
    const fade = screen.getByRole('article', { name: '三天大涨后缩量' });
    const short = screen.getByRole('region', { name: '见顶回落' });
    expect(within(short).getByText('用来找做空机会 · 案例从顶点回落 15% 时')).toBeTruthy();
    expect(within(fade).getByText('见顶回落')).toBeTruthy();
    expect(within(fade).getByText('离 24h 高点 ≤ −10%')).toBeTruthy();
    expect(fade.querySelector('.cc-counts')?.textContent).toBe('出现 40 次 · 18 个币 · 之后 24 小时');
    expect(fade.className).toContain('cc-off');
    expect(within(fade).getByText('成交 6h < 前 18h 的一半')).toBeTruthy();
    expect(within(fade).getByText('方向不明', { exact: true })).toBeTruthy();
    expect(within(fade).getByText('前后两段结论不一致')).toBeTruthy();
    expect(within(fade).queryByText(/与做空方向相反/)).toBeNull();
    const opposed = screen.getByRole('article', { name: '超跌反弹' });
    expect(within(opposed).getByText('历史上更常下跌，与做多方向相反')).toBeTruthy();
    expect(within(pile).queryByText(/方向相反/)).toBeNull();
    expect(screen.getByRole('alert').textContent).toBe('模型超时，请重试。');
    expect(document.querySelector('.cc-narrow')).toBeNull();
    fireEvent.click(within(pile).getByRole('switch', { name: '启用 持仓悄悄堆积' }));
    await waitFor(() => expect(mock.history.patch.length).toBe(1));
    const raw = mock.history.patch[0].data;
    expect(typeof raw === 'string' ? JSON.parse(raw) : raw).toEqual({ enabled: false });
    expect(mock.history.patch[0].url).toContain('/library/consensus/conditions/cc000000-0000-4000-8000-000000000001');
  } finally {
    client.clear();
    mock.restore();
  }
});

it('marks a backtest that appeared fewer than 30 times', async () => {
  const low = {
    ...shortCondition,
    id: 'cc-low',
    name: '样本偏少',
    stats: { n: 24, symbols: 20, up20: 0.1, down20: 0.2 },
  };
  const { mock, client } = mountLibrary('/library/cases?tab=consensus', {
    ...consensusReady,
    conditions: [low],
    failure: null,
  });
  try {
    const card = await screen.findByRole('article', { name: '样本偏少' });
    expect(card.querySelector('.cc-counts')?.textContent).toBe('出现 24 次（需 ≥ 30） · 20 个币 · 之后 24 小时');
    expect(card.querySelector('.cc-low')?.textContent).toBe('出现 24 次（需 ≥ 30）');
  } finally {
    client.clear();
    mock.restore();
  }
});

it('polls a running extraction every 5 seconds and then stops', async () => {
  vi.useFakeTimers();
  const mock = new MockAdapter(m2Http);
  let polls = 0;
  const running = { ...idleConsensus, running: true };
  mock.onGet('/library/cases').reply(200, { cases: [], skipped_no_fall: 0 });
  mock.onGet('/library/consensus').reply(() => {
    polls += 1;
    return [200, polls >= 2 ? { ...consensusReady, running: false, failure: null } : running];
  });
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  try {
    render(<QueryClientProvider client={client}><MemoryRouter initialEntries={['/library/cases?tab=consensus']}><LibraryList/></MemoryRouter></QueryClientProvider>);
    await act(async () => { await vi.advanceTimersByTimeAsync(50); });
    expect(polls).toBe(1);
    expect((screen.getByRole('button', { name: '提取中…' }) as HTMLButtonElement).disabled).toBe(true);
    await act(async () => { await vi.advanceTimersByTimeAsync(5100); });
    expect(polls).toBe(2);
    expect(screen.getByRole('button', { name: '重新提取' })).toBeTruthy();
    expect(screen.getByRole('article', { name: '持仓悄悄堆积' })).toBeTruthy();
    const after = polls;
    await act(async () => { await vi.advanceTimersByTimeAsync(12000); });
    expect(polls).toBe(after);
  } finally {
    client.clear();
    mock.restore();
    vi.useRealTimers();
  }
});

it('explains an empty consensus tab and shows how many cases are still needed', async () => {
  const { mock, client } = mountLibrary('/library/cases?tab=consensus', idleConsensus, []);
  const message = '特征库只有 3 个案例，至少需要 10 个有数据的案例才能提取。';
  mock.onPost('/library/consensus/runs').reply(422, { error: { message } });
  try {
    expect(await screen.findByText('还没有提取过共识条件。AI 会从案例里找出启动和从顶点回落 15% 时反复出现的特征，系统再模拟标准交易。')).toBeTruthy();
    expect(screen.queryByText(/自动重新提取/)).toBeNull();
    expect(screen.queryByText(/条件由 AI 从案例里提取/)).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: '开始提取' }));
    expect((await screen.findByRole('alert')).textContent).toBe(message);
    expect(mock.history.post[0].url).toContain('/library/consensus/runs');
  } finally {
    client.clear();
    mock.restore();
  }
});

it('uses the phone layout under 700px and keeps the controls at least 44px', async () => {
  fixture.width = 390;
  const { mock, client } = mountLibrary('/library/cases?tab=consensus', { ...consensusReady, failure: null });
  try {
    expect(await screen.findByRole('switch', { name: '启用 持仓悄悄堆积' })).toBeTruthy();
    expect(document.querySelector('.lib-page')?.className).toContain('cc-narrow');
    const css = readFileSync(resolve(__dirname, '../signal/consensus.css'), 'utf8');
    expect(css).toMatch(/\.cc-narrow \.cc-switch\s*\{[^}]*min-height:\s*44px/);
    expect(css).toMatch(/\.cc-narrow \.cc-extract\s*\{[^}]*min-height:\s*44px/);
    expect(css).toMatch(/\.cc-narrow \.cc-legend\s*\{[^}]*grid-template-columns:minmax\(0,1fr\)/);
    expect(css).toMatch(/\.cc-card\s*\{[^}]*grid-template-columns:minmax\(0,1\.25fr\) minmax\(0,1fr\) 150px/);
  } finally {
    client.clear();
    mock.restore();
  }
});

it('polls after an extraction request times out and hides the transport error', async () => {
  const { mock, client } = mountLibrary('/library/cases?tab=consensus', idleConsensus, []);
  mock.onPost('/library/consensus/runs').timeoutOnce();
  try {
    const button = await screen.findByRole('button', { name: '开始提取' });
    mock.onGet('/library/consensus').reply(200, { ...idleConsensus, running: true });
    fireEvent.click(button);
    expect(await screen.findByText('已提交，正在提取')).toBeTruthy();
    await waitFor(() => expect(mock.history.get.filter(row => row.url === '/library/consensus').length).toBeGreaterThan(1));
    expect(screen.queryByText(/timeout of/)).toBeNull();
  } finally {
    client.clear();
    mock.restore();
  }
});
