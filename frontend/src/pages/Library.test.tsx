// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { useState } from 'react';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, expect, it, vi } from 'vitest';
import MockAdapter from 'axios-mock-adapter';
import { m2Http } from '../m2';
import { CaseList, DeleteCase, LibraryNew, MarkerEditor } from './Library';
import LibraryChart from '../signal/LibraryChart';
import {
  isHealthyStatus, qualityText, emptyPoints, formError, percentSeries, periodDuration, priceAxisFormat, suggestedPoints, utcValue, windowError,
  type LibraryCase, type Points, type Preview,
} from '../signal/library';

const fixture = vi.hoisted(() => ({
  width: 1440,
  click: undefined as ((event: { time?: number }) => void) | undefined,
  setMarkers: vi.fn(),
  chartOptions: vi.fn(),
  resize: vi.fn(),
  fitContent: vi.fn(),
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
      addLineSeries: () => ({ setData: vi.fn(), setMarkers: fixture.setMarkers }),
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
  expect(screen.getByRole('link', { name: '新建案例' }).getAttribute('href')).toBe('/library/new');
});

it('reuses mapped list data while the cases reference remains the same', () => {
  const summary = vi.fn(() => item.summary);
  const cases = [{ ...item, get summary() { return summary(); } }];
  const view = render(<MemoryRouter><CaseList cases={cases}/></MemoryRouter>);
  view.rerender(<MemoryRouter><CaseList cases={cases}/></MemoryRouter>);
  expect(summary).toHaveBeenCalledTimes(1);
  expect(within(screen.getByRole('table')).getByRole('link', { name: item.title }).getAttribute('href')).toBe('/library/case-1');
});

it('renders case cards instead of a table at a 390 px content width', () => {
  fixture.width = 390;
  render(<MemoryRouter><CaseList cases={[item]}/></MemoryRouter>);
  expect(screen.queryByRole('table')).toBeNull();
  expect(within(screen.getByRole('article')).getByRole('link', { name: item.title })).toBeTruthy();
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
    render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[`/library/new?symbol=${symbol}&start=${encodeURIComponent(start)}&end=${encodeURIComponent(end)}&mover=7`]}><LibraryNew /></MemoryRouter></QueryClientProvider>);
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
