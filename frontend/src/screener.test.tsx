// @vitest-environment jsdom
import { beforeAll, describe, expect, it } from 'vitest';
beforeAll(() => { global.ResizeObserver = class { observe() {} unobserve() {} disconnect() {} }; });
import MockAdapter from 'axios-mock-adapter';
import { m2Http } from './m2';
import { barWidth, cellState, compareRows, crossSectionOptions, metrics, minuteIso, p95, summary, type CrossSectionRow } from './screener';
import { mockRequest } from './m2Mock';
import { fundingMetric } from './signal/Inspector';
const price = metrics('1h')[0];
const row = (symbol: string, value: number | null, status = 'VALID'): CrossSectionRow => ({ symbol, time: '2026-11-14T05:00:00Z', is_final: true, [price.key]: value, [price.status]: status });
it('renders real zero distinctly from missing, absent, stale, invalid and zero-base', () => {
  expect(cellState(row('A', 0), price)).toMatchObject({ text: '+0.00%', tone: '' });
  for (const [status, text, reason] of [
    ['ENDPOINT_MISSING', '缺失', '端点缺失'], ['ENDPOINT_STALE', '过期', '来源已过期'], ['ENDPOINT_INVALID', '无效', '数值无效'], ['ZERO_BASE', '基期0', '基期端点为0'],
  ]) { const cell = cellState(row('A', null, status), price); expect(cell.text).toBe(text); expect(cell.reason).toContain(reason); }
  expect(cellState({ symbol: 'A', time: '', is_final: true }, price)).toMatchObject({ text: '—', reason: '响应未提供该字段或状态' });
  expect(cellState(row('A', Infinity), price).text).toBe('—');
  const volume = metrics('1h').find(m => m.id === 'volume')!;
  expect(cellState({ ...row('A', 0), [volume.key]: 0, [volume.status]: 'VALID' }, volume).text).toBe('$0');
  expect(cellState({ ...row('A', 0), [volume.key]: null, [volume.status]: 'MISSING' }, volume)).toMatchObject({ text: '缺失', reason: '窗口内没有有效分钟，不返回窗口和' });
  expect(cellState({ ...row('A', 0), [volume.key]: null, [volume.status]: 'INCOMPLETE', [volume.count!]: 47 }, volume)).toMatchObject({ text: '不全 47/60', reason: '窗口内有效分钟 47/60，不返回部分和' });
});
it('keeps every signed metric neutral at +0 and -0, while coloring real changes', () => {
  for (const metric of metrics('1h').filter(m => m.signed)) {
    for (const value of [0, -0]) {
      expect(cellState({ ...row('A', value), [metric.key]: value, [metric.status]: 'VALID' }, metric).tone).toBe('');
    }
    expect(cellState({ ...row('A', 1), [metric.key]: 1, [metric.status]: 'VALID' }, metric).tone).toBe('up');
    expect(cellState({ ...row('A', -1), [metric.key]: -1, [metric.status]: 'VALID' }, metric).tone).toBe('down');
  }
});
it.each(['ascend', 'descend'] as const)('sorts invalid last and symbol ties ascending in %s', order => {
  const rows = [row('STALE', 100, 'ENDPOINT_STALE'), row('B', 0), row('D', null, 'ENDPOINT_MISSING'), row('A', 0), row('C', 3)];
  expect(rows.sort((a, b) => compareRows(a, b, price, order)).map(r => r.symbol)).toEqual(order === 'ascend' ? ['A', 'B', 'C', 'D', 'STALE'] : ['C', 'A', 'B', 'D', 'STALE']);
});
it('uses nearest-rank p95 so a single outlier cannot flatten the bars', () => {
  const rows = [...Array.from({ length: 19 }, (_, i) => row(`${i}`, 2)), row('OUTLIER', 10000), row('INVALID', 1e9, 'ENDPOINT_INVALID')];
  expect(p95(rows, price)).toBe(2);
  expect(barWidth(2, p95(rows, price))).toBe(1);
  expect(barWidth(1, 2)).toBe(.5);
  expect(barWidth(10000, 2)).toBe(1);
  expect(barWidth(0, 0)).toBe(0);
  expect(p95([], price)).toBe(0);
  const zeros = [...Array.from({ length: 19 }, (_, i) => row(`Z${i}`, 0)), row('SPIKE', 100)];
  expect(p95(zeros, price)).toBe(0);
  expect(barWidth(100, p95(zeros, price))).toBe(1);
});
it('summarizes VALID finite values only and counts zero as valid', () => {
  const fields = metrics('1h');
  const rows = [row('A', 0), row('B', 2), row('C', -1), row('D', 100, 'ENDPOINT_STALE')].map((r, i) => ({ ...r, oi_change_pct_1h: i, oi_change_pct_1h_status: i === 3 ? 'ENDPOINT_INVALID' : 'VALID', volume_usd_1h: i === 0 ? 0 : 100, trade_status_1h: i < 2 ? 'VALID' : 'INCOMPLETE', long_liq_usd_1h: 5, short_liq_usd_1h: 0, liq_status_1h: i === 0 ? 'VALID' : 'MISSING' }));
  expect(fields).toHaveLength(9);
  expect(summary(rows, '1h')).toMatchObject({ up: 1, down: 1, median: 0, priceCount: 3, oiUp: 2, oiCount: 3, volume: { count: 2, value: 100 }, longLiq: { count: 1, value: 5 }, shortLiq: { count: 1, value: 0 } });
  expect(summary([], '1h').volume.value).toBeUndefined();
});
it('requests exact latest/historical window parameters and only polls latest', async () => {
  const mock = new MockAdapter(m2Http);
  mock.onGet('/features/cross-section').reply(200, []);
  try {
    const signal = new AbortController().signal;
    const latest = crossSectionOptions(undefined, '1h');
    expect(latest.queryKey).toEqual(['cross-section', 'latest', '1h']);
    expect(latest.refetchInterval).toBe(60000);
    await latest.queryFn({ signal });
    expect(mock.history.get[0].params).toEqual({ windows: '1h,24h' });
    const time = minuteIso(new Date('2026-11-14T09:00:59+03:00'));
    expect(time).toBe('2026-11-14T06:00:00.000Z');
    const past = crossSectionOptions(time, '24h');
    expect(past.queryKey).toEqual(['cross-section', time, '24h']);
    expect(past.refetchInterval).toBe(false);
    await past.queryFn({ signal });
    expect(mock.history.get[1].params).toEqual({ windows: '24h', time });
    expect(crossSectionOptions(time, '72h').queryKey[2]).toBe('72h');
    await crossSectionOptions(time, '72h').queryFn({ signal });
    expect(mock.history.get[2].params.windows).toBe('72h,24h');
  } finally { mock.restore(); }
});
describe('demo contract', () => {
  it.each(['1h,24h', '24h', '72h,24h'])('returns selected windows and covers statuses for %s', async windows => {
    const data = await mockRequest('get', '/features/cross-section', { windows, time: '2026-11-14T06:00:00Z' }) as CrossSectionRow[];
    expect(data.some(r => !r.is_final)).toBe(true);
    expect(data.every(r => r.time === '2026-11-14T06:00:00Z')).toBe(true);
    const focus = windows.split(',')[0];
    expect(new Set(data.map(r => r[`price_change_pct_${focus}_status`]))).toEqual(new Set(['VALID', 'ENDPOINT_MISSING', 'ENDPOINT_STALE', 'ENDPOINT_INVALID', 'ZERO_BASE']));
    expect('volume_usd_1h' in data[0]).toBe(windows.startsWith('1h'));
    expect(data[0][`price_change_pct_${focus}`]).toBe(0);
    expect(data[0].oi_acceleration_24h).toBe(0);
  });
});

it('keeps the latest successful rows visible while a background refetch is pending', async () => {
  const { renderHook, waitFor, act, cleanup } = await import('@testing-library/react');
  const { QueryClient, QueryClientProvider } = await import('@tanstack/react-query');
  const { useCrossSection } = await import('./screener');
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const mock = new MockAdapter(m2Http);
  const first = [row('A', 1)];
  mock.onGet('/features/cross-section').replyOnce(200, first);
  let resolve: ((reply: [number, CrossSectionRow[]]) => void) | undefined;
  mock.onGet('/features/cross-section').reply(() => new Promise<[number, CrossSectionRow[]]>(done => { resolve = done; }));
  const view = renderHook(() => useCrossSection(undefined, '1h'), { wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider> });
  try {
    await waitFor(() => expect(view.result.current.data).toEqual(first));
    let refresh: Promise<unknown>;
    act(() => { refresh = view.result.current.refetch(); });
    await waitFor(() => expect(resolve).toBeTypeOf('function'));
    expect(view.result.current.data).toEqual(first);
    await act(async () => { resolve!([200, [row('B', 2)]]); await refresh; });
    await waitFor(() => expect(view.result.current.data?.[0].symbol).toBe('B'));
  } finally { view.unmount(); client.clear(); mock.restore(); cleanup(); }
});

it.each([
  ['ENDPOINT_MISSING', '缺失', '端点缺失'], ['ENDPOINT_STALE', '过期', '来源已过期'], ['ENDPOINT_INVALID', '无效', '数值无效'], ['ZERO_BASE', '基期0', '基期端点为0'], ['MISSING', '缺失', '没有有效分钟'], ['INCOMPLETE', '不全 47/60', '不返回部分和'], ['ABSENT', '—', '响应未提供'], ['INSUFFICIENT_HISTORY', '历史不足', '7 天有效分钟不足 90%'],
])('exposes a real tooltip for %s', async (status, text, reason) => {
  const { act, render, fireEvent, screen, cleanup } = await import('@testing-library/react');
  const { Value } = await import('./signal/Value');
  const { Provider } = await import('@radix-ui/react-tooltip');
  const metric = status === 'INSUFFICIENT_HISTORY' ? fundingMetric : ['MISSING', 'INCOMPLETE'].includes(status) ? metrics('1h').find(m => m.id === 'volume')! : price;
  const data: CrossSectionRow = { symbol: 'A', time: '', is_final: true, [metric.key]: null, [metric.status]: status, [metric.count ?? 'count']: 47 };
  if (status === 'ABSENT') { delete data[metric.key]; delete data[metric.status]; }
  const view = render(<Provider delayDuration={0}><Value row={data} metric={metric} /></Provider>);
  try {
    act(() => screen.getByText(text).focus());
    expect((await screen.findByRole('tooltip')).textContent).toContain(reason);
  } finally { view.unmount(); cleanup(); }
}, 15000);

it('labels uncollected funding percentile and rolling statuses as neutral 未采集', () => {
  const cases = [
    fundingMetric,
    metrics('1h').find(metric => metric.id === 'oi')!,
    metrics('1h').find(metric => metric.id === 'volume')!,
    metrics('24h').find(metric => metric.id === 'acceleration')!,
  ];
  for (const metric of cases) {
    expect(cellState({ symbol: 'A', time: '', is_final: true, [metric.key]: null, [metric.status]: 'NOT_COLLECTED' }, metric)).toEqual({ text: '未采集', reason: '参考币不采集成交', tone: 'muted' });
  }
});

it.each(['24h', '72h'] as const)('exposes group metric contracts and reliable states for %s', window => {
  const fields = metrics(window);
  expect(fields).toHaveLength(9);
  for (const [id, field, group] of [
    ['volume', 'volume_usd', 'trade'], ['delta', 'delta_usd', 'trade'],
    ['longLiq', 'long_liq_usd', 'liq'], ['shortLiq', 'short_liq_usd', 'liq'],
  ]) {
    const metric = fields.find(m => m.id === id)!;
    expect(metric).toMatchObject({key:field+'_'+window, status:group+'_status_'+window, count:group+'_valid_minutes_'+window, window});
    const data = {...row('A', 0), [metric.key]:null, [metric.status]:'INCOMPLETE', [metric.count!]:696};
    expect(cellState(data, metric).text).toBe('不全 696/' + (window === '24h' ? 1440 : 4320));
    expect(cellState({...data, [metric.status]:'MISSING', [metric.count!]:0}, metric).text).toBe('缺失');
    expect(cellState({...data, [metric.key]:0, [metric.status]:'VALID', [metric.count!]:window==='24h'?1440:4320}, metric)).toMatchObject({text:'$0',tone:''});
    expect(cellState(row('OLD-API', 0), metric)).toMatchObject({text:'—',reason:'响应未提供该字段或状态'});
  }
});
it.each(['ascend','descend'] as const)('sorts 72h volume with all non-VALID rows last in %s', order => {
  const metric = metrics('72h').find(m => m.id === 'volume')!;
  const rows:CrossSectionRow[] = [
    {...row('ZERO',0),volume_usd_72h:0,trade_status_72h:'VALID'},
    {...row('FULL',0),volume_usd_72h:125,trade_status_72h:'VALID'},
    {...row('PARTIAL',0),volume_usd_72h:1e9,trade_status_72h:'INCOMPLETE'},
    {...row('MISSING',0),volume_usd_72h:null,trade_status_72h:'MISSING'},
    row('ABSENT',0),
  ];
  expect(rows.sort((a,b)=>compareRows(a,b,metric,order)).map(r=>r.symbol)).toEqual(
    [...(order==='ascend'?['ZERO','FULL']:['FULL','ZERO']),'ABSENT','MISSING','PARTIAL']
  );
  expect(summary(rows,'72h').volume).toEqual({count:2,value:125});
  expect(summary([row('OLD-API',0)],'72h').volume).toEqual({count:0,value:undefined});
});
it.each(['24h','72h'] as const)('explains absent long-window fields from the old API for %s', async window => {
  const {act,render,screen,cleanup} = await import('@testing-library/react');
  const {Provider} = await import('@radix-ui/react-tooltip');
  const {Value} = await import('./signal/Value');
  const metric = metrics(window).find(m=>m.id==='volume')!;
  const view=render(<Provider delayDuration={0}><Value row={row('OLD-API',0)} metric={metric}/></Provider>);
  try {
    act(()=>screen.getByText('—').focus());
    expect((await screen.findByRole('tooltip')).textContent).toContain('响应未提供该字段或状态');
  } finally {view.unmount();cleanup();}
});
