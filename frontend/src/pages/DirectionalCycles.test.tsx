// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { LegacyCaseRedirect } from '../App';
import { m2Http } from '../m2';
import { phases, type Cycle, type CycleDetail } from '../signal/directionalCycles';
import DirectionalCycles from './DirectionalCycles';
import DirectionalCycleDetail from './DirectionalCycleDetail';

const cycle: Cycle = {
  id: 1, symbol: 'BICO-USDT-SWAP', status: 'complete',
  start_at: '2026-12-04T00:00:00Z', top_at: '2026-12-05T00:00:00Z',
  low_at: '2026-12-13T00:00:00Z', rise_pct: 116, fall_pct: 60,
  hours_up: 24, hours_down: 192, analysis_status: 'completed',
};
let mock: MockAdapter;
let client: QueryClient;
beforeEach(() => {
  mock = new MockAdapter(m2Http);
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
  expect(mock.history.get[0].params).toEqual({ symbol: 'BICO', limit: 50, offset: 50 });
  fireEvent.change(screen.getByRole('searchbox'), { target: { value: 'SOL' } });
  await waitFor(() => expect(mock.history.get.at(-1)?.params).toEqual({ symbol: 'SOL', limit: 50, offset: 0 }));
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
  const table = screen.getByRole('table', { name: '阶段数据' });
  for (const name of Object.values(phases)) expect(within(table).getByRole('rowheader', { name })).toBeTruthy();
  expect(screen.getByText('旧版复盘正文')).toBeTruthy();
  fireEvent.click(screen.getByRole('button', { name: '重试' }));
  await waitFor(() => expect(mock.history.post).toHaveLength(1));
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
