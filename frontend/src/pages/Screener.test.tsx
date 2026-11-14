// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import { afterEach, beforeAll, expect, it, vi } from 'vitest';
import { MemoryRouter } from 'react-router-dom';
import { AxiosError } from 'axios';
import { mockRequest } from '../m2Mock';
import type { CrossSectionRow } from '../screener';
const state = vi.hoisted(() => ({ width: 1440, data: [] as CrossSectionRow[], pending: false, error: null as unknown, calls: [] as unknown[][] }));
vi.mock('../screener', async importOriginal => ({ ...await importOriginal<typeof import('../screener')>(), useCrossSection: (...args: unknown[]) => { state.calls.push(args); return { data: state.data, isPending: state.pending, isError: !!state.error, error: state.error, refetch: vi.fn(), dataUpdatedAt: 0, isFetching: false }; } }));
vi.mock('antd', async importOriginal => { const original = await importOriginal<typeof import('antd')>(); return { ...original, Grid: { ...original.Grid, useBreakpoint: () => ({ md: state.width >= 700, xl: state.width >= 1100 }) } }; });
import Screener from './Screener';
vi.setConfig({ testTimeout: 30000 });
beforeAll(() => {
  window.matchMedia = vi.fn().mockImplementation((query: string) => ({ matches: query.includes('min-width') ? state.width >= Number(query.match(/min-width:\s*(\d+)/)?.[1]) : false, addListener() {}, removeListener() {}, addEventListener() {}, removeEventListener() {} }));
  global.ResizeObserver = class { observe() {} unobserve() {} disconnect() {} };
  const original = window.getComputedStyle; window.getComputedStyle = element => original(element);
});
afterEach(() => { cleanup(); state.width = 1440; state.data = []; state.pending = false; state.error = null; state.calls = []; });
async function show(width = 1440) { state.width = width; state.data = await mockRequest('get', '/features/cross-section', { windows: '1h,24h' }) as CrossSectionRow[]; return render(<MemoryRouter><Screener /></MemoryRouter>); }
it('renders full desktop table, real zero, non-final marker and valid-only summary', async () => {
  await show();
  expect(screen.getByText('买深度 10bps')).toBeTruthy();
  expect(screen.getByRole('columnheader', { name: /多头清算/ })).toBeTruthy();
  expect(screen.getByRole('img', { name: '该分钟尚未 final，数值可能修订' })).toBeTruthy();
  expect(screen.getAllByText('+0.00%').length).toBeGreaterThan(0);
  expect(screen.getByLabelText('截面统计').textContent).toContain('有效 8');
  expect(screen.getByRole('link', { name: 'BTC-USDT-SWAP' }).getAttribute('href')).toBe('/markets/BTC-USDT-SWAP');
  expect(screen.getByLabelText('截面窗口')).toBeTruthy();
  expect(state.calls.at(-1)).toEqual([undefined, '1h']);
});
it('hides tablet low-priority columns but exposes their statuses on expansion', async () => {
  const view = await show(900);
  expect(screen.getByText('价格变化')).toBeTruthy();
  expect(screen.getByRole('columnheader', { name: /成交额/ })).toBeTruthy();
  expect(screen.queryByText('买深度 10bps')).toBeNull();
  const expand = view.container.querySelector<HTMLButtonElement>('.ant-table-row-expand-icon')!;
  fireEvent.click(expand);
  expect(await screen.findByText('买深度 10bps')).toBeTruthy();
  expect(screen.getByText('卖深度 10bps')).toBeTruthy();
});
it('renders windowed phone cards, reveals hidden fields, and sorts using toolbar controls', async () => {
  const view = await show(390);
  expect(view.container.querySelector('table')).toBeNull();
  const cards = () => [...view.container.querySelectorAll('[data-symbol]')].map(n => n.getAttribute('data-symbol'));
  expect(cards().at(-1)).toBe('XRP-USDT-SWAP');
  fireEvent.click(screen.getByLabelText('切换为升序'));
  expect(cards().at(-1)).toBe('XRP-USDT-SWAP');
  expect(cards()[0]).toBe('ARB-USDT-SWAP');
  fireEvent.mouseDown(screen.getByRole('combobox', { name: '排序' }));
  fireEvent.click(await screen.findByText('OI 变化', { selector: '.ant-select-item-option-content' }));
  expect(cards().at(-1)).toBe('XRP-USDT-SWAP');
  fireEvent.click(screen.getByLabelText('展开 DOGE-USDT-SWAP 深度与清算'));
  const details = view.container.querySelector('[data-symbol="DOGE-USDT-SWAP"] .screener-details') as HTMLElement;
  expect(within(details).getByText('买深度 10bps')).toBeTruthy();
  expect(within(details).getAllByText('不全 46/60')).toHaveLength(2);
});
it('limits phone rows to 60 and loads the next batch', async () => {
  state.width = 390;
  const source = await mockRequest('get', '/features/cross-section', { windows: '1h,24h' }) as CrossSectionRow[];
  state.data = Array.from({ length: 130 }, (_, i) => ({ ...source[0], symbol: `TEST${i}-USDT-SWAP` }));
  const view = render(<MemoryRouter><Screener /></MemoryRouter>);
  expect(view.container.querySelectorAll('[data-symbol]')).toHaveLength(60);
  fireEvent.click(screen.getByRole('button', { name: /显示更多/ }));
  expect(view.container.querySelectorAll('[data-symbol]')).toHaveLength(120);
}, 30000);
it.each(['24h', '72h'])('omits sum columns and explains %s limitations', async w => {
  await show();
  fireEvent.click(screen.getByText(w, { selector: '.ant-segmented-item-label' }));
  expect(screen.queryByRole('columnheader', { name: /成交额/ })).toBeNull();
  expect(screen.getByText('24h/72h 成交与清算窗口和需第二步小时汇总，暂不提供')).toBeTruthy();
  expect(state.calls.at(-1)).toEqual([undefined, w]);
});
it('shows loading, empty and 404 with a system-status link', async () => {
  state.pending = true;
  const view = render(<MemoryRouter><Screener /></MemoryRouter>);
  expect(view.container.querySelector('.ant-skeleton')).toBeTruthy();
  state.pending = false;
  view.rerender(<MemoryRouter><Screener /></MemoryRouter>);
  expect(screen.getByText('该分钟没有特征数据')).toBeTruthy();
  state.error = new AxiosError('404', undefined, undefined, undefined, { status: 404 } as never);
  view.rerender(<MemoryRouter><Screener /></MemoryRouter>);
  expect(screen.getByText('最近 30 分钟没有已 final 的特征分钟，采集或计算可能中断')).toBeTruthy();
  expect(screen.getByRole('link', { name: '系统状态' }).getAttribute('href')).toBe('/status');
});
it('filters symbols case-insensitively', async () => {
  const view = await show(390);
  fireEvent.change(screen.getByLabelText('搜索合约'), { target: { value: 'bTc' } });
  expect(view.container.querySelectorAll('[data-symbol]')).toHaveLength(1);
  expect(screen.getByRole('link', { name: 'BTC-USDT-SWAP' })).toBeTruthy();
});
