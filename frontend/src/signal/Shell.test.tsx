// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { MemoryRouter, Route, Routes, useLocation, useNavigationType } from 'react-router-dom';
import { readFileSync } from 'node:fs';
import Shell from './Shell';
import { LegacyFeatureAnalysisRedirect } from '../App';
import { layoutForWidth } from './layout';
vi.mock('../components/ConnectionStatus', () => ({ default: ({showClock}: {showClock:boolean}) => <span>{showClock ? 'clock' : 'short'}</span> }));
let width = 1440;
beforeEach(() => {
  window.matchMedia = vi.fn().mockImplementation(() => ({matches:width >= 900, addEventListener:vi.fn(),removeEventListener:vi.fn()}));
});
afterEach(() => { cleanup(); width = 1440; });
function RouteContent() { const {pathname}=useLocation();return pathname === '/rankings' ? <h1>榜单</h1> : pathname === '/quality' ? <h1>数据质量</h1> : <p>page</p>; }
function show(path = '/quality', child = <RouteContent />) {
  return render(<MemoryRouter initialEntries={[path]}><Shell username="operator" loggingOut={false} logoutError="" onLogout={vi.fn()}>{child}</Shell></MemoryRouter>);
}
it('orders the primary links and supports keyboard navigation in the system menu', async () => {
  show();
  const nav = screen.getByRole('navigation', {name:'主导航'});
  expect(within(nav).getAllByRole('link').map(link => link.getAttribute('href'))).toEqual([
    '/desk', '/picks', '/screener', '/rankings', '/movers', '/markets/BTC-USDT-SWAP', '/library', '/opportunities', '/opportunity-model', '/account',
  ]);
  expect(within(nav).getByRole('link', {name:'特征库'}).getAttribute('href')).toBe('/library');
  const trigger = within(nav).getByRole('button', {name:'系统'});
  expect(trigger.getAttribute('aria-current')).toBe('page');
  fireEvent.keyDown(trigger, {key:'ArrowDown'});
  const menu = await screen.findByRole('menu', {name:'系统导航'});
  const items = within(menu).getAllByRole('menuitem');
  expect(items.map(item => item.getAttribute('href'))).toEqual(['/status','/quality','/settings']);
  expect(within(menu).getByRole('menuitem', {name:'设置'})).toBeTruthy();
  await waitFor(() => expect(document.activeElement).toBe(items[0]));
  fireEvent.keyDown(items[0], {key:'ArrowDown'});
  expect(document.activeElement).toBe(items[1]);
  fireEvent.keyDown(items[1], {key:'End'});
  expect(document.activeElement).toBe(items[2]);
  fireEvent.keyDown(items[2], {key:'Escape'});
  await waitFor(() => expect(screen.queryByRole('menu')).toBeNull());
  expect(screen.getByRole('heading', {level:1}).textContent).toBe('数据质量');
});
it('leaves the opportunity model title to the page', () => {
  show('/opportunity-model', <h1>机会模型 · 回测与实测</h1>);
  expect(screen.getAllByRole('heading', {level:1})).toHaveLength(1);
  expect(screen.getByRole('link', {name:'回测'}).getAttribute('aria-current')).toBe('page');
});
it('leaves the opportunities title to the page', () => {
  show('/opportunities', <h1>机会</h1>);
  expect(screen.getAllByRole('heading', {level:1})).toHaveLength(1);
  expect(screen.getByRole('heading', {level:1}).textContent).toBe('机会');
  expect(screen.getByRole('link', {name:'机会'}).getAttribute('aria-current')).toBe('page');
});
it('leaves the picks title to the page', () => {
  show('/picks', <h1>选币记录</h1>);
  expect(screen.getAllByRole('heading', {level:1})).toHaveLength(1);
  expect(screen.getByRole('heading', {level:1}).textContent).toBe('选币记录');
  expect(screen.getByRole('link', {name:'选币记录'}).getAttribute('aria-current')).toBe('page');
});
it('activates the contract link and leaves titles owned by the market and screener pages', () => {
  const view = show('/markets/ETH-USDT-SWAP', <h1>ETH-USDT-SWAP</h1>);
  expect(screen.getAllByRole('heading', {level:1})).toHaveLength(1);
  expect(screen.getByRole('link', {name:'合约'}).getAttribute('aria-current')).toBe('page');
  view.unmount();
  show('/screener', <h1>市场截面</h1>);
  expect(screen.getAllByRole('heading', {level:1})).toHaveLength(1);
});
it('uses the narrow sheet below 900 and closes it after Escape or library navigation', async () => {
  width = 899;
  show();
  expect(screen.queryByRole('navigation', {name:'主导航'})).toBeNull();
  expect(screen.getByText('short')).toBeTruthy();
  const trigger = screen.getByRole('button', {name:'打开导航'});
  fireEvent.click(trigger);
  const sheet = await screen.findByRole('dialog');
  const nav = within(sheet).getByRole('navigation', {name:'移动导航'});
  expect(within(nav).getAllByRole('link').map(link => link.getAttribute('href'))).toEqual([
    '/desk', '/picks', '/screener', '/rankings', '/movers', '/markets/BTC-USDT-SWAP', '/library',
    '/opportunities', '/opportunity-model', '/account', '/status', '/quality', '/settings',
  ]);
  for (const group of ['市场','分析','交易','系统']) expect(within(sheet).getByRole('heading', {name:group})).toBeTruthy();
  expect(within(sheet).getByRole('button', {name:'退出登录'})).toBeTruthy();
  fireEvent.keyDown(sheet, {key:'Escape'});
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
  fireEvent.click(trigger);
  const reopened = await screen.findByRole('dialog');
  fireEvent.click(within(reopened).getByRole('link', {name:'特征库'}));
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
  expect(screen.getByRole('heading', {level:1}).textContent).toBe('特征库');
});
it('shows the desktop navigation at exactly 900px and contains no Ant Design shell imports', () => {
  width = 900;
  show();
  expect(screen.getByRole('navigation', {name:'主导航'})).toBeTruthy();
  for (const file of ['Shell.tsx','../App.tsx']) {
    expect(readFileSync(new URL(file, import.meta.url), 'utf8')).not.toMatch(/from\s+['"](?:antd|@ant-design)/);
  }
});

it.each([[1440,1392,'full'],[1600,1552,'inline'],[1920,1552,'inline']] as const)('uses the expected screener tier at viewport %s', (viewport,content,tier) => {
  expect(Math.min(viewport,1600)-48).toBe(content);
  expect(layoutForWidth(content)).toBe(tier);
});

function RedirectTarget() {
  const location = useLocation();
  const navigationType = useNavigationType();
  return <output>{location.pathname}{location.search} · {navigationType}</output>;
}

it.each([
  ['?symbol=SOL-USDT-SWAP&time=2026-11-19T07%3A45%3A00Z', 'SOL-USDT-SWAP'],
  ['?symbol=eth', 'ETH-USDT-SWAP'],
  ['', 'BTC-USDT-SWAP'],
  ['?symbol=..%2Faccount', 'BTC-USDT-SWAP'],
  ['?symbol=ETH-USD-SWAP', 'BTC-USDT-SWAP'],
])('redirects old analysis URLs (%s) to %s with replace', async (query, symbol) => {
  render(<MemoryRouter initialEntries={[`/feature-analysis${query}`]}>
    <Routes>
      <Route path="/feature-analysis" element={<LegacyFeatureAnalysisRedirect />} />
      <Route path="/markets/:symbol" element={<RedirectTarget />} />
    </Routes>
  </MemoryRouter>);
  expect(await screen.findByText(`/markets/${symbol} · REPLACE`)).toBeTruthy();
});
