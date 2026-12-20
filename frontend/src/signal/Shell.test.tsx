// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { MemoryRouter, Route, Routes, useLocation, useNavigationType } from 'react-router-dom';
import { readFileSync } from 'node:fs';
import path from 'node:path';
import Shell, { MissingPage } from './Shell';
import { LegacyFeatureAnalysisRedirect } from '../App';
import { layoutForWidth } from './layout';
vi.mock('../components/ConnectionStatus', () => ({ default: ({showClock}: {showClock:boolean}) => <span>{showClock ? 'clock' : 'short'}</span> }));
let width = 1440;
beforeEach(() => {
  window.matchMedia = vi.fn().mockImplementation(() => ({matches:width >= 900, addEventListener:vi.fn(),removeEventListener:vi.fn()}));
});
afterEach(() => { cleanup(); width = 1440; });
function RouteContent() { const {pathname}=useLocation();return pathname === '/desk' ? <h1>交易台</h1> : <p>page</p>; }
function show(path = '/settings', child = <RouteContent />) {
  return render(<MemoryRouter initialEntries={[path]}><Shell username="operator" loggingOut={false} logoutError="" onLogout={vi.fn()}>{child}</Shell></MemoryRouter>);
}
it('orders top-level primary links with 设置 promoted out of the retired system menu', () => {
  show('/settings');
  const nav = screen.getByRole('navigation', {name:'主导航'});
  expect(within(nav).getAllByRole('link').map(link => link.getAttribute('href'))).toEqual([
    '/desk', '/library', '/picks', '/account', '/settings',
  ]);
  expect(within(nav).queryByRole('button', {name:'系统'})).toBeNull();
  expect(within(nav).getByRole('link', {name:'特征库'}).getAttribute('href')).toBe('/library');
  expect(within(nav).getByRole('link', {name:'选币记录'}).getAttribute('href')).toBe('/picks');
  expect(within(nav).getByRole('link', {name:'设置'}).getAttribute('aria-current')).toBe('page');
  expect(screen.getByRole('heading', {level:1}).textContent).toBe('设置');
});
it('activates the picks link in primary nav and leaves its title to the page', () => {
  show('/picks', <h1>选币记录</h1>);
  expect(screen.getAllByRole('heading', {level:1})).toHaveLength(1);
  expect(screen.getByRole('heading', {level:1}).textContent).toBe('选币记录');
  expect(screen.getByRole('link', {name:'选币记录'}).getAttribute('aria-current')).toBe('page');
});
it('leaves the market detail title to the page without listing it in primary nav', () => {
  show('/markets/ETH-USDT-SWAP', <h1>ETH-USDT-SWAP</h1>);
  expect(screen.getAllByRole('heading', {level:1})).toHaveLength(1);
  expect(screen.queryByRole('link', {name:'合约'})).toBeNull();
});
it('uses the narrow sheet below 900 without retired status/quality links and closes after navigation', async () => {
  width = 899;
  show('/settings');
  expect(screen.queryByRole('navigation', {name:'主导航'})).toBeNull();
  expect(screen.getByText('short')).toBeTruthy();
  const trigger = screen.getByRole('button', {name:'打开导航'});
  fireEvent.click(trigger);
  const sheet = await screen.findByRole('dialog');
  const nav = within(sheet).getByRole('navigation', {name:'移动导航'});
  expect(within(nav).getAllByRole('link').map(link => link.getAttribute('href'))).toEqual([
    '/desk', '/library', '/picks', '/account', '/settings',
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
it('links MissingPage back to /desk', () => {
  render(<MemoryRouter><MissingPage /></MemoryRouter>);
  expect(screen.getByRole('link', {name:'返回交易台'}).getAttribute('href')).toBe('/desk');
});
it('renders the brand mark image in the top nav and links favicon assets in index.html', () => {
  show('/desk');
  const brandLink = screen.getByRole('link', { name: 'SENTINEL/PERP' });
  const img = brandLink.querySelector('img');
  expect(img?.getAttribute('src')).toBe('/brand/mark-128.png');
  expect(img?.getAttribute('alt')).toBe('');
  const html = readFileSync(path.resolve(process.cwd(), 'index.html'), 'utf8');
  expect(html).toContain('<link rel="icon" type="image/png" sizes="32x32" href="/brand/favicon-32.png" />');
  expect(html).toContain('<link rel="apple-touch-icon" href="/brand/apple-touch-icon.png" />');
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
