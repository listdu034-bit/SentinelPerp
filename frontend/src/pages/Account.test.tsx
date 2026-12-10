// @vitest-environment jsdom
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen, within } from '@testing-library/react';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { authHttp } from '../auth';
import { OKX_ACCOUNT_QUERY, OKX_ENDPOINT, type OkxAccount } from '../signal/okx';
import Account from './Account';

const endpoint = `${OKX_ENDPOINT}/account`;
const empty: OkxAccount = {
  env: 'demo', fetched_at: '2026-12-10T08:00:00Z',
  config: { uid_tail: '1234', acct_lv: '2', pos_mode: 'long_short_mode' },
  balance: { total_eq: 12000, avail_usdt: 9600, upl: -23.4 },
  positions: [], orders: [], fills: [],
};
const account: OkxAccount = {
  ...empty,
  positions: [{
    inst_id: 'BTC-USDT-SWAP', side: 'long', size: 2, notional_usd: 2000, avg_px: 98000,
    mark_px: 99000, upl: 20, upl_ratio: 0.02, lever: 3, liq_px: null, margin_mode: 'cross',
  }],
  orders: [{
    inst_id: 'ETH-USDT-SWAP', side: 'sell', pos_side: 'short', ord_type: 'limit', px: 3510,
    sz: 5, filled: 0, state: 'live', created_at: Date.parse(empty.fetched_at),
  }],
  fills: [{
    inst_id: 'SOL-USDT-SWAP', side: 'buy', pos_side: 'long', px: 150, sz: 3,
    fee: -0.25, fee_ccy: 'USDT', ts: Date.parse(empty.fetched_at),
  }],
};
let mock: MockAdapter;
let client: QueryClient;

beforeEach(() => {
  mock = new MockAdapter(authHttp);
  client = new QueryClient();
  vi.stubGlobal('ResizeObserver', class {
    observe() {}
    disconnect() {}
  });
});

afterEach(() => {
  cleanup();
  client.clear();
  mock.restore();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

function show(width = 1320) {
  vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(width);
  return render(<QueryClientProvider client={client}><MemoryRouter><Account /></MemoryRouter></QueryClientProvider>);
}

it('renders the demo balance and all three read-only tables', async () => {
  mock.onGet(endpoint).reply(200, account);
  show();
  expect(await screen.findByText('12,000.00')).toBeTruthy();
  expect(screen.getByText('−23.40').className).toBe('sg-down');
  expect(screen.getByText(/更新于 \d\d:\d\d:\d\d/)).toBeTruthy();
  const positions = within(screen.getByRole('table', { name: '持仓' }));
  expect(positions.getByText('多')).toBeTruthy();
  expect(positions.getByText('+2.00%').className).toBe('sg-up');
  expect(within(screen.getByRole('table', { name: '挂单' })).getByText('待成交')).toBeTruthy();
  expect(within(screen.getByRole('table', { name: '近 7 天成交' })).getByText('-0.25 USDT')).toBeTruthy();
  expect(screen.getByText('只读。当前版本不会下单。')).toBeTruthy();
});

it('shows independent empty states for a configured account', async () => {
  mock.onGet(endpoint).reply(200, empty);
  show();
  expect(await screen.findByText('暂无持仓')).toBeTruthy();
  expect(screen.getByText('暂无挂单')).toBeTruthy();
  expect(screen.getByText('近 7 天暂无成交')).toBeTruthy();
});

it('links to the exchange settings when the demo key is missing', async () => {
  mock.onGet(endpoint).reply(404, { detail: '还没有保存模拟盘密钥' });
  show();
  const link = await screen.findByRole('link', { name: '设置 › OKX 交易所' });
  expect(link.getAttribute('href')).toBe('/settings#okx-exchange');
  expect(screen.queryByRole('alert')).toBeNull();
});

it('retains the last successful response when OKX becomes unavailable', async () => {
  mock.onGet(endpoint).reply(200, account);
  show();
  expect(await screen.findByText('BTC-USDT-SWAP')).toBeTruthy();
  mock.onGet(endpoint).reply(502, { error: { message: '余额读取失败' } });
  await client.invalidateQueries({ queryKey: OKX_ACCOUNT_QUERY });
  expect((await screen.findByRole('alert')).textContent).toContain('OKX 暂时读不到：余额读取失败');
  expect(screen.getByText('BTC-USDT-SWAP')).toBeTruthy();
});

it('renders cards at phone width', async () => {
  mock.onGet(endpoint).reply(200, account);
  const view = show(390);
  expect(await screen.findByRole('heading', { name: 'BTC-USDT-SWAP' })).toBeTruthy();
  expect(screen.queryByRole('table')).toBeNull();
  expect(view.container.querySelectorAll('.account-card')).toHaveLength(3);
});
