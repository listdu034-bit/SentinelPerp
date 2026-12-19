// @vitest-environment jsdom
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter, useLocation } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { authHttp } from '../auth';
import { EXCHANGES_ENDPOINT, exchangeAccountQuery, exchangePath, type ExchangeAccount } from '../signal/exchanges';
import { manualPath } from '../signal/manualTrading';
import { LIVE_AUTO_ENDPOINT } from '../components/LiveAutoCard';
import { exchangeList, savedKey } from '../../tests/exchanges';
import Account from './Account';

const endpoint = `${exchangePath('okx')}/account`;
const empty: ExchangeAccount = {
  env: 'live', fetched_at: '2026-12-10T08:00:00Z',
  config: { uid_tail: '1234', acct_lv: '2', pos_mode: 'long_short_mode' },
  balance: { total_eq: 12000, avail_usdt: 9600, upl: -23.4 },
  positions: [], orders: [], fills: [],
};
const account: ExchangeAccount = {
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
  mock.onGet(EXCHANGES_ENDPOINT).reply(200, exchangeList(savedKey));
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, {
    armed: false,
    allow_long: false,
    allow_short: false,
    order_source: 'jev',
    auto_leverage: 1,
    pct: 0.05,
    max_notional_usdt: 100,
    max_positions: 2,
    daily_loss_pct: 0.03,
    consecutive_errors: 0,
    disarm_reason: null,
    armed_at: null,
    disarmed_at: null,
    last_run: null,
    key_configured: true,
    jev_key_configured: true,
    open_count: 0,
    today_realized: 0,
    unrealized_pnl: 0,
    positions: [],
    closed_trades: [],
  });
  mock.onGet(`${manualPath}/settings`).reply(200, {
    enabled: true, max_notional_usdt: '20', max_positions: 2, max_leverage: 1, daily_loss_usdt: '10',
  });
  mock.onGet(`${manualPath}/tpsl`).reply(200, []);
  mock.onGet(`${manualPath}/actions`).reply(200, []);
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
  sessionStorage.clear();
});

function Search() {
  return <output data-testid="account-search">{useLocation().search}</output>;
}

function show(width = 1320, path = '/account') {
  vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(width);
  return render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[path]}><Account /><Search /></MemoryRouter></QueryClientProvider>);
}

it('renders the live balance, LiveAutoCard, and all three tables without any demo UI', async () => {
  mock.onGet(endpoint).reply(config => {
    expect(config.params).toEqual({ env: 'live' });
    return [200, account];
  });
  mock.onGet(`${exchangePath('okx')}/contracts`).reply(({ params }) => {
    expect(params).toEqual({ env: 'live' });
    return [200, {
      env: 'live', fetched_at: empty.fetched_at,
      tracked: 3, tradable: 2, missing: ['ADA-USDT-SWAP'],
    }];
  });
  show();
  expect(await screen.findByText('12,000.00')).toBeTruthy();
  expect(screen.getByText('OKX')).toBeTruthy();
  expect(screen.getByText('实盘').classList.contains('sg-tag-danger')).toBe(true);
  expect(screen.queryByRole('radiogroup', { name: '交易所' })).toBeNull();
  expect(screen.queryByRole('radiogroup', { name: '交易环境' })).toBeNull();
  expect(screen.queryByText(/模拟盘/)).toBeNull();
  expect(screen.queryByRole('region', { name: '模拟盘自动下单' })).toBeNull();
  expect(await screen.findByRole('region', { name: '实盘自动下单' })).toBeTruthy();
  expect(screen.getByTestId('account-search').textContent).toBe('?exchange=okx&env=live');
  expect(screen.getByText('−23.40').className).toBe('sg-down');
  expect(screen.getByText(/更新于 \d\d:\d\d:\d\d/)).toBeTruthy();
  const coverage = await screen.findByText('可交易合约 2 / 3，缺 1 个');
  expect(coverage.closest('details')?.textContent).toContain('ADA');
  expect(coverage.closest('details')?.textContent).not.toContain('ADA-USDT-SWAP');
  const positions = within(screen.getByRole('table', { name: '持仓' }));
  expect(positions.getByText('多')).toBeTruthy();
  expect(positions.getByText('+2.00%').className).toBe('sg-up');
  expect(within(screen.getByRole('table', { name: '挂单' })).getByText('待成交')).toBeTruthy();
  expect(within(screen.getByRole('table', { name: '近 7 天成交' })).getByText('-0.25 USDT')).toBeTruthy();
  expect(screen.queryByRole('region', { name: '自动交易记录' })).toBeNull();
});

it('treats demo-only key as disconnected and ignores legacy env=demo order deep links', async () => {
  const demoOnly = exchangeList();
  demoOnly[0].status.demo = { ...savedKey, masked_api_key: '••••demo' };
  mock.onGet(EXCHANGES_ENDPOINT).reply(200, demoOnly);
  show(1320, '/account?env=demo&order=SOL-USDT-SWAP&side=short');
  const link = await screen.findByRole('link', { name: '设置 › 交易所' });
  expect(link.getAttribute('href')).toBe('/settings#exchanges');
  expect(screen.queryByRole('radiogroup', { name: '交易环境' })).toBeNull();
  expect(screen.queryByRole('dialog')).toBeNull();
  expect(screen.queryByText(/模拟盘/)).toBeNull();
  expect(mock.history.get.map(request => request.url)).toEqual([EXCHANGES_ENDPOINT]);
});

it('shows independent empty states for a configured account', async () => {
  mock.onGet(endpoint).reply(200, empty);
  show();
  expect(await screen.findByText('暂无持仓')).toBeTruthy();
  expect(screen.getByText('暂无挂单')).toBeTruthy();
  expect(screen.getByText('近 7 天暂无成交')).toBeTruthy();
});

it('links to settings without requesting an account when no exchanges are connected', async () => {
  mock.onGet(EXCHANGES_ENDPOINT).reply(200, exchangeList());
  show();
  const link = await screen.findByRole('link', { name: '设置 › 交易所' });
  expect(link.getAttribute('href')).toBe('/settings#exchanges');
  expect(screen.queryByRole('alert')).toBeNull();
  expect(mock.history.get.map(request => request.url)).toEqual([EXCHANGES_ENDPOINT]);
});

it('shows the empty state when the key is removed after the exchange list loads', async () => {
  mock.onGet(endpoint).reply(404, { detail: '还没有保存实盘密钥' });
  show();
  expect(await screen.findByRole('link', { name: '设置 › 交易所' })).toBeTruthy();
  expect(screen.queryByRole('alert')).toBeNull();
});

it('retains the last successful response when OKX becomes unavailable', async () => {
  mock.onGet(endpoint).reply(200, account);
  show();
  expect(await screen.findByText('BTC-USDT-SWAP')).toBeTruthy();
  mock.onGet(endpoint).reply(502, { error: { message: '余额读取失败' } });
  await client.invalidateQueries({ queryKey: exchangeAccountQuery('okx', 'live') });
  expect((await screen.findByRole('alert')).textContent).toContain('OKX 暂时读不到：余额读取失败');
  expect(screen.getByText('BTC-USDT-SWAP')).toBeTruthy();
});

it('restores the selection from the URL and switches only between live-connected exchanges', async () => {
  const entries = exchangeList(savedKey).map(exchange => exchange.id === 'bybit'
    ? { ...exchange, supported: true, envs: ['live'], status: { live: savedKey } }
    : exchange);
  mock.onGet(EXCHANGES_ENDPOINT).reply(200, entries);
  mock.onGet(`${exchangePath('bybit')}/account`).reply(config => {
    expect(config.params).toEqual({ env: 'live' });
    return [200, { ...empty, env: 'live', balance: { ...empty.balance, total_eq: 500 } }];
  });
  mock.onGet(endpoint).reply(config => {
    expect(config.params).toEqual({ env: 'live' });
    return [200, account];
  });
  show(1320, '/account?exchange=bybit&env=live');
  expect(await screen.findByText('500.00')).toBeTruthy();
  const switcher = within(screen.getByRole('radiogroup', { name: '交易所' }));
  expect((switcher.getByRole('radio', { name: 'Bybit' }) as HTMLInputElement).checked).toBe(true);
  expect(switcher.getAllByRole('radio')).toHaveLength(2);
  fireEvent.click(switcher.getByRole('radio', { name: 'OKX' }));
  expect(await screen.findByText('12,000.00')).toBeTruthy();
  expect(screen.getByTestId('account-search').textContent).toBe('?exchange=okx&env=live');
});

it('renders cards at phone width', async () => {
  mock.onGet(endpoint).reply(200, account);
  const view = show(390);
  expect(await screen.findByRole('heading', { name: 'BTC-USDT-SWAP' })).toBeTruthy();
  expect(screen.queryByRole('table')).toBeNull();
  expect(view.container.querySelectorAll('.account-card')).toHaveLength(3);
});

it.each(['unknown response', 'network error', 409, 503])(
  'requires a live preview and confirmation and prevents retry after %s', async outcome => {
  const entries = exchangeList(savedKey);
  entries[0].status.live = { ...savedKey, perm: 'read_only,trade', ip_bound: true };
  mock.onGet(EXCHANGES_ENDPOINT).reply(200, entries);
  mock.onGet(endpoint).reply(200, { ...empty, env: 'live' });
  mock.onGet(`${manualPath}/contract`).reply(({ params }) => {
    expect(params).toEqual({ env: 'live', symbol: 'SOL-USDT-SWAP' });
    return [200, { last: '100.13', tick: '0.25', min_notional_usdt: 1, tradable: true, max_leverage: 1 }];
  });
  mock.onPost(`${manualPath}/preview`).reply(({ data, params }) => {
    expect(params).toEqual({ env: 'live' });
    expect(JSON.parse(data)).toEqual({
      action: 'place', symbol: 'SOL-USDT-SWAP', side: 'short', type: 'market',
      notional_usdt: '12', leverage: 1, sl_px: '105.25', tp_px: '90',
    });
    return [200, {
      id: 'preview-fixture', expires_at: new Date(Date.now() + 60000).toISOString(),
      summary: { symbol: 'SOL-USDT-SWAP', side: 'short', size: '1.2', sl_px: '105', tp_px: '90',
        notional_usdt: '12', est_loss_usdt: '0.6', est_fee_usdt: '0.012', warnings: [] },
    }];
  });
  const confirmRequest = mock.onPost(`${manualPath}/confirm`);
  if (outcome === 'network error') {
    confirmRequest.networkError();
  } else {
    confirmRequest.reply(({ params }) => {
      expect(params).toEqual({ env: 'live' });
      return typeof outcome === 'number'
        ? [outcome, { error: { message: '上一笔操作还在处理，请稍后查看记录' } }]
        : [200, { status: 'unknown', error: '结果未确认，请在 OKX 核对', ord_id: null }];
    });
  }
  show(390, '/account?env=live&order=SOL-USDT-SWAP&side=short');
  const dialog = within(await screen.findByRole('dialog'));
  expect(dialog.getByText('实盘 · 真实资金')).toBeTruthy();
  expect((dialog.getByLabelText('合约搜索') as HTMLInputElement).value).toBe('SOL-USDT-SWAP');
  expect((dialog.getByLabelText('方向') as HTMLSelectElement).value).toBe('short');
  await dialog.findByText(/最新价 100.13/);
  expect((dialog.getByLabelText('止损价') as HTMLInputElement).value).toBe('105.25');
  expect((dialog.getByLabelText('止盈价') as HTMLInputElement).value).toBe('90');
  expect(mock.history.post).toHaveLength(0);
  fireEvent.change(dialog.getByLabelText('金额 USDT'), { target: { value: '12' } });
  fireEvent.click(dialog.getByRole('button', { name: '预览下单' }));
  const confirm = await dialog.findByRole('button', { name: '确认实盘下单' });
  expect(confirm.classList.contains('manual-confirm-live')).toBe(true);
  expect(dialog.getByText('止损时约亏 0.6 USDT')).toBeTruthy();
  expect(mock.history.post).toHaveLength(1);
  fireEvent.click(confirm);
  expect(await dialog.findByText('结果未确认，请在 OKX 核对')).toBeTruthy();
  expect(mock.history.post).toHaveLength(2);
  expect(JSON.parse(mock.history.post[1].data)).toEqual({ id: 'preview-fixture' });
  expect(dialog.queryByRole('button', { name: '确认实盘下单' })).toBeNull();
  expect(dialog.queryByRole('button', { name: '返回修改' })).toBeNull();
});

it('keeps emergency stop accessible while the live account read fails and hides order buttons', async () => {
  const entries = exchangeList(savedKey);
  entries[0].status.live = { ...savedKey, perm: 'read_only,trade', ip_bound: true };
  mock.onGet(EXCHANGES_ENDPOINT).reply(200, entries);
  mock.onGet(endpoint).reply(502, { error: { message: '余额读取失败' } });
  show(390, '/account?env=live&order=SOL-USDT-SWAP&side=long');
  expect((await screen.findByRole('alert')).textContent).toContain('余额读取失败');
  const manual = within(screen.getByRole('region', { name: '手动交易' }));
  expect(manual.getByRole('button', { name: '全部停止' })).toBeTruthy();
  expect(await manual.findByLabelText('每个合约上限 USDT')).toBeTruthy();
  expect(manual.queryByRole('button', { name: '下单' })).toBeNull();
  expect(screen.queryByRole('dialog')).toBeNull();
  expect(mock.history.post).toHaveLength(0);
});

it('can preview an isolated net-mode short close in the live slot', async () => {
  const entries = exchangeList(savedKey);
  entries[0].status.live = { ...savedKey, perm: 'read_only,trade', ip_bound: true };
  mock.onGet(EXCHANGES_ENDPOINT).reply(200, entries);
  mock.onGet(endpoint).reply(200, {
    ...empty, env: 'live', config: { ...empty.config, pos_mode: 'net_mode' },
    positions: [{ ...account.positions[0], side: 'short', margin_mode: 'isolated' }],
  });
  mock.onPost(`${manualPath}/preview`).reply(({ data, params }) => {
    expect(JSON.parse(data)).toEqual({ action: 'close', symbol: 'BTC-USDT-SWAP', side: 'short' });
    expect(params).toEqual({ env: 'live' });
    return [200, {
      id: 'close-fixture', expires_at: new Date(Date.now() + 60000).toISOString(),
      summary: { symbol: 'BTC-USDT-SWAP', side: 'short', size: '2', warnings: [] },
    }];
  });
  show(390, '/account?env=live');
  const positions = within(await screen.findByRole('region', { name: '持仓' }));
  fireEvent.click(positions.getByRole('button', { name: '平仓' }));
  const dialog = within(await screen.findByRole('dialog', { name: '平仓' }));
  fireEvent.click(dialog.getByRole('button', { name: '预览平仓' }));
  expect(await dialog.findByRole('button', { name: '确认实盘平仓' })).toBeTruthy();
  expect(mock.history.post).toHaveLength(1);
});

it.each([true, false])('separates the manual trading state from its action when enabled=%s', async enabled => {
  mock.onGet(endpoint).reply(200, account);
  mock.onGet(`${manualPath}/settings`).reply(200, {
    enabled, max_notional_usdt: '20', max_positions: 2, max_leverage: 1, daily_loss_usdt: '10',
  });
  show(390);
  const panel = within(await screen.findByRole('region', { name: '手动交易' }));
  const toggle = await panel.findByRole('switch', { name: enabled ? '停止开仓' : '开启手动交易', checked: enabled });
  expect(panel.getByText(enabled ? '已开启' : '已停止')).toBeTruthy();
  const order = (await panel.findByRole('button', { name: '下单' })) as HTMLButtonElement;
  expect(order.disabled).toBe(!enabled);
  expect(order.title).toBe(enabled ? '' : '请先开启手动交易');
  expect(toggle.closest('form')).toBeTruthy();
  expect(panel.getByRole('button', { name: '保存限制' }).nextElementSibling).toBe(toggle);
  expect(order.parentElement).toBe(panel.getByRole('button', { name: '全部停止' }).parentElement);
});

it('leaves emergency stop available if manual settings fail to load', async () => {
  mock.onGet(endpoint).reply(200, account);
  mock.onGet(`${manualPath}/settings`).reply(502, { error: { message: '暂时读不到设置' } });
  show();
  const panel = within(await screen.findByRole('region', { name: '手动交易' }));
  expect((await panel.findByRole('alert')).textContent).toBe('暂时读不到设置');
  expect((panel.getByRole('button', { name: '全部停止' }) as HTMLButtonElement).disabled).toBe(false);
  expect((panel.getByRole('button', { name: '下单' }) as HTMLButtonElement).disabled).toBe(true);
});

it('shows the cross-margin hint and actions for an isolated position and an entry order', async () => {
  mock.onGet(endpoint).reply(200, {
    ...account,
    positions: [
      account.positions[0],
      { ...account.positions[0], inst_id: 'ETH-USDT-SWAP', margin_mode: 'isolated' },
    ],
    orders: [{ ...account.orders[0], ord_id: '17833', entry: true }],
  });
  show();
  const positions = within(await screen.findByRole('region', { name: '持仓' }));
  expect(positions.getByText('全仓，请在 OKX 操作')).toBeTruthy();
  expect(positions.getAllByRole('button', { name: '平仓' })).toHaveLength(1);
  const orders = within(screen.getByRole('region', { name: '挂单' }));
  expect(orders.getByRole('button', { name: '改单' })).toBeTruthy();
  expect(orders.getByRole('button', { name: '撤单' })).toBeTruthy();
});
