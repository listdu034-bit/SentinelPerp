// @vitest-environment jsdom
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter, useLocation } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { authHttp } from '../auth';
import { EXCHANGES_ENDPOINT, exchangeAccountQuery, exchangePath, type ExchangeAccount } from '../signal/exchanges';
import { manualPath } from '../signal/manualTrading';
import { botPath, type BotTrade } from '../signal/trading';
import { exchangeList, savedKey } from '../../tests/exchanges';
import Account from './Account';

const endpoint = `${exchangePath('okx')}/account`;
const emptyOutcome = { n: 0, tp: 0, sl: 0, time: 0, avg_ret: null };
const empty: ExchangeAccount = {
  env: 'demo', fetched_at: '2026-12-10T08:00:00Z',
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
  mock.onGet(`${botPath}/trades`).reply(200, {
    paused: true, trades: [], summary: { n: 0, win_rate: null, avg_return: null, total_pnl: 0, tp: 0, sl: 0, time: 0,
      real: emptyOutcome, signals: emptyOutcome },
  });
  mock.onGet(`${botPath}/jev`).reply(200, {
    enabled: false,
    order_source: 'rule_top2',
    label: '模拟盘联调（策略未验证）',
    exits_note: '多：止损 −10% + 见顶离场 + 48h；空：止损 min(参考高点, +20%) + 48h；无止盈',
    env: 'demo',
    pct: 0.1,
    max_positions: 2,
    daily_loss_pct: 0.03,
    stopped_reason: null,
    last_run: null,
    open_count: 0,
    today_pnl: 0,
    key_configured: true,
    demo_key_configured: true,
    empty_reason: 'bot_disabled',
    last_decision_status: null,
    last_decision_at: null,
    positions: [],
    closed_trades: [],
    scoreboard: {
      n: 0, tp10: 0, hit_rate: null, avg_ret_24h: null,
      gate_hit_rate: 0.38, gate_min_n: 30, gate_passed: false,
      random_n: 0, random_hit_rate: null, random_avg_ret_24h: null,
      rule_top2_n: 0, rule_top2_hit_rate: null, rule_top2_avg_ret_24h: null,
    },
  });
  mock.onGet(`${botPath}/live-auto`).reply(200, {
    armed: false,
    allow_long: false,
    allow_short: false,
    order_source: 'rule_top2',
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

it('renders the demo balance and all three read-only tables', async () => {
  mock.onGet(endpoint).reply(200, account);
  show();
  expect(await screen.findByText('12,000.00')).toBeTruthy();
  expect(screen.getByText('OKX')).toBeTruthy();
  expect(screen.queryByRole('radiogroup', { name: '交易所' })).toBeNull();
  expect(screen.getByTestId('account-search').textContent).toBe('?exchange=okx&env=demo');
  expect(screen.getByText('−23.40').className).toBe('sg-down');
  expect(screen.getByText(/更新于 \d\d:\d\d:\d\d/)).toBeTruthy();
  const positions = within(screen.getByRole('table', { name: '持仓' }));
  expect(positions.getByText('多')).toBeTruthy();
  expect(positions.getByText('+2.00%').className).toBe('sg-up');
  expect(within(screen.getByRole('table', { name: '挂单' })).getByText('待成交')).toBeTruthy();
  expect(within(screen.getByRole('table', { name: '近 7 天成交' })).getByText('-0.25 USDT')).toBeTruthy();
  expect(screen.getByRole('region', { name: '自动交易记录' })).toBeTruthy();
});

it('shows the paused bot switch alongside demo trade history', async () => {
  mock.onGet(endpoint).reply(200, account);
  show();
  expect(await screen.findByText('已暂停：等待新的信号来源')).toBeTruthy();
  const toggle = await screen.findByRole('switch', { name: '自动交易' }) as HTMLButtonElement;
  expect(toggle.disabled).toBe(true);
  expect(toggle.getAttribute('aria-checked')).toBe('false');
  expect(screen.getByRole('region', { name: '自动交易记录' })).toBeTruthy();
});

it('renders demo bot card with order_source selector, banner, and X2/E1a exits note', async () => {
  mock.onGet(endpoint).reply(200, account);
  const putBodies: Array<Record<string, unknown>> = [];
  mock.onPut(`${botPath}/jev`).reply(config => {
    const body = JSON.parse(config.data);
    putBodies.push(body);
    return [200, body];
  });
  show();
  const botCard = await screen.findByRole('region', { name: '模拟盘自动下单' });
  const ruleRadio = await within(botCard).findByRole('radio', { name: '规则前 2（默认）' });
  expect(within(botCard).getByText('模拟盘联调（策略未验证）')).toBeTruthy();
  expect(screen.queryByRole('region', { name: '实盘自动下单' })).toBeNull();
  expect(
    within(botCard).getByText('多：止损 −10% + 见顶离场 + 48h；空：止损 min(参考高点, +20%) + 48h；无止盈'),
  ).toBeTruthy();
  const jevRadio = within(botCard).getByRole('radio', { name: 'Jev' });
  expect(ruleRadio.getAttribute('aria-checked')).toBe('true');
  expect(jevRadio.getAttribute('aria-checked')).toBe('false');
  fireEvent.click(jevRadio);
  await waitFor(() => {
    expect(putBodies.length).toBe(1);
    expect(putBodies[0].order_source).toBe('jev');
  });
});

it('shows independent empty states for a configured account', async () => {
  mock.onGet(endpoint).reply(200, empty);
  show();
  expect(await screen.findByText('暂无持仓')).toBeTruthy();
  expect(screen.getByText('暂无挂单')).toBeTruthy();
  expect(screen.getByText('近 7 天暂无成交')).toBeTruthy();
});

it.each([1440, 390])('shows the demo and real results at %dpx', async width => {
  const closed: BotTrade = {
    id: 1, signal_hour: empty.fetched_at, symbol: 'BTC-USDT-SWAP', side: 'long',
    condition_name: '持仓增量', entry_px: 100, tp_px: 110, sl_px: 95, exit_px: 95,
    exit_reason: 'tp', pnl_usdt: -50, return_pct: -0.05, ev: 0.02, tp_rate: 0.4,
    trigger_kind: 'tp', trigger_px: 110, funding_usdt: -2.917,
    real_kind: 'sl', real_px: 95, real_at: empty.fetched_at, real_ret: -0.051,
    sig_trade_kind: null, sig_trade_ret: null,
    status: 'closed', skip_reason: null, error: null,
  };
  mock.onGet(endpoint).reply(200, empty);
  mock.onGet(`${botPath}/trades`).reply(200, {
    trades: [closed, { ...closed, id: 2, status: 'skipped', skip_reason: 'full',
      sig_trade_kind: 'time', sig_trade_ret: 0.012 }],
    summary: { n: 1, win_rate: 0, avg_return: -0.05, total_pnl: -50, tp: 1, sl: 0, time: 0,
      real: { ...emptyOutcome, n: 1, sl: 1, avg_ret: -0.051 },
      signals: { ...emptyOutcome, n: 1, time: 1, avg_ret: 0.012 } },
  });
  show(width);
  expect(await screen.findByText('已平仓')).toBeTruthy();
  const history = within(screen.getByRole('region', { name: '自动交易记录' }));
  expect(history.getAllByText('−50.00')).toHaveLength(2);
  expect(history.getByText('每笔期望', { exact: false })).toBeTruthy();
  const anomaly = history.getByText('模拟盘价格异常');
  expect(anomaly.parentElement?.textContent).toContain('止盈');
  expect(anomaly.title).toBe('触发价 110，成交价 95；真实行情未到达该价格');
  expect(history.getByText('止损 −5.1%').title).toContain('不含资金费');
  expect(history.getByTitle(/资金费 −2.9170 USDT/)).toBeTruthy();
  for (const label of ['模拟盘', '真实行情', '全部信号·真实行情']) {
    expect(history.getAllByText(label).some(element => element.tagName === 'DT')).toBe(true);
  }
  if (width === 1440) expect(history.getByRole('columnheader', { name: '真实行情' })).toBeTruthy();
  const details = screen.getByText('未下单的信号 (1)').closest('details');
  expect(details?.open).toBe(false);
  expect(screen.getByText('仓位已满')).toBeTruthy();
  expect(screen.getByText('到期 +1.2%')).toBeTruthy();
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
  mock.onGet(endpoint).reply(404, { detail: '还没有保存模拟盘密钥' });
  show();
  expect(await screen.findByRole('link', { name: '设置 › 交易所' })).toBeTruthy();
  expect(screen.queryByRole('alert')).toBeNull();
});

it('retains the last successful response when OKX becomes unavailable', async () => {
  mock.onGet(endpoint).reply(200, account);
  show();
  expect(await screen.findByText('BTC-USDT-SWAP')).toBeTruthy();
  mock.onGet(endpoint).reply(502, { error: { message: '余额读取失败' } });
  await client.invalidateQueries({ queryKey: exchangeAccountQuery('okx', 'demo') });
  expect((await screen.findByRole('alert')).textContent).toContain('OKX 暂时读不到：余额读取失败');
  expect(screen.getByText('BTC-USDT-SWAP')).toBeTruthy();
});

it('restores the selection from the URL and switches only between connected exchanges', async () => {
  const entries = exchangeList(savedKey).map(exchange => exchange.id === 'bybit'
    ? { ...exchange, supported: true, envs: ['testnet'], status: { testnet: savedKey } }
    : exchange);
  mock.onGet(EXCHANGES_ENDPOINT).reply(200, entries);
  mock.onGet(`${exchangePath('bybit')}/account`).reply(config => {
    expect(config.params).toEqual({ env: 'testnet' });
    return [200, { ...empty, env: 'testnet', balance: { ...empty.balance, total_eq: 500 } }];
  });
  mock.onGet(endpoint).reply(config => {
    expect(config.params).toEqual({ env: 'demo' });
    return [200, account];
  });
  show(1320, '/account?exchange=bybit&env=testnet');
  expect(await screen.findByText('500.00')).toBeTruthy();
  const switcher = within(screen.getByRole('radiogroup', { name: '交易所' }));
  expect((switcher.getByRole('radio', { name: 'Bybit' }) as HTMLInputElement).checked).toBe(true);
  expect(switcher.getAllByRole('radio')).toHaveLength(2);
  fireEvent.click(switcher.getByRole('radio', { name: 'OKX' }));
  expect(await screen.findByText('12,000.00')).toBeTruthy();
  expect(screen.getByTestId('account-search').textContent).toBe('?exchange=okx&env=demo');
});

it('renders cards at phone width', async () => {
  mock.onGet(endpoint).reply(200, account);
  const view = show(390);
  expect(await screen.findByRole('heading', { name: 'BTC-USDT-SWAP' })).toBeTruthy();
  expect(screen.queryByRole('table')).toBeNull();
  expect(view.container.querySelectorAll('.account-card')).toHaveLength(3);
});

it('switches from demo to live without displaying demo data during a slow live response', async () => {
  const entries = exchangeList(savedKey);
  entries[0].status.live = { ...savedKey, perm: 'read_only', ip_bound: true };
  mock.onGet(EXCHANGES_ENDPOINT).reply(200, entries);
  let finishLive!: (response: [number, ExchangeAccount]) => void;
  mock.onGet(endpoint).reply(config => config.params.env === 'demo'
    ? [200, account]
    : new Promise<[number, ExchangeAccount]>(resolve => { finishLive = resolve; }));
  mock.onGet(`${exchangePath('okx')}/contracts`).reply(({ params }) => [200, {
    env: params.env, fetched_at: empty.fetched_at,
    tracked: 3, tradable: params.env === 'demo' ? 1 : 2,
    missing: params.env === 'demo' ? ['ADA-USDT-SWAP', 'XRP-USDT-SWAP'] : ['ADA-USDT-SWAP'],
  }]);
  show(390);
  expect(await screen.findByText('12,000.00')).toBeTruthy();
  expect(await screen.findByText('可交易合约 1 / 3，缺 2 个')).toBeTruthy();
  const switcher = within(screen.getByRole('radiogroup', { name: '交易环境' }));
  const live = (switcher.getByRole('radio', { name: '实盘' }) as HTMLInputElement);
  expect((switcher.getByRole('radio', { name: '模拟盘' }) as HTMLInputElement).checked).toBe(true);
  expect(switcher.getByText('实盘').classList.contains('sg-tag-danger')).toBe(true);
  fireEvent.click(live);
  await waitFor(() => expect(typeof finishLive).toBe('function'));
  expect(live.checked).toBe(true);
  expect(screen.getByTestId('account-search').textContent).toBe('?exchange=okx&env=live');
  expect(screen.getByText('正在读取账户…')).toBeTruthy();
  expect(screen.queryByText('12,000.00')).toBeNull();
  expect(screen.queryByText('BTC-USDT-SWAP')).toBeNull();
  expect(screen.queryByText('可交易合约 1 / 3，缺 2 个')).toBeNull();
  expect(screen.queryByRole('region', { name: '自动交易记录' })).toBeNull();
  expect(await screen.findByRole('region', { name: '实盘自动下单' })).toBeTruthy();
  finishLive([200, { ...empty, env: 'live', balance: { ...empty.balance, total_eq: 34000 } }]);
  expect(await screen.findByText('34,000.00')).toBeTruthy();
  const coverage = await screen.findByText('可交易合约 2 / 3，缺 1 个');
  expect(coverage.closest('details')?.textContent).toContain('ADA');
  expect(coverage.closest('details')?.textContent).not.toContain('ADA-USDT-SWAP');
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
