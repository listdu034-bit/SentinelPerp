// @vitest-environment jsdom
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import MockAdapter from 'axios-mock-adapter';
import { afterEach, beforeEach, expect, it } from 'vitest';
import { authHttp } from '../auth';
import type { LiveAutoStatusResponse } from '../types';
import LiveAutoCard, {
  LIVE_ARM_CONFIRM_PHRASE,
  LIVE_AUTO_ENDPOINT,
} from './LiveAutoCard';

function makeStatus(overrides: Partial<LiveAutoStatusResponse> = {}): LiveAutoStatusResponse {
  return {
    armed: false,
    allow_long: false,
    allow_short: false,
    order_source: 'jev',
    auto_leverage: 1,
    long_leverage: 1,
    short_leverage: 1,
    pct: 0.05,
    max_positions: 5,
    jev_max_positions: 5,
    daily_loss_pct: 0.03,
    cooldown_hours: 24,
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
    ...overrides,
  };
}

let mock: MockAdapter;
let client: QueryClient;

beforeEach(() => {
  mock = new MockAdapter(authHttp);
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
});

afterEach(() => {
  cleanup();
  client.clear();
  mock.restore();
});

function renderCard(props: { totalEq?: number | null; availUsdt?: number | null } = {}) {
  return render(
    <QueryClientProvider client={client}>
      <LiveAutoCard {...props} />
    </QueryClientProvider>,
  );
}

it('renders off state, dual long/short leverage sliders, three risk steppers, live rules text, and arms', async () => {
  let state = makeStatus();
  const putBodies: Array<Record<string, unknown>> = [];
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(() => [200, state]);
  mock.onPut(LIVE_AUTO_ENDPOINT).reply(config => {
    const body = JSON.parse(config.data);
    putBodies.push(body);
    state = makeStatus({
      armed: body.enabled,
      allow_long: body.allow_long,
      allow_short: body.allow_short,
      order_source: body.order_source,
      auto_leverage: body.long_leverage,
      long_leverage: body.long_leverage,
      short_leverage: body.short_leverage,
      max_positions: body.jev_max_positions,
      jev_max_positions: body.jev_max_positions,
      daily_loss_pct: body.daily_loss_pct,
      cooldown_hours: body.cooldown_hours,
    });
    return [200, state];
  });

  renderCard({ totalEq: 1200 });
  const card = screen.getByRole('region', { name: '实盘自动下单' });
  const longSlider = (await within(card).findByRole('slider', {
    name: '做多杠杆',
  })) as HTMLInputElement;
  const shortSlider = within(card).getByRole('slider', {
    name: '做空杠杆',
  }) as HTMLInputElement;

  expect(within(card).queryByRole('slider', { name: '杠杆倍数' })).toBeNull();
  expect(within(card).queryByLabelText('每单比例')).toBeNull();
  expect(
    within(card).getByText('前瞻样本不足（2027-01-25 复查），开启即用真实资金'),
  ).toBeTruthy();
  expect(
    within(card).getByText(
      '每仓保证金 = 总权益 ÷ 5（余额不足按可用）· 做多 1 倍 / 做空 1 倍逐仓 · 持仓价值 = 保证金 × 杠杆 · 最多 5 仓 · 日亏 3% 自动停（含浮亏）· 冷却 24h · 做多止损 -10% + 见顶信号 + 48h · 做空止损 前高或 +20% + 48h',
    ),
  ).toBeTruthy();
  expect(
    within(card).getByText('按当前权益 1,200 USDT：每仓保证金约 240 USDT'),
  ).toBeTruthy();
  expect(within(card).getByText('实际倍数不超过该币在 OKX 的上限')).toBeTruthy();
  expect(within(card).getByText('未开启')).toBeTruthy();

  expect(longSlider.min).toBe('1');
  expect(longSlider.max).toBe('20');
  expect(shortSlider.min).toBe('1');
  expect(shortSlider.max).toBe('20');
  expect(longSlider.value).toBe('1');
  expect(shortSlider.value).toBe('1');

  // Adjust steppers disarmed -> rules text and equity split update live
  fireEvent.click(within(card).getByRole('button', { name: '减少最多持仓' }));
  fireEvent.click(within(card).getByRole('button', { name: '减少最多持仓' }));
  fireEvent.click(within(card).getByRole('button', { name: '增加日亏停机' }));
  fireEvent.click(within(card).getByRole('button', { name: '减少冷却' }));
  expect(
    within(card).getByText('按当前权益 1,200 USDT：每仓保证金约 400 USDT'),
  ).toBeTruthy();
  expect(
    within(card).getByText(
      /每仓保证金 = 总权益 ÷ 3（余额不足按可用）· 做多 1 倍 \/ 做空 1 倍逐仓 · 持仓价值 = 保证金 × 杠杆 · 最多 3 仓 · 日亏 4% 自动停（含浮亏）· 冷却 23h/,
    ),
  ).toBeTruthy();

  const armBtn = within(card).getByRole('button', {
    name: '开启实盘自动交易',
  }) as HTMLButtonElement;
  expect(armBtn.disabled).toBe(true);

  fireEvent.click(within(card).getByRole('switch', { name: '允许做多' }));
  fireEvent.change(longSlider, { target: { value: '7' } });
  fireEvent.change(shortSlider, { target: { value: '4' } });
  expect(armBtn.disabled).toBe(false);

  fireEvent.click(armBtn);
  const dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  expect(within(dialog).getByText(/每仓 = 总权益 ÷ 3/)).toBeTruthy();
  expect(within(dialog).getByText(/做多 7 倍 \/ 做空 4 倍逐仓/)).toBeTruthy();
  const confirmBtn = within(dialog).getByRole('button', { name: '确认开启' }) as HTMLButtonElement;
  expect(confirmBtn.disabled).toBe(true);

  const input = within(dialog).getByLabelText(`请输入「${LIVE_ARM_CONFIRM_PHRASE}」确认`);
  fireEvent.change(input, { target: { value: LIVE_ARM_CONFIRM_PHRASE } });
  fireEvent.click(confirmBtn);
  await waitFor(() => {
    expect(putBodies).toHaveLength(1);
    expect(putBodies[0]).toEqual({
      enabled: true,
      allow_long: true,
      allow_short: false,
      order_source: 'jev',
      long_leverage: 7,
      short_leverage: 4,
      jev_max_positions: 3,
      daily_loss_pct: 0.04,
      cooldown_hours: 23,
      confirm: LIVE_ARM_CONFIRM_PHRASE,
    });
    expect('pct' in putBodies[0]).toBe(false);
  });
  expect(await within(card).findByText('运行中')).toBeTruthy();
});

it('renders disarm reason pill, active/closed trades, and stop button works', async () => {
  let stopCalled = 0;
  let current = makeStatus({
    armed: false,
    disarm_reason: 'daily_stop',
    open_count: 1,
    today_realized: -12.5,
    unrealized_pnl: -18.2,
    positions: [
      {
        id: 10,
        symbol: 'SOL-USDT-SWAP',
        side: 'long',
        status: 'open',
        entry_time: '2026-12-18T08:00:00Z',
        entry_px: 168.5,
        current_px: 165.0,
        size: 0.5,
        sl_px: 151.65,
        pnl_usdt: -18.2,
        return_pct: -0.02,
        source: 'rule_top2',
        exit_status: 'none',
        exit_signal: null,
        exit_signal_label: null,
      },
    ],
    closed_trades: [
      {
        id: 9,
        symbol: 'BTC-USDT-SWAP',
        side: 'short',
        entry_time: '2026-12-17T08:00:00Z',
        closed_at: '2026-12-18T06:00:00Z',
        entry_px: 98000,
        exit_px: 99200,
        sl_px: 100500,
        exit_reason: 'sl',
        exit_signal: null,
        exit_signal_label: null,
        pnl_usdt: -12.5,
        return_pct: -0.125,
        source: 'rule_top2',
      },
    ],
  });
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(() => [200, current]);
  mock.onPost(`${LIVE_AUTO_ENDPOINT}/stop`).reply(() => {
    stopCalled += 1;
    current = { ...current, armed: false, disarm_reason: 'user_stop' };
    return [200, { armed: false, disarm_reason: 'user_stop' }];
  });

  renderCard();
  const card = screen.getByRole('region', { name: '实盘自动下单' });
  expect(await within(card).findByText('已自动停止（原因: 日内止损）')).toBeTruthy();
  expect(within(card).getByText('当前自动持仓 1/5')).toBeTruthy();
  expect(within(card).getAllByText('SOL').length).toBeGreaterThan(0);
  expect(within(card).getAllByText('BTC').length).toBeGreaterThan(0);
  expect(within(card).getAllByText('止损').length).toBeGreaterThan(0);

  fireEvent.click(within(card).getByRole('button', { name: '停止自动交易' }));
  await waitFor(() => expect(stopCalled).toBe(1));
  expect(await within(card).findByText('已停止（手动停止）')).toBeTruthy();
  expect(within(card).getByText('已停止实盘自动交易（已有持仓不会自动平仓）')).toBeTruthy();
});

it('shows per-slider safe warnings and requires confirm ONLY on risk increases while armed', async () => {
  let state = makeStatus({
    armed: true,
    allow_long: true,
    allow_short: true,
    long_leverage: 6,
    short_leverage: 4,
    auto_leverage: 6,
    max_positions: 4,
    jev_max_positions: 4,
    daily_loss_pct: 0.05,
    cooldown_hours: 24,
    max_leverage: 20,
    safe_leverage: { long: 7, short: 4 },
  });
  const putBodies: Array<Record<string, unknown>> = [];
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(() => [200, state]);
  mock.onPut(LIVE_AUTO_ENDPOINT).reply(config => {
    const body = JSON.parse(config.data);
    putBodies.push(body);
    state = {
      ...state,
      armed: body.enabled,
      allow_long: body.allow_long,
      allow_short: body.allow_short,
      order_source: body.order_source,
      auto_leverage: body.long_leverage,
      long_leverage: body.long_leverage,
      short_leverage: body.short_leverage,
      max_positions: body.jev_max_positions,
      jev_max_positions: body.jev_max_positions,
      daily_loss_pct: body.daily_loss_pct,
      cooldown_hours: body.cooldown_hours,
    };
    return [200, state];
  });

  renderCard();
  const card = screen.getByRole('region', { name: '实盘自动下单' });
  const longSlider = (await within(card).findByRole('slider', {
    name: '做多杠杆',
  })) as HTMLInputElement;
  const shortSlider = within(card).getByRole('slider', {
    name: '做空杠杆',
  }) as HTMLInputElement;

  // Initially 6x long / 4x short -> no warnings
  expect(within(card).queryByRole('alert')).toBeNull();

  // Raising long slider above 7x while armed -> red warning + confirm on release
  fireEvent.change(longSlider, { target: { value: '10' } });
  expect(within(card).getByRole('alert').textContent).toBe(
    '做多超过 7x：价格到止损前可能先被强平，亏掉该仓保证金',
  );
  expect(screen.queryByRole('dialog')).toBeNull();
  fireEvent.mouseUp(longSlider);
  let dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  fireEvent.click(within(dialog).getByRole('button', { name: '取消' }));
  expect(screen.queryByRole('dialog')).toBeNull();
  expect(longSlider.value).toBe('6');

  // Raising short slider above 4x while armed -> red warning + confirm on Enter
  fireEvent.change(shortSlider, { target: { value: '6' } });
  expect(within(card).getByRole('alert').textContent).toBe(
    '做空超过 4x：价格到止损前可能先被强平，亏掉该仓保证金',
  );
  fireEvent.keyDown(shortSlider, { key: 'Enter' });
  dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  fireEvent.change(within(dialog).getByLabelText(`请输入「${LIVE_ARM_CONFIRM_PHRASE}」确认`), {
    target: { value: LIVE_ARM_CONFIRM_PHRASE },
  });
  fireEvent.click(within(dialog).getByRole('button', { name: '确认开启' }));
  await waitFor(() => {
    expect(putBodies).toHaveLength(1);
    expect(putBodies[0]).toMatchObject({
      long_leverage: 6,
      short_leverage: 6,
      confirm: LIVE_ARM_CONFIRM_PHRASE,
    });
  });

  // Risk DECREASES while armed need NO confirm dialog:
  // 1) Lower short leverage 6 -> 3
  fireEvent.change(shortSlider, { target: { value: '3' } });
  fireEvent.mouseUp(shortSlider);
  await waitFor(() => {
    expect(putBodies).toHaveLength(2);
    expect(putBodies[1]).toMatchObject({ short_leverage: 3 });
    expect('confirm' in putBodies[1]).toBe(false);
  });
  expect(screen.queryByRole('dialog')).toBeNull();

  // 2) Lower max positions 4 -> 3 (no confirm)
  fireEvent.click(within(card).getByRole('button', { name: '减少最多持仓' }));
  await waitFor(() => {
    expect(putBodies).toHaveLength(3);
    expect(putBodies[2]).toMatchObject({ jev_max_positions: 3 });
    expect('confirm' in putBodies[2]).toBe(false);
  });

  // 3) Raise cooldown 24 -> 25 (less risk -> no confirm)
  fireEvent.click(within(card).getByRole('button', { name: '增加冷却' }));
  await waitFor(() => {
    expect(putBodies).toHaveLength(4);
    expect(putBodies[3]).toMatchObject({ cooldown_hours: 25 });
    expect('confirm' in putBodies[3]).toBe(false);
  });

  // 4) Lower cooldown 25 -> 24 (more risk -> opens confirm!)
  fireEvent.click(within(card).getByRole('button', { name: '减少冷却' }));
  dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  expect(within(dialog).getByText(/冷却 24h/)).toBeTruthy();
  fireEvent.click(within(dialog).getByRole('button', { name: '取消' }));
});

it('falls back to availUsdt and respects backend overrides for safe_leverage and max_leverage', async () => {
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(
    200,
    makeStatus({
      allow_long: true,
      long_leverage: 7,
      short_leverage: 4,
      max_positions: 2,
      jev_max_positions: 2,
      max_leverage: 15,
      safe_leverage: { long: 6, short: 3 },
    }),
  );
  renderCard({ availUsdt: 500 });
  const card = screen.getByRole('region', { name: '实盘自动下单' });
  const longSlider = (await within(card).findByRole('slider', {
    name: '做多杠杆',
  })) as HTMLInputElement;
  expect(
    within(card).getByText('按当前权益 500 USDT：每仓保证金约 250 USDT'),
  ).toBeTruthy();
  expect(
    within(card).getByText(/每仓保证金 = 总权益 ÷ 2（余额不足按可用）/),
  ).toBeTruthy();
  expect(longSlider.max).toBe('15');
  const alerts = within(card).getAllByRole('alert');
  expect(alerts.map(a => a.textContent)).toEqual([
    '做多超过 6x：价格到止损前可能先被强平，亏掉该仓保证金',
    '做空超过 3x：价格到止损前可能先被强平，亏掉该仓保证金',
  ]);
});

it('shows OKX account disabled banner and locks arming controls when trading_disabled is true', async () => {
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(
    200,
    makeStatus({
      venue: 'binance',
      trading_disabled: true,
      trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
      armed: false,
      allow_long: true,
      allow_short: false,
    }),
  );
  renderCard({ totalEq: 12000 });
  const card = screen.getByRole('region', { name: '实盘自动下单' });
  expect(await within(card).findByText('OKX 账户 · 交易已停用：当前数据源为币安，OKX 下单已停用')).toBeTruthy();
  expect(within(card).getByText('OKX 账户')).toBeTruthy();
  expect(within(card).getByText('交易已停用')).toBeTruthy();

  const armBtn = within(card).getByRole('button', { name: '开启实盘自动交易' }) as HTMLButtonElement;
  const stopBtn = within(card).getByRole('button', { name: '停止自动交易' }) as HTMLButtonElement;
  const longSwitch = within(card).getByRole('switch', { name: '允许做多' }) as HTMLButtonElement;
  const shortSwitch = within(card).getByRole('switch', { name: '允许做空' }) as HTMLButtonElement;
  const longSlider = within(card).getByRole('slider', { name: '做多杠杆' }) as HTMLInputElement;
  expect(armBtn.disabled).toBe(true);
  expect(stopBtn.disabled).toBe(true);
  expect(longSwitch.disabled).toBe(true);
  expect(shortSwitch.disabled).toBe(true);
  expect(longSlider.disabled).toBe(true);

  // If already armed, stop button remains accessible even when trading_disabled is true.
  cleanup();
  client.clear();
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(
    200,
    makeStatus({
      venue: 'binance',
      trading_disabled: true,
      trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
      armed: true,
      allow_long: true,
    }),
  );
  renderCard({ totalEq: 12000 });
  const armedCard = screen.getByRole('region', { name: '实盘自动下单' });
  await within(armedCard).findByText('OKX 账户');
  const armedStop = within(armedCard).getByRole('button', { name: '停止自动交易' }) as HTMLButtonElement;
  expect(armedStop.disabled).toBe(false);
});
