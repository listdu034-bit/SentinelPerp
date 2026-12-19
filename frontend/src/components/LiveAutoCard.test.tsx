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
    pct: 0.05,
    max_positions: 5,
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

it('renders off state, uncapped equal-split rules, leverage slider 1..20 with ticks, and arms without pct', async () => {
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
      auto_leverage: body.auto_leverage,
    });
    return [200, state];
  });

  renderCard();
  const card = screen.getByRole('region', { name: '实盘自动下单' });
  const slider = (await within(card).findByRole('slider', {
    name: '杠杆倍数',
  })) as HTMLInputElement;
  expect(
    within(card).getByText('前瞻样本不足（2027-01-25 复查），开启即用真实资金'),
  ).toBeTruthy();
  expect(
    within(card).getByText(
      '每仓保证金 = 总权益 ÷ 5（余额不足按可用）· 1 倍逐仓 · 持仓价值 = 保证金 × 杠杆 · 最多 5 仓 · 日亏 3% 自动停（含浮亏）· 做多止损 -10% + 见顶信号 + 48h · 做空止损 前高或 +20% + 48h',
    ),
  ).toBeTruthy();
  expect(within(card).queryByLabelText('每单比例')).toBeNull();
  expect(within(card).queryByText(/最多 100 USDT/)).toBeNull();
  expect(within(card).queryByText(/3 倍以内不会先于止损强平/)).toBeNull();
  expect(within(card).queryByText(/按当前权益/)).toBeNull();
  expect(within(card).getByText('实际倍数不超过该币在 OKX 的上限')).toBeTruthy();
  expect(within(card).getByText('未开启')).toBeTruthy();

  expect(slider.min).toBe('1');
  expect(slider.max).toBe('20');
  expect(slider.step).toBe('1');
  expect(slider.value).toBe('1');
  expect(slider.getAttribute('aria-valuetext')).toBe('1 倍');
  expect(within(card).getByText('1x')).toBeTruthy();
  const tickTexts = Array.from(card.querySelectorAll('.live-auto-tick')).map(el => el.textContent);
  expect(tickTexts).toEqual(['1', '3', '5', '10', '20']);

  const armBtn = within(card).getByRole('button', {
    name: '开启实盘自动交易',
  }) as HTMLButtonElement;
  expect(armBtn.disabled).toBe(true);

  const longToggle = within(card).getByRole('switch', { name: '允许做多' });
  const shortToggle = within(card).getByRole('switch', { name: '允许做空' });
  expect(longToggle.getAttribute('aria-checked')).toBe('false');
  expect(shortToggle.getAttribute('aria-checked')).toBe('false');

  const srcGroup = within(card).getByRole('radiogroup', { name: '实盘下单来源' });
  const srcRadios = within(srcGroup).getAllByRole('radio');
  expect(srcRadios.map(el => el.textContent)).toEqual(['Jev（默认）', '规则前 2']);
  expect(srcRadios[0].getAttribute('aria-checked')).toBe('true');

  fireEvent.click(longToggle);
  expect(longToggle.getAttribute('aria-checked')).toBe('true');
  expect(armBtn.disabled).toBe(false);

  fireEvent.click(armBtn);
  const dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  expect(within(dialog).getByText(/每仓 = 总权益 ÷ 5（余额不足按可用）/)).toBeTruthy();
  const confirmBtn = within(dialog).getByRole('button', { name: '确认开启' }) as HTMLButtonElement;
  expect(confirmBtn.disabled).toBe(true);

  const input = within(dialog).getByLabelText(`请输入「${LIVE_ARM_CONFIRM_PHRASE}」确认`);
  fireEvent.change(input, { target: { value: '错误口令' } });
  expect(confirmBtn.disabled).toBe(true);

  fireEvent.change(input, { target: { value: LIVE_ARM_CONFIRM_PHRASE } });
  expect(confirmBtn.disabled).toBe(false);

  fireEvent.click(confirmBtn);
  await waitFor(() => {
    expect(putBodies).toHaveLength(1);
    expect(putBodies[0]).toEqual({
      enabled: true,
      allow_long: true,
      allow_short: false,
      order_source: 'jev',
      auto_leverage: 1,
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

it('shows side-specific or combined red liquidation warnings and commits slider changes on release / Enter while armed', async () => {
  let state = makeStatus({
    armed: false,
    allow_long: true,
    allow_short: false,
    auto_leverage: 1,
    max_leverage: 20,
    safe_leverage: { long: 7, short: 4 },
    sizing_mode: 'equal_split',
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
      auto_leverage: body.auto_leverage,
    };
    return [200, state];
  });

  renderCard();
  const card = screen.getByRole('region', { name: '实盘自动下单' });
  const slider = (await within(card).findByRole('slider', { name: '杠杆倍数' })) as HTMLInputElement;

  // Long only at 7x -> safe, no warning
  fireEvent.change(slider, { target: { value: '7' } });
  expect(within(card).getByText('7x')).toBeTruthy();
  expect(slider.getAttribute('aria-valuetext')).toBe('7 倍');
  expect(within(card).queryByRole('alert')).toBeNull();

  // Long only at 8x -> long warning only
  fireEvent.change(slider, { target: { value: '8' } });
  expect(within(card).getByRole('alert').textContent).toBe(
    '做多超过 7x：价格到止损前可能先被强平，亏掉该仓保证金',
  );

  // Enable short too at 10x -> single combined warning line
  fireEvent.click(within(card).getByRole('switch', { name: '允许做空' }));
  fireEvent.change(slider, { target: { value: '10' } });
  expect(within(card).getByRole('alert').textContent).toBe(
    '做多超过 7x、做空超过 4x：价格到止损前可能先被强平，亏掉该仓保证金',
  );

  // Disable long at 5x -> short warning only (> 4x)
  fireEvent.click(within(card).getByRole('switch', { name: '允许做多' }));
  fireEvent.change(slider, { target: { value: '5' } });
  expect(within(card).getByRole('alert').textContent).toBe(
    '做空超过 4x：价格到止损前可能先被强平，亏掉该仓保证金',
  );

  // At 4x with short only -> safe, no warning
  fireEvent.change(slider, { target: { value: '4' } });
  expect(within(card).queryByRole('alert')).toBeNull();

  // Arm with 4x
  fireEvent.click(within(card).getByRole('button', { name: '开启实盘自动交易' }));
  let dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  expect(within(dialog).getByText(/4 倍逐仓/)).toBeTruthy();
  fireEvent.change(within(dialog).getByLabelText(`请输入「${LIVE_ARM_CONFIRM_PHRASE}」确认`), {
    target: { value: LIVE_ARM_CONFIRM_PHRASE },
  });
  fireEvent.click(within(dialog).getByRole('button', { name: '确认开启' }));
  await waitFor(() => {
    expect(putBodies).toHaveLength(1);
    expect(putBodies[0]).toMatchObject({ enabled: true, auto_leverage: 4 });
  });
  expect(await within(card).findByText('运行中')).toBeTruthy();

  // While armed, dragging across multiple ticks does NOT open dialog until release
  fireEvent.change(slider, { target: { value: '6' } });
  fireEvent.change(slider, { target: { value: '10' } });
  expect(screen.queryByRole('dialog')).toBeNull();
  expect(within(card).getByText('10x')).toBeTruthy();

  // Pointer release opens confirm dialog once; Cancel snaps slider back to saved 4x
  fireEvent.mouseUp(slider);
  dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  expect(within(dialog).getByText(/10 倍逐仓/)).toBeTruthy();
  fireEvent.click(within(dialog).getByRole('button', { name: '取消' }));
  expect(screen.queryByRole('dialog')).toBeNull();
  expect(slider.value).toBe('4');

  // Keyboard change + Enter commits while armed
  fireEvent.change(slider, { target: { value: '12' } });
  expect(screen.queryByRole('dialog')).toBeNull();
  fireEvent.keyDown(slider, { key: 'Enter' });
  dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  expect(within(dialog).getByText(/12 倍逐仓/)).toBeTruthy();
  fireEvent.change(within(dialog).getByLabelText(`请输入「${LIVE_ARM_CONFIRM_PHRASE}」确认`), {
    target: { value: LIVE_ARM_CONFIRM_PHRASE },
  });
  fireEvent.click(within(dialog).getByRole('button', { name: '确认开启' }));
  await waitFor(() => {
    expect(putBodies).toHaveLength(2);
    expect(putBodies[1]).toEqual({
      enabled: true,
      allow_long: false,
      allow_short: true,
      order_source: 'jev',
      auto_leverage: 12,
      confirm: LIVE_ARM_CONFIRM_PHRASE,
    });
  });
});

it('shows uncapped equal-split equity example (totalEq or availUsdt fallback) and respects backend fallbacks/overrides', async () => {
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(200, makeStatus({ max_positions: 5 }));

  // totalEq=1200 -> 1200 / 5 = 240 USDT (no 100 USDT cap)
  renderCard({ totalEq: 1200, availUsdt: 800 });
  const cardEq = screen.getByRole('region', { name: '实盘自动下单' });
  await within(cardEq).findByRole('slider', { name: '杠杆倍数' });
  expect(
    within(cardEq).getByText('按当前权益 1,200 USDT：每仓保证金约 240 USDT'),
  ).toBeTruthy();
  cleanup();
  client.clear();

  // Falls back to availUsdt when totalEq is absent, and respects backend max_positions / max_leverage / safe_leverage
  mock.onGet(LIVE_AUTO_ENDPOINT).reply(
    200,
    makeStatus({
      allow_long: true,
      auto_leverage: 7,
      max_positions: 2,
      max_leverage: 15,
      safe_leverage: { long: 6, short: 3 },
    }),
  );
  renderCard({ availUsdt: 500 });
  const cardAvail = screen.getByRole('region', { name: '实盘自动下单' });
  const slider = (await within(cardAvail).findByRole('slider', {
    name: '杠杆倍数',
  })) as HTMLInputElement;
  expect(
    within(cardAvail).getByText('按当前权益 500 USDT：每仓保证金约 250 USDT'),
  ).toBeTruthy();
  expect(
    within(cardAvail).getByText(/每仓保证金 = 总权益 ÷ 2（余额不足按可用）/),
  ).toBeTruthy();
  expect(slider.max).toBe('15');
  expect((await within(cardAvail).findByRole('alert')).textContent).toBe(
    '做多超过 6x：价格到止损前可能先被强平，亏掉该仓保证金',
  );
});
