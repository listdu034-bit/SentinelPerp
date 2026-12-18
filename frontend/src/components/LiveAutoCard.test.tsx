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

function renderCard(availUsdt?: number | null) {
  return render(
    <QueryClientProvider client={client}>
      <LiveAutoCard availUsdt={availUsdt} />
    </QueryClientProvider>,
  );
}

it('renders off state, amber banner, fixed rules, and requires exact confirm text to arm', async () => {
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
      pct: body.pct ?? 0.05,
    });
    return [200, state];
  });

  renderCard();
  const card = screen.getByRole('region', { name: '实盘自动下单' });
  expect(
    within(card).getByText('前瞻样本不足（2027-01-25 复查），开启即用真实资金'),
  ).toBeTruthy();
  expect(
    await within(card).findByText(
      '每单保证金 min(可用 5%, 100 USDT) · 1 倍逐仓 · 持仓价值 = 保证金 × 杠杆 · 最多 2 仓 · 日亏 3% 自动停（含浮亏） · 做多止损 -10% + 见顶信号 + 48h · 做空止损 前高或 +20% + 48h',
    ),
  ).toBeTruthy();
  expect(
    within(card).queryByText('杠杆放大盈亏；做空止损最远 +20%，3 倍以内不会先于止损强平'),
  ).toBeNull();
  expect(within(card).getByText('未开启')).toBeTruthy();

  const armBtn = (await within(card).findByRole('button', {
    name: '开启实盘自动交易',
  })) as HTMLButtonElement;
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
      pct: 0.05,
      confirm: LIVE_ARM_CONFIRM_PHRASE,
    });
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
  expect(within(card).getAllByText('SOL').length).toBeGreaterThan(0);
  expect(within(card).getAllByText('BTC').length).toBeGreaterThan(0);
  expect(within(card).getAllByText('止损').length).toBeGreaterThan(0);

  fireEvent.click(within(card).getByRole('button', { name: '停止自动交易' }));
  await waitFor(() => expect(stopCalled).toBe(1));
  expect(await within(card).findByText('已停止（手动停止）')).toBeTruthy();
  expect(within(card).getByText('已停止实盘自动交易（已有持仓不会自动平仓）')).toBeTruthy();
});

it('supports 1x/2x/3x leverage selection, amber note when >1x, and confirm while armed', async () => {
  let state = makeStatus({ armed: false, allow_long: true, auto_leverage: 1 });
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
      pct: body.pct ?? 0.05,
    });
    return [200, state];
  });

  renderCard();
  const card = screen.getByRole('region', { name: '实盘自动下单' });
  const levGroup = await within(card).findByRole('radiogroup', { name: '实盘杠杆倍数' });
  const r1 = within(levGroup).getByRole('radio', { name: '1x' });
  const r2 = within(levGroup).getByRole('radio', { name: '2x' });
  const r3 = within(levGroup).getByRole('radio', { name: '3x' });
  expect(r1.getAttribute('aria-checked')).toBe('true');
  expect(
    within(card).queryByText('杠杆放大盈亏；做空止损最远 +20%，3 倍以内不会先于止损强平'),
  ).toBeNull();

  // Select 2x while disarmed: updates rules line and displays amber note
  fireEvent.click(r2);
  expect(r2.getAttribute('aria-checked')).toBe('true');
  expect(
    within(card).getByText(/每单保证金 min\(可用 5%, 100 USDT\) · 2 倍逐仓 · 持仓价值 = 保证金 × 杠杆/),
  ).toBeTruthy();
  expect(
    within(card).getByText('杠杆放大盈亏；做空止损最远 +20%，3 倍以内不会先于止损强平'),
  ).toBeTruthy();

  // Arm with 2x
  fireEvent.click(within(card).getByRole('button', { name: '开启实盘自动交易' }));
  let dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  expect(within(dialog).getByText(/2 倍逐仓/)).toBeTruthy();
  fireEvent.change(within(dialog).getByLabelText(`请输入「${LIVE_ARM_CONFIRM_PHRASE}」确认`), {
    target: { value: LIVE_ARM_CONFIRM_PHRASE },
  });
  fireEvent.click(within(dialog).getByRole('button', { name: '确认开启' }));
  await waitFor(() => {
    expect(putBodies).toHaveLength(1);
    expect(putBodies[0]).toMatchObject({ enabled: true, auto_leverage: 2 });
  });
  expect(await within(card).findByText('运行中')).toBeTruthy();

  // While armed, clicking 3x requires confirm dialog
  fireEvent.click(r3);
  dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  expect(within(dialog).getByText(/3 倍逐仓/)).toBeTruthy();
  fireEvent.change(within(dialog).getByLabelText(`请输入「${LIVE_ARM_CONFIRM_PHRASE}」确认`), {
    target: { value: LIVE_ARM_CONFIRM_PHRASE },
  });
  fireEvent.click(within(dialog).getByRole('button', { name: '确认开启' }));
  await waitFor(() => {
    expect(putBodies).toHaveLength(2);
    expect(putBodies[1]).toEqual({
      enabled: true,
      allow_long: true,
      allow_short: false,
      order_source: 'jev',
      auto_leverage: 3,
      pct: 0.05,
      confirm: LIVE_ARM_CONFIRM_PHRASE,
    });
  });
});

it('supports adjustable 每单比例 (1-25%, step 0.5), live avail example, and confirm while armed', async () => {
  let state = makeStatus({ armed: false, allow_long: true, auto_leverage: 1, pct: 0.05 });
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
      pct: body.pct,
    });
    return [200, state];
  });

  // Without availUsdt, the live example line is omitted
  renderCard();
  const cardNoAvail = screen.getByRole('region', { name: '实盘自动下单' });
  await within(cardNoAvail).findByLabelText('每单比例');
  expect(within(cardNoAvail).queryByText(/按当前可用/)).toBeNull();
  cleanup();

  // With availUsdt=1000, live example reflects min(avail * pct, 100)
  renderCard(1000);
  const card = screen.getByRole('region', { name: '实盘自动下单' });
  const pctInput = (await within(card).findByLabelText('每单比例')) as HTMLInputElement;
  expect(pctInput.value).toBe('5');
  expect(within(card).getByText('按当前可用 1,000 USDT：每单保证金约 50 USDT')).toBeTruthy();

  // Step +0.5% while disarmed -> 5.5%, example 55 USDT
  fireEvent.click(within(card).getByRole('button', { name: '增加每单比例' }));
  expect(pctInput.value).toBe('5.5');
  expect(
    within(card).getByText(/每单保证金 min\(可用 5\.5%, 100 USDT\) · 1 倍逐仓 · 持仓价值 = 保证金 × 杠杆/),
  ).toBeTruthy();
  expect(within(card).getByText('按当前可用 1,000 USDT：每单保证金约 55 USDT')).toBeTruthy();

  // Direct input 15% -> capped at 100 USDT example
  fireEvent.change(pctInput, { target: { value: '15' } });
  expect(within(card).getByText('按当前可用 1,000 USDT：每单保证金约 100 USDT')).toBeTruthy();

  // Arm with 15%
  fireEvent.click(within(card).getByRole('button', { name: '开启实盘自动交易' }));
  let dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  expect(within(dialog).getByText(/每单 15%/)).toBeTruthy();
  fireEvent.change(within(dialog).getByLabelText(`请输入「${LIVE_ARM_CONFIRM_PHRASE}」确认`), {
    target: { value: LIVE_ARM_CONFIRM_PHRASE },
  });
  fireEvent.click(within(dialog).getByRole('button', { name: '确认开启' }));
  await waitFor(() => {
    expect(putBodies).toHaveLength(1);
    expect(putBodies[0]).toMatchObject({ enabled: true, pct: 0.15 });
  });
  expect(await within(card).findByText('运行中')).toBeTruthy();

  // While armed, stepping pct requires confirm dialog
  const incPctBtn = within(card).getByRole('button', { name: '增加每单比例' }) as HTMLButtonElement;
  await waitFor(() => expect(incPctBtn.disabled).toBe(false));
  fireEvent.click(incPctBtn);
  dialog = await screen.findByRole('dialog', { name: '确认开启实盘自动交易' });
  expect(within(dialog).getByText(/每单 15\.5%/)).toBeTruthy();
  fireEvent.change(within(dialog).getByLabelText(`请输入「${LIVE_ARM_CONFIRM_PHRASE}」确认`), {
    target: { value: LIVE_ARM_CONFIRM_PHRASE },
  });
  fireEvent.click(within(dialog).getByRole('button', { name: '确认开启' }));
  await waitFor(() => {
    expect(putBodies).toHaveLength(2);
    expect(putBodies[1]).toMatchObject({
      enabled: true,
      pct: 0.155,
      confirm: LIVE_ARM_CONFIRM_PHRASE,
    });
  });
});
