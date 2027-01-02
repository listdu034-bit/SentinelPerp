// @vitest-environment jsdom
import { afterEach, beforeAll, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import ExchangeSettings from './ExchangeSettings';
import { authHttp } from '../auth';
import { EXCHANGES_QUERY, type ExchangeConnection } from '../signal/exchanges';
import { emptyKey, exchangeList, savedKey } from '../../tests/exchanges';

beforeAll(() => {
  window.matchMedia = vi.fn().mockImplementation(() => ({
    matches: false,
    addListener() {},
    removeListener() {},
    addEventListener() {},
    removeEventListener() {},
  }));
  global.ResizeObserver = class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

let mock: MockAdapter;
let queryClient: QueryClient;

afterEach(() => {
  cleanup();
  queryClient.clear();
  mock.restore();
});

async function mount(exchanges: ExchangeConnection[]) {
  mock = new MockAdapter(authHttp);
  queryClient = new QueryClient();
  mock.onGet('/api/exchanges').reply(200, exchanges);
  render(
    <QueryClientProvider client={queryClient}>
      <ExchangeSettings />
    </QueryClientProvider>,
  );
  await screen.findByRole('region', { name: 'OKX' });
}

it('renders empty order settings with no suggested numbers, hints, and dashes for unset exchanges', async () => {
  await mount(exchangeList(emptyKey));

  for (const name of ['OKX', 'Binance']) {
    const card = within(screen.getByRole('region', { name }));
    const panel = within(card.getByRole('region', { name: '下单设置' }));

    expect(panel.getByText('未设置')).toBeTruthy();
    expect(panel.getByText('已经拿着的也算，满了不开新单')).toBeTruthy();
    expect(panel.getByText('每单自己出的钱（保证金）')).toBeTruthy();
    expect(panel.queryByText('目前只保存，自动下单接上后才会使用。')).toBeNull();
    expect(panel.getByText('自动下单')).toBeTruthy();
    expect(panel.getByText('已关闭')).toBeTruthy();
    const sw = panel.getByRole('switch', { name: '自动下单' }) as HTMLButtonElement;
    expect(sw.getAttribute('aria-checked')).toBe('false');
    expect(sw.disabled).toBe(true);
    if (name === 'Binance') {
      expect(panel.getByText('币安下单还没接上')).toBeTruthy();
    } else {
      expect(panel.getByText('请先保存下单设置')).toBeTruthy();
      expect(panel.getByText('关闭后不开新单，已经开的单继续按规则平掉')).toBeTruthy();
    }

    for (const label of ['同时下几单', '每单金额', '杠杆倍数']) {
      const input = panel.getByLabelText(label) as HTMLInputElement;
      expect(input.value).toBe('');
      expect(input.getAttribute('placeholder')).toBeNull();
    }

    expect(panel.getByText(/每单仓位 =/).textContent).toContain('—');
    expect(panel.getByText(/全部下满要用 =/).textContent).toContain('—');
    expect((panel.getByRole('button', { name: '保存' }) as HTMLButtonElement).disabled).toBe(true);
    expect(panel.queryByRole('alert')).toBeNull();
  }
});

it('renders filled settings, computed totals, saved timestamp, and keeps unsupported cards unchanged', async () => {
  await mount(
    exchangeList(savedKey, {
      okxOrderSettings: {
        max_orders: 4,
        order_usdt: 250,
        leverage: 5,
        updated_at: '2026-12-10T09:30:00Z',
      },
    }),
  );

  const okx = within(screen.getByRole('region', { name: 'OKX' }));
  const okxPanel = within(okx.getByRole('region', { name: '下单设置' }));
  expect(okxPanel.getByText('已设置')).toBeTruthy();
  expect((okxPanel.getByLabelText('同时下几单') as HTMLInputElement).value).toBe('4');
  expect((okxPanel.getByLabelText('每单金额') as HTMLInputElement).value).toBe('250');
  expect((okxPanel.getByLabelText('杠杆倍数') as HTMLInputElement).value).toBe('5');
  expect(okxPanel.getByText(/每单仓位 =/).textContent).toContain('1,250 USDT');
  expect(okxPanel.getByText(/全部下满要用 =/).textContent).toContain('1,000 USDT');
  expect(okxPanel.getByText(/已保存/)).toBeTruthy();
  expect((okxPanel.getByRole('button', { name: '保存' }) as HTMLButtonElement).disabled).toBe(true);

  const binance = within(screen.getByRole('region', { name: 'Binance' }));
  const bnPanel = within(binance.getByRole('region', { name: '下单设置' }));
  expect(bnPanel.getByText('未设置')).toBeTruthy();
  expect((bnPanel.getByLabelText('同时下几单') as HTMLInputElement).value).toBe('');

  for (const name of ['Bybit', 'Bitget']) {
    const unsupported = within(screen.getByRole('region', { name }));
    expect(unsupported.getByText('暂未支持')).toBeTruthy();
    expect(unsupported.queryByRole('region', { name: '下单设置' })).toBeNull();
    expect(unsupported.queryByLabelText('同时下几单')).toBeNull();
    expect(unsupported.queryByRole('button')).toBeNull();
  }
});

it('updates the live computed line and disables save on invalid inputs', async () => {
  await mount(exchangeList(emptyKey));

  const okx = within(screen.getByRole('region', { name: 'OKX' }));
  const panel = within(okx.getByRole('region', { name: '下单设置' }));
  const maxOrders = panel.getByLabelText('同时下几单');
  const orderUsdt = panel.getByLabelText('每单金额');
  const leverage = panel.getByLabelText('杠杆倍数');
  const saveButton = panel.getByRole('button', { name: '保存' }) as HTMLButtonElement;

  fireEvent.change(orderUsdt, { target: { value: '100' } });
  fireEvent.change(leverage, { target: { value: '10' } });
  expect(panel.getByText(/每单仓位 =/).textContent).toContain('1,000 USDT');
  expect(panel.getByText(/全部下满要用 =/).textContent).toContain('—');
  expect(saveButton.disabled).toBe(true);

  fireEvent.change(maxOrders, { target: { value: '3' } });
  expect(panel.getByText(/全部下满要用 =/).textContent).toContain('300 USDT');
  expect(saveButton.disabled).toBe(false);

  // Invalid leverage -> per-order position falls back to dash, alert shown, save disabled.
  fireEvent.change(leverage, { target: { value: '126' } });
  expect(panel.getByText(/每单仓位 =/).textContent).toContain('—');
  expect(panel.getByText(/全部下满要用 =/).textContent).toContain('300 USDT');
  expect(panel.getByRole('alert').textContent).toContain('1–125');
  expect(saveButton.disabled).toBe(true);

  // Invalid max_orders -> total margin falls back to dash.
  fireEvent.change(leverage, { target: { value: '5' } });
  fireEvent.change(maxOrders, { target: { value: '0' } });
  expect(panel.getByText(/每单仓位 =/).textContent).toContain('500 USDT');
  expect(panel.getByText(/全部下满要用 =/).textContent).toContain('—');
  expect(panel.getByRole('alert').textContent).toContain('1–100');
  expect(saveButton.disabled).toBe(true);

  // Invalid amount -> both fall back to dash.
  fireEvent.change(maxOrders, { target: { value: '3' } });
  fireEvent.change(orderUsdt, { target: { value: '-10' } });
  expect(panel.getByText(/每单仓位 =/).textContent).toContain('—');
  expect(panel.getByText(/全部下满要用 =/).textContent).toContain('—');
  expect(panel.getByRole('alert').textContent).toContain('1,000,000');
  expect(saveButton.disabled).toBe(true);
});

it('saves OKX and Binance independently and preserves key status in cache', async () => {
  await mount(exchangeList(savedKey));

  const okx = within(screen.getByRole('region', { name: 'OKX' }));
  const okxKey = within(okx.getByRole('region', { name: '实盘' }));
  const okxPanel = within(okx.getByRole('region', { name: '下单设置' }));
  const binance = within(screen.getByRole('region', { name: 'Binance' }));
  const bnPanel = within(binance.getByRole('region', { name: '下单设置' }));

  expect(okxKey.getByText('••••live')).toBeTruthy();

  fireEvent.change(okxPanel.getByLabelText('同时下几单'), { target: { value: '3' } });
  fireEvent.change(okxPanel.getByLabelText('每单金额'), { target: { value: '120.5' } });
  fireEvent.change(okxPanel.getByLabelText('杠杆倍数'), { target: { value: '5' } });

  let resolveOkx!: (value: [number, Record<string, unknown>]) => void;
  mock.onPut('/api/exchanges/okx/order-settings/live').reply(config => {
    expect(JSON.parse(config.data)).toEqual({
      max_orders: 3,
      order_usdt: 120.5,
      leverage: 5,
    });
    return new Promise(resolve => {
      resolveOkx = resolve;
    });
  });

  fireEvent.click(okxPanel.getByRole('button', { name: '保存' }));
  expect(await okxPanel.findByRole('button', { name: '保存中…' })).toBeTruthy();
  expect((okxPanel.getByRole('button', { name: '保存中…' }) as HTMLButtonElement).disabled).toBe(true);

  resolveOkx([
    200,
    {
      max_orders: 3,
      order_usdt: 120.5,
      leverage: 5,
      updated_at: '2026-12-10T10:00:00Z',
    },
  ]);

  expect(await okxPanel.findByText('已设置')).toBeTruthy();
  expect(okxPanel.getByText(/已保存/)).toBeTruthy();
  expect((okxPanel.getByRole('button', { name: '保存' }) as HTMLButtonElement).disabled).toBe(true);
  // Key status must stay intact in UI and query cache.
  expect(okxKey.getByText('••••live')).toBeTruthy();
  const cachedAfterOkx = queryClient.getQueryData<ExchangeConnection[]>(EXCHANGES_QUERY);
  expect(cachedAfterOkx?.[0]?.status.live.masked_api_key).toBe('••••live');
  expect(cachedAfterOkx?.[0]?.order_settings?.live?.order_usdt).toBe(120.5);
  // Binance remains untouched.
  expect(bnPanel.getByText('未设置')).toBeTruthy();
  expect((bnPanel.getByLabelText('同时下几单') as HTMLInputElement).value).toBe('');

  // Save Binance independently.
  fireEvent.change(bnPanel.getByLabelText('同时下几单'), { target: { value: '2' } });
  fireEvent.change(bnPanel.getByLabelText('每单金额'), { target: { value: '80' } });
  fireEvent.change(bnPanel.getByLabelText('杠杆倍数'), { target: { value: '4' } });
  mock.onPut('/api/exchanges/binance/order-settings/live').reply(config => {
    expect(JSON.parse(config.data)).toEqual({
      max_orders: 2,
      order_usdt: 80,
      leverage: 4,
    });
    return [
      200,
      {
        max_orders: 2,
        order_usdt: 80,
        leverage: 4,
        updated_at: '2026-12-10T10:05:00Z',
      },
    ];
  });

  fireEvent.click(bnPanel.getByRole('button', { name: '保存' }));
  expect(await bnPanel.findByText('已设置')).toBeTruthy();
  expect((okxPanel.getByLabelText('每单金额') as HTMLInputElement).value).toBe('120.5');
});

it('shows inline save error and distinguishes unavailable order settings from unset', async () => {
  await mount(exchangeList(emptyKey, { orderSettingsAvailable: false }));

  const okx = within(screen.getByRole('region', { name: 'OKX' }));
  const panel = within(okx.getByRole('region', { name: '下单设置' }));

  expect(panel.getByText('读取失败')).toBeTruthy();
  expect(panel.queryByText('未设置')).toBeNull();
  expect(panel.getByRole('alert').textContent).toContain('暂无法读取下单设置');

  fireEvent.change(panel.getByLabelText('同时下几单'), { target: { value: '2' } });
  fireEvent.change(panel.getByLabelText('每单金额'), { target: { value: '50' } });
  fireEvent.change(panel.getByLabelText('杠杆倍数'), { target: { value: '3' } });

  mock.onPut('/api/exchanges/okx/order-settings/live').reply(503, {
    error: { message: 'Database unavailable' },
  });
  fireEvent.click(panel.getByRole('button', { name: '保存' }));

  await waitFor(() => {
    expect(panel.getByRole('alert').textContent).toBe('数据库暂不可用，请稍后重试');
  });
  expect((panel.getByRole('button', { name: '保存' }) as HTMLButtonElement).disabled).toBe(false);
});

it('opens confirmation dialog for OKX ON with expected values, avoids optimistic state, and disables switch on unsaved edits', async () => {
  await mount(
    exchangeList(savedKey, {
      okxOrderSettings: {
        max_orders: 4,
        order_usdt: 250,
        leverage: 5,
        updated_at: '2026-12-10T09:30:00Z',
      },
    }),
  );

  const okx = within(screen.getByRole('region', { name: 'OKX' }));
  const okxPanel = within(okx.getByRole('region', { name: '下单设置' }));
  const sw = okxPanel.getByRole('switch', { name: '自动下单' }) as HTMLButtonElement;
  expect(sw.disabled).toBe(false);
  expect(sw.getAttribute('aria-checked')).toBe('false');
  expect(okxPanel.getByText('已关闭')).toBeTruthy();

  // Binance switch is rendered but disabled with reason
  const bn = within(screen.getByRole('region', { name: 'Binance' }));
  const bnPanel = within(bn.getByRole('region', { name: '下单设置' }));
  const bnSw = bnPanel.getByRole('switch', { name: '自动下单' }) as HTMLButtonElement;
  expect(bnSw.disabled).toBe(true);
  expect(bnPanel.getByText('币安下单还没接上')).toBeTruthy();

  // Unsaved edit disables switching ON with "先保存设置"
  const orderUsdtInput = okxPanel.getByLabelText('每单金额');
  fireEvent.change(orderUsdtInput, { target: { value: '300' } });
  expect(sw.disabled).toBe(true);
  expect(okxPanel.getByText('先保存设置')).toBeTruthy();
  fireEvent.change(orderUsdtInput, { target: { value: '250' } });
  expect(sw.disabled).toBe(false);

  // Clicking ON opens confirmation dialog; Cancel makes zero PUTs
  fireEvent.click(sw);
  const dialog = await screen.findByRole('dialog');
  expect(dialog.textContent).toContain(
    '开启后会用真钱在 OKX 自动做空。每单 250 USDT，5 倍，最多同时 4 单。',
  );
  fireEvent.click(within(dialog).getByRole('button', { name: '取消' }));
  await waitFor(() => {
    expect(screen.queryByRole('dialog')).toBeNull();
  });
  expect(mock.history.put).toHaveLength(0);

  // Open again and press Escape -> closes dialog cleanly
  fireEvent.click(sw);
  await screen.findByRole('dialog');
  fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
  await waitFor(() => {
    expect(screen.queryByRole('dialog')).toBeNull();
  });

  // Confirm ON -> sends expected snapshot, NO optimistic state while pending
  let resolvePut!: (value: [number, Record<string, unknown>]) => void;
  mock.onPut('/api/exchanges/okx/auto-order/live').reply(config => {
    expect(JSON.parse(config.data)).toEqual({
      enabled: true,
      confirm: true,
      expected: { max_orders: 4, order_usdt: 250, leverage: 5 },
    });
    return new Promise(resolve => {
      resolvePut = resolve;
    });
  });

  fireEvent.click(sw);
  const dialog2 = await screen.findByRole('dialog');
  fireEvent.click(within(dialog2).getByRole('button', { name: '确认开启' }));
  expect(await within(dialog2).findByRole('button', { name: '开启中…' })).toBeTruthy();
  // Strictly server-driven: switch stays OFF until server answers!
  expect(sw.getAttribute('aria-checked')).toBe('false');
  expect(okxPanel.getByText('已关闭')).toBeTruthy();

  resolvePut([
    200,
    {
      enabled: true,
      available: true,
      unavailable_reason: null,
      enabled_at: '2026-12-10T10:15:00Z',
      disabled_reason: null,
      service_ok: true,
      last_seen: '2026-12-10T10:14:55Z',
    },
  ]);

  await waitFor(() => {
    expect(sw.getAttribute('aria-checked')).toBe('true');
  });
  expect(okxPanel.getByText('已开启')).toBeTruthy();
  expect(screen.queryByRole('dialog')).toBeNull();
});

it('shows server 409 error without flipping switch, shows service-offline warning, and turns OFF immediately without dialog', async () => {
  await mount(
    exchangeList(savedKey, {
      okxOrderSettings: {
        max_orders: 3,
        order_usdt: 100,
        leverage: 4,
        updated_at: '2026-12-10T09:30:00Z',
      },
      okxAutoOrder: {
        enabled: false,
        available: true,
        service_ok: false,
        last_seen: null,
      },
    }),
  );

  const okx = within(screen.getByRole('region', { name: 'OKX' }));
  const okxPanel = within(okx.getByRole('region', { name: '下单设置' }));
  const sw = okxPanel.getByRole('switch', { name: '自动下单' }) as HTMLButtonElement;

  mock.onPut('/api/exchanges/okx/auto-order/live').reply(409, {
    detail: '下单程序没在运行',
  });
  fireEvent.click(sw);
  const dialog = await screen.findByRole('dialog');
  fireEvent.click(within(dialog).getByRole('button', { name: '确认开启' }));
  await waitFor(() => {
    expect(okxPanel.getByRole('alert').textContent).toBe('下单程序没在运行');
  });
  expect(sw.getAttribute('aria-checked')).toBe('false');
  expect(okxPanel.getByText('已关闭')).toBeTruthy();

  // Cleanup & remount with switch ON and service_ok=false
  cleanup();
  queryClient.clear();
  mock.restore();

  await mount(
    exchangeList(savedKey, {
      okxOrderSettings: {
        max_orders: 3,
        order_usdt: 100,
        leverage: 4,
        updated_at: '2026-12-10T09:30:00Z',
      },
      okxAutoOrder: {
        enabled: true,
        available: true,
        enabled_at: '2026-12-10T09:40:00Z',
        service_ok: false,
        last_seen: null,
      },
    }),
  );

  const okx2 = within(screen.getByRole('region', { name: 'OKX' }));
  const okxPanel2 = within(okx2.getByRole('region', { name: '下单设置' }));
  const sw2 = okxPanel2.getByRole('switch', { name: '自动下单' }) as HTMLButtonElement;
  expect(sw2.getAttribute('aria-checked')).toBe('true');
  expect(okxPanel2.getByText('已开启')).toBeTruthy();
  expect(okxPanel2.getByText('已开启，但下单程序没在运行')).toBeTruthy();
  expect(okxPanel2.getByText('关闭后不开新单，已经开的单继续按规则平掉')).toBeTruthy();

  // Even with unsaved form edits, turning OFF remains enabled and sends immediately (no dialog)
  fireEvent.change(okxPanel2.getByLabelText('每单金额'), { target: { value: '120' } });
  expect(sw2.disabled).toBe(false);

  mock.onPut('/api/exchanges/okx/auto-order/live').reply(config => {
    expect(JSON.parse(config.data)).toEqual({ enabled: false, confirm: false });
    return [
      200,
      {
        enabled: false,
        available: true,
        unavailable_reason: null,
        enabled_at: '2026-12-10T09:40:00Z',
        disabled_reason: 'user_stop',
        service_ok: false,
        last_seen: null,
      },
    ];
  });
  fireEvent.click(sw2);
  expect(screen.queryByRole('dialog')).toBeNull();
  await waitFor(() => {
    expect(sw2.getAttribute('aria-checked')).toBe('false');
  });
  expect(okxPanel2.getByText('已关闭')).toBeTruthy();
});

it('displays open V8 orders with lowered leverage reason and recent skip reasons in plain Chinese', async () => {
  await mount(
    exchangeList(savedKey, {
      okxOrderSettings: {
        max_orders: 3,
        order_usdt: 200,
        leverage: 5,
        updated_at: '2026-12-10T09:30:00Z',
      },
      okxAutoOrder: {
        enabled: true,
        available: true,
        enabled_at: '2026-12-10T09:40:00Z',
        service_ok: true,
        open_orders: [
          {
            id: 11,
            symbol: 'SOL-USDT-SWAP',
            binance_symbol: 'SOL-USDT-SWAP',
            status: 'open',
            size: 6,
            filled_sz: 6,
            entry_px: 100.5,
            sl_px: 120.0,
            liq_px: 132.0,
            margin_usdt: 200,
            requested_leverage: 5,
            used_leverage: 3,
            leverage_reason: 'stop_safety_cap',
            leverage_reason_text: '按止损安全距离自动降杠杆',
            opened_at: '2026-12-10T09:45:00Z',
          },
        ],
        recent_skips: [
          {
            id: 12,
            symbol: 'DOGE-USDT-SWAP',
            binance_symbol: 'DOGE-USDT-SWAP',
            status: 'skipped',
            skip_reason: 'slots_full',
            skip_reason_text: '已满仓，未开新单',
            created_at: '2026-12-10T09:50:00Z',
          },
          {
            id: 13,
            symbol: 'XRP-USDT-SWAP',
            binance_symbol: 'XRP-USDT-SWAP',
            status: 'failed',
            skip_reason: null,
            skip_reason_text: '下单失败：Insufficient balance',
            created_at: '2026-12-10T09:52:00Z',
          },
        ],
      },
    }),
  );

  const okx = within(screen.getByRole('region', { name: 'OKX' }));
  const okxPanel = within(okx.getByRole('region', { name: '下单设置' }));
  expect(okxPanel.getByText('当前自动单（1）')).toBeTruthy();
  expect(okxPanel.getByText('SOL')).toBeTruthy();
  expect(okxPanel.getByText('持仓中')).toBeTruthy();
  expect(okxPanel.getByText(/原设 5 倍 → 实开 3 倍（按止损安全距离自动降杠杆）/)).toBeTruthy();
  expect(okxPanel.getByText('最近跳过 / 失败记录')).toBeTruthy();
  expect(okxPanel.getByText('DOGE')).toBeTruthy();
  expect(okxPanel.getByText('已满仓，未开新单')).toBeTruthy();
  expect(okxPanel.getByText('XRP')).toBeTruthy();
  expect(okxPanel.getByText('失败')).toBeTruthy();
  expect(okxPanel.getByText('下单失败：Insufficient balance')).toBeTruthy();
});

it('shows warning when activity_ok is false and refreshes every 15s while keeping unsaved input', async () => {
  await mount(
    exchangeList(savedKey, {
      okxOrderSettings: {
        max_orders: 3,
        order_usdt: 200,
        leverage: 5,
        updated_at: '2026-12-10T09:30:00Z',
      },
      okxAutoOrder: {
        enabled: true,
        available: true,
        service_ok: true,
        activity_ok: false,
        open_orders: [],
        recent_skips: [],
      },
    }),
  );

  const okx = within(screen.getByRole('region', { name: 'OKX' }));
  const okxPanel = within(okx.getByRole('region', { name: '下单设置' }));
  expect(okxPanel.getByRole('alert').textContent).toBe('暂时读不到自动单，请到 OKX 查看');

  cleanup();
  queryClient.clear();
  mock.restore();

  vi.useFakeTimers({ shouldAdvanceTime: true });
  try {
    mock = new MockAdapter(authHttp);
    queryClient = new QueryClient();
    let polls = 0;
    mock.onGet('/api/exchanges').reply(() => {
      polls += 1;
      if (polls === 1) {
        return [
          200,
          exchangeList(savedKey, {
            okxOrderSettings: {
              max_orders: 3,
              order_usdt: 200,
              leverage: 5,
              updated_at: '2026-12-10T09:30:00Z',
            },
            okxAutoOrder: {
              enabled: true,
              available: true,
              service_ok: true,
              activity_ok: true,
              open_orders: [],
              recent_skips: [],
            },
          }),
        ];
      }
      return [
        200,
        exchangeList(savedKey, {
          okxOrderSettings: {
            max_orders: 3,
            order_usdt: 200,
            leverage: 5,
            updated_at: '2026-12-10T09:30:00Z',
          },
          okxAutoOrder: {
            enabled: true,
            available: true,
            service_ok: true,
            activity_ok: true,
            open_orders: [],
            recent_skips: [
              {
                id: 99,
                symbol: 'DOGE-USDT-SWAP',
                binance_symbol: 'DOGE-USDT-SWAP',
                status: 'failed',
                skip_reason: null,
                skip_reason_text: '下单失败：Order rejected',
                created_at: '2026-12-10T09:55:00Z',
              },
            ],
          },
        }),
      ];
    });

    render(
      <QueryClientProvider client={queryClient}>
        <ExchangeSettings />
      </QueryClientProvider>,
    );
    await screen.findByRole('region', { name: 'OKX' });
    const okx2 = within(screen.getByRole('region', { name: 'OKX' }));
    const okxPanel2 = within(okx2.getByRole('region', { name: '下单设置' }));

    // Type unsaved input before 15s refresh fires
    const amountInput = okxPanel2.getByLabelText('每单金额') as HTMLInputElement;
    fireEvent.change(amountInput, { target: { value: '333' } });
    expect(amountInput.value).toBe('333');

    await vi.advanceTimersByTimeAsync(15_200);

    await waitFor(() => {
      expect(polls).toBeGreaterThanOrEqual(2);
      expect(okxPanel2.getByText('下单失败：Order rejected')).toBeTruthy();
    });
    // Unsaved input stays intact across the 15s refresh!
    expect(amountInput.value).toBe('333');
  } finally {
    vi.useRealTimers();
  }
});
