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
    expect(panel.getByText('目前只保存，自动下单接上后才会使用。')).toBeTruthy();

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
