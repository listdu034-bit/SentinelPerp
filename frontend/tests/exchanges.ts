import type {
  ExchangeAutoOrderStatus, ExchangeConnection, ExchangeKeyStatus, ExchangeOrderSettings,
} from '../src/signal/exchanges';

export const emptyKey: ExchangeKeyStatus = {
  configured: false, masked_api_key: null, perm: null, ip_bound: null, label: null, saved_at: null,
};
export const savedKey: ExchangeKeyStatus = {
  configured: true, masked_api_key: '••••live', perm: 'read_only,trade', ip_bound: true,
  label: 'fixture', saved_at: '2026-12-10T08:00:00Z',
};

export interface ExchangeListOptions {
  okxOrderSettings?: ExchangeOrderSettings | null;
  binanceOrderSettings?: ExchangeOrderSettings | null;
  orderSettingsAvailable?: boolean;
  okxAutoOrder?: Partial<ExchangeAutoOrderStatus>;
  binanceAutoOrder?: Partial<ExchangeAutoOrderStatus>;
}

export function exchangeList(live = emptyKey, options: ExchangeListOptions = {}): ExchangeConnection[] {
  const apiFields = [{ id: 'api_key', label: 'API Key' }, { id: 'secret_key', label: 'Secret Key' }];
  const passphrase = { id: 'passphrase', label: 'Passphrase' };
  const envs = ['demo', 'live'];
  const status = { demo: emptyKey, live: emptyKey };
  const emptyOrders = { demo: null, live: null };
  const available = options.orderSettingsAvailable ?? true;
  const unsupportedAuto: ExchangeAutoOrderStatus = {
    enabled: false,
    available: false,
    unavailable_reason: '暂未支持',
    enabled_at: null,
    disabled_reason: null,
    service_ok: false,
    last_seen: null,
  };
  const okxAutoLive: ExchangeAutoOrderStatus = {
    enabled: false,
    available,
    unavailable_reason: available ? null : '暂无法读取下单设置',
    enabled_at: null,
    disabled_reason: null,
    service_ok: true,
    last_seen: '2026-12-10T09:59:50Z',
    activity_ok: true,
    open_orders: [],
    recent_skips: [],
    ...options.okxAutoOrder,
  };
  const binanceAutoLive: ExchangeAutoOrderStatus = {
    enabled: false,
    available: false,
    unavailable_reason: '币安下单还没接上',
    enabled_at: null,
    disabled_reason: null,
    service_ok: false,
    last_seen: null,
    ...options.binanceAutoOrder,
  };
  return [
    {
      id: 'okx', name: 'OKX', supported: true, envs, fields: [...apiFields, passphrase],
      status: { ...status, live },
      order_settings: { ...emptyOrders, live: options.okxOrderSettings ?? null },
      order_settings_available: available,
      auto_order: {
        demo: { ...unsupportedAuto, unavailable_reason: '仅实盘支持自动下单' },
        live: okxAutoLive,
      },
    },
    {
      id: 'binance', name: 'Binance', supported: true, envs, fields: apiFields, status,
      order_settings: { ...emptyOrders, live: options.binanceOrderSettings ?? null },
      order_settings_available: available,
      auto_order: { demo: binanceAutoLive, live: binanceAutoLive },
    },
    {
      id: 'bybit', name: 'Bybit', supported: false, envs, fields: apiFields, status,
      order_settings: emptyOrders, order_settings_available: available,
      auto_order: { demo: unsupportedAuto, live: unsupportedAuto },
    },
    {
      id: 'bitget', name: 'Bitget', supported: false, envs, fields: [...apiFields, passphrase], status,
      order_settings: emptyOrders, order_settings_available: available,
      auto_order: { demo: unsupportedAuto, live: unsupportedAuto },
    },
  ];
}
