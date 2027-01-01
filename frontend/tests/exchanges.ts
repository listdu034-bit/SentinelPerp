import type { ExchangeConnection, ExchangeKeyStatus, ExchangeOrderSettings } from '../src/signal/exchanges';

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
}

export function exchangeList(live = emptyKey, options: ExchangeListOptions = {}): ExchangeConnection[] {
  const apiFields = [{ id: 'api_key', label: 'API Key' }, { id: 'secret_key', label: 'Secret Key' }];
  const passphrase = { id: 'passphrase', label: 'Passphrase' };
  const envs = ['demo', 'live'];
  const status = { demo: emptyKey, live: emptyKey };
  const emptyOrders = { demo: null, live: null };
  const available = options.orderSettingsAvailable ?? true;
  return [
    {
      id: 'okx', name: 'OKX', supported: true, envs, fields: [...apiFields, passphrase],
      status: { ...status, live },
      order_settings: { ...emptyOrders, live: options.okxOrderSettings ?? null },
      order_settings_available: available,
    },
    {
      id: 'binance', name: 'Binance', supported: true, envs, fields: apiFields, status,
      order_settings: { ...emptyOrders, live: options.binanceOrderSettings ?? null },
      order_settings_available: available,
    },
    {
      id: 'bybit', name: 'Bybit', supported: false, envs, fields: apiFields, status,
      order_settings: emptyOrders, order_settings_available: available,
    },
    {
      id: 'bitget', name: 'Bitget', supported: false, envs, fields: [...apiFields, passphrase], status,
      order_settings: emptyOrders, order_settings_available: available,
    },
  ];
}
