import { Fragment, useEffect, useRef, useState, type FormEvent } from 'react';
import { Popconfirm } from 'antd';
import * as Dialog from '@radix-ui/react-dialog';
import { useQueryClient } from '@tanstack/react-query';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import {
  EXCHANGES_QUERY, envLabel, exchangeAccountQuery, exchangeContractsQuery, exchangePath, useExchanges,
  type ExchangeAutoOrderStatus, type ExchangeConnection, type ExchangeKeyStatus, type ExchangeOrderSettings,
} from '../signal/exchanges';
import '../signal/signal.css';
import '../signal/exchangeSettings.css';

const emptyStatus: ExchangeKeyStatus = {
  configured: false, masked_api_key: null, perm: null, ip_bound: null, label: null, saved_at: null,
};

const AUTO_DISABLED_REASON_LABELS: Record<string, string> = {
  key_changed: '密钥已变更，已自动关闭',
  stop_missing: '止损缺失，已自动关闭',
  exchange_errors: '连续下单失败，已自动关闭',
  user_stop: '已手动关闭',
};

const AUTO_ORDER_STATUS_LABELS: Record<string, string> = {
  submitting: '提交中',
  pending: '挂单中',
  open: '持仓中',
};

function shortCoinName(symbol: string): string {
  return symbol.replace(/-USDT-SWAP$/, '');
}

function formatPriceBrief(value: number | null): string {
  if (value == null || !Number.isFinite(value)) return '—';
  return value.toLocaleString('en-US', { useGrouping: false, maximumSignificantDigits: 6 });
}

function formatShortTime(iso: string | null): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '—';
  return d.toLocaleString('zh-CN', {
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
  });
}

function defaultAutoOrder(exchange: ExchangeConnection): ExchangeAutoOrderStatus {
  return {
    enabled: false,
    available: false,
    unavailable_reason: exchange.supported ? `${exchange.name}下单还没接上` : '暂未支持',
    enabled_at: null,
    disabled_reason: null,
    service_ok: false,
    last_seen: null,
    activity_ok: true,
    open_orders: [],
    recent_skips: [],
  };
}

interface ParsedField {
  value: number | null;
  error: boolean;
}

function parseIntField(raw: string, min: number, max: number): ParsedField {
  const trimmed = raw.trim();
  if (!trimmed) return { value: null, error: false };
  if (!/^\d+$/.test(trimmed)) return { value: null, error: true };
  const parsed = Number(trimmed);
  if (!Number.isSafeInteger(parsed) || parsed < min || parsed > max) {
    return { value: null, error: true };
  }
  return { value: parsed, error: false };
}

function parseOrderUsdt(raw: string): ParsedField {
  const trimmed = raw.trim();
  if (!trimmed) return { value: null, error: false };
  if (!/^(?:\d+(?:\.\d+)?|\.\d+)$/.test(trimmed)) return { value: null, error: true };
  const parsed = Number(trimmed);
  if (!Number.isFinite(parsed) || parsed <= 0 || parsed > 1000000) {
    return { value: null, error: true };
  }
  return { value: parsed, error: false };
}

function formatUsdt(value: number): string {
  const rounded = Number(value.toFixed(8));
  return rounded.toLocaleString('en-US', { maximumFractionDigits: 8 });
}

function orderDraftFromSaved(saved: ExchangeOrderSettings | null) {
  return saved
    ? {
        maxOrders: String(saved.max_orders),
        orderUsdt: String(saved.order_usdt),
        leverage: String(saved.leverage),
      }
    : { maxOrders: '', orderUsdt: '', leverage: '' };
}

function OrderSettingsSlot({ exchange, env }: { exchange: ExchangeConnection; env: string }) {
  const client = useQueryClient();
  const available = exchange.order_settings_available !== false;
  const saved = available ? (exchange.order_settings?.[env] ?? null) : null;
  const savedSignature = saved
    ? `${saved.max_orders}|${saved.order_usdt}|${saved.leverage}|${saved.updated_at}`
    : '';
  const syncedRef = useRef(savedSignature);
  const syncedDraftRef = useRef(orderDraftFromSaved(saved));
  const [draft, setDraft] = useState(() => orderDraftFromSaved(saved));
  const [saving, setSaving] = useState(false);
  const [notice, setNotice] = useState('');
  const [switchBusy, setSwitchBusy] = useState(false);
  const [switchError, setSwitchError] = useState('');
  const [confirmSnapshot, setConfirmSnapshot] = useState<ExchangeOrderSettings | null>(null);

  useEffect(() => {
    if (savedSignature !== syncedRef.current) {
      const prevSynced = syncedDraftRef.current;
      const userHasEdits =
        draft.maxOrders.trim() !== prevSynced.maxOrders
        || draft.orderUsdt.trim() !== prevSynced.orderUsdt
        || draft.leverage.trim() !== prevSynced.leverage;
      syncedRef.current = savedSignature;
      syncedDraftRef.current = orderDraftFromSaved(saved);
      if (!userHasEdits) {
        setDraft(syncedDraftRef.current);
      }
    }
  }, [savedSignature, saved, draft]);

  const savedDraft = orderDraftFromSaved(saved);
  const hasUnsavedChanges =
    draft.maxOrders.trim() !== savedDraft.maxOrders
    || draft.orderUsdt.trim() !== savedDraft.orderUsdt
    || draft.leverage.trim() !== savedDraft.leverage;

  const autoOrder = exchange.auto_order?.[env] ?? defaultAutoOrder(exchange);
  const autoEnabled = autoOrder.enabled;
  const switchOnBlockedReason = !autoEnabled
    ? (
        !autoOrder.available
          ? (autoOrder.unavailable_reason ?? `${exchange.name}下单还没接上`)
          : hasUnsavedChanges
            ? '先保存设置'
            : !saved
              ? '请先保存下单设置'
              : null
      )
    : null;
  const switchDisabled = switchBusy || (!autoEnabled && switchOnBlockedReason !== null);

  const maxOrders = parseIntField(draft.maxOrders, 1, 100);
  const orderUsdt = parseOrderUsdt(draft.orderUsdt);
  const leverage = parseIntField(draft.leverage, 1, 125);

  const allValid = maxOrders.value != null && orderUsdt.value != null && leverage.value != null;
  const changed = allValid && (
    saved === null
    || maxOrders.value !== saved.max_orders
    || orderUsdt.value !== saved.order_usdt
    || leverage.value !== saved.leverage
  );
  const canSave = !saving && changed;

  const perOrderPosition = orderUsdt.value != null && leverage.value != null
    ? orderUsdt.value * leverage.value
    : null;
  const totalMargin = orderUsdt.value != null && maxOrders.value != null
    ? orderUsdt.value * maxOrders.value
    : null;

  const validationError = maxOrders.error
    ? '同时下几单须为 1–100 的整数。'
    : orderUsdt.error
      ? '每单金额须大于 0 且不超过 1,000,000 USDT。'
      : leverage.error
        ? '杠杆倍数须为 1–125 的整数。'
        : '';
  const alertMessage = notice || validationError || (!available ? '暂无法读取下单设置，请稍后重试。' : '');

  const idPrefix = `order-${exchange.id}-${env}`;
  const maxOrdersId = `${idPrefix}-max-orders`;
  const maxOrdersHintId = `${idPrefix}-max-orders-hint`;
  const orderUsdtId = `${idPrefix}-order-usdt`;
  const orderUsdtHintId = `${idPrefix}-order-usdt-hint`;
  const leverageId = `${idPrefix}-leverage`;
  const switchLabelId = `${idPrefix}-auto-label`;
  const switchDescId = `${idPrefix}-auto-desc`;

  const endpoint = `${exchangePath(exchange.id)}/order-settings/${encodeURIComponent(env)}`;
  const autoOrderEndpoint = `${exchangePath(exchange.id)}/auto-order/${encodeURIComponent(env)}`;

  async function submitAutoOrder(nextEnabled: boolean, expected?: ExchangeOrderSettings) {
    setSwitchBusy(true);
    setSwitchError('');
    try {
      const body = nextEnabled && expected
        ? {
            enabled: true,
            confirm: true,
            expected: {
              max_orders: expected.max_orders,
              order_usdt: expected.order_usdt,
              leverage: expected.leverage,
            },
          }
        : { enabled: false, confirm: false };
      const updated = (await authHttp.put<ExchangeAutoOrderStatus>(autoOrderEndpoint, body)).data;
      setConfirmSnapshot(null);
      await client.cancelQueries({ queryKey: EXCHANGES_QUERY });
      client.setQueryData<ExchangeConnection[]>(EXCHANGES_QUERY, previous => previous?.map(connection =>
        connection.id === exchange.id
          ? {
              ...connection,
              auto_order: { ...connection.auto_order, [env]: updated },
            }
          : connection
      ));
    } catch (error) {
      setConfirmSnapshot(null);
      setSwitchError(errorMessage(error));
      void client.invalidateQueries({ queryKey: EXCHANGES_QUERY });
    } finally {
      setSwitchBusy(false);
    }
  }

  function handleSwitchClick() {
    if (switchDisabled) return;
    setSwitchError('');
    if (autoEnabled) {
      void submitAutoOrder(false);
      return;
    }
    if (!saved) return;
    setConfirmSnapshot(saved);
  }

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!canSave || maxOrders.value == null || orderUsdt.value == null || leverage.value == null) return;
    setSaving(true);
    setNotice('');
    try {
      const savedRow = (await authHttp.put<ExchangeOrderSettings>(endpoint, {
        max_orders: maxOrders.value,
        order_usdt: orderUsdt.value,
        leverage: leverage.value,
      })).data;
      syncedRef.current = `${savedRow.max_orders}|${savedRow.order_usdt}|${savedRow.leverage}|${savedRow.updated_at}`;
      syncedDraftRef.current = orderDraftFromSaved(savedRow);
      setDraft(syncedDraftRef.current);
      await client.cancelQueries({ queryKey: EXCHANGES_QUERY });
      client.setQueryData<ExchangeConnection[]>(EXCHANGES_QUERY, previous => previous?.map(connection =>
        connection.id === exchange.id
          ? {
              ...connection,
              order_settings_available: true,
              order_settings: { ...connection.order_settings, [env]: savedRow },
            }
          : connection
      ));
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setSaving(false);
    }
  }

  const tagText = !available ? '读取失败' : saved ? '已设置' : '未设置';
  const tagClass = !available
    ? 'sg-tag sg-tag-warning'
    : saved
      ? 'sg-tag exchange-order-tag-set'
      : 'sg-tag';

  return <section className="sg-panel exchange-order-card" aria-label="下单设置">
    <header>
      <h4>下单设置</h4>
      <span className={tagClass}>{tagText}</span>
    </header>
    {alertMessage && <div className="sg-inline-error" role="alert">{alertMessage}</div>}
    <form onSubmit={save} autoComplete="off" className="exchange-order-form" noValidate>
      <div className="exchange-order-fields">
        <div className="exchange-order-field">
          <div className="exchange-order-label-col">
            <label htmlFor={maxOrdersId}>同时下几单</label>
            <small id={maxOrdersHintId} className="sg-muted exchange-order-hint">已经拿着的也算，满了不开新单</small>
          </div>
          <div className="exchange-order-input-wrap" data-invalid={maxOrders.error || undefined}>
            <input
              id={maxOrdersId}
              name="max_orders"
              type="text"
              inputMode="numeric"
              autoComplete="off"
              className="sg-number"
              value={draft.maxOrders}
              onChange={event => {
                setNotice('');
                setDraft(previous => ({ ...previous, maxOrders: event.target.value }));
              }}
              aria-describedby={maxOrdersHintId}
              aria-invalid={maxOrders.error || undefined}
              disabled={saving}
            />
            <span className="exchange-order-unit" aria-hidden="true">单</span>
          </div>
        </div>
        <div className="exchange-order-field">
          <div className="exchange-order-label-col">
            <label htmlFor={orderUsdtId}>每单金额</label>
            <small id={orderUsdtHintId} className="sg-muted exchange-order-hint">每单自己出的钱（保证金）</small>
          </div>
          <div className="exchange-order-input-wrap" data-invalid={orderUsdt.error || undefined}>
            <input
              id={orderUsdtId}
              name="order_usdt"
              type="text"
              inputMode="decimal"
              autoComplete="off"
              className="sg-number"
              value={draft.orderUsdt}
              onChange={event => {
                setNotice('');
                setDraft(previous => ({ ...previous, orderUsdt: event.target.value }));
              }}
              aria-describedby={orderUsdtHintId}
              aria-invalid={orderUsdt.error || undefined}
              disabled={saving}
            />
            <span className="exchange-order-unit" aria-hidden="true">USDT</span>
          </div>
        </div>
        <div className="exchange-order-field">
          <div className="exchange-order-label-col">
            <label htmlFor={leverageId}>杠杆倍数</label>
          </div>
          <div className="exchange-order-input-wrap" data-invalid={leverage.error || undefined}>
            <input
              id={leverageId}
              name="leverage"
              type="text"
              inputMode="numeric"
              autoComplete="off"
              className="sg-number"
              value={draft.leverage}
              onChange={event => {
                setNotice('');
                setDraft(previous => ({ ...previous, leverage: event.target.value }));
              }}
              aria-invalid={leverage.error || undefined}
              disabled={saving}
            />
            <span className="exchange-order-unit" aria-hidden="true">倍</span>
          </div>
        </div>
      </div>
      <p className="exchange-order-summary" aria-live="polite">
        <span>每单仓位 = <strong className="sg-number">{perOrderPosition != null ? `${formatUsdt(perOrderPosition)} USDT` : '—'}</strong></span>
        <span className="exchange-order-sep" aria-hidden="true">·</span>
        <span>全部下满要用 = <strong className="sg-number">{totalMargin != null ? `${formatUsdt(totalMargin)} USDT` : '—'}</strong></span>
      </p>
      <div className="exchange-order-actions">
        <button className="sg-button exchange-save-button" type="submit" disabled={!canSave}>
          {saving ? '保存中…' : '保存'}
        </button>
        {saved?.updated_at && (
          <span className="sg-muted exchange-order-saved">
            已保存 <time dateTime={saved.updated_at}>{new Date(saved.updated_at).toLocaleString('zh-CN', { hour12: false })}</time>
          </span>
        )}
      </div>
    </form>
    <div className="exchange-auto-order">
      <div className="exchange-auto-row">
        <div className="exchange-auto-label-col">
          <span id={switchLabelId} className="exchange-auto-label">自动下单</span>
          <span className={autoEnabled ? 'exchange-auto-state is-on' : 'exchange-auto-state'}>
            {autoEnabled ? '已开启' : '已关闭'}
          </span>
        </div>
        <button
          type="button"
          role="switch"
          aria-checked={autoEnabled}
          aria-labelledby={switchLabelId}
          aria-describedby={switchDescId}
          className={autoEnabled ? 'exchange-switch is-on' : 'exchange-switch'}
          disabled={switchDisabled}
          onClick={handleSwitchClick}
        >
          <span className="exchange-switch-thumb" aria-hidden="true" />
        </button>
      </div>
      {switchError && <div className="sg-inline-error exchange-auto-alert" role="alert">{switchError}</div>}
      {autoEnabled && !autoOrder.service_ok && (
        <p className="exchange-auto-warning" role="status">已开启，但下单程序没在运行</p>
      )}
      {!autoEnabled && switchOnBlockedReason && (
        <p id={switchDescId} className="sg-muted exchange-auto-reason">{switchOnBlockedReason}</p>
      )}
      {!autoEnabled && autoOrder.available && autoOrder.disabled_reason && autoOrder.disabled_reason !== 'user_stop' && (
        <p className="sg-muted exchange-auto-reason">
          {AUTO_DISABLED_REASON_LABELS[autoOrder.disabled_reason] ?? autoOrder.disabled_reason}
        </p>
      )}
      {autoOrder.available && (
        <p id={!switchOnBlockedReason ? switchDescId : undefined} className="sg-muted exchange-auto-note">
          关闭后不开新单，已经开的单继续按规则平掉
        </p>
      )}
      {autoOrder.available && autoOrder.activity_ok === false && (
        <div className="sg-inline-error exchange-auto-alert" role="alert">
          暂时读不到自动单，请到 OKX 查看
        </div>
      )}
      {autoOrder.available && autoOrder.activity_ok !== false && (autoOrder.open_orders?.length ?? 0) > 0 && (
        <div className="exchange-auto-activity" aria-label="自动下单实盘持仓">
          <p className="exchange-auto-activity-title">
            当前自动单（{autoOrder.open_orders?.length}）
          </p>
          <ul className="exchange-auto-list">
            {autoOrder.open_orders?.map(order => {
              const lowered =
                order.used_leverage != null
                && order.requested_leverage != null
                && order.used_leverage < order.requested_leverage;
              return (
                <li key={order.id} className="exchange-auto-item">
                  <div className="exchange-auto-item-top">
                    <strong className="sg-number">{shortCoinName(order.symbol)}</strong>
                    <span className="sg-tag">
                      {AUTO_ORDER_STATUS_LABELS[order.status] ?? order.status}
                    </span>
                    {order.margin_usdt != null && (
                      <span className="sg-muted sg-number">
                        {formatUsdt(order.margin_usdt)} USDT
                      </span>
                    )}
                    {order.used_leverage != null && (
                      <span className="sg-muted sg-number">{order.used_leverage} 倍</span>
                    )}
                  </div>
                  <div className="exchange-auto-item-sub sg-muted">
                    <span className="sg-number">
                      开仓 {formatPriceBrief(order.entry_px)} · 止损 {formatPriceBrief(order.sl_px)}
                    </span>
                    {lowered && (
                      <span className="exchange-auto-lev-note">
                        原设 {order.requested_leverage} 倍 → 实开 {order.used_leverage} 倍
                        {order.leverage_reason_text ? `（${order.leverage_reason_text}）` : ''}
                      </span>
                    )}
                  </div>
                </li>
              );
            })}
          </ul>
        </div>
      )}
      {autoOrder.available && autoOrder.activity_ok !== false && (autoOrder.recent_skips?.length ?? 0) > 0 && (
        <div className="exchange-auto-activity" aria-label="最近跳过与失败记录">
          <p className="exchange-auto-activity-title">最近跳过 / 失败记录</p>
          <ul className="exchange-auto-list">
            {autoOrder.recent_skips?.map(skip => {
              const isFailed = skip.status === 'failed';
              return (
                <li key={skip.id} className="exchange-auto-skip-item">
                  <span className="sg-number exchange-auto-skip-coin">
                    {shortCoinName(skip.binance_symbol || skip.symbol)}
                  </span>
                  {isFailed && <span className="sg-tag sg-tag-warning">失败</span>}
                  <span className={isFailed ? 'exchange-auto-skip-reason is-failed' : 'exchange-auto-skip-reason'}>
                    {skip.skip_reason_text}
                  </span>
                  <time className="sg-muted sg-number exchange-auto-skip-time" dateTime={skip.created_at ?? undefined}>
                    {formatShortTime(skip.created_at)}
                  </time>
                </li>
              );
            })}
          </ul>
        </div>
      )}
    </div>
    <Dialog.Root
      open={confirmSnapshot !== null}
      onOpenChange={open => {
        if (!open && !switchBusy) setConfirmSnapshot(null);
      }}
    >
      <Dialog.Portal>
        <Dialog.Overlay className="exchange-auto-dialog-overlay" />
        <Dialog.Content className="sg sg-panel exchange-auto-dialog">
          <Dialog.Title className="exchange-auto-dialog-title">确认开启自动下单</Dialog.Title>
          <Dialog.Description className="exchange-auto-dialog-body">
            {confirmSnapshot
              ? `开启后会用真钱在 ${exchange.name} 自动做空。每单 ${formatUsdt(confirmSnapshot.order_usdt)} USDT，${confirmSnapshot.leverage} 倍，最多同时 ${confirmSnapshot.max_orders} 单。`
              : ''}
          </Dialog.Description>
          <div className="exchange-auto-dialog-actions">
            <Dialog.Close asChild>
              <button type="button" className="sg-button" disabled={switchBusy}>取消</button>
            </Dialog.Close>
            <button
              type="button"
              className="sg-button exchange-auto-confirm-btn"
              disabled={switchBusy}
              onClick={() => {
                if (confirmSnapshot) void submitAutoOrder(true, confirmSnapshot);
              }}
            >
              {switchBusy ? '开启中…' : '确认开启'}
            </button>
          </div>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  </section>;
}

function KeySlot({ exchange, env }: { exchange: ExchangeConnection; env: string }) {
  const client = useQueryClient();
  const [busy, setBusy] = useState<'save' | 'delete'>();
  const [notice, setNotice] = useState('');
  const status = exchange.status[env];
  const label = envLabel(env);
  const live = env === 'live';
  const endpoint = `${exchangePath(exchange.id)}/keys/${encodeURIComponent(env)}`;

  async function updateKeys(action: 'save' | 'delete', values?: Record<string, string>) {
    setBusy(action);
    setNotice('');
    try {
      let status = emptyStatus;
      if (action === 'save') {
        status = (await authHttp.put<ExchangeKeyStatus>(endpoint, values)).data;
      } else {
        await authHttp.delete(endpoint);
      }
      await client.cancelQueries({ queryKey: EXCHANGES_QUERY });
      client.setQueryData<ExchangeConnection[]>(EXCHANGES_QUERY, previous => previous?.map(connection => {
        if (connection.id !== exchange.id) return connection;
        const prevAuto = connection.auto_order?.[env];
        return {
          ...connection,
          status: { ...connection.status, [env]: status },
          auto_order: live && prevAuto?.enabled
            ? {
                ...connection.auto_order,
                [env]: {
                  ...prevAuto,
                  enabled: false,
                  disabled_reason: 'key_changed',
                },
              }
            : connection.auto_order,
        };
      }));
      client.removeQueries({ queryKey: exchangeAccountQuery(exchange.id, env), exact: true });
      client.removeQueries({ queryKey: exchangeContractsQuery(exchange.id, env), exact: true });
      if (live) {
        await client.invalidateQueries({ queryKey: ['desk-balance'] });
      }
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setBusy(undefined);
    }
  }

  function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    const values = Object.fromEntries(exchange.fields.map(({ id }) => [id, String(form.get(id) ?? '').trim()]));
    if (Object.values(values).some(value => !value)) {
      setNotice('请填写所有密钥字段。');
      return;
    }
    void updateKeys('save', values);
  }

  const isBinance = exchange.id === 'binance';
  const permissions = status.perm?.toLowerCase().split(',').map(value => value.trim()) ?? [];
  const canRead = permissions.includes('read') || permissions.includes('read_only');
  const canTrade = permissions.includes('trade');
  return <section className="sg-panel exchange-key-card" aria-label={label}>
    <header><h4>{label}</h4><span className="sg-tag">{status.configured ? '已配置' : '未配置'}</span></header>
    {live && !isBinance && <p className="sg-muted exchange-live-note">自动下单请在右侧下单设置中开启</p>}
    {live && isBinance && <p className="sg-muted exchange-live-note">请使用只读 API 密钥（不要开启交易和提现权限）</p>}
    {notice && <div className="sg-inline-error" role="alert">{notice}</div>}
    {status.configured ? <>
      <dl className="exchange-key-details">
        <dt>{exchange.fields[0]?.label}</dt><dd className="sg-number">{status.masked_api_key}</dd>
        <dt>权限</dt><dd className="exchange-permissions">
          {canRead && <span className="sg-tag">读取</span>}
          {canTrade && <span className="sg-tag">交易</span>}
          {live && canTrade && <small className="sg-muted">交易权限仅用于已开启的实盘自动下单</small>}
          {isBinance && !canTrade && <small className="sg-muted">仅用于只读余额快照</small>}
          {!canRead && !canTrade && '—'}
        </dd>
        {!isBinance && <>
          <dt>IP 绑定</dt><dd>{status.ip_bound ? '已绑定' : <span className="exchange-ip-warning">⚠ 未绑定 IP，建议在 {exchange.name} 绑定服务器出口 IP</span>}</dd>
        </>}
        <dt>保存时间</dt><dd>{status.saved_at ? <time dateTime={status.saved_at}>{new Date(status.saved_at).toLocaleString('zh-CN', { hour12: false })}</time> : '—'}</dd>
      </dl>
      <Popconfirm title={`删除${label}密钥？`} okText="确认删除" cancelText="取消" onConfirm={() => updateKeys('delete')} disabled={!!busy}>
        <button className="sg-button" type="button" disabled={!!busy}>{busy === 'delete' ? '删除中…' : '删除'}</button>
      </Popconfirm>
    </> : <form onSubmit={save} autoComplete="off" className="exchange-key-form">
      <p className="sg-muted">
        {isBinance
          ? '请使用只读 API 密钥（不要开启交易和提现权限）'
          : '查看账户只需勾选"读取"；自动下单另需"交易"；不要勾选"提现"；必须绑定服务器出口 IP'}
      </p>
      {exchange.fields.map(field => <label key={field.id}>
        {field.label}<input type="password" name={field.id} autoComplete="off" required maxLength={128} disabled={!!busy} />
      </label>)}
      <button className="sg-button exchange-save-button" type="submit" disabled={!!busy}>{busy === 'save' ? '验证中…' : '验证并保存'}</button>
    </form>}
  </section>;
}

export default function ExchangeSettings() {
  const section = useRef<HTMLElement>(null);
  const exchanges = useExchanges({ refetchInterval: 15_000 });

  useEffect(() => {
    if (window.location.hash === '#exchanges') section.current?.scrollIntoView?.();
  }, []);

  return <section id="exchanges" className="sg exchange-settings" ref={section} aria-labelledby="exchange-settings-title">
    <h2 id="exchange-settings-title">交易所</h2>
    {exchanges.isPending && <p className="sg-muted" role="status">正在读取交易所…</p>}
    {exchanges.error && <div className="sg-inline-error" role="alert">
      <p>{errorMessage(exchanges.error)}</p>
      <button className="sg-button" onClick={() => void exchanges.refetch()}>重试</button>
    </div>}
    <div className="exchange-list">
      {exchanges.data?.map(exchange => <section
        key={exchange.id}
        className={exchange.supported ? 'sg-panel exchange-card' : 'sg-panel exchange-card exchange-unsupported'}
        aria-label={exchange.name}
      >
        <h3>{exchange.name}</h3>
        {exchange.supported ? (
          <div className="exchange-slots">
            {exchange.envs.filter(env => env === 'live').map(env => (
              <Fragment key={env}>
                <KeySlot exchange={exchange} env={env} />
                <OrderSettingsSlot exchange={exchange} env={env} />
              </Fragment>
            ))}
          </div>
        ) : <span className="sg-tag">暂未支持</span>}
      </section>)}
    </div>
  </section>;
}
