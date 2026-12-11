import { useEffect, useRef, useState, type FormEvent, type ReactNode } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import * as Dialog from '@radix-ui/react-dialog';
import { Popconfirm } from 'antd';
import { isAxiosError } from 'axios';
import { authHttp } from '../auth';
import { errorMessage } from '../api';
import AccountRows, { type Column } from './AccountRows';
import { exchangeAccountQuery } from '../signal/exchanges';
import {
  manualActionLabels, manualKey, manualPath, useManualQuery,
  type ManualAction, type ManualAuditItem, type ManualContract, type ManualPreview, type ManualResult,
  type ManualSettings, type ManualSide, type ManualTPSL,
} from '../signal/manualTrading';
import '../signal/manualTrading.css';

export interface ManualDraft {
  action: ManualAction;
  symbol?: string;
  side?: ManualSide;
  ordId?: string;
  algoId?: string;
  px?: number | null;
  size?: number | null;
  sl?: string | null;
  tp?: string | null;
}

const statusLabels = {
  preview: '待确认', ok: '已提交', rejected: '已拒绝', expired: '已过期',
  unknown: '结果未确认，请在 OKX 核对', sending: '结果未确认，请在 OKX 核对',
};
const directionLabel = (side: ManualSide | null | undefined) => side === 'long' ? '做多' : side === 'short' ? '做空' : '—';
const format = new Intl.NumberFormat('en-US', { maximumFractionDigits: 8 });
const show = (value: string | number | undefined) => value == null ? '—' : format.format(Number(value));

function ManualPanel({ env, settings, settingsError, refresh, openOrder }: {
  env: string; settings?: ManualSettings; settingsError: unknown; refresh: () => void; openOrder?: () => void;
}) {
  const form = useRef<HTMLFormElement>(null);
  const inFlight = useRef(false);
  const stopInFlight = useRef(false);
  const [busy, setBusy] = useState(false);
  const [stopping, setStopping] = useState(false);
  const [notice, setNotice] = useState('');
  const [error, setError] = useState('');

  async function update(enabled: boolean, stop = false) {
    const active = stop ? stopInFlight : inFlight;
    const setWorking = stop ? setStopping : setBusy;
    if (active.current || (!stop && (stopInFlight.current || (enabled && !form.current?.reportValidity())))) return;
    active.current = true;
    setWorking(true);
    setError('');
    setNotice('');
    try {
      if (stop) {
        const { data } = await authHttp.post<{ cancelled: string[]; failed: { ord_id: string | null; error: string }[] }>(
          `${manualPath}/stop`, undefined, { params: { env } },
        );
        setNotice(`手动交易已停止，已提交 ${data.cancelled.length} 笔开仓挂单的撤单请求`);
        if (data.failed.length) {
          setError(data.failed.map(item => item.ord_id ? `${item.ord_id}：${item.error}` : item.error).join('；'));
        }
      } else {
        const fields = new FormData(form.current!);
        await authHttp.put(`${manualPath}/settings`, {
          enabled,
          max_notional_usdt: fields.get('max_notional_usdt'),
          max_positions: Number(fields.get('max_positions')),
          max_leverage: Number(fields.get('max_leverage')),
          daily_loss_usdt: fields.get('daily_loss_usdt'),
        }, { params: { env } });
      }
      refresh();
    } catch (cause) {
      setError(errorMessage(cause));
      if (stop) refresh();
    } finally {
      setWorking(false);
      active.current = false;
    }
  }

  return <section aria-label="手动交易" className="sg-panel account-section manual-panel">
    <header className="manual-panel-header">
      <div className="manual-panel-heading">
        <h2>手动交易</h2>
        {settings && <span className={`sg-tag${settings.enabled ? ' manual-enabled' : ''}`}>
          {settings.enabled ? '已开启' : '已停止'}
        </span>}
      </div>
      <div className="manual-header-actions">
        {openOrder && <button className="sg-button manual-order-primary" type="button"
          onClick={openOrder} disabled={!settings?.enabled || stopping}
          title={settings?.enabled === false ? '请先开启手动交易' : undefined}>下单</button>}
        <Popconfirm title="停止手动交易，并撤销该账户的开仓挂单？" okText="确认停止" cancelText="取消"
          onConfirm={() => update(false, true)} disabled={stopping}>
          <button type="button" className="sg-button manual-danger" disabled={stopping}>全部停止</button>
        </Popconfirm>
      </div>
    </header>
    <div className="manual-content">
      {!!settingsError && <p role="alert" className="sg-inline-error">{errorMessage(settingsError)}</p>}
      {settings && <form ref={form} className="manual-limits" onSubmit={event => { event.preventDefault(); void update(settings.enabled); }}>
        <label>每个合约上限 USDT<input name="max_notional_usdt" type="number" min="0.01" step="any" required defaultValue={settings.max_notional_usdt} /></label>
        <label>最多仓位<input name="max_positions" type="number" min="1" max="2147483647" required defaultValue={settings.max_positions} /></label>
        <label>最大杠杆<input name="max_leverage" type="number" min="1" max="5" required defaultValue={settings.max_leverage} /></label>
        <label>当日亏损上限 USDT<input name="daily_loss_usdt" type="number" min="0.01" step="any" required defaultValue={settings.daily_loss_usdt} /></label>
        <div className="manual-limit-actions">
          <button className="sg-button" type="submit" disabled={busy || stopping}>保存限制</button>
          <Popconfirm title={settings.enabled ? '停止新开仓？' : `开启${env === 'live' ? '实盘' : '模拟盘'}手动交易？`}
            okText="确认" cancelText="取消" onConfirm={() => update(!settings.enabled)} disabled={busy || stopping}>
            <button className="sg-button" type="button" role="switch" aria-checked={settings.enabled}
              disabled={busy || stopping}>{settings.enabled ? '停止开仓' : '开启手动交易'}</button>
          </Popconfirm>
        </div>
      </form>}
      {notice && <p role="status">{notice}</p>}
      {error && <p className="sg-inline-error" role="alert">{error}</p>}
    </div>
  </section>;
}

function Input({ name, label, value, required = false, max, digits = 'any' }: {
  name: string; label: string; value?: string | number | null; required?: boolean; max?: number; digits?: string;
}) {
  return <label>{label}<input name={name} type="number" min={0} max={max} step={digits}
    defaultValue={value ?? ''} required={required} /></label>;
}

function PreviewNumbers({ summary }: { summary: ManualPreview['summary'] }) {
  return <>
    <dl className="manual-numbers">
      <div><dt>合约</dt><dd>{summary.symbol}</dd></div>
      <div><dt>方向</dt><dd>{directionLabel(summary.side)}</dd></div>
      {([
        ['数量（张）', summary.size], ['参考价格', summary.price], ['名义金额 USDT', summary.notional_usdt],
        ['预计保证金 USDT', summary.margin_usdt], ['杠杆', summary.leverage], ['预计手续费 USDT', summary.est_fee_usdt],
        ['止损价', summary.sl_px], ['止盈价', summary.tp_px], ['止损距离 %', summary.sl_distance_pct],
        ['止盈距离 %', summary.tp_distance_pct], ['止盈时预计盈利 USDT', summary.est_profit_usdt],
      ] as const).filter(([, value]) => value != null).map(([label, value]) =>
        <div key={label}><dt>{label}</dt><dd>{show(value)}</dd></div>)}
    </dl>
    {summary.est_loss_usdt != null && <p className="manual-danger">止损时约亏 {show(summary.est_loss_usdt)} USDT</p>}
    {summary.warnings.map(warning => <p className="sg-muted" key={warning}>{warning}</p>)}
  </>;
}

function defaultTrigger(price: number, tick: string | number | undefined, roundUp: boolean) {
  const step = Number(tick);
  if (!Number.isFinite(step) || step <= 0) return '';
  const [mantissa, exponent = '0'] = String(step).split('e');
  const places = Math.max(0, (mantissa.split('.')[1]?.length ?? 0) - Number(exponent));
  const ticks = price / step;
  const nearest = Math.round(ticks);
  // Treat floating-point noise at an exact tick as on the tick.
  const aligned = Math.abs(ticks - nearest) <= Math.min(0.001, Number.EPSILON * Math.abs(ticks) * 4)
    ? nearest : (roundUp ? Math.ceil(ticks) : Math.floor(ticks));
  return (aligned * step).toFixed(places).replace(/(\.\d*?[1-9])0+$|\.0+$/, '$1');
}

function ManualDialog({ env, draft, maxLeverage, close, refresh }: {
  env: string; draft: ManualDraft; maxLeverage: number; close: () => void; refresh: (previewOnly?: boolean) => void;
}) {
  const [symbolInput, setSymbolInput] = useState(draft.symbol ?? '');
  const [symbol, setSymbol] = useState(draft.symbol ?? '');
  const [side, setSide] = useState<ManualSide>(draft.side ?? 'long');
  const [type, setType] = useState('market');
  const [preview, setPreview] = useState<ManualPreview>();
  const [result, setResult] = useState<ManualResult>();
  const [seconds, setSeconds] = useState(60);
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const inFlight = useRef(false);
  const [previewedSettings, setPreviewedSettings] = useState<FormData>();
  const action = draft.action;
  const place = action === 'place';
  const live = env === 'live';
  const contract = useManualQuery<ManualContract>(env, 'contract', place ? symbol : '');
  const validPrice = (Number(contract.data?.last) || 0) > 0 && contract.data?.tradable;
  const limit = Math.min(maxLeverage, contract.data?.max_leverage ?? maxLeverage);
  const last = Number(contract.data?.last);
  const dir = side === 'long' ? 1 : -1;
  const defaultPrice = previewedSettings?.get('px') || contract.data?.last;
  const reference = type === 'limit' && defaultPrice ? Number(defaultPrice) : last;
  const stop = validPrice ? defaultTrigger(reference * (1 - dir * 0.05), contract.data?.tick, side === 'short') : '';
  const take = validPrice ? defaultTrigger(reference * (1 + dir * 0.1), contract.data?.tick, side === 'long') : '';

  useEffect(() => {
    if (!preview) return;
    const updateTime = () => setSeconds(Math.max(0, Math.ceil((Date.parse(preview.expires_at) - Date.now()) / 1000)));
    updateTime();
    const timer = window.setInterval(updateTime, 250);
    return () => window.clearInterval(timer);
  }, [preview]);

  function search() {
    const input = symbolInput.trim().toUpperCase();
    const next = /^[A-Z0-9]+$/.test(input) ? `${input}-USDT-SWAP` : input;
    if (!/^[A-Z0-9]+-USDT-SWAP$/.test(next) || next.length > 80) {
      setError('请输入合约代码，例如 BTC 或 BTC-USDT-SWAP');
      return;
    }
    setError('');
    setSymbol(next);
    setSymbolInput(next);
    setPreviewedSettings(undefined);
  }

  async function requestPreview(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (inFlight.current) return;
    if (place && (symbol !== symbolInput || !validPrice)) {
      setError('请先查找并确认可交易合约');
      return;
    }
    const fields = new FormData(event.currentTarget);
    const read = (name: string) => fields.get(name) || undefined;
    let body: Record<string, unknown> = { action };
    if (place) {
      body = { action, symbol, side, type, notional_usdt: read('notional_usdt'), px: read('px'),
        leverage: Number(read('leverage')), sl_px: read('sl_px'), tp_px: read('tp_px') };
    } else if (action === 'close') {
      body = { action, symbol: draft.symbol, side: draft.side };
    } else if (action === 'amend' || action === 'cancel') {
      body = { action, ord_id: draft.ordId, new_px: read('new_px'), new_size: read('new_size') };
    } else {
      body = { action, algo_id: draft.algoId, sl_px: read('sl_px'), tp_px: read('tp_px') };
    }
    inFlight.current = true;
    setError('');
    setBusy(true);
    try {
      const { data } = await authHttp.post<ManualPreview>(`${manualPath}/preview`, body, { params: { env } });
      setPreviewedSettings(fields);
      setSeconds(Math.max(0, Math.ceil((Date.parse(data.expires_at) - Date.now()) / 1000)));
      setPreview(data);
      refresh(true);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
      inFlight.current = false;
    }
  }

  async function confirm() {
    if (!preview || result || seconds <= 0 || inFlight.current) return;
    inFlight.current = true;
    setError('');
    setBusy(true);
    try {
      const { data } = await authHttp.post<ManualResult>(`${manualPath}/confirm`, { id: preview.id }, { params: { env } });
      setResult(data);
      refresh();
    } catch (cause) {
      const status = isAxiosError(cause) ? cause.response?.status : undefined;
      if (status == null || status === 409 || status >= 500) {
        setResult({ status: 'unknown', ord_id: null, error: null });
      } else {
        setResult({ status: 'rejected', ord_id: null, error: errorMessage(cause) });
      }
      refresh();
    } finally {
      setBusy(false);
      inFlight.current = false;
    }
  }

  return <Dialog.Root open onOpenChange={open => { if (!open && !busy) close(); }}>
    <Dialog.Portal>
      <Dialog.Overlay className="manual-overlay" />
      <Dialog.Content className="sg manual-dialog">
        <Dialog.Title>{manualActionLabels[action]}</Dialog.Title>
        <Dialog.Description className={live ? 'manual-danger' : 'sg-tag-warning'}>
          {live ? '实盘 · 真实资金' : '模拟盘'}
        </Dialog.Description>
        {error && <p className="sg-inline-error" role="alert">{error}</p>}
        {result ? <>
          <p role="status">{statusLabels[result.status]}</p>
          {result.error && result.error !== statusLabels[result.status] && <p className="sg-inline-error">{result.error}</p>}
          <button className="sg-button" type="button" onClick={close}>关闭</button>
        </> : preview ? <>
          <PreviewNumbers summary={preview.summary} />
          <p className="sg-muted">{seconds ? `确认倒计时 ${seconds} 秒` : '预览已过期，请重新预览'}</p>
          <div className="manual-buttons">
            <button type="button" className="sg-button" disabled={busy} onClick={() => { setPreview(undefined); setError(''); }}>返回修改</button>
            <button type="button" className={`sg-button${live ? ' manual-confirm-live' : ''}`}
              disabled={busy || seconds <= 0} onClick={() => void confirm()}>
              确认{live ? '实盘' : '模拟'}{manualActionLabels[action]}
            </button>
          </div>
        </> : <form className="manual-fields" onSubmit={requestPreview}>
          {place ? <>
            <label>合约搜索<input value={symbolInput} placeholder="BTC 或 BTC-USDT-SWAP"
              onChange={event => setSymbolInput(event.target.value)} onKeyDown={event => {
                if (event.key === 'Enter') { event.preventDefault(); search(); }
              }} /></label>
            <button type="button" className="sg-button" onClick={search}>查找合约</button>
            {contract.isFetching && <p className="sg-muted">读取合约…</p>}
            {contract.error && <p className="sg-inline-error" role="alert">{errorMessage(contract.error)}</p>}
            {contract.data && <p className="sg-muted">{contract.data.tradable
              ? `最新价 ${show(contract.data.last)}，最小金额 ${show(contract.data.min_notional_usdt)} USDT`
              : '此账户暂时不能交易该合约'}</p>}
            <label>方向<select value={side} onChange={event => setSide(event.target.value as ManualSide)}>
              <option value="long">做多</option><option value="short">做空</option>
            </select></label>
            <label>类型<select value={type} onChange={event => setType(event.target.value)}>
              <option value="market">市价</option><option value="limit">限价</option>
            </select></label>
            <Input name="notional_usdt" label="金额 USDT" required value={String(previewedSettings?.get('notional_usdt') ?? '')} />
            {type === 'limit' && <Input key={symbol} name="px" label="限价" required value={String(defaultPrice ?? '')} />}
            <Input name="leverage" label="杠杆" digits="1" max={limit} required value={String(previewedSettings?.get('leverage') || '1')} />
            <Input key={`sl-${symbol}-${side}-${stop}`} name="sl_px" label="止损价" required value={String(previewedSettings?.get('sl_px') ?? stop)} />
            <Input key={`tp-${symbol}-${side}-${take}`} name="tp_px" label="止盈价" value={String(previewedSettings?.get('tp_px') ?? take)} />
          </> : <>
            <p>{draft.symbol} {draft.side && directionLabel(draft.side)}</p>
            {action === 'amend' && <>
              <Input name="new_px" label="新价格" value={draft.px} />
              <Input name="new_size" label="新数量（张）" value={draft.size} />
            </>}
            {action === 'amend_tpsl' && <>
              <Input name="sl_px" label="新止损价" value={draft.sl} />
              <Input name="tp_px" label="新止盈价" value={draft.tp} />
            </>}
          </>}
          <div className="manual-buttons">
            <button type="button" className="sg-button" disabled={busy} onClick={close}>取消</button>
            <button type="submit" className="sg-button" disabled={busy}>预览{manualActionLabels[action]}</button>
          </div>
        </form>}
      </Dialog.Content>
    </Dialog.Portal>
  </Dialog.Root>;
}

const auditColumns: Column<ManualAuditItem>[] = [
  { label: '合约', render: item => item.symbol },
  { label: '时间', render: item => <time dateTime={item.created_at}>{new Date(item.created_at).toLocaleString('zh-CN', { hour12: false })}</time> },
  { label: '操作', render: item => manualActionLabels[item.action] },
  { label: '状态', render: item => <>
    {statusLabels[item.status]}
    {item.error && item.error !== statusLabels[item.status] && <small className="account-trade-history">{item.error}</small>}
  </> },
];

export default function ManualTrading({ env, cards, canOrder, initial, clearInitial, children }: {
  env: string;
  cards: boolean;
  canOrder: boolean;
  initial?: ManualDraft;
  clearInitial: () => void;
  children: (open?: (draft: ManualDraft) => void) => ReactNode;
}) {
  const settings = useManualQuery<ManualSettings>(env, 'settings');
  const tpsl = useManualQuery<ManualTPSL[]>(env, 'tpsl');
  const audit = useManualQuery<ManualAuditItem[]>(env, 'actions');
  const client = useQueryClient();
  const [draft, setDraft] = useState(initial);
  function refresh(previewOnly = false) {
    const queryKey = previewOnly ? [...manualKey(env), 'actions'] : manualKey(env);
    void client.invalidateQueries({ queryKey });
    if (!previewOnly) void client.invalidateQueries({ queryKey: exchangeAccountQuery('okx', env), exact: true });
  }
  function close() {
    setDraft(undefined);
    if (initial) clearInitial();
  }
  return <>
    <ManualPanel env={env} settings={settings.data} settingsError={settings.error} refresh={refresh}
      openOrder={canOrder ? () => setDraft({ action: 'place' }) : undefined} />
    {children(canOrder ? setDraft : undefined)}
    <AccountRows title="止盈止损单" empty="暂无止盈止损单" rows={tpsl.data ?? []} cards={cards} columns={[
      { label: '合约', render: item => item.symbol },
      { label: '方向', render: item => directionLabel(item.side) },
      { label: '止损', render: item => show(item.sl_px ?? undefined) },
      { label: '止盈', render: item => show(item.tp_px ?? undefined) },
      { label: '操作', render: item => {
        if (!canOrder) return '—';
        const target = { symbol: item.symbol, side: item.side ?? undefined, algoId: item.algo_id, sl: item.sl_px, tp: item.tp_px };
        return <div className="manual-buttons">
          <button className="sg-button" type="button" onClick={() => setDraft({ action: 'amend_tpsl', ...target })}>修改</button>
          <button className="sg-button" type="button" onClick={() => setDraft({ action: 'cancel_tpsl', ...target })}>撤销</button>
        </div>;
      } },
    ]}>
      {tpsl.error && <p role="alert" className="sg-inline-error">{errorMessage(tpsl.error)}</p>}
      {tpsl.isPending && <p role="status" className="account-table-empty">正在读取止盈止损单…</p>}
    </AccountRows>
    <AccountRows title="操作记录" empty="暂无操作记录" rows={audit.data ?? []} cards={cards} columns={auditColumns}>
      {audit.error && <p role="alert" className="sg-inline-error">{errorMessage(audit.error)}</p>}
      {audit.isPending && <p role="status" className="account-table-empty">正在读取操作记录…</p>}
    </AccountRows>
    {draft && canOrder && <ManualDialog env={env} draft={draft} maxLeverage={settings.data?.max_leverage ?? 1} close={close} refresh={refresh} />}
  </>;
}
