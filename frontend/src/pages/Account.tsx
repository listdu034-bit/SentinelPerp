import { useEffect, useRef, useState, type FormEvent } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import * as Dialog from '@radix-ui/react-dialog';
import { isAxiosError } from 'axios';
import { Link, useSearchParams } from 'react-router-dom';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import LiveAutoCard from '../components/LiveAutoCard';
import AccountRows, { type Column } from '../components/AccountRows';
import { useContainerWidth } from '../signal/layout';
import {
  exchangeAccountQuery, exchangePath, useExchangeContracts, useExchanges,
  type ExchangeAccount, type ExchangePosition,
} from '../signal/exchanges';
import {
  MANUAL_ENV, manualActionLabels, manualKey, manualPath, useManualQuery,
  type ManualAuditItem, type ManualPreview, type ManualResult, type ManualSide,
} from '../signal/manualTrading';
import '../signal/signal.css';
import '../signal/account.css';
import '../signal/manualTrading.css';

const amount = new Intl.NumberFormat('en-US', { maximumFractionDigits: 8 });
const money = new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const clock = new Intl.DateTimeFormat('zh-CN', { hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' });

const statusLabels = {
  preview: '待确认', ok: '已提交', rejected: '已拒绝', expired: '已过期',
  unknown: '结果未确认，请在 OKX 核对', sending: '结果未确认，请在 OKX 核对',
};

function numberText(value: number | null, format = amount) {
  return value == null ? '—' : format.format(value);
}

function showNum(value: string | number | undefined) {
  return value == null ? '—' : amount.format(Number(value));
}

function signed(value: number | null, percent = false) {
  if (value == null) return '—';
  const sign = value > 0 ? '+' : value < 0 ? '−' : '';
  return <span className={value > 0 ? 'sg-up' : value < 0 ? 'sg-down' : undefined}>
    {sign}{money.format(Math.abs(value) * (percent ? 100 : 1))}{percent ? '%' : ''}
  </span>;
}

function direction(value: string | null) {
  if (value === 'net') return <span className="sg-tag">净</span>;
  if (value === 'long' || value === 'buy') return <span className="sg-tag sg-up">{value === 'long' ? '多' : '买'}</span>;
  if (value === 'short' || value === 'sell') return <span className="sg-tag sg-down">{value === 'short' ? '空' : '卖'}</span>;
  return value ?? '—';
}

function sideLabel(side: ManualSide | null | undefined) {
  return side === 'long' ? '做多' : side === 'short' ? '做空' : '—';
}

const positionColumns: Column<ExchangePosition>[] = [
  { label: '合约', render: row => row.inst_id },
  { label: '方向', render: row => direction(row.side) },
  { label: '数量（张）', render: row => numberText(row.size) },
  { label: '名义价值（USD）', render: row => numberText(row.notional_usd, money) },
  { label: '开仓价', render: row => numberText(row.avg_px) },
  { label: '标记价', render: row => numberText(row.mark_px) },
  { label: '盈亏 / 比例', render: row => <>{signed(row.upl)} / {signed(row.upl_ratio, true)}</> },
  { label: '杠杆', render: row => row.lever == null ? '—' : `${row.lever}×` },
  { label: '强平价', render: row => numberText(row.liq_px) },
];

const auditColumns: Column<ManualAuditItem>[] = [
  { label: '合约', render: item => item.symbol },
  { label: '时间', render: item => <time dateTime={item.created_at}>{new Date(item.created_at).toLocaleString('zh-CN', { hour12: false })}</time> },
  { label: '操作', render: item => manualActionLabels[item.action] },
  { label: '状态', render: item => <>
    {statusLabels[item.status]}
    {item.error && item.error !== statusLabels[item.status] && <small className="account-trade-history">{item.error}</small>}
  </> },
];

interface CloseTarget {
  symbol: string;
  side: ManualSide;
}

function ClosePositionDialog({
  target, close, refresh,
}: {
  target: CloseTarget;
  close: () => void;
  refresh: (previewOnly?: boolean) => void;
}) {
  const [preview, setPreview] = useState<ManualPreview>();
  const [result, setResult] = useState<ManualResult>();
  const [seconds, setSeconds] = useState(60);
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const inFlight = useRef(false);

  useEffect(() => {
    if (!preview) return;
    const updateTime = () => setSeconds(Math.max(0, Math.ceil((Date.parse(preview.expires_at) - Date.now()) / 1000)));
    updateTime();
    const timer = window.setInterval(updateTime, 250);
    return () => window.clearInterval(timer);
  }, [preview]);

  async function requestPreview(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (inFlight.current) return;
    inFlight.current = true;
    setError('');
    setBusy(true);
    try {
      const { data } = await authHttp.post<ManualPreview>(
        `${manualPath}/preview`,
        { action: 'close', symbol: target.symbol, side: target.side },
        { params: { env: MANUAL_ENV } },
      );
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
      const { data } = await authHttp.post<ManualResult>(
        `${manualPath}/confirm`,
        { id: preview.id },
        { params: { env: MANUAL_ENV } },
      );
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
        <Dialog.Title>平仓</Dialog.Title>
        <Dialog.Description className="manual-danger">
          实盘 · 真实资金
        </Dialog.Description>
        {error && <p className="sg-inline-error" role="alert">{error}</p>}
        {result ? <>
          <p role="status">{statusLabels[result.status]}</p>
          {result.error && result.error !== statusLabels[result.status] && <p className="sg-inline-error">{result.error}</p>}
          <button className="sg-button" type="button" onClick={close}>关闭</button>
        </> : preview ? <>
          <dl className="manual-numbers">
            <div><dt>合约</dt><dd>{preview.summary.symbol}</dd></div>
            <div><dt>方向</dt><dd>{sideLabel(preview.summary.side)}</dd></div>
            {([
              ['数量（张）', preview.summary.size],
              ['参考价格', preview.summary.price],
              ['名义金额 USDT', preview.summary.notional_usdt],
              ['预计手续费 USDT', preview.summary.est_fee_usdt],
            ] as const).filter(([, value]) => value != null).map(([label, value]) => (
              <div key={label}><dt>{label}</dt><dd>{showNum(value)}</dd></div>
            ))}
          </dl>
          {preview.summary.warnings.map(warning => <p className="sg-muted" key={warning}>{warning}</p>)}
          <p className="sg-muted">{seconds ? `确认倒计时 ${seconds} 秒` : '预览已过期，请重新预览'}</p>
          <div className="manual-buttons">
            <button type="button" className="sg-button" disabled={busy} onClick={() => { setPreview(undefined); setError(''); }}>返回修改</button>
            <button type="button" className="sg-button manual-confirm-live"
              disabled={busy || seconds <= 0} onClick={() => void confirm()}>
              确认实盘平仓
            </button>
          </div>
        </> : <form className="manual-fields" onSubmit={requestPreview}>
          <p>{target.symbol} {sideLabel(target.side)}</p>
          <div className="manual-buttons">
            <button type="button" className="sg-button" disabled={busy} onClick={close}>取消</button>
            <button type="submit" className="sg-button" disabled={busy}>预览平仓</button>
          </div>
        </form>}
      </Dialog.Content>
    </Dialog.Portal>
  </Dialog.Root>;
}

const LIVE_ENV = 'live' as const;

function ContractCoverage({ exchange }: { exchange: string }) {
  const { data } = useExchangeContracts(exchange, LIVE_ENV);
  if (data?.env !== LIVE_ENV) return null;
  const summary = `可交易合约 ${data.tradable} / ${data.tracked}，缺 ${data.missing.length} 个`;
  return <div className="account-contracts">
    {data.missing.length ? <details>
      <summary>{summary}</summary>
      <ul>{data.missing.map(symbol => <li key={symbol}>{symbol.replace(/-USDT-SWAP$/, '')}</li>)}</ul>
    </details> : <p>{summary}</p>}
    <small className="sg-muted">按 OKX 返回的列表，个别合约下单时仍可能被限制</small>
  </div>;
}

export default function Account() {
  const { containerRef, width } = useContainerWidth();
  const cards = width != null && width < 760;
  const [params, setParams] = useSearchParams();
  const queryClient = useQueryClient();
  const [closeTarget, setCloseTarget] = useState<CloseTarget>();
  const exchanges = useExchanges();
  const connected = (exchanges.data ?? []).flatMap(exchange => (
    exchange.supported && exchange.envs.includes(LIVE_ENV) && exchange.status[LIVE_ENV]?.configured
      ? [{ id: exchange.id, name: exchange.name }]
      : []
  ));
  const selected = connected.find(exchange => exchange.id === params.get('exchange')) ?? connected[0];
  const selectedId = selected?.id ?? '';

  useEffect(() => {
    if (!selectedId || (params.get('exchange') === selectedId && params.get('env') === LIVE_ENV)) return;
    const next = new URLSearchParams(params);
    next.set('exchange', selectedId);
    next.set('env', LIVE_ENV);
    next.delete('order');
    next.delete('side');
    setParams(next, { replace: true });
  }, [params, selectedId, setParams]);

  const { data, error, isPending } = useQuery({
    queryKey: exchangeAccountQuery(selectedId, LIVE_ENV),
    queryFn: async ({ signal }) => (await authHttp.get<ExchangeAccount>(`${exchangePath(selectedId)}/account`, {
      signal, params: { env: LIVE_ENV },
    })).data,
    enabled: !!selected,
    placeholderData: undefined,
    refetchInterval: 30000,
    refetchIntervalInBackground: false,
    retry: false,
  });
  const missingAccount = isAxiosError(error) && error.response?.status === 404;
  const notConfigured = (exchanges.data && !selected) || missingAccount;
  const account = selected && !missingAccount ? data : undefined;
  const okxActive = selectedId === 'okx' && !missingAccount;
  const audit = useManualQuery<ManualAuditItem[]>('actions', okxActive);

  function refreshAfterClose(previewOnly = false) {
    const queryKey = previewOnly ? [...manualKey(), 'actions'] : manualKey();
    void queryClient.invalidateQueries({ queryKey });
    if (!previewOnly) {
      void queryClient.invalidateQueries({ queryKey: exchangeAccountQuery('okx', LIVE_ENV), exact: true });
    }
  }

  const canClose = okxActive && !!account && !error;
  const positionsCols: Column<ExchangePosition>[] = canClose ? [...positionColumns, {
    label: '操作',
    render: row => {
      const { inst_id: symbol, side } = row;
      if (!symbol?.endsWith('-USDT-SWAP') || (side !== 'long' && side !== 'short') || !row.size) return '—';
      if (row.margin_mode === 'cross') return <span className="sg-muted">全仓，请在 OKX 操作</span>;
      if (row.margin_mode !== 'isolated') return '—';
      return <button type="button" className="sg-button" onClick={() => setCloseTarget({ symbol, side })}>平仓</button>;
    },
  }] : positionColumns;

  return <div className="sg sg-page account-page" ref={containerRef}>
    <header className="sg-title-row">
      <div className="account-heading">
        <h1>账户</h1>
        {connected.length > 1 ? <div className="account-switcher" role="radiogroup" aria-label="交易所">
          {connected.map(exchange => <label key={exchange.id}>
            <input className="sg-sr-only" type="radio" name="account-exchange" checked={exchange.id === selectedId} onChange={() => {
              const next = new URLSearchParams(params);
              next.set('exchange', exchange.id);
              next.set('env', LIVE_ENV);
              setParams(next);
            }} />
            <span>{exchange.name}</span>
          </label>)}
        </div> : selected && <span className="sg-tag">{selected.name}</span>}
        {selected && <span className="sg-tag sg-tag-danger">实盘</span>}
      </div>
      {account && <time className="sg-muted sg-number" dateTime={account.fetched_at}>更新于 {clock.format(new Date(account.fetched_at))}</time>}
    </header>
    {error && !notConfigured && <div className="sg-panel sg-inline-error account-error" role="alert">{selected?.name} 暂时读不到：{errorMessage(error)}</div>}
    {exchanges.error && !exchanges.data && <div className="sg-panel sg-inline-error account-error" role="alert">
      <p>交易所列表暂时读不到：{errorMessage(exchanges.error)}</p>
      <button className="sg-button" onClick={() => void exchanges.refetch()}>重试</button>
    </div>}
    {(exchanges.isPending || (selected && isPending)) && <div className="sg-panel sg-empty" role="status">正在读取账户…</div>}
    {notConfigured && <div className="sg-panel sg-empty">
      <p className="sg-empty-title">还没有连接交易所账户</p>
      <div className="sg-empty-actions"><Link className="sg-button" to="/settings#exchanges">设置 › 交易所</Link></div>
    </div>}
    {account && <>
      <dl className="sg-panel account-stats">
        <div><dt>账户权益 <span>USD</span></dt><dd>{numberText(account.balance.total_eq, money)}</dd></div>
        <div><dt>可用 USDT</dt><dd>{numberText(account.balance.avail_usdt, money)}</dd></div>
        <div><dt>未实现盈亏 <span>USD</span></dt><dd>{signed(account.balance.upl)}</dd></div>
      </dl>
      <ContractCoverage exchange={selectedId} />
      <AccountRows title="持仓" empty="暂无持仓" rows={account.positions} columns={positionsCols} cards={cards} />
    </>}
    {okxActive && (
      <AccountRows title="操作记录" empty="暂无操作记录" rows={audit.data ?? []} cards={cards} columns={auditColumns}>
        {audit.error && <p role="alert" className="sg-inline-error">{errorMessage(audit.error)}</p>}
        {audit.isPending && <p role="status" className="account-table-empty">正在读取操作记录…</p>}
      </AccountRows>
    )}
    {selectedId === 'okx' && (
      <LiveAutoCard totalEq={account?.balance.total_eq} availUsdt={account?.balance.avail_usdt} />
    )}
    {closeTarget && canClose && (
      <ClosePositionDialog
        target={closeTarget}
        close={() => setCloseTarget(undefined)}
        refresh={refreshAfterClose}
      />
    )}
  </div>;
}
