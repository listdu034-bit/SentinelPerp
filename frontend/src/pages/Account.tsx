import { useEffect } from 'react';
import { useQuery } from '@tanstack/react-query';
import { isAxiosError } from 'axios';
import { Link, useSearchParams } from 'react-router-dom';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import LiveAutoCard, { LIVE_AUTO_ENDPOINT, LIVE_AUTO_QUERY_KEY } from '../components/LiveAutoCard';
import AccountRows, { type Column } from '../components/AccountRows';
import type { LiveAutoStatusResponse } from '../types';
import { useContainerWidth } from '../signal/layout';
import {
  exchangeAccountQuery, exchangePath, useExchangeContracts, useExchanges,
  type ExchangeAccount, type ExchangePosition,
} from '../signal/exchanges';
import '../signal/signal.css';
import '../signal/account.css';

const amount = new Intl.NumberFormat('en-US', { maximumFractionDigits: 8 });
const money = new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const clock = new Intl.DateTimeFormat('zh-CN', { hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' });

function numberText(value: number | null, format = amount) {
  return value == null ? '—' : format.format(value);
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
  const liveAuto = useQuery<LiveAutoStatusResponse>({
    queryKey: LIVE_AUTO_QUERY_KEY,
    queryFn: async () => (await authHttp.get<LiveAutoStatusResponse>(LIVE_AUTO_ENDPOINT)).data,
    enabled: selectedId === 'okx',
    refetchInterval: 30_000,
    staleTime: 10_000,
    retry: false,
  });
  const tradingDisabled = selectedId === 'okx' && Boolean(
    liveAuto.data?.trading_disabled || liveAuto.data?.venue === 'binance',
  );
  const tradingDisabledReason =
    liveAuto.data?.trading_disabled_reason?.trim() || '当前数据源为币安，OKX 下单已停用';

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
        </div> : selected && <span className="sg-tag">{tradingDisabled ? 'OKX 账户' : selected.name}</span>}
        {selected && <span className="sg-tag sg-tag-danger">{tradingDisabled ? '交易已停用' : '实盘'}</span>}
      </div>
      {account && <time className="sg-muted sg-number" dateTime={account.fetched_at}>更新于 {clock.format(new Date(account.fetched_at))}</time>}
    </header>
    {tradingDisabled && <div className="sg-panel account-disabled-banner" role="note">
      <strong>OKX 账户 · 交易已停用</strong>
      <span>{tradingDisabledReason}</span>
    </div>}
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
      <AccountRows title="持仓" empty="暂无持仓" rows={account.positions} columns={positionColumns} cards={cards} />
    </>}
    {selectedId === 'okx' && (
      <LiveAutoCard totalEq={account?.balance.total_eq} availUsdt={account?.balance.avail_usdt} />
    )}
  </div>;
}
