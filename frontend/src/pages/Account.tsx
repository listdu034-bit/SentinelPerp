import { useEffect, type ReactNode } from 'react';
import { useQuery } from '@tanstack/react-query';
import { isAxiosError } from 'axios';
import { Link, useSearchParams } from 'react-router-dom';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import { useContainerWidth } from '../signal/layout';
import {
  envLabel, exchangeAccountQuery, exchangePath, useExchanges,
  type ExchangeAccount, type ExchangeFill, type ExchangeOrder, type ExchangePosition,
} from '../signal/exchanges';
import '../signal/signal.css';
import '../signal/account.css';

const amount = new Intl.NumberFormat('en-US', { maximumFractionDigits: 8 });
const money = new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const clock = new Intl.DateTimeFormat('zh-CN', { hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' });
const dateTime = new Intl.DateTimeFormat('zh-CN', { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' });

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

type Column<T> = { label: string; render: (row: T) => ReactNode };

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

const orderTypes: Record<string, string> = { limit: '限价', market: '市价', post_only: '只做挂单', fok: '全部成交或取消', ioc: '立即成交或取消' };
const orderStates: Record<string, string> = { live: '待成交', partially_filled: '部分成交' };
const orderColumns: Column<ExchangeOrder>[] = [
  { label: '合约', render: row => row.inst_id },
  { label: '方向', render: row => direction(row.side) },
  { label: '持仓方向', render: row => direction(row.pos_side) },
  { label: '类型', render: row => row.ord_type && (orderTypes[row.ord_type] ?? row.ord_type) },
  { label: '价格', render: row => numberText(row.px) },
  { label: '数量（张）', render: row => numberText(row.sz) },
  { label: '已成交（张）', render: row => numberText(row.filled) },
  { label: '状态', render: row => row.state && (orderStates[row.state] ?? row.state) },
  { label: '创建时间', render: row => row.created_at == null ? '—' : dateTime.format(row.created_at) },
];

const fillColumns: Column<ExchangeFill>[] = [
  { label: '合约', render: row => row.inst_id },
  { label: '方向', render: row => direction(row.side) },
  { label: '持仓方向', render: row => direction(row.pos_side) },
  { label: '成交价', render: row => numberText(row.px) },
  { label: '数量（张）', render: row => numberText(row.sz) },
  { label: '手续费', render: row => row.fee == null ? '—' : `${numberText(row.fee)} ${row.fee_ccy ?? ''}` },
  { label: '成交时间', render: row => row.ts == null ? '—' : dateTime.format(row.ts) },
];

function AccountRows<T>({ title, empty, rows, columns, cards }: {
  title: string;
  empty: string;
  rows: T[];
  columns: Column<T>[];
  cards: boolean;
}) {
  return <section className="sg-panel account-section" aria-label={title}>
    <h2>{title}</h2>
    {rows.length === 0 ? <p className="account-table-empty">{empty}</p> : cards ? (
      <ul className="account-cards">
        {rows.map((row, index) => <li className="account-card" key={index}>
          <h3>{columns[0].render(row) ?? '—'}</h3>
          <dl>{columns.slice(1).map(column => <div key={column.label}>
            <dt>{column.label}</dt><dd>{column.render(row) ?? '—'}</dd>
          </div>)}</dl>
        </li>)}
      </ul>
    ) : (
      <div className="account-table-wrap"><table className="account-table" aria-label={title}>
        <thead><tr>{columns.map(column => <th key={column.label} scope="col">{column.label}</th>)}</tr></thead>
        <tbody>{rows.map((row, index) => <tr key={index}>
          {columns.map(column => <td key={column.label}>{column.render(row) ?? '—'}</td>)}
        </tr>)}</tbody>
      </table></div>
    )}
  </section>;
}

export default function Account() {
  const { containerRef, width } = useContainerWidth();
  const cards = width != null && width < 760;
  const [params, setParams] = useSearchParams();
  const exchanges = useExchanges();
  const connected = (exchanges.data ?? []).flatMap(exchange => {
    const envs = exchange.envs.filter(env => env !== 'live' && exchange.status[env]?.configured);
    return exchange.supported && envs.length ? [{ id: exchange.id, name: exchange.name, envs }] : [];
  });
  const selected = connected.find(exchange => exchange.id === params.get('exchange')) ?? connected[0];
  const requestedEnv = params.get('env');
  const selectedEnv = selected?.envs.find(env => env === requestedEnv) ?? selected?.envs[0] ?? '';
  const selectedId = selected?.id ?? '';

  useEffect(() => {
    if (!selectedId || (params.get('exchange') === selectedId && params.get('env') === selectedEnv)) return;
    const next = new URLSearchParams(params);
    next.set('exchange', selectedId);
    next.set('env', selectedEnv);
    setParams(next, { replace: true });
  }, [params, selectedId, selectedEnv, setParams]);

  const { data, error, isPending } = useQuery({
    queryKey: exchangeAccountQuery(selectedId, selectedEnv),
    queryFn: async ({ signal }) => (await authHttp.get<ExchangeAccount>(`${exchangePath(selectedId)}/account`, {
      signal, params: { env: selectedEnv },
    })).data,
    enabled: !!selected,
    refetchInterval: 30000,
    refetchIntervalInBackground: false,
    retry: false,
  });
  const missingAccount = isAxiosError(error) && error.response?.status === 404;
  const notConfigured = (exchanges.data && !selected) || missingAccount;
  const account = selected && !missingAccount ? data : undefined;
  return <div className="sg sg-page account-page" ref={containerRef}>
    <header className="sg-title-row">
      <div className="account-heading">
        <h1>账户</h1>
        {connected.length > 1 ? <div className="account-switcher" role="radiogroup" aria-label="交易所">
          {connected.map(exchange => <label key={exchange.id}>
            <input className="sg-sr-only" type="radio" name="account-exchange" checked={exchange.id === selectedId} onChange={() => {
              const next = new URLSearchParams(params);
              next.set('exchange', exchange.id);
              next.set('env', exchange.envs.includes(selectedEnv) ? selectedEnv : exchange.envs[0]);
              setParams(next);
            }} />
            <span>{exchange.name}</span>
          </label>)}
        </div> : selected && <span className="sg-tag">{selected.name}</span>}
        {selected && <span className="sg-tag sg-tag-warning">{envLabel(selectedEnv)}</span>}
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
      <AccountRows title="持仓" empty="暂无持仓" rows={account.positions} columns={positionColumns} cards={cards} />
      <AccountRows title="挂单" empty="暂无挂单" rows={account.orders} columns={orderColumns} cards={cards} />
      <AccountRows title="近 7 天成交" empty="近 7 天暂无成交" rows={account.fills} columns={fillColumns} cards={cards} />
    </>}
    <footer className="sg-muted account-footer">只读。当前版本不会下单。</footer>
  </div>;
}
