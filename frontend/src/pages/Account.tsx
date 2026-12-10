import type { ReactNode } from 'react';
import { useQuery } from '@tanstack/react-query';
import { isAxiosError } from 'axios';
import { Link } from 'react-router-dom';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import { useContainerWidth } from '../signal/layout';
import { OKX_ACCOUNT_QUERY, OKX_ENDPOINT, type OkxAccount, type OkxFill, type OkxOrder, type OkxPosition } from '../signal/okx';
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

const positionColumns: Column<OkxPosition>[] = [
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
const orderColumns: Column<OkxOrder>[] = [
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

const fillColumns: Column<OkxFill>[] = [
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
  const { data, error, isPending } = useQuery({
    queryKey: OKX_ACCOUNT_QUERY,
    queryFn: async ({ signal }) => (await authHttp.get<OkxAccount>(`${OKX_ENDPOINT}/account`, { signal })).data,
    refetchInterval: 30000,
    refetchIntervalInBackground: false,
    retry: false,
  });
  const notConfigured = isAxiosError(error) && error.response?.status === 404;
  const account = notConfigured ? undefined : data;
  return <div className="sg sg-page account-page" ref={containerRef}>
    <header className="sg-title-row">
      <div className="account-heading"><h1>账户</h1><span className="sg-tag sg-tag-warning">模拟盘</span></div>
      {account && <time className="sg-muted sg-number" dateTime={account.fetched_at}>更新于 {clock.format(new Date(account.fetched_at))}</time>}
    </header>
    {error && !notConfigured && <div className="sg-panel sg-inline-error account-error" role="alert">OKX 暂时读不到：{errorMessage(error)}</div>}
    {isPending && <div className="sg-panel sg-empty" role="status">正在读取 OKX 账户…</div>}
    {notConfigured && <div className="sg-panel sg-empty">
      <p className="sg-empty-title">还没有保存模拟盘密钥</p>
      <div className="sg-empty-actions"><Link className="sg-button" to="/settings#okx-exchange">设置 › OKX 交易所</Link></div>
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
