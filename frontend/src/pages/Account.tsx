import { tradeReasons } from '../signal/tradeReasons';
import { useEffect, type ReactNode } from 'react';
import { useQuery } from '@tanstack/react-query';
import { isAxiosError } from 'axios';
import { Link, useSearchParams } from 'react-router-dom';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import ManualTrading, { type ManualDraft } from '../components/ManualTrading';
import DemoBotCard from '../components/DemoBotCard';
import LiveAutoCard from '../components/LiveAutoCard';
import AccountRows, { type Column } from '../components/AccountRows';
import { selectSignalOrderEnv } from '../signal/manualTrading';
import { useContainerWidth } from '../signal/layout';
import {
  envLabel, exchangeAccountQuery, exchangePath, useExchangeContracts, useExchanges,
  type ExchangeAccount, type ExchangeFill, type ExchangeOrder, type ExchangePosition,
} from '../signal/exchanges';
import { botPausedMessage, signedAmount, useBotHistory, type BotTrade, type OutcomeSummary, type TradeOutcome } from '../signal/trading';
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


const tradeStatuses = { open: '持仓中', closed: '已平仓', pending: '待确认', failed: '失败', skipped: '未下单' };

function tradeSigned(value: number | null, percent = false) {
  if (value == null) return '—';
  return <span className={value > 0 ? 'sg-up' : value < 0 ? 'sg-down' : undefined}>
    {signedAmount(value * (percent ? 100 : 1))}{percent ? '%' : ''}
  </span>;
}

function tradeExit(row: BotTrade) {
  const kind = row.trigger_kind ?? row.exit_reason;
  if (!kind) return row.error;
  if (!row.trigger_kind || row.exit_px == null || row.entry_px == null) return tradeReasons[kind];
  const move = (row.exit_px - row.entry_px) * (row.side === 'long' ? 1 : -1);
  const anomaly = row.trigger_kind === 'tp' ? move < 0 : move > 0;
  const missed = row.real_kind && row.real_kind !== row.trigger_kind;
  return <>{tradeReasons[kind]} {anomaly && <small className="account-trade-anomaly"
    title={`触发价 ${numberText(row.trigger_px)}，成交价 ${numberText(row.exit_px)}${missed ? '；真实行情未到达该价格' : ''}`}>
    模拟盘价格异常
  </small>}</>;
}

const replayHelp = '按真实 OKX 1 分钟行情回放相同的开仓价、止盈价和止损价，含 0.1% 手续费，不含资金费。';

function outcomeText(kind: TradeOutcome, ret: number | null) {
  return <>{tradeReasons[kind]} {ret != null && `${signedAmount(ret * 100, 1)}%`}</>;
}

const tradeIdentity: Column<BotTrade>[] = [
  { label: '时间', render: row => dateTime.format(new Date(row.signal_hour)) },
  { label: '合约', render: row => row.symbol },
  { label: '方向', render: row => direction(row.side) },
  { label: '条件', render: row => <>
    {row.condition_name ?? '—'}
    {row.ev != null && <small className="account-trade-history">每笔期望 {tradeSigned(row.ev, true)}</small>}
  </> },
];
const tradeColumns: Column<BotTrade>[] = [
  ...tradeIdentity,
  { label: '开仓价', render: row => numberText(row.entry_px) },
  { label: '止盈 / 止损', render: row => <>{numberText(row.tp_px)} / {numberText(row.sl_px)}</> },
  { label: '平仓价', render: row => numberText(row.exit_px) },
  { label: '原因', render: tradeExit },
  { label: '盈亏（USDT / %）', render: row => <span title={row.funding_usdt == null
    ? undefined : `资金费 ${signedAmount(row.funding_usdt, 4)} USDT`}>
    {tradeSigned(row.pnl_usdt)} / {tradeSigned(row.return_pct, true)}
  </span> },
  { label: '真实行情', render: row => <span title={replayHelp}>
    {row.real_kind ? outcomeText(row.real_kind, row.real_ret) : row.entry_px == null ? '—' : '进行中'}
  </span> },
  { label: '状态', render: row => tradeStatuses[row.status] },
];
const skippedColumns: Column<BotTrade>[] = [
  ...tradeIdentity,
  { label: '原因', render: row => row.skip_reason && tradeReasons[row.skip_reason] },
  { label: '真实行情 48h', render: row => row.sig_trade_kind
    ? outcomeText(row.sig_trade_kind, row.sig_trade_ret) : '待结算' },
];

function OutcomeStats({ label, stats }: { label: string; stats: OutcomeSummary }) {
  return <dl className="account-trade-stats">
    <div><dt>{label}</dt><dd>{stats.n} 笔</dd></div>
    <div><dt>每笔平均</dt><dd>{tradeSigned(stats.avg_ret, true)}</dd></div>
    <div><dt>止盈 / 止损 / 到期</dt><dd>{stats.tp} / {stats.sl} / {stats.time}</dd></div>
  </dl>;
}

function DemoTradeHistory({ cards }: { cards: boolean }) {
  const history = useBotHistory();
  const data = history.data;
  if (!data) return <section className="sg-panel account-section" aria-label="自动交易记录">
    <h2>自动交易记录</h2>
    {history.error
      ? <p className="sg-inline-error account-table-empty" role="alert">{errorMessage(history.error)}</p>
      : <p className="account-table-empty" role="status">正在读取自动交易记录…</p>}
  </section>;

  const { summary, trades } = data;
  const skipped = trades.filter(trade => trade.status === 'skipped');
  return <div className="account-trades">
    <AccountRows title="自动交易记录" empty="暂无自动交易记录"
      rows={trades.filter(trade => trade.status !== 'skipped')} columns={tradeColumns} cards={cards}>
      {data.paused && <div className="account-trade-stats">
        <p>{botPausedMessage}</p>
        <button type="button" className="sg-button" role="switch" aria-label="自动交易" aria-checked={false} disabled>已暂停</button>
      </div>}
      <div className="account-trade-comparison">
        <dl className="account-trade-stats">
          <div><dt>模拟盘</dt><dd>{summary.n} 笔</dd></div>
          <div><dt>胜率</dt><dd>{summary.win_rate == null ? '—' : `${money.format(summary.win_rate * 100)}%`}</dd></div>
          <div><dt>每笔平均</dt><dd>{tradeSigned(summary.avg_return, true)}</dd></div>
          <div><dt>累计盈亏（USDT）</dt><dd>{tradeSigned(summary.total_pnl)}</dd></div>
          <div><dt>止盈 / 止损 / 到期</dt><dd>{summary.tp} / {summary.sl} / {summary.time}</dd></div>
        </dl>
        {summary.real && <OutcomeStats label="真实行情" stats={summary.real} />}
      </div>
      {summary.signals && <OutcomeStats label="全部信号·真实行情" stats={summary.signals} />}
    </AccountRows>
    {!!skipped.length && <details className="sg-panel account-skipped">
      <summary>未下单的信号 ({skipped.length})</summary>
      <AccountRows title="未下单明细" empty="" rows={skipped} columns={skippedColumns} cards={cards} />
    </details>}
  </div>;
}

function AccountHoldings({ account, cards, open }: {
  account: ExchangeAccount; cards: boolean; open?: (draft: ManualDraft) => void;
}) {
  const positions: Column<ExchangePosition>[] = open ? [...positionColumns, {
    label: '操作',
    render: row => {
      const { inst_id: symbol, side } = row;
      if (!symbol?.endsWith('-USDT-SWAP') || (side !== 'long' && side !== 'short') || !row.size) return '—';
      if (row.margin_mode === 'cross') return <span className="sg-muted">全仓，请在 OKX 操作</span>;
      if (row.margin_mode !== 'isolated') return '—';
      return <button type="button" className="sg-button" onClick={() => open({ action: 'close', symbol, side })}>平仓</button>;
    },
  }] : positionColumns;
  const orders: Column<ExchangeOrder>[] = open ? [...orderColumns, {
    label: '操作',
    render: row => {
      if (!row.ord_id || !row.entry) return '—';
      const target = { ordId: row.ord_id, symbol: row.inst_id ?? undefined,
        side: row.side === 'buy' ? 'long' as const : 'short' as const, px: row.px, size: row.sz };
      return <div className="manual-buttons">
        {row.ord_type === 'limit' || row.ord_type === 'post_only'
          ? <button type="button" className="sg-button" onClick={() => open({ action: 'amend', ...target })}>改单</button>
          : null}
        <button type="button" className="sg-button" onClick={() => open({ action: 'cancel', ...target })}>撤单</button>
      </div>;
    },
  }] : orderColumns;
  return <>
    <AccountRows title="持仓" empty="暂无持仓" rows={account.positions} columns={positions} cards={cards} />
    <AccountRows title="挂单" empty="暂无挂单" rows={account.orders} columns={orders} cards={cards} />
    <AccountRows title="近 7 天成交" empty="近 7 天暂无成交" rows={account.fills} columns={fillColumns} cards={cards} />
  </>;
}

function ContractCoverage({ exchange, env }: { exchange: string; env: string }) {
  const { data } = useExchangeContracts(exchange, env);
  if (data?.env !== env) return null;
  const summary = `可交易合约 ${data.tradable} / ${data.tracked}，缺 ${data.missing.length} 个`;
  return <div className="account-contracts">
    {data.missing.length ? <details>
      <summary>{summary}</summary>
      <ul>{data.missing.map(symbol => <li key={symbol}>{symbol.replace(/-USDT-SWAP$/, '')}</li>)}</ul>
    </details> : <p>{summary}</p>}
    <small className="sg-muted">按 OKX 返回的列表，个别合约下单时仍可能被限制</small>
  </div>;
}

function environmentTag(env: string) {
  return env === 'live' ? 'sg-tag sg-tag-danger' : 'sg-tag sg-tag-warning';
}

export default function Account() {
  const { containerRef, width } = useContainerWidth();
  const cards = width != null && width < 760;
  const [params, setParams] = useSearchParams();
  const exchanges = useExchanges();
  const connected = (exchanges.data ?? []).flatMap(exchange => {
    const envs = exchange.envs.filter(env => exchange.status[env]?.configured);
    return exchange.supported && envs.length ? [{ id: exchange.id, name: exchange.name, envs }] : [];
  });
  const selected = connected.find(exchange => exchange.id === params.get('exchange')) ?? connected[0];
  const requestedEnv = params.get('env');
  const selectedEnv = selected?.envs.find(env => env === requestedEnv)
    ?? selected?.envs.find(env => env === 'demo') ?? selected?.envs[0] ?? '';
  const selectedId = selected?.id ?? '';

  useEffect(() => {
    if (!selectedId || (params.get('exchange') === selectedId && params.get('env') === selectedEnv)) return;
    const next = new URLSearchParams(params);
    next.set('exchange', selectedId);
    next.set('env', selectedEnv);
    if (requestedEnv && requestedEnv !== selectedEnv) {
      next.delete('order');
      next.delete('side');
    }
    setParams(next, { replace: true });
  }, [params, requestedEnv, selectedId, selectedEnv, setParams]);

  const { data, error, isPending } = useQuery({
    queryKey: exchangeAccountQuery(selectedId, selectedEnv),
    queryFn: async ({ signal }) => (await authHttp.get<ExchangeAccount>(`${exchangePath(selectedId)}/account`, {
      signal, params: { env: selectedEnv },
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
  const symbol = params.get('order');
  const side = params.get('side');
  const initial: ManualDraft | undefined = requestedEnv === selectedEnv && symbol
    && /^[A-Z0-9]+-USDT-SWAP$/.test(symbol) && symbol.length <= 80
    ? { action: 'place', symbol, side: side === 'short' ? 'short' : 'long' } : undefined;
  function clearInitial() {
    const next = new URLSearchParams(params);
    next.delete('order');
    next.delete('side');
    setParams(next, { replace: true });
  }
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
        {selected && (selected.envs.length > 1 ? <div className="account-switcher account-env-switcher" role="radiogroup" aria-label="交易环境">
          {selected.envs.map(env => <label key={env}>
            <input className="sg-sr-only" type="radio" name="account-env" checked={env === selectedEnv} onChange={() => {
              const next = new URLSearchParams(params);
              next.set('env', env);
              setParams(next);
            }} />
            <span className={environmentTag(env)}>{envLabel(env)}</span>
          </label>)}
        </div> : <span className={environmentTag(selectedEnv)}>{envLabel(selectedEnv)}</span>)}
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
      <ContractCoverage exchange={selectedId} env={selectedEnv} />
    </>}
    {selectedId === 'okx' && !missingAccount
      ? <ManualTrading key={selectedEnv} env={selectedEnv} cards={cards} canOrder={!!account && !error} initial={initial} clearInitial={clearInitial}>
        {open => account && <AccountHoldings account={account} cards={cards} open={open} />}
      </ManualTrading>
      : account && <AccountHoldings account={account} cards={cards} />}
    {selectedId === 'okx' && selectedEnv === 'demo' && <DemoBotCard />}
    {selectedId === 'okx' && selectedEnv === 'live' && <LiveAutoCard />}
    {selectedId === 'okx' && selectedEnv === 'demo' && <DemoTradeHistory cards={cards} />}
  </div>;
}
