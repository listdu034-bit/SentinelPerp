import { useEffect, useMemo, useRef, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import * as Dialog from '@radix-ui/react-dialog';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import type {
  LiveAutoPerformance,
  LiveAutoStatusResponse,
} from '../types';
import { CollectionModes, useCollectionModes } from '../signal/CollectionModes';
import DeskAIPanel from './DeskAIPanel';
import DeskBalancePanel from './DeskBalancePanel';
import { DeskChartPanel, useDeskChart } from './DeskChart';
import StarMapTorus, { type TorusAnchorTelemetry } from './StarMapTorus';
import DeskOrderPulses from './DeskOrderPulses';
import DeskSystemHealth from './DeskSystemHealth';
import {
  beijing, beijingClock, botChipState, coin,
  deskLivePositions, deskLiveState, filterMarketStars, formatAge,
  formatFreshStartNotice, formatSignalPaperStatus, formatSignalVersion, FRESH_START_FULL_HOURS,
  heatCellColor, isDeskTradingDisabled, isFreshStartAccumulating,
  lagClock, lagSource, lagTone, multiple, parseCoinTags, price,
  resolveCoin, retTone, signedPercent, sortMarketStars, utcClock,
  type Bar, type DeskData, type HeatRow, type MarketSortKey,
  type MarketStateFilter, type SignalRecord, type StarCoin,
} from './deskData';
import {
  disarmReasonLabel, formatHeldMinutes, formatPerfMetaLine, formatPerfPct,
  formatPerfUsdt, formatPerfWinRate, formatUsdtSigned, liveSubLabel,
  normalizeLiveClosed, normalizeLivePosition, perfSignedTone,
  resolveMaxPositions, useLiveAutoBotStatus,
} from './orderProgress';
import './desk.css';

function useReducedMotion() {
  const [reduced, setReduced] = useState(() =>
    typeof window !== 'undefined' && typeof window.matchMedia === 'function'
      ? window.matchMedia('(prefers-reduced-motion: reduce)').matches
      : false,
  );
  useEffect(() => {
    if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') return;
    const media = window.matchMedia('(prefers-reduced-motion: reduce)');
    const onChange = () => setReduced(media.matches);
    onChange();
    media.addEventListener?.('change', onChange);
    return () => media.removeEventListener?.('change', onChange);
  }, []);
  return reduced;
}

function DeskObservationControl() {
  const [open, setOpen] = useState(false);
  const modesQuery = useCollectionModes();
  const symbols = useMemo(() => {
    if (!modesQuery.data) return null;
    return Array.from(
      new Set([
        ...(modesQuery.data.reference_symbols ?? []),
        ...(modesQuery.data.candles_only_symbols ?? []),
      ]),
    );
  }, [modesQuery.data]);
  const failed = modesQuery.isError || !symbols;
  const count = symbols ? symbols.length : null;
  const names = symbols?.map(coin).join('、') ?? '';
  const titleText = modesQuery.isError
    ? '观察队列暂不可用'
    : count === null
      ? '加载观察队列…'
      : count > 0
        ? `观察队列：${names}`
        : '观察队列暂无合约';

  return (
    <Dialog.Root open={open} onOpenChange={setOpen}>
      <Dialog.Trigger asChild>
        <button
          type="button"
          className={`dn-obs-btn${count && count > 0 ? ' is-active' : ''}`}
          data-desk-obs="trigger"
          aria-expanded={open}
          title={titleText}
        >
          观察队列 {failed ? '—' : count}
        </button>
      </Dialog.Trigger>
      <Dialog.Portal>
        <Dialog.Overlay className="dn-obs-overlay" />
        <Dialog.Content className="sg desk-neon dn-obs-dialog" data-desk-obs="dialog">
          <div className="dn-obs-head">
            <Dialog.Title className="dn-obs-title">观察队列</Dialog.Title>
            <Dialog.Close asChild>
              <button
                type="button"
                className="dn-health-close"
                aria-label="关闭观察队列"
              >
                ×
              </button>
            </Dialog.Close>
          </div>
          <Dialog.Description className="dn-sr-only">
            管理观察队列与合约采集范围
          </Dialog.Description>
          <div className="dn-obs-body">
            <CollectionModes embedded />
          </div>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}

function DeskHeader({
  data, nowMs,
}: {
  data?: DeskData;
  nowMs: number;
}) {
  const header = data?.header;
  const bot = botChipState(header);
  const lagAt = lagSource(header);
  const lagClass = lagTone(lagAt, nowMs);
  const marketAge = formatAge(data?.market_minute_at ?? data?.generated_at ?? lagAt, nowMs);
  const hasBreadth =
    header != null
    && (
      (header.breadth_up ?? 0) > 0
      || (header.breadth_down ?? 0) > 0
      || header.breadth_median_24h != null
      || header.btc_change_24h != null
    );
  return <div className="dn-header" role="region" aria-label="交易台概览">
    <div className="dn-brand">
      <img src="/brand/mark-128.png" alt="" width={36} height={36} className="dn-brand-mark" />
      <h1 className="dn-title">交易台</h1>
    </div>
    <div className="dn-counters">
      <div
        className="dn-breadth"
        data-desk-breadth="bar"
        title="山寨币 24h 广度（不含 BTC / ETH 及仅 K 线合约）与 BTC 24h 涨跌"
      >
        <div className="dn-breadth-item">
          <div className="dn-counter-label">山寨涨跌</div>
          <div className="dn-breadth-val">
            {hasBreadth ? (
              <>
                <span className="dn-up">{header?.breadth_up ?? 0}</span>
                <span className="dn-muted">/</span>
                <span className="dn-down">{header?.breadth_down ?? 0}</span>
              </>
            ) : '—'}
          </div>
        </div>
        <div className="dn-breadth-item">
          <div className="dn-counter-label">中位 24h</div>
          <div className={`dn-breadth-val ${retTone(header?.breadth_median_24h)}`}>
            {signedPercent(header?.breadth_median_24h ?? null, 1)}
          </div>
        </div>
        <div className="dn-breadth-item">
          <div className="dn-counter-label">BTC 24h</div>
          <div className={`dn-breadth-val ${retTone(header?.btc_change_24h)}`}>
            {signedPercent(header?.btc_change_24h ?? null, 1)}
          </div>
        </div>
      </div>
      <div className="dn-counter" title="最新分钟数据距现在的时间（正常 2–3 分钟）">
        <div className="dn-counter-label">采集延迟</div>
        <div className={`dn-counter-value${lagClass ? ` ${lagClass}` : ''}`}>{lagClock(lagAt, nowMs)}</div>
      </div>
      <DeskObservationControl />
      <DeskSystemHealth nowMs={nowMs} />
      <div className="dn-clock-box">
        <div className="dn-utc">{utcClock(nowMs)}</div>
        <div className="dn-clock-sub">
          <span>北京 {beijingClock(nowMs)}</span>
          {marketAge && <><span>·</span><span>全市场 {marketAge}</span></>}
          <span>·</span>
          <span className={`dn-bot-chip is-${bot.tone}${bot.active ? ' is-on' : ''}`}>{bot.label}</span>
        </div>
      </div>
    </div>
  </div>;
}

function formatClosedReason(
  reason: string | null | undefined,
  signalLabel: string | null | undefined,
  signal: string | null | undefined,
): string {
  if (reason === 'signal') {
    const tag = signalLabel || signal;
    return tag ? `信号·${tag}` : '离场信号';
  }
  if (reason === 'tp') return '止盈';
  if (reason === 'sl') return '止损';
  if (reason === 'time') return '到期';
  if (reason === 'liquidation') return '强平';
  if (reason === 'manual') return '手动';
  return reason ?? '—';
}

function LiveHeroPerfBody({
  perf,
  live,
}: {
  perf: LiveAutoPerformance;
  live: LiveAutoStatusResponse;
}) {
  const totalPct = formatPerfPct(perf.total_pct);
  const totalTone = perfSignedTone(perf.total);
  const todayTone = perfSignedTone(perf.today_realized);
  const uplTone = perfSignedTone(perf.unrealized);
  return (
    <div className="dn-hero-perf" data-desk-perf="strip" aria-label="实盘实时收益">
      <div className="dn-hero-top" data-perf-metric="total">
        <span className="dn-perf-label">总收益</span>
        <div className="dn-hero-val-row">
          <span className={`dn-hero-num${totalTone ? ` ${totalTone}` : ''}`}>
            {formatPerfUsdt(perf.total)}
          </span>
          {totalPct && <span className="dn-hero-pct">{totalPct}</span>}
        </div>
      </div>
      <div className="dn-hero-metrics">
        <div className="dn-hero-cell" data-perf-metric="win-rate">
          <span className="dn-perf-label">胜率</span>
          <div className="dn-perf-val-row">
            <span className="dn-hero-metric-num">{formatPerfWinRate(perf.win_rate)}</span>
            <span className="dn-perf-sub">{perf.wins}/{perf.closed_count}</span>
          </div>
        </div>
        <div className="dn-hero-cell" data-perf-metric="today">
          <span className="dn-perf-label">今日</span>
          <div className="dn-perf-val-row">
            <span className={`dn-hero-metric-num${todayTone ? ` ${todayTone}` : ''}`}>
              {formatPerfUsdt(perf.today_realized)}
            </span>
          </div>
        </div>
        <div className="dn-hero-cell" data-perf-metric="unrealized">
          <span className="dn-perf-label">浮盈</span>
          <div className="dn-perf-val-row">
            <span className={`dn-hero-metric-num${uplTone ? ` ${uplTone}` : ''}`}>
              {formatPerfUsdt(perf.unrealized)}
            </span>
          </div>
        </div>
      </div>
      <div className="dn-hero-foot">
        <p className="dn-hero-settings">{liveSubLabel(live)}</p>
        <p className="dn-perf-meta">{formatPerfMetaLine(perf)}</p>
      </div>
    </div>
  );
}

function LiveHeroPanel({
  live,
  liveError,
}: {
  live?: LiveAutoStatusResponse;
  liveError: boolean;
}) {
  const tradingDisabled = isDeskTradingDisabled(live);
  const disabledReason = live?.trading_disabled_reason?.trim() || '当前数据源为币安，OKX 下单已停用';
  const perf = tradingDisabled ? null : (live?.performance ?? null);
  return <section className="dn-panel dn-hero" aria-label="实盘绩效">
    <div className="dn-panel-head">
      <h2>◆ 实盘</h2>
      <span className={`dn-acct-chip is-live${tradingDisabled ? ' is-disabled' : ''}`}>
        {tradingDisabled ? '交易已停用' : '实盘'}
      </span>
    </div>
    <div className="dn-panel-body dn-hero-body">
      {liveError ? (
        <p className="dn-empty" role="status">实盘绩效加载失败</p>
      ) : !live ? (
        <p className="dn-empty" role="status">加载实盘绩效…</p>
      ) : perf ? (
        <LiveHeroPerfBody perf={perf} live={live} />
      ) : (
        <div className="dn-hero-perf dn-hero-no-perf">
          <div className="dn-hero-top">
            <span className="dn-perf-label">总收益</span>
            <div className="dn-hero-val-row">
              <span className="dn-hero-num">—</span>
            </div>
          </div>
          <div className="dn-hero-foot">
            {!tradingDisabled && <p className="dn-hero-settings">{liveSubLabel(live)}</p>}
            <p className="dn-perf-meta">
              {tradingDisabled
                ? disabledReason
                : live.armed
                  ? '已开启 · 暂无实盘收益记录'
                  : '实盘自动交易未开启'}
            </p>
          </div>
        </div>
      )}
    </div>
  </section>;
}

function OrdersPanel({
  live,
  liveError,
  symbol,
  pick,
  nowMs,
  onHoverOrder,
}: {
  live?: LiveAutoStatusResponse;
  liveError: boolean;
  symbol?: string;
  pick: (sym: string) => void;
  nowMs: number;
  onHoverOrder?: (sym: string | null) => void;
}) {
  const maxSlots = resolveMaxPositions(live);
  const tradingDisabled = isDeskTradingDisabled(live);
  const disabledReason = live?.trading_disabled_reason?.trim() || '当前数据源为币安，OKX 下单已停用';
  const positions = deskLivePositions(live).map(pos => normalizeLivePosition(pos, nowMs));
  const closed = (tradingDisabled ? [] : (live?.closed_trades ?? [])).map(normalizeLiveClosed);
  const slotCount = Math.max(maxSlots, positions.length);

  return <section className="dn-panel dn-orders" aria-label="下单">
    <div className="dn-panel-head">
      <h2>◆ 持仓</h2>
      <span className="dn-panel-sub">
        {live ? `${positions.length}/${maxSlots} 持仓` : '实盘自动交易'}
      </span>
    </div>
    <div className="dn-panel-body dn-orders-body">
      {liveError ? (
        <p className="dn-empty" role="alert">自动下单状态加载失败</p>
      ) : !live ? (
        <p className="dn-empty" role="status">加载自动下单状态…</p>
      ) : <>
        {positions.length === 0 ? (
          <div
            className="dn-order-empty"
            data-order-card="empty-box"
            data-order-armed={String(Boolean(live.armed))}
          >
            <strong>
              {tradingDisabled
                ? '交易已停用 · OKX 下单已停用'
                : live.armed
                  ? '空仓观望 · 等待信号'
                  : live.disarm_reason && live.disarm_reason !== 'user_stop'
                    ? `已自动停：${disarmReasonLabel(live.disarm_reason, live.daily_loss_pct)}`
                    : '实盘自动交易未开启 · 在账户页开启'}
            </strong>
            <span className="dn-empty-sub">
              {tradingDisabled
                ? disabledReason
                : `最多 ${maxSlots} 仓 · 实盘`}
            </span>
          </div>
        ) : (
          <div className="dn-order-slots">
            {Array.from({ length: slotCount }, (_, idx) => {
              const pos = positions[idx];
              if (!pos) {
                return (
                  <div
                    key={`open-empty-${idx}`}
                    className="dn-slot-empty"
                    data-order-card="slot-empty"
                    data-order-slot-index={idx}
                  >
                    <span className="dn-slot-num">仓{idx + 1}</span>
                    <span>空仓位</span>
                  </div>
                );
              }
              return (
                <button
                  type="button"
                  key={pos.id}
                  className="dn-order-card"
                  data-order-card="position"
                  data-order-slot-index={idx}
                  data-order-symbol={pos.symbol}
                  data-order-side={pos.side}
                  aria-pressed={pos.symbol === symbol}
                  onClick={() => pick(pos.symbol)}
                  onMouseEnter={() => onHoverOrder?.(pos.symbol)}
                  onMouseLeave={() => onHoverOrder?.(null)}
                  onFocus={() => onHoverOrder?.(pos.symbol)}
                  onBlur={() => onHoverOrder?.(null)}
                >
                  <div className="dn-pick-top">
                    <span className="dn-pick-id">
                      <span className={`dn-pick-dir ${pos.side === 'long' ? 'is-long' : 'is-short'}`}>
                        {pos.side === 'long' ? '多' : '空'}
                      </span>
                      <span className="dn-pick-sym">{coin(pos.symbol)}</span>
                      <span className="dn-order-status">{pos.status === 'open' ? '持仓中' : '挂单中'}</span>
                    </span>
                    <span className="dn-pick-meta">
                      <span>{formatHeldMinutes(pos.heldMinutes)}</span>
                    </span>
                  </div>
                  <div className="dn-order-line">
                    <span>入场 {price(pos.entryPx)}</span>
                    <span>
                      浮盈 <strong className={retTone(pos.pnlUsdt)}>{formatUsdtSigned(pos.pnlUsdt)}</strong>
                      {' '}
                      <strong className={retTone(pos.returnPct)}>{signedPercent(pos.returnPct)}</strong>
                    </span>
                    <span className="dn-muted">SL {price(pos.slPx)}</span>
                  </div>
                </button>
              );
            })}
          </div>
        )}
        {closed.length > 0 && (
          <div className="dn-closed-box">
            <div className="dn-closed-head">近 5 笔平仓</div>
            <div className="dn-closed-list">
              {closed.slice(0, 5).map(tr => (
                <button
                  type="button"
                  key={tr.id}
                  className="dn-closed-row"
                  aria-pressed={tr.symbol === symbol}
                  onClick={() => pick(tr.symbol)}
                >
                  <span className={`dn-pick-dir ${tr.side === 'long' ? 'is-long' : 'is-short'}`}>
                    {tr.side === 'long' ? '多' : '空'}
                  </span>
                  <span className="dn-closed-sym">{coin(tr.symbol)}</span>
                  <span className="dn-muted">
                    {formatClosedReason(tr.exitReason, tr.exitSignalLabel, tr.exitSignal)}
                  </span>
                  <span className={retTone(tr.pnlUsdt)}>{formatUsdtSigned(tr.pnlUsdt)}</span>
                  <span className={retTone(tr.returnPct)}>{signedPercent(tr.returnPct)}</span>
                </button>
              ))}
            </div>
          </div>
        )}
      </>}
    </div>
  </section>;
}

const MARKET_SORTS: ReadonlyArray<{ key: MarketSortKey; label: string }> = [
  { key: 'change_desc', label: '24h 涨' },
  { key: 'change_asc', label: '24h 跌' },
  { key: 'vol_desc', label: '成交倍数' },
];

const MARKET_FILTERS: ReadonlyArray<{ key: MarketStateFilter; label: string }> = [
  { key: 'all', label: '全部' },
  { key: 'tagged', label: '有状态' },
];

const INITIAL_MARKET_ROWS = 50;

function MarketOverviewPanel({
  stars,
  totalContracts,
  symbol,
  pick,
  status,
}: {
  stars: StarCoin[];
  totalContracts?: number;
  symbol?: string;
  pick: (sym: string) => void;
  status?: string;
}) {
  const [sortKey, setSortKey] = useState<MarketSortKey>('change_desc');
  const [stateFilter, setStateFilter] = useState<MarketStateFilter>('all');
  const [query, setQuery] = useState('');
  const [showAll, setShowAll] = useState(false);

  const taggedCount = useMemo(
    () => stars.filter(item => item.tags && item.tags.length > 0).length,
    [stars],
  );

  const filtered = useMemo(() => {
    const base = filterMarketStars(stars, query, stateFilter);
    return sortMarketStars(base, sortKey);
  }, [stars, sortKey, stateFilter, query]);

  const visible =
    query.trim() || stateFilter === 'tagged' || showAll
      ? filtered
      : filtered.slice(0, INITIAL_MARKET_ROWS);
  const count = totalContracts ?? stars.length;

  return <section className="dn-panel dn-markets" aria-label="行情">
    <div className="dn-panel-head">
      <h2>◆ 行情 <span className="dn-panel-head-sub">· {count}</span></h2>
      <span className="dn-panel-sub">有状态 {taggedCount}</span>
    </div>
    <div className="dn-panel-body dn-markets-body">
      {status ? (
        <p className="dn-empty" role={status.includes('失败') ? 'alert' : 'status'}>{status}</p>
      ) : stars.length === 0 ? (
        <p className="dn-empty">暂无行情数据</p>
      ) : (
        <>
          <div className="dn-markets-controls">
            <input
              type="search"
              className="dn-markets-search"
              aria-label="筛选行情合约"
              placeholder="筛选币种…"
              value={query}
              onChange={e => setQuery(e.target.value)}
            />
            <div className="dn-markets-filters" role="group" aria-label="状态筛选">
              {MARKET_FILTERS.map(opt => (
                <button
                  type="button"
                  key={opt.key}
                  className="dn-filter-chip"
                  aria-pressed={stateFilter === opt.key}
                  onClick={() => setStateFilter(opt.key)}
                >
                  {opt.label}
                </button>
              ))}
            </div>
            <div className="dn-markets-sorts" role="group" aria-label="行情排序">
              {MARKET_SORTS.map(opt => (
                <button
                  type="button"
                  key={opt.key}
                  className="dn-sort-btn"
                  aria-pressed={sortKey === opt.key}
                  onClick={() => setSortKey(opt.key)}
                >
                  {opt.label}
                </button>
              ))}
            </div>
          </div>
          {visible.length === 0 ? (
            <p className="dn-empty">
              {stateFilter === 'tagged' && !query.trim() ? '暂无有状态合约' : '无匹配合约'}
            </p>
          ) : (
            <>
              <div className="dn-markets-head" aria-hidden="true">
                <span>币</span>
                <span className="dn-col-r">24h</span>
                <span className="dn-col-r">成交倍数</span>
                <span className="dn-col-r">状态</span>
              </div>
              <div className="dn-markets-list">
                {visible.map(item => {
                  const name = coin(item.symbol);
                  const selected = item.symbol === symbol;
                  const parsedTags = parseCoinTags(item.tags);
                  return (
                    <div
                      key={item.symbol}
                      className={`dn-market-row${selected ? ' is-selected' : ''}`}
                    >
                      <button
                        type="button"
                        className="dn-market-pick"
                        aria-pressed={selected}
                        onClick={() => pick(item.symbol)}
                      >
                        <span className="dn-market-coin">
                          <span className="dn-market-sym">{name}</span>
                          <span className="dn-market-px">{price(item.price)}</span>
                        </span>
                        <span className={`dn-market-chg ${retTone(item.change_24h)}`}>
                          {signedPercent(item.change_24h)}
                        </span>
                        <span className="dn-market-vol">
                          {item.vol_x != null ? multiple(item.vol_x, 1) : '—'}
                        </span>
                        <span className="dn-market-tags">
                          {parsedTags.length > 0 ? (
                            parsedTags.map(tag => (
                              <span
                                key={tag.raw}
                                className={`dn-tag-chip is-${tag.kind}`}
                                title={tag.title}
                              >
                                {tag.label}
                              </span>
                            ))
                          ) : (
                            <span className="dn-muted">—</span>
                          )}
                        </span>
                      </button>
                      <Link
                        className="dn-market-link"
                        to={`/markets/${encodeURIComponent(item.symbol)}`}
                        aria-label={`查看 ${name} 详情`}
                      >
                        详情
                      </Link>
                    </div>
                  );
                })}
                {!query.trim() && stateFilter === 'all' && !showAll && filtered.length > INITIAL_MARKET_ROWS && (
                  <button
                    type="button"
                    className="dn-markets-more"
                    onClick={() => setShowAll(true)}
                  >
                    展开全部 {filtered.length} 个合约
                  </button>
                )}
              </div>
            </>
          )}
        </>
      )}
    </div>
  </section>;
}

function SignalsPanel({
  signals,
  symbol,
  pick,
  status,
}: {
  signals: SignalRecord[];
  symbol?: string;
  pick: (sym: string) => void;
  status?: string;
}) {
  return <section className="dn-panel dn-signals" aria-label="信号记录">
    <div className="dn-panel-head">
      <h2>◆ 信号记录 <span className="dn-panel-head-sub">· 近 7 天 R1 / R2 / R3</span></h2>
      <span className="dn-panel-sub">最新 {signals.length} 条</span>
    </div>
    <div className="dn-panel-body dn-signals-body">
      {status ? (
        <p className="dn-empty" role={status.includes('失败') ? 'alert' : 'status'}>{status}</p>
      ) : signals.length === 0 ? (
        <p className="dn-empty">近 7 天暂无 R1 / R2 / R3 信号记录</p>
      ) : (
        <div className="dn-signals-wrap">
          <div className="dn-signals-head" aria-hidden="true">
            <span>规则</span>
            <span>币</span>
            <span>触发时间 (北京)</span>
            <span className="dn-col-r">触发价</span>
            <span className="dn-col-r">现在</span>
            <span className="dn-col-r">期间最高</span>
            <span className="dn-col-r">期间最低</span>
            <span className="dn-col-r">已过</span>
            <span className="dn-col-r">模拟单</span>
          </div>
          <div className="dn-signals-list">
            {signals.map(sig => {
              const name = coin(sig.symbol);
              const selected = sig.symbol === symbol;
              const paperText = formatSignalPaperStatus(sig);
              const versionChip = formatSignalVersion(sig);
              return (
                <button
                  type="button"
                  key={sig.id}
                  className={`dn-signal-row${selected ? ' is-selected' : ''}`}
                  aria-pressed={selected}
                  onClick={() => pick(sig.symbol)}
                >
                  <span className={`dn-sig-rule is-${sig.rule.toLowerCase()}`}>
                    {sig.rule_label}
                  </span>
                  <span className="dn-sig-sym-wrap">
                    <span className="dn-sig-sym">{name}</span>
                    {versionChip && (
                      <span
                        className={`dn-sig-ver ${sig.version_a ? 'is-a' : 'is-b'}`}
                        title={sig.version_a ? 'A版：24h 成交额 ≥ $2M' : 'B版：24h 成交额 < $2M'}
                      >
                        {versionChip}
                      </span>
                    )}
                  </span>
                  <span className="dn-sig-time">{beijing(sig.triggered_at, true)}</span>
                  <span className="dn-col-r dn-sig-px">{price(sig.trigger_price)}</span>
                  <span className={`dn-col-r ${retTone(sig.now_pct)}`}>
                    {signedPercent(sig.now_pct, 1)}
                  </span>
                  <span className={`dn-col-r ${retTone(sig.max_pct)}`}>
                    {signedPercent(sig.max_pct, 1)}
                  </span>
                  <span className={`dn-col-r ${retTone(sig.min_pct)}`}>
                    {signedPercent(sig.min_pct, 1)}
                  </span>
                  <span className="dn-col-r dn-muted">{sig.hours_elapsed.toFixed(1)}h</span>
                  <span className={`dn-col-r dn-sig-paper${sig.paper_status === 'open' ? ' is-open' : ''}`}>
                    {paperText}
                  </span>
                </button>
              );
            })}
          </div>
        </div>
      )}
    </div>
  </section>;
}

function HeatPanel({
  heat, heatEnd, symbol, pick, status,
}: {
  heat: HeatRow[];
  heatEnd?: string;
  symbol?: string;
  pick: (sym: string) => void;
  status?: string;
}) {
  return <section className="dn-panel dn-heat" aria-label="爆仓热力">
    <div className="dn-panel-head">
      <h2>◆ 爆仓热力 <span className="dn-panel-head-sub">· 30 分钟爆仓前 16 · 30 分钟</span></h2>
      <span className="dn-panel-sub">每格 1 分钟</span>
    </div>
    <div className="dn-panel-body dn-heat-body">
      {status ? (
        <p className="dn-empty" role={status.includes('失败') ? 'alert' : 'status'}>{status}</p>
      ) : !heat.length ? (
        <p className="dn-empty">近 30 分钟全市场无爆仓记录</p>
      ) : <>
        <div className="dn-heat-list">
          {heat.map(row => (
            <button
              type="button"
              key={row.symbol}
              className="dn-heat-row"
              aria-pressed={row.symbol === symbol}
              onClick={() => pick(row.symbol)}
            >
              <span className="dn-heat-sym">{coin(row.symbol)}</span>
              <span className="dn-heat-cells" aria-hidden="true">
                {row.cells.map((usd, index) => (
                  <i
                    key={index}
                    className="dn-heat-cell"
                    style={{ background: heatCellColor(usd) }}
                    title={usd > 0 ? `$${Math.round(usd)}` : '无爆仓'}
                  />
                ))}
              </span>
            </button>
          ))}
        </div>
        <div className="dn-heat-axis">
          <span>−30m</span>
          <span>灰 = 无爆仓 · 越亮 = 爆仓额越大</span>
          <span>{heatEnd ? beijing(heatEnd) : '最新 1m'}</span>
        </div>
      </>}
    </div>
  </section>;
}

export default function Desk() {
  const [selection, setSelection] = useState<string>();
  const [bar, setBar] = useState<Bar>('1H');
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [hoveredOrderSymbol, setHoveredOrderSymbol] = useState<string | null>(null);
  const gridRef = useRef<HTMLDivElement | null>(null);
  const torusAnchorRef = useRef<TorusAnchorTelemetry | null>(null);
  const reducedMotion = useReducedMotion();

  useEffect(() => {
    const timer = window.setInterval(() => setNowMs(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, []);

  const { data, isError } = useQuery({
    queryKey: ['desk'],
    queryFn: async ({ signal }) => (await authHttp.get<DeskData>('/api/desk', { signal })).data,
    refetchInterval: 15_000,
    refetchIntervalInBackground: false,
    retry: false,
  });
  const liveAutoQuery = useLiveAutoBotStatus();
  const deskLive = useMemo(
    () => deskLiveState(liveAutoQuery.data),
    [liveAutoQuery.data],
  );
  const deskPositions = deskLivePositions(deskLive);
  const maxPositions = resolveMaxPositions(deskLive);

  const selected = resolveCoin(data, selection);
  const symbol = selected?.symbol;
  const chartQuery = useDeskChart(symbol, bar);
  const status = isError && !data ? '交易台数据加载失败' : !data ? '加载交易台数据…' : undefined;
  const tradingDisabled = Boolean(
    data?.header.trading_disabled_reason?.trim()
    || isDeskTradingDisabled(deskLive),
  );
  const ordersKey = [
    data?.stars.length ? 's1' : 's0',
    !tradingDisabled && deskLive?.armed ? '1' : '0',
    maxPositions,
    ...deskPositions.map(p => `${p.id}:${p.symbol}:${p.side}:${p.status}`),
  ].join('|');

  const freshNotice = formatFreshStartNotice(data?.header, nowMs);
  const venueAccumulating = isFreshStartAccumulating(data?.header, FRESH_START_FULL_HOURS);

  return <div className={`desk-page desk-neon${reducedMotion ? ' is-reduced-motion' : ''}`}>
    <DeskHeader data={data} nowMs={nowMs} />
    {freshNotice && (
      <div className="dn-venue-bar" data-desk-venue={data?.header.venue ?? 'binance'} role="note">
        <span className="dn-venue-badge">币安</span>
        <span className="dn-venue-text">{freshNotice}</span>
        {venueAccumulating && <span className="dn-venue-pill">积累中</span>}
      </div>
    )}
    {data?.stale && (
      <div className="dn-stale-bar" data-desk-stale="true" role="status">
        <span className="dn-stale-badge">数据延迟</span>
        <span className="dn-stale-text">
          实时刷新暂时超时，当前展示最近一次快照
          {data.generated_at ? `（${beijing(data.generated_at)}）` : ''}
        </span>
      </div>
    )}
    {isError && <div className="dn-alert" role="alert">交易台数据加载失败</div>}
    <div ref={gridRef} className="dn-grid">
      <LiveHeroPanel
        live={deskLive}
        liveError={liveAutoQuery.isError}
      />
      <DeskBalancePanel />
      <DeskAIPanel />
      <DeskChartPanel symbol={symbol} bar={bar} setBar={setBar} query={chartQuery} deskStatus={status} />
      <StarMapTorus
        data={data}
        positions={deskPositions}
        symbol={symbol}
        pick={setSelection}
        status={status}
        reducedMotion={reducedMotion}
        anchorRef={torusAnchorRef}
        hoveredOrderSymbol={hoveredOrderSymbol}
      />
      <OrdersPanel
        live={deskLive}
        liveError={liveAutoQuery.isError}
        symbol={symbol}
        pick={setSelection}
        nowMs={nowMs}
        onHoverOrder={setHoveredOrderSymbol}
      />
      <MarketOverviewPanel
        stars={data?.stars ?? []}
        totalContracts={data?.header.contracts}
        symbol={symbol}
        pick={setSelection}
        status={status}
      />
      <DeskOrderPulses
        gridRef={gridRef}
        torusAnchorRef={torusAnchorRef}
        selectedSymbol={symbol}
        hoveredOrderSymbol={hoveredOrderSymbol}
        reducedMotion={reducedMotion}
        ordersKey={ordersKey}
      />
      <HeatPanel heat={data?.heat ?? []} heatEnd={data?.heat_end} symbol={symbol} pick={setSelection} status={status} />
      <SignalsPanel signals={data?.signals ?? []} symbol={symbol} pick={setSelection} status={status} />
    </div>
  </div>;
}
