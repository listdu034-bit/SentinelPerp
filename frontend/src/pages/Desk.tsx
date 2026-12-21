import { useEffect, useMemo, useRef, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import * as Dialog from '@radix-ui/react-dialog';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import type {
  LiveAutoPerformance,
  LiveAutoStatusResponse,
  PickSlotItem,
  PickSlotsResponse,
} from '../types';
import { CollectionModes, useCollectionModes } from '../signal/CollectionModes';
import type { OpenCycle } from '../signal/directionalCycles';
import { DeskChartPanel, PhasePortraitPanel, useDeskChart } from './DeskChart';
import StarMapTorus, { type TorusAnchorTelemetry } from './StarMapTorus';
import DeskOrderPulses from './DeskOrderPulses';
import DeskSystemHealth from './DeskSystemHealth';
import {
  beijing, beijingClock, botChipState, buildTickerItems, coin,
  deskLivePositions, deskLiveState, feedKindMeta,
  feedTime, formatAge, formatFreshStartNotice,
  FRESH_START_FULL_HOURS, FRESH_START_PHASE_HOURS, FRESH_START_SHORT_HOURS,
  heatCellColor, isDeskTradingDisabled, isFreshStartAccumulating,
  lagClock, lagSource, lagTone, price, resolveCoin, signedPercent, utcClock,
  type Bar, type DeskData, type FeedItem, type HeatRow,
} from './deskData';
import { retTone } from './picksData';
import {
  DEFAULT_JEV_POOL_CAP, elapsedMinutesSince, formatHeldMinutes, formatProbPct,
  formatUsdtSigned, isCandidateJevVisible, slotCaseChip,
  slotSourceKey, slotSourceLabel, slotTooltip, usePickSlots,
} from './slotsData';
import {
  buildPositionProgress, disarmReasonLabel, formatPerfMetaLine, formatPerfPct,
  formatPerfUsdt, formatPerfWinRate, liveSubLabel, normalizeLiveClosed,
  normalizeLivePosition, perfSignedTone, resolveMaxPositions,
  useLiveAutoBotStatus, useOpenCyclesForPositions,
  type NormalizedOrderPosition,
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
  return <div className="dn-header" role="region" aria-label="交易台概览">
    <div className="dn-brand">
      <img src="/brand/mark-128.png" alt="" width={36} height={36} className="dn-brand-mark" />
      <h1 className="dn-title">交易台</h1>
    </div>
    <div className="dn-counters">
      <div className="dn-counter" title="特征库进行中上涨周期">
        <div className="dn-counter-label">上涨周期</div>
        <div className="dn-counter-value dn-counter-green">{header?.open_up_cycles ?? '—'}</div>
      </div>
      <div className="dn-counter">
        <div className="dn-counter-label">逼空中</div>
        <div className="dn-counter-value dn-counter-red">{header?.squeeze_count ?? '—'}</div>
      </div>
      <div className="dn-counter">
        <div className="dn-counter-label">空头拥挤</div>
        <div className="dn-counter-value dn-counter-amber">{header?.fall_squeeze_count ?? '—'}</div>
      </div>
      <div className="dn-counter" title="已过顶且资金费 ≤ −0.10%、散户多空比 ≥ 1.2（描述性提醒）">
        <div className="dn-counter-label">别碰</div>
        <div className="dn-counter-value dn-counter-violet">{header?.avoid_count ?? '—'}</div>
      </div>
      <div className="dn-counter">
        <div className="dn-counter-label">红灯亮</div>
        <div className="dn-counter-value dn-counter-amber">{header?.lit_count ?? '—'}</div>
      </div>
      <div className="dn-counter">
        <div className="dn-counter-label">见顶观察(24h)</div>
        <div className="dn-counter-value dn-counter-yellow">{header?.top_watch_24h_count ?? '—'}</div>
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

function LiveTicker({
  feed, reducedMotion, accumulating,
}: {
  feed: FeedItem[];
  reducedMotion: boolean;
  accumulating?: boolean;
}) {
  const items = useMemo(() => buildTickerItems(feed), [feed]);
  return <div className="dn-ticker" role="region" aria-label="实时信号滚动条">
    <div className="dn-live-badge"><span className="dn-live-dot" aria-hidden="true">●</span> LIVE</div>
    <div className="dn-ticker-viewport">
      {items.length > 0 ? (
        <div className="dn-tape">
          {items.map(entry => (
            <span key={entry.id} className="dn-tape-item" style={{ color: entry.color }}>{entry.text}</span>
          ))}
          {!reducedMotion && items.map(entry => (
            <span key={`dup-${entry.id}`} className="dn-tape-item" style={{ color: entry.color }} aria-hidden="true">
              {entry.text}
            </span>
          ))}
        </div>
      ) : (
        <div className="dn-tape-empty">{accumulating ? '数据积累中 · 暂无信号记录' : '近 7 天暂无信号记录'}</div>
      )}
    </div>
  </div>;
}

function CandidatePoolPanel({
  data, isError, symbol, pick, nowMs, maxPositions, accumulating, tradingDisabled,
}: {
  data?: PickSlotsResponse;
  isError: boolean;
  symbol?: string;
  pick: (sym: string) => void;
  nowMs: number;
  maxPositions: number;
  accumulating?: boolean;
  tradingDisabled?: boolean;
}) {
  const jevCap = data?.jev_pool_cap ?? DEFAULT_JEV_POOL_CAP;
  const slots = data?.slots ?? [];
  const totalCount = data?.total_candidates ?? slots.length;
  const longCount = slots.filter(slot => slot.direction === 'long').length;
  const shortCount = slots.filter(slot => slot.direction === 'short').length;

  return <section className="dn-panel dn-picks" aria-label="选币">
    <div className="dn-panel-head">
      <h2>◆ 候选池 <span className="dn-panel-head-sub">· {totalCount} · Jev 前 {jevCap}</span></h2>
      <span className="dn-panel-sub">多 {longCount} · 空 {shortCount}</span>
    </div>
    <div className="dn-panel-body dn-picks-body">
      {isError ? (
        <p className="dn-empty" role="alert">候选池加载失败</p>
      ) : !data ? (
        <p className="dn-empty" role="status">加载候选池…</p>
      ) : slots.length === 0 ? (
        <p className="dn-empty">{accumulating ? '积累中 · 暂无符合规则的币' : '暂无符合规则的币'}</p>
      ) : (
        <div className="dn-slots-list">
          {slots.map((slot, index) => {
            const rank = slot.slot_index || index + 1;
            const isShort = slot.direction === 'short';
            const jevVisible = isCandidateJevVisible(slot, index, jevCap);
            const srcKey = slotSourceKey(slot.source);
            const caseChip = slotCaseChip(slot);
            const jevProb = slot.jev_tp_prob ?? slot.jev_prob;
            const tip = slotTooltip(slot);
            const held = formatHeldMinutes(elapsedMinutesSince(slot.entered_at, nowMs));
            return (
              <button
                type="button"
                key={`${rank}-${slot.symbol}-${slot.direction}`}
                className={`dn-slot-row ${isShort ? 'is-short-slot' : 'is-long-slot'}${slot.jev_chosen ? ' is-jev' : ''}${!jevVisible ? ' is-beyond-jev' : ''}`}
                aria-pressed={slot.symbol === symbol}
                title={tip || undefined}
                onClick={() => pick(slot.symbol)}
              >
                <span
                  className={`dn-ladder-badge ${isShort ? 'is-short' : 'is-long'}`}
                  aria-label={`${isShort ? '空' : '多'} #${rank}`}
                >
                  <span className="dn-sr-only">#</span>
                  {rank}
                </span>
                <span className="dn-ladder-main">
                  <span className="dn-pick-top">
                    <span className="dn-pick-id">
                      <span className="dn-pick-sym">{coin(slot.symbol)}</span>
                      {slot.jev_chosen && (
                        <span
                          className="dn-jev-star"
                          title={`Jev 选中 · 净正概率 ${formatProbPct(slot.jev_tp_prob)}`}
                        >
                          ★ {formatProbPct(jevProb)}
                        </span>
                      )}
                      {slot.held ? (
                        <span className="dn-jev-unseen">已持仓</span>
                      ) : slot.thin_book ? (
                        <span className="dn-jev-unseen">盘口太薄</span>
                      ) : slot.not_listed ? (
                        <span className="dn-jev-unseen">账户无此合约</span>
                      ) : !jevVisible ? (
                        <span className="dn-jev-unseen">Jev 未看</span>
                      ) : null}
                    </span>
                    <span className="dn-pick-meta">
                      <span className="dn-pool-px">{price(slot.current_price)}</span>
                      <span className={`dn-pick-ret ${retTone(slot.ret_since_entry)}`}>
                        {signedPercent(slot.ret_since_entry)}
                      </span>
                      <span className="dn-pick-age">{held}</span>
                    </span>
                  </span>
                  <span className="dn-pick-tags">
                    {slot.rule_tags.map(tag => (
                      <span
                        key={tag}
                        className={`dn-pick-tag${isShort ? ' is-short-tag' : ' is-long-tag'}`}
                      >
                        {tag}
                      </span>
                    ))}
                    <span className={`dn-slot-source is-source-${srcKey}`}>
                      {slotSourceLabel(srcKey)}
                    </span>
                    {caseChip && (
                      <span className={`dn-slot-case-chip ${caseChip.tone}`}>
                        {caseChip.label}
                      </span>
                    )}
                    {isShort && slot.stop_price != null && (
                      <span className="dn-pool-stop">止损 {price(slot.stop_price)}</span>
                    )}
                    {slot.badge && (
                      <span className="dn-slot-badge">{slot.badge}</span>
                    )}
                  </span>
                </span>
              </button>
            );
          })}
        </div>
      )}
      <div className="dn-picks-foot">
        <span className="dn-panel-sub">
          {tradingDisabled
            ? '仅供观察 · 交易已停用'
            : `Jev 从全部候选中选 ≤${maxPositions} 个下单`}
        </span>
        <Link className="dn-picks-more" to="/picks">候选池与计分板 →</Link>
      </div>
    </div>
  </section>;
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

function formatPositionExitStatus(
  status: 'none' | 'warning' | 'triggered' | undefined,
  signalLabel: string | null | undefined,
  signal: string | null | undefined,
): { text: string; tone: string } {
  const label = signalLabel || signal || '见顶';
  if (status === 'triggered') return { text: `触发：${label}`, tone: 'is-triggered' };
  if (status === 'warning') return { text: `警告：${label}`, tone: 'is-warning' };
  return { text: '离场信号：无', tone: 'is-clear' };
}

function RuleProgressBar({
  pos,
  cycle,
  poolSlot,
  loading,
  isError,
}: {
  pos: NormalizedOrderPosition;
  cycle?: OpenCycle;
  poolSlot?: PickSlotItem;
  loading: boolean;
  isError: boolean;
}) {
  const model = buildPositionProgress(pos, cycle, poolSlot);
  const showCycleLoading = pos.side === 'long' && loading && !cycle;
  const showCycleError = pos.side === 'long' && isError && !cycle;

  return (
    <div className={`dn-prog-wrap is-${model.side}`}>
      {showCycleLoading ? (
        <div className="dn-prog is-skeleton" aria-label="阶段数据加载中">
          <div className="dn-prog-track" style={{ gridTemplateColumns: 'repeat(4, minmax(0, 1fr))' }}>
            {[0, 1, 2, 3].map(idx => (
              <span key={idx} className="dn-prog-seg is-skeleton" />
            ))}
          </div>
          <div className="dn-prog-fallback">加载阶段数据…</div>
        </div>
      ) : showCycleError ? (
        <div className="dn-prog-fallback">阶段数据加载失败</div>
      ) : (
        <div
          className={`dn-prog is-${model.side}`}
          role="progressbar"
          aria-label={model.ariaLabel}
          aria-valuemin={1}
          aria-valuemax={model.stops.length}
          aria-valuenow={model.activeIndex + 1}
        >
          <div
            className="dn-prog-track"
            style={{ gridTemplateColumns: `repeat(${model.stops.length}, minmax(0, 1fr))` }}
          >
            {model.stops.map(stop => (
              <span
                key={stop.key}
                className={`dn-prog-seg is-${stop.state}${stop.isExitEnd ? ' is-exit-end' : ''}${stop.key === 'warn' && stop.state === 'current' ? ' is-warn' : ''}`}
              >
                {stop.state === 'current' && <span className="dn-prog-dot" aria-hidden="true" />}
              </span>
            ))}
          </div>
          <div
            className={`dn-prog-labels${model.stops.length === 2 ? ' is-two' : ''}`}
          >
            {model.stops.map(stop => (
              <div
                key={stop.key}
                className={`dn-prog-stop is-${stop.state}${stop.isExitEnd ? ' is-exit-end' : ''}`}
              >
                <span className="dn-prog-stop-title">{stop.title}</span>
              </div>
            ))}
          </div>
          {model.noCycleNote && (
            <div className="dn-prog-fallback">{model.noCycleNote}</div>
          )}
        </div>
      )}
      <div className="dn-prog-meta">
        <div className="dn-prog-meta-line">
          <span className="dn-hold-text">{model.heldText}</span>
          <span aria-hidden="true">·</span>
          <span className="dn-prog-sl">{model.slLine}</span>
        </div>
        <span className="dn-hold-meter" aria-hidden="true">
          <span
            className="dn-hold-meter-fill"
            style={{ width: `${Math.round(model.heldRatio * 100)}%` }}
          />
        </span>
      </div>
    </div>
  );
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
  const maxSlots = resolveMaxPositions(live);
  const tradingDisabled = isDeskTradingDisabled(live);
  const disabledReason = live?.trading_disabled_reason?.trim() || '当前数据源为币安，OKX 下单已停用';
  const perf = tradingDisabled ? null : (live?.performance ?? null);
  return <section className="dn-panel dn-hero" aria-label="实盘绩效">
    <div className="dn-panel-head">
      <h2>◆ 实盘 <span className="dn-panel-head-sub">· Jev {maxSlots} 仓</span></h2>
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
  slots,
  openCycles,
  openCyclesLoading,
  openCyclesError,
  symbol,
  pick,
  nowMs,
  onHoverOrder,
}: {
  live?: LiveAutoStatusResponse;
  liveError: boolean;
  slots?: PickSlotItem[];
  openCycles?: OpenCycle[];
  openCyclesLoading: boolean;
  openCyclesError: boolean;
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

  const cycleBySymbol = useMemo(() => {
    const map = new Map<string, OpenCycle>();
    for (const c of openCycles ?? []) {
      if (!map.has(c.symbol)) map.set(c.symbol, c);
    }
    return map;
  }, [openCycles]);

  const slotByKey = useMemo(() => {
    const map = new Map<string, PickSlotItem>();
    for (const item of slots ?? []) {
      map.set(`${item.symbol}:${item.direction}`, item);
    }
    return map;
  }, [slots]);

  return <section className="dn-panel dn-orders" aria-label="下单">
    <div className="dn-panel-head">
      <h2>◆ 持仓 <span className="dn-panel-head-sub">· Jev {maxSlots} 仓</span></h2>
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
                : `Jev 从候选池前 12 中选 ≤${maxSlots} 个下单 · 实盘`}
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
              const exitBadge = formatPositionExitStatus(
                pos.exitStatus,
                pos.exitSignalLabel,
                pos.exitSignal,
              );
              return (
                <button
                  type="button"
                  key={pos.id}
                  className="dn-order-card"
                  data-order-card="position"
                  data-order-slot-index={idx}
                  data-order-symbol={pos.symbol}
                  data-order-side={pos.side}
                  data-order-exit={pos.exitStatus ?? 'none'}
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
                      <span className={`dn-exit-pill ${exitBadge.tone}`}>{exitBadge.text}</span>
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
                  <RuleProgressBar
                    pos={pos}
                    cycle={cycleBySymbol.get(pos.symbol)}
                    poolSlot={slotByKey.get(`${pos.symbol}:${pos.side}`)}
                    loading={openCyclesLoading}
                    isError={openCyclesError}
                  />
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
                  <span className="dn-feed-sym">{coin(tr.symbol)}</span>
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

function FeedPanel({
  feed, symbol, pick, nowMs, status, accumulating,
}: {
  feed: FeedItem[];
  symbol?: string;
  pick: (sym: string) => void;
  nowMs: number;
  status?: string;
  accumulating?: boolean;
}) {
  return <section className="dn-panel dn-feed" aria-label="信号流">
    <div className="dn-panel-head">
      <h2>◆ 信号流</h2>
      <span className="dn-live-dot dn-down">● LIVE</span>
    </div>
    <div className="dn-panel-body dn-feed-body">
      {status ? (
        <p className="dn-empty" role={status.includes('失败') ? 'alert' : 'status'}>{status}</p>
      ) : !feed.length ? (
        <p className="dn-empty">{accumulating ? '积累中 · 暂无信号记录' : '近 7 天暂无信号记录'}</p>
      ) : (
        <div className="dn-feed-list">
          {feed.map(item => {
            const meta = feedKindMeta[item.kind];
            return (
              <button
                type="button"
                key={item.id}
                className="dn-feed-row"
                aria-pressed={item.symbol === symbol}
                onClick={() => pick(item.symbol)}
              >
                <span className="dn-feed-time">{feedTime(item.time, nowMs)}</span>
                <span className="dn-feed-sym">{coin(item.symbol)}</span>
                <span className="dn-feed-kind" style={{ color: meta.color }}>{meta.label}</span>
                <span className="dn-feed-fact" title={item.fact}>{item.fact}</span>
              </button>
            );
          })}
        </div>
      )}
    </div>
  </section>;
}

function HeatPanel({
  heat, mode, heatEnd, symbol, pick, status,
}: {
  heat: HeatRow[];
  mode?: 'squeeze' | 'top_liq';
  heatEnd?: string;
  symbol?: string;
  pick: (sym: string) => void;
  status?: string;
}) {
  const sub = mode === 'squeeze' ? '逼空中的币' : '30 分钟爆仓前 16';
  return <section className="dn-panel dn-heat" aria-label="爆仓热力">
    <div className="dn-panel-head">
      <h2>◆ 爆仓热力 <span className="dn-panel-head-sub">· {sub} · 30 分钟</span></h2>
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
  const slotsQuery = usePickSlots();
  const liveAutoQuery = useLiveAutoBotStatus();
  const deskLive = useMemo(
    () => deskLiveState(liveAutoQuery.data),
    [liveAutoQuery.data],
  );
  const deskPositions = deskLivePositions(deskLive);
  const maxPositions = resolveMaxPositions(deskLive);
  const hasOpenOrderPositions = deskPositions.length > 0;
  const openCyclesQuery = useOpenCyclesForPositions(hasOpenOrderPositions);

  const selected = resolveCoin(data, selection);
  const symbol = selected?.symbol;
  const chartQuery = useDeskChart(symbol, bar);
  const status = isError ? '交易台数据加载失败' : !data ? '加载交易台数据…' : undefined;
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
  const phaseAccumulating = isFreshStartAccumulating(data?.header, FRESH_START_PHASE_HOURS);
  const shortAccumulating = isFreshStartAccumulating(data?.header, FRESH_START_SHORT_HOURS);

  return <div className={`desk-page desk-neon${reducedMotion ? ' is-reduced-motion' : ''}`}>
    <DeskHeader data={data} nowMs={nowMs} />
    {freshNotice && (
      <div className="dn-venue-bar" data-desk-venue={data?.header.venue ?? 'binance'} role="note">
        <span className="dn-venue-badge">币安</span>
        <span className="dn-venue-text">{freshNotice}</span>
        {venueAccumulating && <span className="dn-venue-pill">积累中</span>}
      </div>
    )}
    <LiveTicker feed={data?.feed ?? []} reducedMotion={reducedMotion} accumulating={shortAccumulating} />
    {isError && <div className="dn-alert" role="alert">交易台数据加载失败</div>}
    <div ref={gridRef} className="dn-grid">
      <LiveHeroPanel
        live={deskLive}
        liveError={liveAutoQuery.isError}
      />
      <DeskChartPanel symbol={symbol} bar={bar} setBar={setBar} query={chartQuery} deskStatus={status} />
      <PhasePortraitPanel symbol={symbol} query={chartQuery} deskStatus={status} accumulating={phaseAccumulating} />
      <StarMapTorus
        data={data}
        slotsData={slotsQuery.data}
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
        slots={slotsQuery.data?.slots}
        openCycles={openCyclesQuery.data?.cycles}
        openCyclesLoading={openCyclesQuery.isLoading}
        openCyclesError={openCyclesQuery.isError}
        symbol={symbol}
        pick={setSelection}
        nowMs={nowMs}
        onHoverOrder={setHoveredOrderSymbol}
      />
      <CandidatePoolPanel
        data={slotsQuery.data}
        isError={slotsQuery.isError}
        symbol={symbol}
        pick={setSelection}
        nowMs={nowMs}
        maxPositions={maxPositions}
        accumulating={shortAccumulating}
        tradingDisabled={tradingDisabled}
      />
      <DeskOrderPulses
        gridRef={gridRef}
        torusAnchorRef={torusAnchorRef}
        selectedSymbol={symbol}
        hoveredOrderSymbol={hoveredOrderSymbol}
        reducedMotion={reducedMotion}
        ordersKey={ordersKey}
      />
      <HeatPanel heat={data?.heat ?? []} mode={data?.heat_mode} heatEnd={data?.heat_end} symbol={symbol} pick={setSelection} status={status} />
      <FeedPanel feed={data?.feed ?? []} symbol={symbol} pick={setSelection} nowMs={nowMs} status={status} accumulating={shortAccumulating} />
    </div>
  </div>;
}
