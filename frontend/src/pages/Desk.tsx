import { useEffect, useMemo, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import type {
  JevBotStatusResponse,
  LiveAutoStatusResponse,
  PickSlotItem,
  PickSlotsResponse,
} from '../types';
import type { OpenCycle } from '../signal/directionalCycles';
import { livePhaseLabels } from '../signal/phase';
import { DeskChartPanel, PhasePortraitPanel, linePath, useDeskChart } from './DeskChart';
import {
  beijing, beijingClock, botChipState, bpsPercent, buildTickerItems, coin, feedKindMeta,
  feedTime, formatAge, fundingPercent, heatCellColor, lagClock, lagSource, lagTone, layoutStars,
  mergeLiveCoin, multiple, number, price, resolveCoin, signedPercent, squeezeChipMeta,
  squeezeMetricsTooltip, starColorHex, starRings, starTags, topChipMeta, utcClock,
  type Bar, type Bucket, type DeskData, type FeedItem, type HeatRow, type LiveCoinData,
  type PaperResults, type StarCoin,
} from './deskData';
import { retTone } from './picksData';
import {
  DEFAULT_JEV_POOL_CAP, elapsedMinutesSince, formatHeldMinutes, formatProbPct,
  formatUsdtSigned, isCandidateJevVisible, jevEmptyStateLabel, slotCaseChip,
  slotSourceKey, slotSourceLabel, slotTooltip, useJevBotStatus, usePickSlots,
} from './slotsData';
import {
  buildPositionProgress, disarmReasonLabel, liveSubLabel, normalizeDemoClosed,
  normalizeDemoPosition, normalizeLiveClosed, normalizeLivePosition, selectOrdersAccount,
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

function DeskHeader({ data, nowMs }: { data?: DeskData; nowMs: number }) {
  const header = data?.header;
  const bot = botChipState(header);
  const lagAt = lagSource(header);
  const lagClass = lagTone(lagAt, nowMs);
  const marketAge = formatAge(data?.market_minute_at ?? data?.generated_at ?? lagAt, nowMs);
  return <header className="dn-header">
    <div className="dn-brand">
      <div className="dn-logo" aria-hidden="true">SP</div>
      <div>
        <h1 className="dn-title">交易台</h1>
        <div className="dn-subtitle">LIVE TERMINAL · 单币筹码 · 逼空 → 见顶 → 出货 · Jev 从全部候选中选 ≤2 个下单</div>
      </div>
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
      <div className="dn-clock-box">
        <div className="dn-utc">{utcClock(nowMs)}</div>
        <div className="dn-clock-sub">
          <span>北京 {beijingClock(nowMs)}</span>
          {marketAge && <><span>·</span><span>全市场 {marketAge}</span></>}
          <span>·</span>
          <span className={`dn-bot-chip ${bot.active ? 'is-on' : ''}`}>{bot.label}</span>
        </div>
      </div>
    </div>
  </header>;
}

function LiveTicker({ feed, reducedMotion }: { feed: FeedItem[]; reducedMotion: boolean }) {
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
        <div className="dn-tape-empty">近 7 天暂无信号记录</div>
      )}
    </div>
  </div>;
}

function SelectedSparkline({
  buckets, change24h, bar, symbol,
}: {
  buckets?: Bucket[];
  change24h: number | null;
  bar: Bar;
  symbol: string;
}) {
  if (!buckets?.length) return null;
  const slice = bar === '1H' ? buckets.slice(-24) : buckets;
  const closes = slice.map(item => item.close);
  const known = closes.filter((value): value is number => value != null);
  if (known.length < 2) return null;
  const lo = Math.min(...known);
  const hi = Math.max(...known);
  const w = 260;
  const h = 60;
  const step = w / Math.max(1, closes.length - 1);
  const path = linePath(closes, index => index * step, 6, h - 6);
  const stroke = (change24h ?? 0) < 0 ? '#FF3B6B' : '#39FF88';
  const label = bar === '1H' ? '◆ 24h 价格走势' : `◆ 走势概览 · ${bar}`;
  return <div className="dn-spark-box">
    <div className="dn-panel-head">
      <span>{label}</span>
      <span className={(change24h ?? 0) < 0 ? 'dn-down' : 'dn-up'}>{signedPercent(change24h)}</span>
    </div>
    <svg className="dn-spark-svg" viewBox={`0 0 ${w} ${h}`} preserveAspectRatio="none" role="img"
      aria-label={`${coin(symbol)} 迷你价格走势`}>
      <path d={path} fill="none" stroke={stroke} strokeWidth="1.8" vectorEffect="non-scaling-stroke" />
    </svg>
    <div className="dn-spark-range">
      <span>低 {price(lo)}</span>
      <span>高 {price(hi)}</span>
    </div>
  </div>;
}

function SelectedPanel({
  selected, live, marketMinuteAt, nowMs, paper, bar, buckets, status,
}: {
  selected?: StarCoin;
  live?: LiveCoinData;
  marketMinuteAt?: string | null;
  nowMs: number;
  paper?: PaperResults;
  bar: Bar;
  buckets?: Bucket[];
  status?: string;
}) {
  const heroTone = selected?.change_24h == null || selected.change_24h === 0
    ? ''
    : selected.change_24h > 0 ? 'is-up' : 'is-down';
  const riseValue = selected?.has_open_cycle && selected.cycle_rise != null
    ? selected.cycle_rise
    : selected?.change_24h ?? null;
  const riseLabel = selected?.has_open_cycle && selected.cycle_rise != null ? '本轮涨幅' : '24h 涨跌';
  const riseTone = riseValue == null || riseValue === 0 ? '' : riseValue > 0 ? 'dn-up' : 'dn-down';
  const fundingTone = selected?.funding == null ? '' : selected.funding < -0.0005 ? 'dn-down' : selected.funding > 0.0005 ? 'dn-up' : '';
  const tw = paper?.top_watch;
  const rk = paper?.rocket;

  const showDrawdown = (selected?.has_open_cycle || selected?.is_past_top)
    && selected.drawdown_from_high != null
    && selected.drawdown_from_high <= -0.10;
  const squeezeKind = selected?.squeeze_kind
    ?? (selected?.squeeze_funding_bps != null ? 'pump' : null);
  const isAvoid = Boolean(selected?.hint_avoid);
  const topType = selected?.top_type ?? null;
  const riseType = selected?.rise_type
    ?? (squeezeKind === 'pump' ? selected?.squeeze_type ?? null : null);
  const riseMetrics = selected?.rise_metrics ?? selected?.squeeze_metrics ?? null;
  const avoidFallBps = selected?.fall_funding_bps
    ?? (squeezeKind === 'fall' ? selected?.squeeze_funding_bps ?? null : null);
  const redLightText = selected?.is_lit ? '亮' : selected?.is_past_top ? '已过顶' : '未亮';
  const quoteAge = formatAge(live?.price_at ?? live?.as_of ?? marketMinuteAt, nowMs);
  const lsAge = formatAge(live?.ls_at, nowMs);

  return <section className="dn-panel dn-selected" aria-label="选中">
    <div className="dn-panel-head">
      <h2>◆ 选中 · {selected ? coin(selected.symbol) : '—'}</h2>
      <span className="dn-up">{bar}</span>
    </div>
    {status ? (
      <p className="dn-empty" role={status.includes('失败') ? 'alert' : 'status'}>{status}</p>
    ) : !selected ? (
      <p className="dn-empty">暂无选中币种</p>
    ) : <>
      <div className={`dn-hero-price ${heroTone}`}>{price(selected.price)}</div>
      <div className="dn-hero-sub">
        {riseLabel} <span className={riseTone}>{signedPercent(riseValue)}</span>
        {showDrawdown && (
          <>
            {' · '}距高点 <span className="dn-down">{signedPercent(selected.drawdown_from_high ?? null, 0)}</span>
          </>
        )}
        {' · '}持仓量（币）<span className="dn-cyan">{multiple(selected.oi_coins_multiple)}</span>
      </div>
      {quoteAge && (
        <div className="dn-fresh-bar">
          <span>行情 {quoteAge}</span>
          {lsAge && <><span>·</span><span>多空比 {lsAge}（5m 更新）</span></>}
        </div>
      )}
      {isAvoid ? (
        <div className="dn-avoid-chip">
          <strong>已过顶 · 散户接盘 · 别碰</strong>
          {avoidFallBps != null && (
            <div>高点后资金费平均 {bpsPercent(avoidFallBps)}</div>
          )}
          <div className="dn-avoid-sub">
            别追空（空头拥挤），也别抄底（回落期多继续跌）。2026-11–12 观察 15 次（10 币），3 天后多数更低、中位约 −13%，资金费抵不了跌幅；样本小，仅作提醒。
          </div>
        </div>
      ) : topType != null ? (() => {
        const chip = topChipMeta(topType, selected.top_metrics, riseType, riseMetrics);
        return (
          <div className={chip.className} title={chip.tooltip || undefined}>
            <strong>{chip.title}</strong>
            {chip.body}
          </div>
        );
      })() : squeezeKind === 'pump' && (selected.squeeze_funding_bps != null || selected.squeeze_type != null) ? (() => {
        const chip = squeezeChipMeta(
          selected.squeeze_type,
          selected.squeeze_funding_bps,
          selected.squeeze_metrics,
        );
        return (
          <div className={chip.className} title={chip.tooltip || undefined}>
            <strong>{chip.title}</strong>
            {chip.body}
          </div>
        );
      })() : squeezeKind === 'fall' && selected.squeeze_funding_bps != null ? (
        <div className="dn-fall-chip">
          <strong>空头拥挤 · 禁追空</strong>
          高点后资金费平均 {bpsPercent(selected.squeeze_funding_bps)}，回落期空头拥挤，谨慎追空
        </div>
      ) : riseType === 's4_build' ? (
        <div
          className="dn-s4-label"
          title={squeezeMetricsTooltip(riseMetrics, selected.pump_funding_bps) || undefined}
        >
          <span className="dn-s4-tag">涨法 · 加仓拉升</span>
          {riseMetrics?.oi_chg_pct != null && (
            <span>币持仓 {riseMetrics.oi_chg_pct >= 0 ? '+' : '−'}{Math.abs(riseMetrics.oi_chg_pct).toFixed(0)}%</span>
          )}
        </div>
      ) : null}
      <dl className="dn-metrics">
        <div>
          <dt>资金费（最新）</dt>
          <dd className={fundingTone}>{fundingPercent(selected.funding, 3)}</dd>
        </div>
        <div>
          <dt>拉升期资金费平均</dt>
          <dd className={(selected.pump_funding_bps ?? 0) < -5 ? 'dn-down' : ''}>
            {bpsPercent(selected.pump_funding_bps ?? null, 2)}
          </dd>
        </div>
        <div>
          <dt>高点后资金费平均</dt>
          <dd className={(selected.fall_funding_bps ?? 0) < -5 ? 'dn-amber' : ''}>
            {bpsPercent(selected.fall_funding_bps ?? null, 2)}
          </dd>
        </div>
        <div>
          <dt>散户多空比</dt>
          <dd>{number(selected.ls, 2)}</dd>
        </div>
        <div>
          <dt>大户持仓比</dt>
          <dd>{number(selected.tp, 2)}</dd>
        </div>
        <div>
          <dt>见顶观察</dt>
          <dd className={selected.top_watch_at ? 'dn-yellow' : 'dn-muted'}>
            {selected.top_watch_at ? `${beijing(selected.top_watch_at)} 已触发` : '未触发'}
          </dd>
        </div>
        <div>
          <dt>红灯</dt>
          <dd className={selected.is_lit ? 'dn-amber' : 'dn-muted'}>
            {redLightText}
          </dd>
        </div>
      </dl>
      {tw && rk && (
        <div className="dn-paper">
          <div className="dn-panel-head"><span>◆ 纸面结果</span></div>
          <div className="dn-paper-row">
            <div className="dn-paper-top">
              <span>见顶观察（近 {tw.window_days} 天）</span>
              <span>{tw.n} 条 · 已结算 {tw.settled}</span>
            </div>
            <div className="dn-paper-sub">
              {tw.settled > 0
                ? `胜 ${tw.win} / 负 ${tw.lose} · 24h 做空均值 ${signedPercent(tw.mean_short_return_24h)}（不含费用）`
                : '等待结算（不含费用）'}
            </div>
          </div>
          <div className="dn-paper-row">
            <div className="dn-paper-top">
              <span>火箭回落（近 {rk.window_days} 天）</span>
              <span>{rk.n} 条 · 已结算 {rk.settled}</span>
            </div>
            <div className="dn-paper-sub">
              {rk.settled > 0
                ? `止损/72h ${signedPercent(rk.mean_x1)}（对照 ${signedPercent(rk.mean_rand_x1)}） · 48h ${signedPercent(rk.mean_x2)}（对照 ${signedPercent(rk.mean_rand_x2)}）`
                : '等待结算'}
            </div>
            {rk.blocked_n > 0 && (
              <div className="dn-paper-sub">被逼空拦下 {rk.blocked_n}</div>
            )}
          </div>
          <div className="dn-paper-note">2027-02 前不做结论 · 对照为随机做空</div>
        </div>
      )}
      <SelectedSparkline buckets={buckets} change24h={selected.change_24h} bar={bar} symbol={selected.symbol} />
    </>}
  </section>;
}

function StarMapPanel({
  data, symbol, pick, status,
}: {
  data?: DeskData;
  symbol?: string;
  pick: (sym: string) => void;
  status?: string;
}) {
  const [hovered, setHovered] = useState<StarCoin | null>(null);
  const { dust, active } = useMemo(
    () => layoutStars(data?.stars ?? [], symbol),
    [data?.stars, symbol],
  );
  const tooltipText = (item: StarCoin) =>
    `${coin(item.symbol)} · ${livePhaseLabels[item.live_phase]} · ${starTags(item).join(' / ')} · 1h 成交 ${item.vol_x != null ? multiple(item.vol_x, 1) : '—'}`;

  return <section className="dn-panel dn-starmap" aria-label="全市场星图">
    <div className="dn-panel-head">
      <h2>◆ 全市场星图 · {data?.header.contracts ?? '—'} 合约</h2>
      <span className="dn-panel-sub">外→内：横盘 · 下跌 · 起爆 · 拉升 · 回调</span>
    </div>
    {status ? (
      <p className="dn-empty" role={status.includes('失败') ? 'alert' : 'status'}>{status}</p>
    ) : !data?.stars.length ? (
      <p className="dn-empty">暂无合约数据</p>
    ) : <>
      <div className="dn-star-wrap">
        {hovered && <div className="dn-star-tooltip">{tooltipText(hovered)}</div>}
        <svg className="dn-star-svg" viewBox="0 0 520 520" role="img" aria-label="全市场合约按周期阶段分布">
          {starRings.map(ring => (
            <circle key={ring.r} cx="260" cy="260" r={ring.r} fill="none" stroke="#123044" strokeDasharray="2 6" />
          ))}
          <g className="dn-orbit">
            {dust.map(pt => (
              <circle key={pt.coin.symbol} cx={pt.x} cy={pt.y} r={pt.r} fill={pt.color} opacity={pt.opacity}>
                <title>{tooltipText(pt.coin)}</title>
              </circle>
            ))}
          </g>
          {active.map(pt => {
            const isSelected = pt.coin.symbol === symbol;
            const name = coin(pt.coin.symbol);
            const tip = tooltipText(pt.coin);
            return (
              <g
                key={pt.coin.symbol}
                className="dn-star-node"
                role="button"
                tabIndex={0}
                aria-label={tip}
                aria-pressed={isSelected}
                onClick={() => pick(pt.coin.symbol)}
                onKeyDown={event => {
                  if (event.key === 'Enter' || event.key === ' ') {
                    event.preventDefault();
                    pick(pt.coin.symbol);
                  }
                }}
                onMouseEnter={() => setHovered(pt.coin)}
                onMouseLeave={() => setHovered(cur => cur?.symbol === pt.coin.symbol ? null : cur)}
                onFocus={() => setHovered(pt.coin)}
                onBlur={() => setHovered(cur => cur?.symbol === pt.coin.symbol ? null : cur)}
              >
                <title>{tip}</title>
                <line x1="260" y1="260" x2={pt.x} y2={pt.y} stroke={pt.color} strokeOpacity={isSelected ? '.5' : '.18'} />
                <circle cx={pt.x} cy={pt.y} r={pt.glow} fill={pt.color} opacity={isSelected ? '.32' : '.18'} />
                <circle className="dn-star-hit" cx={pt.x} cy={pt.y} r={Math.max(12, pt.r + 6)} fill="transparent" />
                <circle cx={pt.x} cy={pt.y} r={pt.r} fill={pt.color} stroke={isSelected ? '#E8F1F8' : undefined} strokeWidth={isSelected ? '1.8' : undefined} />
                {pt.showLabel && (
                  <text x={pt.tx} y={pt.ty} fill={pt.color} fontSize="10.5" fontFamily="JetBrains Mono,monospace">
                    {name}
                  </text>
                )}
              </g>
            );
          })}
          <circle cx="260" cy="260" r="4.5" fill="#E8F1F8" />
        </svg>
      </div>
      <div className="dn-legend">
        <span><span style={{ color: starColorHex.lit }}>●</span> 红灯亮</span>
        <span><span style={{ color: starColorHex.top_signal }}>●</span> 见顶形态(T1–T4)</span>
        <span><span style={{ color: starColorHex.squeeze }}>●</span> 逼空·慢(BICO型)</span>
        <span><span style={{ color: starColorHex.squeeze_rocket }}>●</span> 逼空·火箭</span>
        <span><span style={{ color: starColorHex.squeeze_s3 }}>●</span> 负费率·散户偏多</span>
        <span><span style={{ color: starColorHex.avoid }}>●</span> 别碰</span>
        <span><span style={{ color: starColorHex.squeeze_fall }}>●</span> 空头拥挤</span>
        <span><span style={{ color: starColorHex.top_watch }}>●</span> 见顶观察</span>
        <span><span style={{ color: starColorHex.rally }}>●</span> 拉升中</span>
        <span><span style={{ color: starColorHex.other }}>·</span> 其他合约</span>
      </div>
      {active.length > 0 && (
        <div className="dn-star-pills" aria-label="星图快捷选择">
          {active.slice(0, 12).map(pt => (
            <button
              type="button"
              key={pt.coin.symbol}
              className="dn-star-pill"
              aria-pressed={pt.coin.symbol === symbol}
              onClick={() => pick(pt.coin.symbol)}
            >
              <span style={{ color: pt.color }} aria-hidden="true">●</span>
              {coin(pt.coin.symbol)}
            </button>
          ))}
        </div>
      )}
    </>}
  </section>;
}

function CandidatePoolPanel({
  data, isError, symbol, pick, nowMs,
}: {
  data?: PickSlotsResponse;
  isError: boolean;
  symbol?: string;
  pick: (sym: string) => void;
  nowMs: number;
}) {
  const jevCap = data?.jev_pool_cap ?? DEFAULT_JEV_POOL_CAP;
  const slots = data?.slots ?? [];
  const totalCount = data?.total_candidates ?? slots.length;
  const longCount = slots.filter(slot => slot.direction === 'long').length;
  const shortCount = slots.filter(slot => slot.direction === 'short').length;

  return <section className="dn-panel dn-picks" aria-label="选币">
    <div className="dn-panel-head">
      <h2>◆ 候选池 · {totalCount} 个 · Jev 看前 {jevCap}</h2>
      <span className="dn-panel-sub">多 {longCount} · 空 {shortCount}</span>
    </div>
    {isError ? (
      <p className="dn-empty" role="alert">候选池加载失败</p>
    ) : !data ? (
      <p className="dn-empty" role="status">加载候选池…</p>
    ) : slots.length === 0 ? (
      <p className="dn-empty">暂无符合规则的币</p>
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
              <div className="dn-pick-top">
                <span className="dn-pick-id">
                  <span className="dn-slot-num">#{rank}</span>
                  <span className={`dn-pick-dir ${isShort ? 'is-short' : 'is-long'}`}>
                    {isShort ? '空' : '多'}
                  </span>
                  <span className="dn-pick-sym">{coin(slot.symbol)}</span>
                  {slot.jev_chosen && (
                    <span
                      className="dn-jev-star"
                      title={`Jev 选中 · 净正概率 ${formatProbPct(slot.jev_tp_prob)}`}
                    >
                      ★ {formatProbPct(jevProb)}
                    </span>
                  )}
                  {slot.not_listed ? (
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
              </div>
              <div className="dn-pick-tags">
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
              </div>
            </button>
          );
        })}
      </div>
    )}
    <div className="dn-picks-foot">
      <span className="dn-panel-sub">Jev 从全部候选中选 ≤2 个下单</span>
      <Link className="dn-picks-more" to="/picks">候选池与计分板 →</Link>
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
                <span className="dn-prog-stop-title">{stop.badge} {stop.title}</span>
                <span className="dn-prog-stop-detail">{stop.detail}</span>
                {stop.detailSub && (
                  <span className="dn-prog-stop-detail">{stop.detailSub}</span>
                )}
              </div>
            ))}
          </div>
          {model.noCycleNote && (
            <div className="dn-prog-fallback">{model.noCycleNote}</div>
          )}
        </div>
      )}
      <div className="dn-prog-meta">
        <div className="dn-hold-row">
          <span className="dn-hold-text">{model.heldText}</span>
          <span className="dn-hold-meter" aria-hidden="true">
            <span
              className="dn-hold-meter-fill"
              style={{ width: `${Math.round(model.heldRatio * 100)}%` }}
            />
          </span>
        </div>
        <div className="dn-prog-sl">{model.slLine}</div>
      </div>
    </div>
  );
}

function OrdersPanel({
  live,
  liveError,
  demo,
  demoError,
  slots,
  openCycles,
  openCyclesLoading,
  openCyclesError,
  symbol,
  pick,
  nowMs,
}: {
  live?: LiveAutoStatusResponse;
  liveError: boolean;
  demo?: JevBotStatusResponse;
  demoError: boolean;
  slots?: PickSlotItem[];
  openCycles?: OpenCycle[];
  openCyclesLoading: boolean;
  openCyclesError: boolean;
  symbol?: string;
  pick: (sym: string) => void;
  nowMs: number;
}) {
  const mode = selectOrdersAccount(live, demo);
  const isLive = mode === 'live' && Boolean(live);
  const positions = isLive && live
    ? live.positions.map(pos => normalizeLivePosition(pos, nowMs))
    : (demo?.positions ?? []).map(pos => normalizeDemoPosition(pos, nowMs));
  const closed = isLive && live
    ? live.closed_trades.map(normalizeLiveClosed)
    : (demo?.closed_trades ?? []).map(normalizeDemoClosed);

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

  const liveSettled = Boolean(live) || liveError;
  const bothLoading = !liveSettled && !demo && !demoError;
  const activeError = isLive ? false : (liveSettled && !demo && demoError);

  return <section className="dn-panel dn-orders" aria-label="下单">
    <div className="dn-panel-head">
      <div className="dn-orders-title">
        <h2>◆ 下单 · Jev 2 仓</h2>
        {(isLive || (liveSettled && Boolean(demo))) && (
          <span className={`dn-acct-chip ${isLive ? 'is-live' : 'is-demo'}`}>
            {isLive ? '实盘' : '模拟盘'}
          </span>
        )}
      </div>
      <span className="dn-panel-sub">
        {isLive && live
          ? liveSubLabel(live)
          : (demo?.label ?? '模拟盘联调（策略未验证）')}
      </span>
    </div>
    {activeError ? (
      <p className="dn-empty" role="alert">自动下单状态加载失败</p>
    ) : bothLoading || (!isLive && (!liveSettled || !demo)) ? (
      <p className="dn-empty" role="status">加载自动下单状态…</p>
    ) : <>
      {positions.length === 0 ? (
        <div className="dn-order-empty">
          <strong>
            {isLive && live
              ? live.armed
                ? '空仓观望 · 等待信号'
                : live.disarm_reason && live.disarm_reason !== 'user_stop'
                  ? `已自动停：${disarmReasonLabel(live.disarm_reason, live.daily_loss_pct)}`
                  : '实盘自动下单未开启'
              : jevEmptyStateLabel(demo?.empty_reason ?? null)}
          </strong>
          <span className="dn-empty-sub">
            {isLive
              ? 'Jev 从候选池前 12 中选 ≤2 个下单 · 实盘'
              : 'Jev 从全部候选中选 ≤2 个下单 · 仅 OKX 模拟盘 · 进场+离场信号监控'}
          </span>
        </div>
      ) : (
        <div className="dn-order-slots">
          {[0, 1].map(idx => {
            const pos = positions[idx];
            if (!pos) {
              return (
                <div key={`open-empty-${idx}`} className="dn-slot-empty">
                  <span className="dn-slot-num">仓{idx + 1}</span>
                  <span>空余仓位</span>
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
                aria-pressed={pos.symbol === symbol}
                onClick={() => pick(pos.symbol)}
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
                  <span>{pos.entryTime ? beijing(pos.entryTime, true) : '—'}</span>
                  <span>张数 {pos.size != null ? pos.size : '—'}</span>
                </div>
                <div className="dn-order-line">
                  {isLive ? (
                    <>
                      <span>
                        浮盈 <strong className={retTone(pos.pnlUsdt)}>{formatUsdtSigned(pos.pnlUsdt)}</strong>
                        {' '}
                        <strong className={retTone(pos.returnPct)}>{signedPercent(pos.returnPct)}</strong>
                      </span>
                      <span className="dn-muted">SL {price(pos.slPx)} · 无止盈</span>
                    </>
                  ) : (
                    <>
                      <span>
                        实盘 <strong className={retTone(pos.realRet)}>{signedPercent(pos.realRet)}</strong>
                      </span>
                      <span>
                        模拟 <strong className={retTone(pos.demoPnlUsdt)}>{formatUsdtSigned(pos.demoPnlUsdt)}</strong>
                      </span>
                      <span className="dn-muted">
                        {pos.tpPx != null
                          ? `TP ${price(pos.tpPx)} / SL ${price(pos.slPx)}`
                          : `SL ${price(pos.slPx)} · 无止盈`}
                      </span>
                    </>
                  )}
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
                {isLive ? (
                  <>
                    <span className={retTone(tr.pnlUsdt)}>{formatUsdtSigned(tr.pnlUsdt)}</span>
                    <span className={retTone(tr.returnPct)}>{signedPercent(tr.returnPct)}</span>
                  </>
                ) : (
                  <>
                    <span className={retTone(tr.realRet)}>实 {signedPercent(tr.realRet)}</span>
                    <span className={retTone(tr.demoPnlUsdt)}>模 {formatUsdtSigned(tr.demoPnlUsdt)}</span>
                  </>
                )}
              </button>
            ))}
          </div>
        </div>
      )}
    </>}
  </section>;
}

function FeedPanel({
  feed, symbol, pick, nowMs, status,
}: {
  feed: FeedItem[];
  symbol?: string;
  pick: (sym: string) => void;
  nowMs: number;
  status?: string;
}) {
  return <section className="dn-panel dn-feed" aria-label="信号流">
    <div className="dn-panel-head">
      <h2>◆ 信号流</h2>
      <span className="dn-live-dot dn-down">● LIVE</span>
    </div>
    {status ? (
      <p className="dn-empty" role={status.includes('失败') ? 'alert' : 'status'}>{status}</p>
    ) : !feed.length ? (
      <p className="dn-empty">近 7 天暂无信号记录</p>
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
      <h2>◆ 爆仓热力 · {sub} · 30 分钟</h2>
      <span className="dn-panel-sub">每格 1 分钟</span>
    </div>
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
  </section>;
}

export default function Desk() {
  const [selection, setSelection] = useState<string>();
  const [bar, setBar] = useState<Bar>('1H');
  const [nowMs, setNowMs] = useState(() => Date.now());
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
  const jevBotQuery = useJevBotStatus();
  const liveAutoQuery = useLiveAutoBotStatus();
  const ordersMode = selectOrdersAccount(liveAutoQuery.data, jevBotQuery.data);
  const liveAutoSettled = liveAutoQuery.isSuccess || liveAutoQuery.isError;
  const hasOpenOrderPositions =
    ordersMode === 'live'
      ? (liveAutoQuery.data?.positions.length ?? 0) > 0
      : liveAutoSettled && (jevBotQuery.data?.positions.length ?? 0) > 0;
  const openCyclesQuery = useOpenCyclesForPositions(hasOpenOrderPositions);

  const baseSelected = resolveCoin(data, selection);
  const symbol = baseSelected?.symbol;
  const liveQuery = useQuery({
    queryKey: ['desk-live', symbol],
    queryFn: async ({ signal }) => (await authHttp.get<LiveCoinData>(
      `/api/desk/live/${encodeURIComponent(symbol ?? '')}`,
      { signal },
    )).data,
    enabled: Boolean(symbol),
    refetchInterval: 5_000,
    refetchIntervalInBackground: false,
    retry: false,
  });
  const activeLive = liveQuery.data?.symbol === symbol ? liveQuery.data : undefined;
  const selected = mergeLiveCoin(baseSelected, activeLive);
  const chartQuery = useDeskChart(symbol, bar);
  const status = isError ? '交易台数据加载失败' : !data ? '加载交易台数据…' : undefined;

  return <div className={`desk-page desk-neon${reducedMotion ? ' is-reduced-motion' : ''}`}>
    <DeskHeader data={data} nowMs={nowMs} />
    <LiveTicker feed={data?.feed ?? []} reducedMotion={reducedMotion} />
    {isError && <div className="dn-alert" role="alert">交易台数据加载失败</div>}
    <div className="dn-grid">
      <SelectedPanel
        selected={selected}
        live={activeLive}
        marketMinuteAt={data?.market_minute_at ?? data?.generated_at}
        nowMs={nowMs}
        paper={data?.paper}
        bar={bar}
        buckets={chartQuery.data?.buckets}
        status={status}
      />
      <StarMapPanel data={data} symbol={symbol} pick={setSelection} status={status} />
      <CandidatePoolPanel
        data={slotsQuery.data}
        isError={slotsQuery.isError}
        symbol={symbol}
        pick={setSelection}
        nowMs={nowMs}
      />
      <OrdersPanel
        live={liveAutoQuery.data}
        liveError={liveAutoQuery.isError}
        demo={jevBotQuery.data}
        demoError={jevBotQuery.isError}
        slots={slotsQuery.data?.slots}
        openCycles={openCyclesQuery.data?.cycles}
        openCyclesLoading={openCyclesQuery.isLoading}
        openCyclesError={openCyclesQuery.isError}
        symbol={symbol}
        pick={setSelection}
        nowMs={nowMs}
      />
      <FeedPanel feed={data?.feed ?? []} symbol={symbol} pick={setSelection} nowMs={nowMs} status={status} />
      <DeskChartPanel symbol={symbol} bar={bar} setBar={setBar} query={chartQuery} deskStatus={status} />
      <HeatPanel heat={data?.heat ?? []} mode={data?.heat_mode} heatEnd={data?.heat_end} symbol={symbol} pick={setSelection} status={status} />
      <PhasePortraitPanel symbol={symbol} query={chartQuery} deskStatus={status} />
    </div>
  </div>;
}
