import { useEffect, useMemo, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import type { JevBotStatusResponse, PickSlotsResponse } from '../types';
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
  formatHeldMinutes, formatProbPct, formatUsdtSigned, jevEmptyStateLabel,
  padToEightSlots, slotTooltip, useJevBotStatus, usePickSlots,
} from './slotsData';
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
        <div className="dn-subtitle">LIVE TERMINAL · 单币筹码 · 逼空 → 见顶 → 出货 · 只记录不下单</div>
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

function SlotsPanel({
  data, isError, symbol, pick, nowMs,
}: {
  data?: PickSlotsResponse;
  isError: boolean;
  symbol?: string;
  pick: (sym: string) => void;
  nowMs: number;
}) {
  const maxSlots = data?.max_slots ?? 8;
  const padded = padToEightSlots(data?.slots, maxSlots);
  const filledCount = data?.slots.length ?? 0;
  const maxShortSlots = data?.max_short_slots ?? 4;
  const shortSlots = data?.short_slots ?? [];
  const paddedShort = padToEightSlots(shortSlots, maxShortSlots);
  const shortFilledCount = shortSlots.length;

  return <section className="dn-panel dn-picks" aria-label="选币">
    <div className="dn-panel-head">
      <h2>◆ 做多进场槽位 · 最多 8 个</h2>
      <span className="dn-panel-sub">特征库涨法 · {filledCount}/{maxSlots}</span>
    </div>
    {isError ? (
      <p className="dn-empty" role="alert">选币槽位加载失败</p>
    ) : !data ? (
      <p className="dn-empty" role="status">加载选币槽位…</p>
    ) : (
      <>
        <div className="dn-slots-list">
          {padded.map((slot, index) => {
            const slotNum = index + 1;
            if (!slot) {
              return (
                <div key={`empty-${slotNum}`} className="dn-slot-empty">
                  <span className="dn-slot-num">#{slotNum}</span>
                  <span>空槽</span>
                </div>
              );
            }
            const jevProb = slot.jev_tp_prob ?? slot.jev_prob;
            const tip = slotTooltip(slot);
            return (
              <button
                type="button"
                key={`${slot.slot_index}-${slot.symbol}-${slot.direction}`}
                className={`dn-slot-row${slot.jev_chosen ? ' is-jev' : ''}`}
                aria-pressed={slot.symbol === symbol}
                title={tip || undefined}
                onClick={() => pick(slot.symbol)}
              >
                <div className="dn-pick-top">
                  <span className="dn-pick-id">
                    <span className="dn-slot-num">#{slot.slot_index}</span>
                    <span className={`dn-pick-dir ${slot.direction === 'long' ? 'is-long' : 'is-short'}`}>
                      {slot.direction === 'long' ? '多' : '空'}
                    </span>
                    <span className="dn-pick-sym">{coin(slot.symbol)}</span>
                    {slot.jev_chosen && (
                      <span
                        className="dn-jev-star"
                        title={`Jev 选中 · TP10 概率 ${formatProbPct(slot.jev_tp_prob)}`}
                      >
                        ★ {formatProbPct(jevProb)}
                      </span>
                    )}
                  </span>
                  <span className="dn-pick-meta">
                    <span className={`dn-pick-ret ${retTone(slot.ret_since_entry)}`}>
                      {signedPercent(slot.ret_since_entry)}
                    </span>
                    <span className="dn-pick-age">{formatAge(slot.entered_at, nowMs) ?? '—'}</span>
                  </span>
                </div>
                <div className="dn-pick-tags">
                  {slot.rule_tags.map(tag => (
                    <span key={tag} className="dn-pick-tag">{tag}</span>
                  ))}
                  {slot.badge && (
                    <span className="dn-slot-badge">{slot.badge}</span>
                  )}
                </div>
              </button>
            );
          })}
        </div>
        {filledCount < maxSlots && (
          <p className="dn-slots-note">
            仅特征库涨法类型（S1 慢逼空 / S4 加仓拉升·未拥挤）可进槽位；不足 8 个时留空
          </p>
        )}

        <div className="dn-short-slots-block" aria-label="做空进场槽位">
          <div className="dn-short-slots-head">
            <h3 className="dn-short-slots-title">做空进场 · 最多 4 个 · 仅 T4 · 观察中/样本不足</h3>
            <span className="dn-panel-sub">{shortFilledCount}/{maxShortSlots}</span>
          </div>
          <div className="dn-slots-list">
            {paddedShort.map((slot, index) => {
              const slotNum = index + 1;
              if (!slot) {
                return (
                  <div key={`short-empty-${slotNum}`} className="dn-slot-empty is-short-empty">
                    <span className="dn-slot-num">S#{slotNum}</span>
                    <span>空槽</span>
                  </div>
                );
              }
              const tip = slotTooltip(slot);
              return (
                <button
                  type="button"
                  key={`short-${slot.slot_index}-${slot.symbol}`}
                  className="dn-slot-row is-short-slot"
                  aria-pressed={slot.symbol === symbol}
                  title={tip || undefined}
                  onClick={() => pick(slot.symbol)}
                >
                  <div className="dn-pick-top">
                    <span className="dn-pick-id">
                      <span className="dn-slot-num">S#{slot.slot_index}</span>
                      <span className="dn-pick-dir is-short">空</span>
                      <span className="dn-pick-sym">{coin(slot.symbol)}</span>
                    </span>
                    <span className="dn-pick-meta">
                      <span className={`dn-pick-ret ${retTone(slot.ret_since_entry)}`}>
                        {signedPercent(slot.ret_since_entry)}
                      </span>
                      <span className="dn-pick-age">{formatAge(slot.entered_at, nowMs) ?? '—'}</span>
                    </span>
                  </div>
                  <div className="dn-pick-tags">
                    {slot.rule_tags.map(tag => (
                      <span key={tag} className="dn-pick-tag is-short-tag">{tag}</span>
                    ))}
                    {slot.badge && (
                      <span className="dn-slot-badge">{slot.badge}</span>
                    )}
                  </div>
                </button>
              );
            })}
          </div>
          <p className="dn-slots-note is-short-note">
            仅活跃 T4（≤4h、未创新高、无逼空、费率 &gt; −5bps）可进空槽；纸面观察不下单
          </p>
        </div>
      </>
    )}
    <div className="dn-picks-foot">
      <span className="dn-panel-sub">空槽留白 · 多空分池</span>
      <Link className="dn-picks-more" to="/picks">历史归档 →</Link>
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

function OrdersPanel({
  data, isError, symbol, pick,
}: {
  data?: JevBotStatusResponse;
  isError: boolean;
  symbol?: string;
  pick: (sym: string) => void;
}) {
  const sb = data?.scoreboard;
  const hitText = sb?.hit_rate != null ? `${(sb.hit_rate * 100).toFixed(1)}%` : '—';
  const randText = sb?.random_hit_rate != null ? `${(sb.random_hit_rate * 100).toFixed(1)}%` : '—';
  const ruleText = sb?.rule_top2_hit_rate != null ? `${(sb.rule_top2_hit_rate * 100).toFixed(1)}%` : '—';
  const positions = data?.positions ?? [];
  const closed = data?.closed_trades ?? [];

  return <section className="dn-panel dn-orders" aria-label="下单">
    <div className="dn-panel-head">
      <h2>◆ 下单 · Jev 2 仓</h2>
      <span className="dn-panel-sub">{data?.label ?? '模拟自动下单（未验证）'}</span>
    </div>
    {isError ? (
      <p className="dn-empty" role="alert">模拟下单状态加载失败</p>
    ) : !data ? (
      <p className="dn-empty" role="status">加载模拟下单状态…</p>
    ) : <>
      <div className="dn-order-score" title="Jev 影子计分板：需 n≥30 且胜率 >38% 并战胜随机2；对比信号离场与仅括号">
        <span>影子 n={sb?.n ?? 0}</span>
        <span>胜率 {hitText} / 38%</span>
        <span>随机2 {randText}</span>
        <span>规则前2 {ruleText}</span>
        <span className="dn-order-score-break">
          信号离场 {signedPercent(sb?.signal_exit_avg_ret ?? null)} vs 仅括号 {signedPercent(sb?.bracket_avg_ret ?? null)}
          {sb?.uncapped_avg_ret != null && ` · 无上限 ${signedPercent(sb.uncapped_avg_ret)}`}
        </span>
      </div>
      {positions.length === 0 ? (
        <div className="dn-order-empty">
          <strong>{jevEmptyStateLabel(data.empty_reason)}</strong>
          <span className="dn-empty-sub">仅 OKX 模拟盘 · 最多 2 仓 · 进场+离场信号监控</span>
        </div>
      ) : (
        <div className="dn-order-slots">
          {[0, 1].map(idx => {
            const pos = positions[idx];
            if (!pos) {
              return (
                <div key={`open-empty-${idx}`} className="dn-slot-empty">
                  <span className="dn-slot-num">仓{idx + 1}</span>
                  <span>空仓槽位</span>
                </div>
              );
            }
            const exitBadge = formatPositionExitStatus(
              pos.exit_status,
              pos.exit_signal_label,
              pos.exit_signal,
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
                    <span className={`dn-pick-dir ${pos.direction === 'long' ? 'is-long' : 'is-short'}`}>
                      {pos.direction === 'long' ? '多' : '空'}
                    </span>
                    <span className="dn-pick-sym">{coin(pos.symbol)}</span>
                    <span className="dn-order-status">{pos.status === 'open' ? '持仓中' : '挂单中'}</span>
                  </span>
                  <span className="dn-pick-meta">
                    <span className={`dn-exit-pill ${exitBadge.tone}`}>{exitBadge.text}</span>
                    <span>{formatHeldMinutes(pos.held_minutes)}</span>
                  </span>
                </div>
                <div className="dn-order-line">
                  <span>入场 {price(pos.entry_price)}</span>
                  <span>{pos.entry_time ? beijing(pos.entry_time, true) : '—'}</span>
                  <span>张数 {pos.size != null ? pos.size : '—'}</span>
                </div>
                <div className="dn-order-line">
                  <span>
                    实盘 <strong className={retTone(pos.real_ret)}>{signedPercent(pos.real_ret)}</strong>
                  </span>
                  <span>
                    模拟 <strong className={retTone(pos.demo_pnl_usdt)}>{formatUsdtSigned(pos.demo_pnl_usdt)}</strong>
                  </span>
                  <span className="dn-muted">
                    TP {price(pos.tp_price)} / SL {price(pos.sl_price)}
                  </span>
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
                <span className={`dn-pick-dir ${tr.direction === 'long' ? 'is-long' : 'is-short'}`}>
                  {tr.direction === 'long' ? '多' : '空'}
                </span>
                <span className="dn-feed-sym">{coin(tr.symbol)}</span>
                <span className="dn-muted">
                  {formatClosedReason(tr.exit_reason, tr.exit_signal_label, tr.exit_signal)}
                </span>
                <span className={retTone(tr.real_ret)}>实 {signedPercent(tr.real_ret)}</span>
                <span className={retTone(tr.demo_pnl_usdt)}>模 {formatUsdtSigned(tr.demo_pnl_usdt)}</span>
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
      <h2>◆ 信号流 · 只记录不下单</h2>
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
      <SlotsPanel
        data={slotsQuery.data}
        isError={slotsQuery.isError}
        symbol={symbol}
        pick={setSelection}
        nowMs={nowMs}
      />
      <OrdersPanel
        data={jevBotQuery.data}
        isError={jevBotQuery.isError}
        symbol={symbol}
        pick={setSelection}
      />
      <FeedPanel feed={data?.feed ?? []} symbol={symbol} pick={setSelection} nowMs={nowMs} status={status} />
      <DeskChartPanel symbol={symbol} bar={bar} setBar={setBar} query={chartQuery} deskStatus={status} />
      <HeatPanel heat={data?.heat ?? []} mode={data?.heat_mode} heatEnd={data?.heat_end} symbol={symbol} pick={setSelection} status={status} />
      <PhasePortraitPanel symbol={symbol} query={chartQuery} deskStatus={status} />
    </div>
  </div>;
}
