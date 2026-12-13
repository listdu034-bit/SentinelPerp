import { useEffect, useLayoutEffect, useState, type KeyboardEvent } from 'react';
import { useQuery, type UseQueryResult } from '@tanstack/react-query';
import { isAxiosError } from 'axios';
import * as Dialog from '@radix-ui/react-dialog';
import { Link, useSearchParams } from 'react-router-dom';
import { errorMessage } from '../api';
import { m2Http } from '../m2';
import { useContainerWidth } from '../signal/layout';
import { rateText, type BandStats, type LiveReport, type ModelKind } from '../signal/opportunityModel';
import {
  PHONE_WIDTH,
  TABLET_WIDTH,
  YEAR_CHECK,
  amplitude,
  bandId,
  bandLabel,
  bandParts,
  chartAxisLeft,
  chartTextWidth,
  chartTickShow,
  clockText,
  closingLine,
  contractBase,
  findBand,
  headline,
  heatClass,
  hourLabel,
  lookbackSentence,
  marketPlace,
  medianLine,
  mergeReasons,
  moverChipClass,
  moverDay,
  moverSentence,
  noteCopy,
  otherKindLabel,
  outcomeLine,
  padSeries,
  priceText,
  reasonWidths,
  resultLabel,
  sampleText,
  signedPct,
  statusText,
  top30Count,
  topReasons,
  utcMonthDay,
  type LookbackResponse,
  type LookbackRow,
  type MoverRef,
  type RankingResponse,
  type RankingRow,
  type SymbolResponse,
} from '../signal/opportunities';
import TopWarnings from './TopWarnings';
import Phases from './Phases';
import ConsensusSignals, { KindSegment, type OpportunityKind, type PriceChartProps } from './ConsensusSignals';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/opportunities.css';

type Tier = 'desktop' | 'tablet' | 'phone';

function tierOf(width: number | null): Tier {
  if (width == null) return 'desktop';
  if (width < PHONE_WIDTH) return 'phone';
  if (width < TABLET_WIDTH) return 'tablet';
  return 'desktop';
}

function latestMover(movers: MoverRef[]): MoverRef | null {
  if (!movers.length) return null;
  return [...movers].sort((left, right) => Date.parse(right.opened_at) - Date.parse(left.opened_at))[0];
}

function Spark({ closes, up, width, height }: { closes: Array<number | null>; up: boolean | null; width: number; height: number }) {
  const points = closes.flatMap((close, index) => (close != null && Number.isFinite(close) ? [{ index, close }] : []));
  if (points.length < 2) return <svg width={width} height={height} aria-hidden="true" />;
  const min = Math.min(...points.map(point => point.close));
  const max = Math.max(...points.map(point => point.close));
  const span = max - min || 1;
  const x = (index: number) => (index / Math.max(1, closes.length - 1)) * width;
  const y = (close: number) => 2 + ((max - close) / span) * (height - 4);
  const path = points.map((point, index) => `${index ? 'L' : 'M'}${x(point.index).toFixed(1)},${y(point.close).toFixed(1)}`).join(' ');
  const color = up == null ? 'var(--sg-text-2)' : up ? 'var(--sg-up)' : 'var(--sg-down)';
  return <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} aria-hidden="true"><path d={path} fill="none" stroke={color} strokeWidth="1.5" strokeLinejoin="round" strokeLinecap="round" /></svg>;
}

function Heat({ ranks }: { ranks: Array<number | null> }) {
  const cells = padSeries(ranks);
  return <span>
    <span className="op-heat" aria-hidden="true">{cells.map((rank, index) => <i key={index} className={heatClass(rank)} />)}</span>
    <span className="op-heat-caption">前30 {top30Count(cells)}/24时</span>
  </span>;
}

function Chips({ items, limit }: { items: RankingRow['contributions']; limit: number }) {
  const reasons = topReasons(items, limit);
  if (!reasons.length) return <span className="op-muted">—</span>;
  return <span className="op-chips">{reasons.map(reason => <span key={reason.feature} className={reason.negative ? 'op-chip is-down' : 'op-chip'}>{reason.text}</span>)}</span>;
}

function BandLine({ kind, band, base, phone }: { kind: ModelKind; band: BandStats | undefined; base: BandStats | null; phone: boolean }) {
  const parts = bandParts(kind, band, base).filter(part => !phone || part.tone === 'target' || part.tone === 'down');
  return <span className="op-band-stats">{phone ? null : '这一档历史上 24 小时内：'}{parts.map((part, index) => {
    const label = phone && part.label === '跌过 20%' ? '跌 20%' : part.label;
    const text = `${label} ${part.value}`;
    const body = part.tone === 'target' ? <b className="op-target">{text}</b> : part.tone === 'up' ? <span className="op-up">{text}</span> : part.tone === 'down' ? <span className="op-down">{text}</span> : <span>{text}</span>;
    return <span key={part.label}>{index ? ' · ' : ''}{body}</span>;
  })}{phone ? null : ` · 回测检验期 ${sampleText(band)}`}</span>;
}

function useChartWidth(fallback: number) {
  const [node, setNode] = useState<HTMLDivElement | null>(null);
  const [width, setWidth] = useState(fallback);
  useLayoutEffect(() => {
    if (!node) return undefined;
    const apply = (next: number) => {
      const measured = Math.round(next);
      if (measured > 0) setWidth(current => (current === measured ? current : measured));
    };
    apply(node.clientWidth);
    if (typeof ResizeObserver === 'undefined') return undefined;
    const watch = new ResizeObserver(entries => {
      apply(entries[0]?.contentRect.width ?? node.clientWidth);
    });
    watch.observe(node);
    return () => watch.disconnect();
  }, [node]);
  return { ref: setNode, width };
}

const CHART_FONT = '10.5px "JetBrains Mono", ui-monospace, "PingFang SC", "Microsoft YaHei", "Noto Sans SC", monospace';

function measuredLabel(text: string): number {
  try {
    if (typeof document === 'undefined') return 0;
    const canvas = document.createElement('canvas');
    const context = canvas.getContext('2d');
    if (!context) return 0;
    context.font = CHART_FONT;
    const width = context.measureText(text).width;
    return Number.isFinite(width) && width > 0 ? width : 0;
  } catch {
    return 0;
  }
}

export function PriceChart({ bars, hour, kind, symbol, compact, bracket }: PriceChartProps) {
  const fallback = compact ? 320 : 400;
  const height = compact ? 170 : 220;
  const { ref, width } = useChartWidth(fallback);
  const scored = Date.parse(hour);
  if (!Number.isFinite(scored)) return <p className="op-muted">没有足够的小时收盘价</p>;
  const start = scored - 47 * 3600000;
  const futureHours = bracket ? 48 : 24;
  const end = scored + futureHours * 3600000;
  const padR = 12;
  const padT = 22;
  const padB = 28;
  const points = bars.flatMap(bar => {
    const ms = Date.parse(bar.hour);
    return bar.close != null && Number.isFinite(bar.close) && Number.isFinite(ms) ? [{ ms, close: bar.close }] : [];
  }).filter(point => point.ms >= start - 1000 && point.ms <= end + 1000).sort((left, right) => left.ms - right.ms);
  const anchor = bracket
    ? points.find(point => point.ms === scored)
    : [...points].reverse().find(point => point.ms <= scored + 60000) ?? points[0];
  if (!anchor) return <div ref={ref} className="op-chart-frame"><p className="op-muted">{bracket ? '缺少信号小时收盘价' : '没有足够的小时收盘价'}</p></div>;
  const yLabel = priceText(anchor.close);
  const padL = chartAxisLeft([yLabel], [measuredLabel(yLabel)]);
  const plotW = Math.max(1, width - padL - padR);
  const plotH = height - padT - padB;
  const short = bracket?.side === 'short';
  const upPrice = anchor.close * (bracket ? short ? 1.05 : 1.1 : 1.2);
  const downPrice = anchor.close * (bracket ? short ? 0.9 : 0.95 : kind === 'move' ? 0.8 : 0.9);
  const downLabel = kind === 'move' ? '−20%' : '−10%';
  const levels = [
    { price: upPrice, offset: 12, color: short ? 'var(--sg-down)' : 'var(--sg-up)',
      label: bracket ? short ? '止损 +5%' : '止盈 +10%' : `+20% ${priceText(upPrice)}` },
    { price: downPrice, offset: -4, color: short ? 'var(--sg-up)' : 'var(--sg-down)',
      label: bracket ? short ? '止盈 −10%' : '止损 −5%' : `${downLabel} ${priceText(downPrice)}` },
  ];
  const prices = [...points.map(point => point.close), upPrice, downPrice];
  const min = Math.min(...prices);
  const max = Math.max(...prices);
  const span = max - min || Math.abs(max) || 1;
  const yLo = min - span * 0.08;
  const yHi = max + span * 0.16;
  const xSlot = (slot: number) => padL + (slot * plotW) / (47 + futureHours);
  const xOf = (ms: number) => xSlot((ms - start) / 3600000);
  const yOf = (price: number) => padT + ((yHi - price) / (yHi - yLo)) * plotH;
  const path = (series: typeof points) => series.map((point, index) => `${index ? 'L' : 'M'}${xOf(point.ms).toFixed(1)},${yOf(point.close).toFixed(1)}`).join(' ');
  const past = points.filter(point => point.ms <= scored);
  const future = points.filter(point => point.ms > scored);
  const joined = future.length && past.length ? [past[past.length - 1], ...future] : future;
  const rising = points[points.length - 1].close >= points[0].close;
  const color = rising ? 'var(--sg-up)' : 'var(--sg-down)';
  const xT = xSlot(47);
  const xEnd = xOf(end);
  const windowLabel = bracket ? '标准交易 48 小时' : '结果窗口 24 小时';
  const chartLabel = bracket ? `${symbol} 过去 48 小时走势和${windowLabel}` : `${symbol} 过去 48 小时走势和接下来 24 小时的结果窗口`;
  const startText = hourLabel(new Date(start).toISOString());
  const scoreText = `${bracket ? '入场' : '评分'} ${clockText(hour)}`;
  const endText = hourLabel(new Date(end).toISOString());
  const ticks = chartTickShow({
    padL, xT, xEnd,
    startWidth: chartTextWidth(startText, measuredLabel(startText)),
    scoreWidth: chartTextWidth(scoreText, measuredLabel(scoreText)),
    endWidth: chartTextWidth(endText, measuredLabel(endText)),
  });
  return <div ref={ref} className="op-chart-frame"><svg className="op-chart" width={width} height={height} style={{ width, height, fontFamily: 'var(--sg-mono)' }} viewBox={`0 0 ${width} ${height}`} role="img" data-future={future.length ? '1' : '0'} aria-label={chartLabel}>
    <rect x={xT} y={padT} width={Math.max(0, xEnd - xT)} height={plotH} fill="var(--sg-accent)" opacity="0.06" />
    <text x={xT} y={14} textAnchor="start" fill="var(--sg-text-3)" fontSize="10.5">{windowLabel}</text>
    {levels.map(({ price, offset, color: stroke, label }) => <g key={label}>
      <line x1={xT} x2={xEnd} y1={yOf(price)} y2={yOf(price)} stroke={stroke} strokeDasharray="4 4" />
      <text x={xEnd} y={yOf(price) + offset} textAnchor="end" fill={stroke} fontSize="10.5">{label}</text>
    </g>)}
    <line x1={padL} x2={xT} y1={yOf(anchor.close)} y2={yOf(anchor.close)} stroke="var(--sg-line)" />
    <text x={padL - 6} y={yOf(anchor.close) + 4} textAnchor="end" fill="var(--sg-text-3)" fontSize="10.5">{yLabel}</text>
    <path d={path(past)} fill="none" stroke={color} strokeWidth="1.5" strokeLinejoin="round" strokeLinecap="round" />
    {joined.length > 1 && <path data-part="future" d={path(joined)} fill="none" stroke={color} strokeWidth="1.5" strokeLinejoin="round" strokeLinecap="round" />}
    <line x1={xT} x2={xT} y1={padT} y2={height - padB} stroke="var(--sg-accent)" />
    <circle cx={xOf(anchor.ms)} cy={yOf(anchor.close)} r="3" fill="var(--sg-accent)" />
    {ticks.start && <text x={padL} y={height - 8} fill="var(--sg-text-3)" fontSize="10.5">{startText}</text>}
    <text x={xT} y={height - 8} textAnchor="middle" fill="var(--sg-text-3)" fontSize="10.5">{scoreText}</text>
    {ticks.end && <text x={xEnd} y={height - 8} textAnchor="end" fill="var(--sg-text-3)" fontSize="10.5">{endText}</text>}
  </svg></div>;
}

function ReasonList({ items }: { items: RankingRow['contributions'] }) {
  const reasons = mergeReasons(items);
  const widths = reasonWidths(reasons);
  return <section className="op-reasons" aria-label="主要理由">
    <p className="op-section-label">为什么排在这里</p>
    {reasons.length ? reasons.map((reason, index) => <div key={reason.feature} className="op-reason">
      <p><b>{reason.text}{reason.negative ? ' · 减分' : ''}</b><span className="op-muted">{marketPlace(reason.rank)}</span></p>
      <div className="op-track" aria-hidden="true"><i className={reason.negative ? 'is-down' : undefined} style={{ width: `${widths[index]}%` }} /></div>
    </div>) : <p className="op-muted">这一名没有单项理由</p>}
  </section>;
}

function DetailBody({ kind, row, query, phone }: { kind: ModelKind; row: RankingRow | undefined; query: UseQueryResult<SymbolResponse, Error>; phone: boolean }) {
  const data = query.data;
  const symbol = data?.symbol ?? row?.symbol ?? '';
  const rank = data?.rank ?? row?.rank ?? null;
  const other = data?.other_rank ?? row?.other_rank ?? null;
  const band = data?.band ?? null;
  const base = data?.base ?? null;
  const figures = bandParts(kind, band ?? undefined, base).filter(part => part.label !== '随便挑');
  const ranks = data ? (kind === 'up' ? data.rank_hist.up : data.rank_hist.move) : row?.rank_hist ?? [];
  const mover = data ? latestMover(data.movers) : row?.mover ?? null;
  const contributions = data?.contributions ?? row?.contributions ?? null;
  const missing = query.isError && isAxiosError(query.error) && query.error.response?.status === 404;
  return <aside className="op-detail" aria-label={`${symbol || '合约'} 详情`}>
    <header>
      {!phone && <h2>{symbol || '—'}</h2>}
      {!phone && <p className="op-quote">{kind === 'up' ? `上涨 #${rank ?? '—'}` : `大波动 #${rank ?? '—'}`} · {otherKindLabel(kind)} #{other ?? '—'}</p>}
      <div className="op-detail-links">
        {symbol && <Link to={`/markets/${symbol}`}>合约详情</Link>}
        {symbol && <Link to={`/feature-analysis?symbol=${encodeURIComponent(symbol)}`}>特征分析</Link>}
        <span className="op-quote">{otherKindLabel(kind)} #{other ?? '—'}</span>
      </div>
    </header>
    {missing ? <p className="op-muted">这个小时没有该合约的评分。</p> : query.isPending ? <p className="op-muted" role="status">读取走势…</p> : query.isError ? <p role="alert">{errorMessage(query.error)}</p> : data && <PriceChart bars={data.bars} hour={data.hour} kind={kind} symbol={symbol} compact={phone} />}
    <div className="op-metrics">{figures.map(part => <div key={part.label}><span>{part.label}</span><strong className={part.tone === 'up' ? 'op-up' : part.tone === 'down' ? 'op-down' : 'op-target'}>{part.value}</strong></div>)}</div>
    {!phone && <p className="op-fine">{medianLine(kind, band, base)}</p>}
    {!phone && <ReasonList items={contributions} />}
    <section className="op-rank-block" aria-label="过去 24 小时排名">
      <div className="op-band-line"><span>过去 24 小时排名</span><span className="op-muted">前 30 名 {top30Count(padSeries(ranks))}/24 时</span></div>
      <span className="op-heat" aria-hidden="true">{padSeries(ranks).map((value, index) => <i key={index} className={heatClass(value)} />)}</span>
      {data?.hour && <span className="op-heat-caption">{hourLabel(new Date(Date.parse(data.hour) - 23 * 3600000).toISOString())} → {hourLabel(data.hour)}</span>}
    </section>
    {!phone && mover && <p className="op-warn"><i aria-hidden="true" /><span>{hourLabel(mover.opened_at)} 已触发一次异动（24h 涨 ≥ 20%），{statusText(mover.status)}。<Link to="/movers">查看异动记录</Link></span></p>}
    {data?.outcome && <p>{outcomeLine(data.outcome)}</p>}
    {!phone && <p className="op-fine">排名高表示接下来 24 小时更可能出现大幅波动，并且略偏向先涨；跌过 20% 的也不少。仅供研究，不构成交易建议。</p>}
  </aside>;
}

function rowSelect(event: KeyboardEvent, select: () => void) {
  if (event.key === 'Enter' || event.key === ' ') {
    event.preventDefault();
    select();
  }
}

function RankingTable({ rows, kind, bands, base, selected, onSelect, chipLimit, showAnalysis }: {
  rows: RankingRow[]; kind: ModelKind; bands: BandStats[]; base: BandStats | null; selected: string | null; onSelect: (symbol: string) => void; chipLimit: number; showAnalysis: boolean;
}) {
  const groups: { id: string; rows: RankingRow[] }[] = [];
  rows.forEach(row => {
    const id = bandId(row.rank);
    const last = groups[groups.length - 1];
    if (last?.id === id) last.rows.push(row);
    else groups.push({ id, rows: [row] });
  });
  const other = otherKindLabel(kind);
  const columns = showAnalysis ? 9 : 8;
  return <div className="op-scroll"><table className="op-table">
    <thead><tr>
      <th className="op-num op-col-rank">#</th><th className="op-col-symbol">合约</th><th className="op-num op-col-change">24h</th><th className="op-num op-col-amp">振幅</th><th className="op-why">主要理由</th><th className="op-spark">24h 走势</th><th className="op-ranks">近 24 时排名</th><th className="op-num op-col-other">{other}</th>{showAnalysis && <th className="op-col-link">分析</th>}
    </tr></thead>
    <tbody>{groups.map(group => <Group key={group.id} group={group} kind={kind} bands={bands} base={base} selected={selected} onSelect={onSelect} chipLimit={chipLimit} columns={columns} showAnalysis={showAnalysis} />)}</tbody>
  </table></div>;
}

function Group({ group, kind, bands, base, selected, onSelect, chipLimit, columns, showAnalysis }: {
  group: { id: string; rows: RankingRow[] }; kind: ModelKind; bands: BandStats[]; base: BandStats | null; selected: string | null; onSelect: (symbol: string) => void; chipLimit: number; columns: number; showAnalysis: boolean;
}) {
  return <>
    <tr className="op-band"><th colSpan={columns}><span className="op-band-line"><span>{bandLabel(group.id)}</span><BandLine kind={kind} band={findBand(bands, group.id)} base={base} phone={false} /></span></th></tr>
    {group.rows.map(row => {
      const picked = row.symbol === selected;
      const reasons = topReasons(row.contributions, chipLimit);
      const hiddenReason = reasons.length >= 3 ? reasons[2].text : undefined;
      return <tr key={row.symbol} className={picked ? 'op-pick is-selected' : 'op-pick'} aria-label={`${row.rank} ${row.symbol}`} title={hiddenReason} aria-selected={picked} tabIndex={0} onClick={() => onSelect(row.symbol)} onKeyDown={event => rowSelect(event, () => onSelect(row.symbol))}>
        <td className="op-num">{row.rank}</td>
        <td className="op-col-symbol"><span className="op-contract"><Link to={`/markets/${row.symbol}`} onClick={event => event.stopPropagation()}><b>{contractBase(row.symbol)}</b><small>-USDT-SWAP</small></Link>{row.mover && <Link className="op-mover" to="/movers" onClick={event => event.stopPropagation()}><i aria-hidden="true" />异动 {moverDay(row.mover.opened_at)}</Link>}</span></td>
        <td className={`op-num ${row.r24 == null ? '' : row.r24 < 0 ? 'op-down' : 'op-up'}`}>{signedPct(row.r24)}</td>
        <td className="op-num">{amplitude(row.range24)}</td>
        <td className="op-why"><Chips items={row.contributions} limit={chipLimit} /></td>
        <td className="op-spark"><Spark closes={row.closes} up={row.r24 == null ? null : row.r24 >= 0} width={96} height={26} /></td>
        <td className="op-ranks"><Heat ranks={row.rank_hist} /></td>
        <td className="op-muted op-num op-col-other">{row.other_rank == null ? '—' : `#${row.other_rank}`}</td>
        {showAnalysis && <td className="op-col-link"><Link className="op-link" to={`/feature-analysis?symbol=${encodeURIComponent(row.symbol)}`} onClick={event => event.stopPropagation()}>分析</Link></td>}
      </tr>;
    })}
  </>;
}

function PhoneCards({ rows, kind, bands, base, selected, onSelect, showRest, onShowRest, query }: {
  rows: RankingRow[]; kind: ModelKind; bands: BandStats[]; base: BandStats | null; selected: string | null; onSelect: (symbol: string) => void; showRest: boolean; onShowRest: () => void; query: UseQueryResult<SymbolResponse, Error>;
}) {
  const visible = showRest ? rows : rows.slice(0, 12);
  const groups: { id: string; rows: RankingRow[] }[] = [];
  visible.forEach(row => {
    const id = bandId(row.rank);
    const last = groups[groups.length - 1];
    if (last?.id === id) last.rows.push(row);
    else groups.push({ id, rows: [row] });
  });
  return <div className="op-cards">{groups.map(group => <section key={group.id} aria-label={bandLabel(group.id)}>
    <div className="op-band-line"><strong>{bandLabel(group.id)}</strong><BandLine kind={kind} band={findBand(bands, group.id)} base={base} phone /></div>
    {group.rows.map(row => {
      const open = row.symbol === selected;
      return <article key={row.symbol} className="op-card sg-panel">
        <button type="button" className="op-card-button" aria-expanded={open} onClick={() => onSelect(row.symbol)}>
          <span className="op-rank">{row.rank}</span>
          <span className="op-contract"><b>{contractBase(row.symbol)}</b><small>-USDT-SWAP</small>{row.mover && <span className="op-mover"><i aria-hidden="true" />异动 {moverDay(row.mover.opened_at)}</span>}</span>
          <span className="op-card-side"><Spark closes={row.closes} up={row.r24 == null ? null : row.r24 >= 0} width={72} height={22} /><span><span className={row.r24 == null ? 'op-muted' : row.r24 < 0 ? 'op-down' : 'op-up'}>{signedPct(row.r24)}</span><span className="op-muted"> · 振幅 {amplitude(row.range24)}</span></span></span>
          <Chips items={row.contributions} limit={2} />
        </button>
        {open && <DetailBody kind={kind} row={row} query={query} phone />}
      </article>;
    })}
  </section>)}
  {rows.length > 12 && !showRest && <button type="button" className="sg-button op-more" onClick={onShowRest}>显示第 13–30 名</button>}
  </div>;
}

function Tiles({ kind, ranking, live, phone }: { kind: ModelKind; ranking: RankingResponse; live: LiveReport | undefined; phone: boolean }) {
  const top = findBand(ranking.bands, '1-3');
  const target = kind === 'move' ? top?.either20 : top?.up_first;
  const pick = kind === 'move' ? ranking.base?.either20 : ranking.base?.up_first;
  const scored = live?.models.find(model => model.version === ranking.model?.version);
  const waiting = !scored || scored.labelled_hours === 0 || scored.precision.top10.rate == null;
  const year = YEAR_CHECK[kind];
  const fold = ranking.model && (ranking.model.fold_start || ranking.model.fold_end)
    ? `回测检验期 ${utcMonthDay(ranking.model.fold_start)} → ${utcMonthDay(ranking.model.fold_end)}` : null;
  return <div className="op-tiles">
    {!phone && <article className="op-tile sg-panel"><span>本小时参与排名</span><strong>{ranking.ranked}</strong><small>另 {ranking.already_moving.length} 个 24h 已涨 ≥ 20%，在<Link to="/movers">异动页</Link></small>{ranking.already_moving.length > 0 && <span className="op-symbols">{ranking.already_moving.map(symbol => <Link key={symbol} to="/movers">{contractBase(symbol)}</Link>)}</span>}</article>}
    <article className="op-tile sg-panel">
      <span>{phone ? (kind === 'move' ? '前 3 名涨或跌 20%' : '前 3 名先涨 20%') : (kind === 'move' ? '前 3 名历史涨或跌 20%' : '前 3 名历史先涨 20%')}</span>
      <strong>{rateText(target)}</strong>
      <small>{phone ? '跌 20%' : '跌过 20%'} {rateText(top?.down20)} · 随便挑 {rateText(pick)}</small>
      {!phone && fold && <small>{fold}</small>}
    </article>
    <article className="op-tile sg-panel" aria-label="实测前 10">
      <span>{phone ? '实测前 10' : '实测前 10 名命中'}</span>
      {waiting ? <><strong className="op-muted">等待中</strong><small>评分满 24 小时后填入</small></> : <><strong>{rateText(scored?.precision.top10.rate)}</strong><small>基准 {rateText(scored?.precision.top10.base)}</small></>}
    </article>
    {!phone && <article className="op-tile sg-panel"><span>12 个月检验</span><strong>{year.score}</strong><small>{year.note}</small></article>}
  </div>;
}

function LookbackPanel({ kind, query, phone, open, onToggle, onHour }: {
  kind: ModelKind; query: UseQueryResult<LookbackResponse, Error>; phone: boolean; open: boolean; onToggle: () => void; onHour: (hour: string | null) => void;
}) {
  if (query.isPending) return <p className="sg-panel op-loading" role="status">读取回看…</p>;
  if (query.isError || !query.data) return <div className="sg-panel op-error" role="alert"><p>回看暂时不可用：{errorMessage(query.error)}</p><button className="sg-button" type="button" onClick={() => void query.refetch()}>重试</button></div>;
  const data = query.data;
  const sentence = lookbackSentence(kind, data.rows);
  const summary = data.rows.length === 0 ? '这一小时没有前 10 名。' : sentence.pending ? '等待结果（评分满 24 小时后填入）' : null;
  if (phone && !open) {
    return <section className="sg-panel op-summary" aria-label="回看">
      <strong>上一批榜单后来怎样</strong>
      <p>{hourLabel(data.hour)} 的前 10 名，{sentence.pending ? <span className="op-muted">{summary}</span> : summary ?? <><b className={sentence.hits ? 'op-up' : undefined}>{sentence.hits} / {sentence.total}</b> {kind === 'move' ? '涨或跌过 20%' : '先涨过 20%'}</>}。</p>
      <button type="button" onClick={onToggle}>查看明细和异动触发前排名 →</button>
    </section>;
  }
  return <section className="op-look" aria-label="回看">
    <div className="sg-panel op-panel">
      <div className="op-look-head"><h2>上一批榜单后来怎样</h2>
        <div className="op-step"><button type="button" aria-label="更早" disabled={!data.prev_hour} onClick={() => onHour(data.prev_hour)}>‹</button><span>{hourLabel(data.hour)} 的前 10 名</span><button type="button" aria-label="更晚" disabled={!data.next_hour} onClick={() => onHour(data.next_hour)}>›</button></div>
      </div>
      <p className={sentence.pending ? 'op-muted' : undefined}>{summary ?? <>之后 24 小时里 <b>{sentence.hits} / {sentence.total}</b> {sentence.what}。</>}</p>
      <LookbackTable kind={kind} rows={data.rows} />
      {phone && <button className="sg-button" type="button" onClick={onToggle}>收起</button>}
    </div>
    <div className="sg-panel op-panel">
      <h2>异动触发前的最好排名</h2>
      <p>{moverSentence(data.counts)}</p>
      <div className="op-movers">{data.movers.map(mover => <Link key={mover.id} className={`op-mchip ${moverChipClass(mover.best_rank)}`} to="/movers">{contractBase(mover.symbol ?? '')} {mover.best_rank == null ? '—' : `#${mover.best_rank}`}</Link>)}</div>
      <div className="op-legend"><span><i />前 10</span><span><i className="is-mid" />11–30</span><span><i className="is-low" />31 名以后</span></div>
      <p className="op-fine">{closingLine(kind)}<Link to="/opportunity-model">回测与实测 →</Link></p>
    </div>
  </section>;
}

function LookbackTable({ kind, rows }: { kind: ModelKind; rows: LookbackRow[] }) {
  return <table><thead><tr><th className="op-num">排名</th><th>合约</th><th className="op-num">最大涨</th><th className="op-num">最大跌</th><th className="op-num">24 小时后</th><th>结果</th></tr></thead>
    <tbody>{rows.map(row => {
      const result = resultLabel(kind, row);
      return <tr key={row.symbol}><td className="op-num">{row.rank}</td><td><Link to={`/markets/${row.symbol}`}>{contractBase(row.symbol)}</Link></td><td className={`op-num ${row.max_up == null ? 'op-muted' : 'op-up'}`}>{signedPct(row.max_up)}</td><td className={`op-num ${row.max_down == null ? 'op-muted' : 'op-down'}`}>{signedPct(row.max_down)}</td><td className="op-num">{signedPct(row.change_24h)}</td><td>{result.tone === 'hit' ? <span className="op-hit">{result.text}</span> : <span className="op-muted">{result.text}</span>}</td></tr>;
    })}</tbody></table>;
}

export default function Opportunities() {
  const { containerRef, width } = useContainerWidth();
  const tier = tierOf(width);
  const [params, setParams] = useSearchParams();
  const change = (patch: Record<string, string | null>) => {
    const next = new URLSearchParams(params);
    for (const [key, value] of Object.entries(patch)) {
      if (value) next.set(key, value);
      else next.delete(key);
    }
    setParams(next, { replace: true });
  };
  const onKind = (next: OpportunityKind) => change({ kind: next === 'up' ? null : next, hour: null, symbol: null, signal: null });
  if (params.get('kind') === 'phase') {
    return <Phases containerRef={containerRef} phone={tier === 'phone'} onKind={onKind} />;
  }
  if (params.get('kind') === 'top') {
    return <TopWarnings containerRef={containerRef} phone={tier === 'phone'} onKind={onKind} />;
  }
  if (params.get('kind') !== 'consensus') {
    return <RankingTab containerRef={containerRef} tier={tier} params={params} setParams={setParams} onKind={onKind} />;
  }
  return <div ref={containerRef} className="op-consensus-root">
    <ConsensusSignals
      tier={tier}
      hourParam={params.get('hour')}
      signalParam={params.get('signal')}
      Chart={PriceChart}
      onKind={onKind}
      onHour={hour => change({ hour, signal: null })}
      onSignal={key => change({ signal: key })}
    />
  </div>;
}

function RankingTab({ containerRef, tier, params, setParams, onKind }: {
  containerRef: (node: HTMLDivElement | null) => void;
  tier: Tier;
  onKind: (kind: OpportunityKind) => void;
  params: URLSearchParams;
  setParams: (next: URLSearchParams, options?: { replace?: boolean }) => void;
}) {
  const phone = tier === 'phone';
  const kind: ModelKind = params.get('kind') === 'move' ? 'move' : 'up';
  const hourParam = params.get('hour');
  const symbolParam = params.get('symbol');
  const [limit, setLimit] = useState<'30' | 'all'>('30');
  const [showRest, setShowRest] = useState(false);
  const [lookHour, setLookHour] = useState<string | null>(null);
  const [lookOpen, setLookOpen] = useState(false);
  useEffect(() => { setShowRest(false); }, [kind, hourParam]);
  useEffect(() => { setLookHour(null); setLookOpen(false); setLimit('30'); }, [kind]);

  const setQuery = (patch: { kind?: ModelKind; hour?: string | null; symbol?: string | null }) => {
    const next = new URLSearchParams(params);
    if (patch.kind) {
      if (patch.kind === 'up') next.delete('kind');
      else next.set('kind', patch.kind);
      next.delete('symbol');
    }
    if ('hour' in patch) {
      if (patch.hour) next.set('hour', patch.hour);
      else next.delete('hour');
      next.delete('symbol');
    }
    if ('symbol' in patch) {
      if (patch.symbol) next.set('symbol', patch.symbol);
      else next.delete('symbol');
    }
    setParams(next, { replace: true });
  };

  const ranking = useQuery({
    queryKey: ['opportunity-ranking', kind, hourParam, limit],
    queryFn: async ({ signal }) => (await m2Http.get<RankingResponse>('/opportunity-model/ranking', {
      signal, params: { kind, limit, ...(hourParam ? { hour: hourParam } : {}) },
    })).data,
    refetchInterval: hourParam ? false : 60_000,
    refetchOnWindowFocus: !hourParam,
  });
  const resolvedHour = ranking.data?.hour ?? null;
  const rows = ranking.data?.rows ?? [];
  const inList = symbolParam != null && rows.some(row => row.symbol === symbolParam);
  const selected = tier === 'tablet' ? (inList ? symbolParam : null) : (inList ? symbolParam : rows[0]?.symbol ?? null);
  const detail = useQuery({
    queryKey: ['opportunity-symbol', kind, resolvedHour, selected],
    enabled: Boolean(selected && resolvedHour),
    queryFn: async ({ signal }) => (await m2Http.get<SymbolResponse>(`/opportunity-model/symbols/${encodeURIComponent(selected ?? '')}`, {
      signal, params: { kind, hour: resolvedHour },
    })).data,
  });
  const lookback = useQuery({
    queryKey: ['opportunity-lookback', kind, lookHour],
    queryFn: async ({ signal }) => (await m2Http.get<LookbackResponse>('/opportunity-model/lookback', {
      signal, params: { kind, ...(lookHour ? { hour: lookHour } : {}) },
    })).data,
  });
  const live = useQuery({
    queryKey: ['opportunity-live', 7],
    queryFn: async ({ signal }) => (await m2Http.get<LiveReport>('/opportunity-model/live', { signal, params: { days: 7 } })).data,
  });

  const scored = ranking.data;
  const emptyHour = Boolean(scored?.model && (!scored.hour || (scored.ranked === 0 && scored.rows.length === 0)));
  const ready = Boolean(scored?.model && scored.hour && !emptyHour);
  const selectedRow = rows.find(row => row.symbol === selected);
  const select = (symbol: string) => setQuery({ symbol });
  let body = <div className="sg-panel op-skeleton" role="status" aria-label="加载机会排名"><i /><i /><i /></div>;
  if (ranking.isError) {
    body = <div className="sg-panel op-error" role="alert"><p>数据暂时不可用：{errorMessage(ranking.error)}</p><button className="sg-button" type="button" onClick={() => void ranking.refetch()}>重试</button></div>;
  } else if (scored && !scored.model) {
    body = <p className="sg-panel op-empty">暂无已激活的模型</p>;
  } else if (emptyHour) {
    body = <p className="sg-panel op-empty">这个小时没有评分</p>;
  } else if (ready && scored) {
    body = <>
      <Tiles kind={kind} ranking={scored} live={live.data} phone={phone} />
      <p className="op-note"><span className="op-tag">说明</span><span>{noteCopy(kind, findBand(scored.bands, '1-3')?.down20)}</span></p>
      {phone ? <>
        <div className="sg-sr-only"><RankingTable rows={rows} kind={kind} bands={scored.bands} base={scored.base} selected={selected} onSelect={select} chipLimit={3} showAnalysis /></div>
        <PhoneCards rows={rows} kind={kind} bands={scored.bands} base={scored.base} selected={selected} onSelect={select} showRest={showRest} onShowRest={() => setShowRest(true)} query={detail} />
      </> : <div className="op-split">
        <section className="op-table-card sg-panel" aria-label="机会排名">
          <RankingTable rows={rows} kind={kind} bands={scored.bands} base={scored.base} selected={selected} onSelect={select} chipLimit={3} showAnalysis={tier !== 'desktop'} />
          <div className="op-foot"><span>{limit === 'all' ? '显示全部排名' : '显示前 30 名'} · 共 {scored.ranked} 个币参与排名</span><button className="sg-button" type="button" onClick={() => setLimit(value => value === 'all' ? '30' : 'all')}>{limit === 'all' ? '只看前 30 名' : '显示全部排名'}</button></div>
        </section>
        {tier === 'desktop' && selected && <DetailBody kind={kind} row={selectedRow} query={detail} phone={false} />}
      </div>}
      {tier === 'tablet' && <Dialog.Root open={Boolean(selected)} onOpenChange={open => { if (!open) setQuery({ symbol: null }); }}>
        <Dialog.Portal><Dialog.Overlay className="sg sg-sheet-overlay" /><Dialog.Content className="sg sg-sheet op-sheet">
          <Dialog.Title className="sg-sr-only">{selected} 详情</Dialog.Title>
          <Dialog.Description className="sg-sr-only">这一小时的评分、走势和理由</Dialog.Description>
          <Dialog.Close asChild><button className="sg-button" type="button">关闭</button></Dialog.Close>
          {selected && <DetailBody kind={kind} row={selectedRow} query={detail} phone={false} />}
        </Dialog.Content></Dialog.Portal>
      </Dialog.Root>}
      <LookbackPanel kind={kind} query={lookback} phone={phone} open={lookOpen} onToggle={() => setLookOpen(value => !value)} onHour={setLookHour} />
      {scored.model && <p className="op-footer"><span>模型 {scored.model.version} · 训练 {utcMonthDay(scored.model.trained_from)} → {utcMonthDay(scored.model.trained_until)} · 24 项小时指标 · 每小时 :13 评分</span><span>仅供研究，不构成交易建议</span></p>}
    </>;
  }

  const stepLabel = scored?.hour ? `${hourLabel(scored.hour)} 评分` : '— 评分';
  const nextLabel = `下次 ${clockText(scored?.next_score_at)}`;
  return <div className={`sg op-page${phone ? ' op-phone' : ''}`} ref={containerRef} data-tier={tier}>
    <header className="op-heading">
      <div><h1>机会</h1><p className="op-lead">{headline(kind)}</p></div>
      <div className="op-controls">
        <KindSegment kind={kind} onChange={next => (next === 'consensus' || next === 'top' || next === 'phase' ? onKind(next) : setQuery({ kind: next }))} />
        <div className="op-step">
          <button type="button" aria-label="上一小时" disabled={!scored?.prev_hour} onClick={() => scored?.prev_hour && setQuery({ hour: scored.prev_hour })}>‹</button>
          <span>{phone ? `${stepLabel} · ${nextLabel}` : stepLabel}</span>
          <button type="button" aria-label="下一小时" disabled={!scored?.next_hour} onClick={() => scored?.next_hour && setQuery({ hour: scored.next_hour })}>›</button>
        </div>
        {!phone && <span className="op-next">{nextLabel}</span>}
      </div>
    </header>
    {body}
  </div>;
}
