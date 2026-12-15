import { useMemo, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { flexRender, getCoreRowModel, useReactTable, type ColumnDef } from '@tanstack/react-table';
import { Link, useSearchParams } from 'react-router-dom';
import { errorMessage } from '../api';
import ContractName from '../components/ContractName';
import { demoMode, m2Http } from '../m2';
import { localMinute } from '../signal/data';
import { libraryGet, percent } from '../signal/library';
import { coin, duration, number, percent as cyclePercent, riseBucketLabels, type CycleMatch, type MatchCycle } from '../signal/directionalCycles';
import { CycleTypeTag } from './DirectionalCycles';
import { useContainerWidth } from '../signal/layout';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/movers.css';

const PHONE_WIDTH = 800;
const DAY_MS = 86_400_000;

type Status = 'rising' | 'falling' | 'back' | 'ended';
type StatusFilter = 'all' | Status;
type Days = 7 | 30 | 60;

function dayChoice(value: string | null): Days {
  return value === '7' || value === '30' || value === '60' ? Number(value) as Days : 30;
}
function eventChoice(value: string | null) {
  return value && /^\d+$/.test(value) ? Number(value) : null;
}

interface Mover {
  cycle_id?: number | null;
  cycle_state?: "rising" | "falling" | "complete" | null;
  squeeze_danger?: boolean;
  id: number;
  symbol: string;
  status: Status;
  opened_at: string;
  low_at: string;
  low_price: number;
  peak_at: string;
  rise: number | null;
  hours_to_peak: number | null;
  drawdown_now: number | null;
  giveback: number | null;
  back_at: string | null;
  last_at: string | null;
  case_id: string | null;
  spark: [string, number][];
  window_start: string;
  window_end: string;
  data_expires_at: string;
  saveable: boolean;
}

interface Summary {
  days: number;
  count: number;
  per_day_mean: number;
  per_day_median: number;
  per_day_max: number;
  median_rise: number | null;
  median_hours_to_peak: number | null;
  peak_within_60h: number;
  ended: number;
  giveback_half: number;
  ended_back: number;
}

const statusFilters: { id: StatusFilter; label: string }[] = [
  { id: 'all', label: '全部' },
  { id: 'rising', label: '上涨中' },
  { id: 'falling', label: '回落中' },
  { id: 'back', label: '已回到起点' },
  { id: 'ended', label: '已结束' },
];
const statusLabel: Record<Status, string> = {
  rising: '上涨中', falling: '回落中', back: '已回到起点', ended: '已结束',
};
const statusTone: Record<Status, string> = {
  rising: 'up', falling: 'warn', back: 'down', ended: 'neutral',
};
const dayChoices: Days[] = [7, 30, 60];

const closes = (spark: [string, number][]) => spark.filter((point): point is [string, number] => Number.isFinite(point?.[1]));
const stop = (event: { stopPropagation: () => void }) => event.stopPropagation();
const dayCount = (value: number) => Number.isInteger(value) ? String(value) : value.toFixed(1);
const share = (ratio: number | null) => ratio === null || !Number.isFinite(ratio) ? '—' : `${(ratio * 100).toFixed(0)}%`;
const hourLabel = (hours: number | null) => {
  if (hours === null || !Number.isFinite(hours)) return '—';
  const whole = Math.max(0, Math.round(hours));
  const days = Math.floor(whole / 24);
  const rest = whole % 24;
  return days ? `${days}天${rest}时` : `${whole}时`;
};
const remainingDays = (expires: string, now = Date.now()) => {
  const end = Date.parse(expires);
  return Number.isFinite(end) ? Math.ceil((end - now) / DAY_MS) : null;
};
const nearestIndex = (points: [string, number][], time: string) => {
  const target = Date.parse(time);
  if (!Number.isFinite(target) || !points.length) return -1;
  let best = 0;
  let gap = Infinity;
  points.forEach((point, index) => {
    const next = Math.abs(Date.parse(point[0]) - target);
    if (next < gap) { best = index; gap = next; }
  });
  return best;
};
const priceText = (value: number) => {
  const abs = Math.abs(value);
  const digits = abs >= 1000 ? 2 : abs >= 1 || abs === 0 ? 4 : Math.min(8, 3 - Math.floor(Math.log10(abs)));
  return value.toFixed(digits);
};

function StatusMark({ status }: { status: Status }) {
  return <span className={`mv-status mv-${statusTone[status]}`}><i aria-hidden="true" />{statusLabel[status]}</span>;
}

function Remain({ event }: { event: Mover }) {
  const days = remainingDays(event.data_expires_at);
  const text = days === null ? '—' : days <= 0 ? '已过期' : `${days} 天`;
  return <span className={days !== null && days <= 7 ? 'mv-remain is-warn' : 'mv-remain'}>{text}</span>;
}

function SqueezeBadge({ event }: { event: Mover }) {
  return event.squeeze_danger
    ? <span className="sg-tag sg-tag-warning" title="上涨周期中资金费平均低于 −0.05%，空头拥挤，历史上见顶后还会再冲高，不要做空。">逼空中·禁空</span>
    : null;
}

function CycleLink({ event }: { event: Mover }) {
  if (event.cycle_state === 'complete' && event.cycle_id != null) {
    return <Link className="sg-tag" to={`/library/cycles/${event.cycle_id}`} onClick={stop}>已入库</Link>;
  }
  if (event.cycle_state === 'rising' || event.cycle_state === 'falling') {
    return <span className="sg-tag">{event.cycle_state === 'rising' ? '上涨中' : '下跌中'}</span>;
  }
  return null;
}

function Sparkline({ event, width = 150 }: { event: Mover; width?: number }) {
  const height = 34;
  const spark = closes(event.spark);
  if (spark.length < 2) return <svg width={width} height={height} aria-hidden="true" />;
  const low = Number.isFinite(event.low_price) ? event.low_price : spark[0][1];
  const values = spark.map(point => point[1]);
  const min = Math.min(...values, low);
  const span = Math.max(...values, low) - min || 1;
  const x = (index: number) => 2 + (index / (spark.length - 1)) * (width - 4);
  const y = (value: number) => 3 + (1 - (value - min) / span) * (height - 8);
  const peak = nearestIndex(spark, event.peak_at);
  const last = spark.length - 1;
  return <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} aria-hidden="true">
    <line x1="0" x2={width} y1={y(low)} y2={y(low)} stroke="var(--sg-line-2)" strokeDasharray="2 3" />
    <path d={spark.map((point, index) => `${index ? 'L' : 'M'}${x(index).toFixed(1)},${y(point[1]).toFixed(1)}`).join(' ')} fill="none" stroke="var(--sg-text-2)" strokeWidth="1.5" strokeLinejoin="round" />
    {peak >= 0 && <circle cx={x(peak)} cy={y(spark[peak][1])} r="3" fill="var(--sg-up)" stroke="var(--sg-surface)" strokeWidth="1.5" />}
    <circle cx={x(last)} cy={y(spark[last][1])} r="3" className={`mv-${statusTone[event.status]}`} fill="currentColor" stroke="var(--sg-surface)" strokeWidth="1.5" />
  </svg>;
}

function Chart({ event }: { event: Mover }) {
  const spark = closes(event.spark);
  const times = [event.low_at, event.opened_at, event.peak_at, event.back_at ?? '', ...spark.map(point => point[0])]
    .map(time => Date.parse(time)).filter(Number.isFinite);
  if (!spark.length || times.length < 2) return <p className="mv-muted">还没有每小时收盘。</p>;
  const t0 = Math.min(...times);
  const span = Math.max(...times) - t0 || 1;
  const low = Number.isFinite(event.low_price) ? event.low_price : spark[0][1];
  const values = spark.map(point => point[1]);
  const min = Math.min(...values, low);
  const vSpan = Math.max(...values, low) - min || 1;
  const left = 56;
  const right = 844;
  const top = 16;
  const bottom = 220;
  const x = (time: string) => {
    const at = Date.parse(time);
    const ratio = Number.isFinite(at) ? Math.min(1, Math.max(0, (at - t0) / span)) : 0;
    return left + ratio * (right - left);
  };
  const y = (value: number) => top + (1 - (value - min) / vSpan) * (bottom - top);
  const name = event.symbol.replace(/-USDT-SWAP$/, '');
  const closeAt = (time: string) => spark[Math.max(0, nearestIndex(spark, time))][1];
  const markers = [
    { time: event.low_at, label: '底', color: 'var(--sg-accent)', at: low, below: true },
    { time: event.opened_at, label: '上榜', color: 'var(--sg-text-2)', at: closeAt(event.opened_at), below: false },
    { time: event.peak_at, label: `顶 ${percent(event.rise)}`, color: 'var(--sg-up)', at: closeAt(event.peak_at), below: false },
    ...(event.back_at ? [{ time: event.back_at, label: '回到起点', color: 'var(--sg-down)', at: low, below: true }] : []),
  ];
  return <svg className="mv-chart" viewBox="0 0 860 250" role="img" aria-label={`${name} 异动走势：起涨低点、顶部、回到起点`}>
    {[0, .25, .5, .75, 1].map(step => {
      const tick = min + vSpan * step;
      return <g key={step}>
        <line x1={left} x2={right} y1={y(tick)} y2={y(tick)} stroke="var(--sg-line)" />
        <text x={left - 8} y={y(tick) + 4} textAnchor="end" fill="var(--sg-text-3)" fontSize="10.5">{priceText(tick)}</text>
      </g>;
    })}
    <line x1={left} x2={right} y1={y(low)} y2={y(low)} stroke="var(--sg-text-3)" strokeDasharray="3 4" />
    <text x={right} y={Math.max(12, y(low) - 6)} textAnchor="end" fill="var(--sg-text-3)" fontSize="10.5">起涨低点 {priceText(low)}</text>
    <path d={spark.map((point, index) => `${index ? 'L' : 'M'}${x(point[0]).toFixed(1)},${y(point[1]).toFixed(1)}`).join(' ')} fill="none" stroke="var(--sg-text)" strokeWidth="1.75" strokeLinejoin="round" />
    {markers.map(marker => <g key={marker.label}>
      <circle cx={x(marker.time)} cy={y(marker.at)} r="4.5" fill={marker.color} stroke="var(--sg-surface)" strokeWidth="2" />
      <text x={x(marker.time)} y={marker.below ? y(marker.at) + 16 : y(marker.at) - 10} textAnchor="middle" fill="var(--sg-text)" fontSize="11">{marker.label}</text>
    </g>)}
  </svg>;
}

const matchColumns = [
  '币种', '见顶时间', '涨幅', '上涨用时', '成交额倍数', 'OI 变化',
  '散户多空比变化', '爆仓比（空/多）', '后来跌幅', '下跌用时',
];

function MatchRow({ cycle, current = false }: { cycle: MatchCycle; current?: boolean }) {
  const { volume_x_pre, oi_change_pct, retail_change, liquidation_log_ratio } = cycle.features;
  const ratio = liquidation_log_ratio == null ? null : Math.exp(liquidation_log_ratio);
  return <tr>
    <th scope="row">{current ? `当前 · ${coin(cycle.symbol)}` :
      <Link to={`/library/cycles/${cycle.id}`}>{coin(cycle.symbol)}</Link>}</th>
    <td>{localMinute(cycle.top_at)}</td>
    <td className="mv-up">{cyclePercent(cycle.rise_pct)}</td>
    <td>{duration(cycle.hours_up)}</td>
    <td>{volume_x_pre == null ? '—' : `${number(volume_x_pre)}×`}</td>
    <td>{cyclePercent(oi_change_pct)}</td>
    <td>{cyclePercent(retail_change == null ? null : retail_change * 100)}</td>
    <td title="（空头强平额 + 1）/（多头强平额 + 1）">{number(ratio)}</td>
    <td className="mv-down">{cyclePercent(cycle.fall_pct)}</td>
    <td>{duration(current ? null : cycle.hours_down)}</td>
  </tr>;
}

function CycleComparison({ cycleId }: { cycleId: number }) {
  const query = useQuery({
    queryKey: ['library', 'cycles', cycleId, 'match'],
    queryFn: ({ signal }) => libraryGet<CycleMatch>(`/cycles/${cycleId}/match`, signal),
    retry: false,
  });
  const data = query.data;
  return <section className="mv-comparison" aria-labelledby="mv-comparison-title">
    <h3 id="mv-comparison-title">相似历史周期</h3>
    {query.isPending ? <p role="status">正在读取对比…</p> : !data ?
      <p>还没有足够数据对比</p> : <>
        <div className="mv-comparison-heading">
          <CycleTypeTag type={data.current.type} />
          <span>目前涨 <strong className="mv-up">{cyclePercent(data.current.rise_pct)}</strong>，已从顶部回落 <strong className="mv-down">{cyclePercent(data.current.fall_pct)}</strong>。</span>
          <span>依据：每小时更新，最近 {localMinute(data.hour).slice(-5)}。</span>
        </div>
        {data.matches.length > 0 ? <div className="mv-scroll" tabIndex={0}>
          <table className="mv-comparison-table" aria-label="相似历史周期对比">
            <thead><tr>{matchColumns.map(label => <th key={label} scope="col">{label}</th>)}</tr></thead>
            <tbody><MatchRow cycle={data.current} current />
              {data.matches.map(cycle => <MatchRow key={cycle.id} cycle={cycle} />)}
            </tbody>
          </table>
        </div> : <p>还没有足够数据对比</p>}
        <p>{data.matches.length > 0 &&
          `${data.matches.length} 个相似周期后来跌幅中位数 ${cyclePercent(data.similar_median_fall_pct)}，下跌用时中位数 ${duration(data.similar_median_hours_down)}；`}
          同涨幅段（{riseBucketLabels[data.bucket.label]}）已完成 {number(data.bucket.count, 0)} 个，跌幅中位数 {cyclePercent(data.bucket.median_fall_pct)}；另有 {number(data.bucket.open_topped_over_72h, 0)} 个见顶超过 3 天仍未完成下跌。
        </p>
        <p className="mv-comparison-note">历史相似不代表会重演，仅供参考，不构成交易建议。</p>
      </>}
  </section>;
}

function Detail({ event }: { event: Mover }) {
  return <section className="sg-panel mv-detail" aria-label="异动详情">
    <div>
      <header>
        <h2 aria-label={event.symbol}><ContractName symbol={event.symbol} /></h2>
        <SqueezeBadge event={event} />
        <StatusMark status={event.status} />
        <p>每小时收盘</p>
      </header>
      <Chart event={event} />
    </div>
    <aside>
      <dl className="mv-facts">
        <dt>起涨低点</dt><dd>{localMinute(event.low_at)}</dd>
        <dt>首次上榜</dt><dd>{localMinute(event.opened_at)}</dd>
        <dt>顶部</dt><dd>{localMinute(event.peak_at)} · <span className="mv-up">{percent(event.rise)}</span></dd>
        <dt>回到起点</dt><dd>{event.back_at ? localMinute(event.back_at) : '—'}</dd>
        <dt>回吐</dt><dd>{share(event.giveback)}</dd>
        <dt>数据剩余</dt><dd><Remain event={event} /></dd>
      </dl>
      <div className="mv-window">
        <CycleLink event={event} />
        <Link className="mv-market" to={`/markets/${encodeURIComponent(event.symbol)}`}>打开合约</Link>
      </div>
    </aside>
    {event.cycle_id != null && (event.cycle_state === 'rising' || event.cycle_state === 'falling') &&
      <CycleComparison cycleId={event.cycle_id} />}
  </section>;
}

function Tiles({ summary }: { summary: Summary }) {
  const peak = summary.count ? `${Math.round(100 * summary.peak_within_60h / summary.count)}% 在 60 时内到顶` : '—';
  return <div className="mv-tiles">
    <article className="sg-panel mv-tile"><span>{summary.days} 天异动</span><strong className="sg-number">{summary.count}</strong><small>日均 {summary.per_day_mean.toFixed(1)} · 中位 {dayCount(summary.per_day_median)} · 最多 {summary.per_day_max}</small></article>
    <article className="sg-panel mv-tile"><span>中位最大涨幅</span><strong className="sg-number">{percent(summary.median_rise)}</strong><small>起涨低点 → 顶部</small></article>
    <article className="sg-panel mv-tile"><span>中位到顶用时</span><strong className="sg-number">{summary.median_hours_to_peak === null ? '—' : `${summary.median_hours_to_peak.toFixed(1)} 时`}</strong><small>{peak}</small></article>
    <article className="sg-panel mv-tile"><span>回吐过半</span><strong className="sg-number">{summary.giveback_half}/{summary.ended}</strong><small>已结束事件 · {summary.ended_back} 个回到起点</small></article>
  </div>;
}

function EventTable({ events, selectedId, onSelect }: { events: Mover[]; selectedId: number | null; onSelect: (id: number) => void }) {
  const columns = useMemo<ColumnDef<Mover>[]>(() => [
    { id: 'symbol', header: '合约', cell: ({ row }) => <span className="mv-symbol"><ContractName symbol={row.original.symbol} /><SqueezeBadge event={row.original} /></span> },
    { id: 'status', header: '状态', cell: ({ row }) => <StatusMark status={row.original.status} /> },
    { id: 'start', header: '起涨（本地）', cell: ({ row }) => localMinute(row.original.low_at) },
    { id: 'rise', header: '最大涨幅', cell: ({ row }) => <span className="mv-rise">{percent(row.original.rise)}</span> },
    { id: 'hours', header: '到顶用时', cell: ({ row }) => hourLabel(row.original.hours_to_peak) },
    { id: 'drawdown', header: '距顶', cell: ({ row }) => {
      const drop = row.original.drawdown_now;
      const tone = drop === null ? '' : drop > 0 ? 'mv-down' : 'mv-up';
      return <span className={tone}>{percent(drop === null ? null : -drop)}</span>;
    } },
    { id: 'giveback', header: '回吐', cell: ({ row }) => share(row.original.giveback) },
    { id: 'spark', header: '走势（起涨前 12 时 → 现在）', cell: ({ row }) => <Sparkline event={row.original} /> },
    { id: 'remain', header: '数据剩余', cell: ({ row }) => <Remain event={row.original} /> },
    { id: 'action', header: () => <span className="mv-sr">操作</span>, cell: ({ row }) => <CycleLink event={row.original} /> },
  ], []);
  const table = useReactTable({ data: events, columns, getCoreRowModel: getCoreRowModel(), autoResetPageIndex: false });
  const numeric = new Set(['rise', 'hours', 'drawdown', 'giveback', 'remain', 'action']);
  return <div className="mv-scroll"><table className="mv-table">
    <thead>{table.getHeaderGroups().map(group => <tr key={group.id}>{group.headers.map(header => <th key={header.id} scope="col" className={numeric.has(header.column.id) ? 'mv-num' : ''}>{flexRender(header.column.columnDef.header, header.getContext())}</th>)}</tr>)}</thead>
    <tbody>{table.getRowModel().rows.map(row => <tr key={row.id} className={row.original.id === selectedId ? 'is-selected' : ''} aria-selected={row.original.id === selectedId} onClick={() => onSelect(row.original.id)}>{row.getVisibleCells().map(cell => <td key={cell.id} className={numeric.has(cell.column.id) ? 'mv-num' : ''}>{flexRender(cell.column.columnDef.cell, cell.getContext())}</td>)}</tr>)}</tbody>
  </table></div>;
}

function Cards({ events, selectedId, onSelect }: { events: Mover[]; selectedId: number | null; onSelect: (id: number) => void }) {
  return <ol className="mv-cards">{events.map(event => <li key={event.id} className={event.id === selectedId ? 'is-selected' : ''} onClick={() => onSelect(event.id)}>
    <div className="mv-card-name"><span className="mv-symbol"><ContractName symbol={event.symbol} /><SqueezeBadge event={event} /></span><div className="mv-card-meta"><StatusMark status={event.status} /><span>{localMinute(event.low_at)}</span></div></div>
    <div className="mv-card-values"><span className="mv-rise">{percent(event.rise)}</span><small>回吐 {share(event.giveback)} · {(remainingDays(event.data_expires_at) ?? 1) > 0 ? <>剩 <Remain event={event} /></> : <Remain event={event} />}</small></div>
    <Sparkline event={event} width={200} />
    <CycleLink event={event} />
  </li>)}</ol>;
}

export default function Movers() {
  const [params] = useSearchParams();
  const { containerRef, width } = useContainerWidth();
  const phone = width !== null && width < PHONE_WIDTH;
  const [status, setStatus] = useState<StatusFilter>('all');
  const [days, setDays] = useState<Days>(dayChoice(params.get('days')));
  const [uncased, setUncased] = useState(false);
  const [picked, setPicked] = useState<number | null>(eventChoice(params.get('event')));
  const list = useQuery({
    queryKey: ['movers', status, days, uncased],
    queryFn: async ({ signal }) => (await m2Http.get<Mover[]>('/movers', { signal, params: { status, days, uncased, limit: 100 } })).data,
    refetchInterval: 60_000,
    refetchOnWindowFocus: false,
  });
  const summary = useQuery({
    queryKey: ['movers', 'summary', days],
    queryFn: async ({ signal }) => (await m2Http.get<Summary>('/movers/summary', { signal, params: { days } })).data,
    refetchInterval: 60_000,
    refetchOnWindowFocus: false,
  });
  const events = list.data ?? [];
  const selected = events.find(event => event.id === picked) ?? events[0] ?? null;
  const ready = width !== null && !list.isPending;
  return <div className={`sg mv-page${phone ? ' mv-phone' : ''}`} ref={containerRef}>
    {demoMode && <p className="sg-demo" role="status">演示模式 · 所有数据为模拟结果</p>}
    <div className="mv-heading">
      <div>
        <h1>异动记录</h1>
        <p>24h 涨幅 ≥ 20% 自动记录 · 72h 内再次触发合并为一次 · 跟踪到最后一次触发后 7 天 · 参考合约不触发</p>
      </div>
      <div className="mv-filters">
        <div className="mv-segment" role="radiogroup" aria-label="状态">{statusFilters.map(item => <button key={item.id} type="button" role="radio" aria-checked={status === item.id} onClick={() => setStatus(item.id)}>{item.label}</button>)}</div>
        <div className="mv-segment" role="group" aria-label="天数">{dayChoices.map(value => <button key={value} type="button" aria-pressed={days === value} onClick={() => setDays(value)}>{value} 天</button>)}</div>
        <label className="mv-check"><input type="checkbox" checked={uncased} onChange={event => setUncased(event.target.checked)} />只看未入库</label>
      </div>
    </div>
    {summary.data ? <Tiles summary={summary.data} /> : summary.isError ? <p role="alert">{errorMessage(summary.error)}</p> : <p role="status">读取概览…</p>}
    <section className="sg-panel" aria-label="异动列表">
      {!ready ? <p className="mv-empty" role="status">读取异动…</p> : list.isError ? <div className="sg-inline-error" role="alert"><p>{errorMessage(list.error)}</p><button className="sg-button" type="button" onClick={() => void list.refetch()}>重试</button></div> : events.length ? phone ? <Cards events={events} selectedId={selected?.id ?? null} onSelect={setPicked} /> : <EventTable events={events} selectedId={selected?.id ?? null} onSelect={setPicked} /> : <p className="mv-empty">这段时间没有异动记录。</p>}
    </section>
    {selected && ready && !list.isError && <Detail event={selected} />}
    <section className="mv-legend" aria-label="状态说明">
      <StatusMark status="rising" /><span>顶部出现在最近 6 小时内</span>
      <StatusMark status="falling" /><span>离开顶部，还没跌回起涨低点</span>
      <StatusMark status="back" /><span>价格跌回起涨低点</span>
      <StatusMark status="ended" /><span>最后一次触发后 7 天，停止跟踪</span>
      <span className="mv-remain is-warn">剩 7 天内</span><span>数据 60 天后删除，剩 7 天内标黄</span>
    </section>
  </div>;
}
