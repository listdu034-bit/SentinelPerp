import { Fragment, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { m2Http } from '../m2';
import { contractBase } from '../signal/opportunities';
import { beijingDayStart, dayMs, hourMs, PhaseLegend, PhaseStripCells } from '../signal/PhaseView';
import { flow, livePhaseLabels, periodFunding, phaseDuration, phaseTime, phaseNumber, phasePercent, segment, type LivePhase, type PhaseRow } from '../signal/phase';

interface Cycle {
  symbol: string;
  launch_bar: string;
  peak_x: number;
  days_to_peak: number;
  hours_to_peak?: number | null;
  max_drawdown: number;
  end_bar: string | null;
  end_reason: 'base' | 'time' | null;
  status: 'open' | 'closed';
  live?: LivePhase | null;
  doubled: boolean;
  days: number;
  hours?: number | null;
  l_vol_x: number | null;
  l_oi_vs_launch: number | null;
  l_ls: number | null;
  l_ls_pre: number | null;
  l_tp: number | null;
  l_tp_pre: number | null;
  l_fund_1d: number | null;
  p_price_x: number | null;
  p_oi_vs_launch: number | null;
  p_ls: number | null;
  p_tp: number | null;
  p_fund_1d: number | null;
  d_drawdown: number | null;
  d_oi_vs_peak: number | null;
  d_ls: number | null;
  d_tp: number | null;
}

interface Response {
  rows: Cycle[];
  summary: {
    count: number;
    doubled: number;
    median_days_to_peak: number | null;
    median_peak_x: number | null;
    history_from: string | null;
  };
}

const filters = {
  全部: {}, 进行中: { status: 'open' }, 已结束: { status: 'closed' }, 只看翻倍: { doubled: true },
} as const;
const filterNames = Object.keys(filters) as (keyof typeof filters)[];
const columns = ['币', '起爆时间', '最高', '见顶用时', '最大回撤', '状态', '阶段走势'];
const peakTiming = (hours: number | null | undefined, days: number | null) =>
  hours === 0 ? '起爆小时见顶' : hours == null && days === 0 ? '当天见顶' :
    `${phaseDuration(hours, days)}见顶`;

function CycleStrip({ cycle }: { cycle: Cycle }) {
  const { symbol } = cycle;
  const query = useQuery({
    queryKey: ['phase-history', symbol, 60],
    queryFn: async ({ signal }) => (await m2Http.get<{ rows: PhaseRow[] }>(
      `/opportunity-model/phases/${encodeURIComponent(symbol)}`, { params: { days: 60 }, signal },
    )).data,
    staleTime: 600_000,
  });
  if (query.isPending) return <span role="status">读取走势…</span>;
  if (query.isError) return <span>走势暂时不可用</span>;
  const rows = query.data.rows;
  if (!rows.length) return <span>暂无走势</span>;
  const launch = Date.parse(cycle.launch_bar);
  const lastCycleBar = cycle.end_bar
    ? Date.parse(cycle.end_bar) + 10 * dayMs
    : launch + (cycle.hours == null ? (cycle.days - 1) * dayMs : (cycle.hours - 1) * hourMs);
  const start = Math.max(launch - 30 * dayMs, Date.parse(rows[rows.length - 1].bar_open));
  const end = Math.min(lastCycleBar, Date.parse(rows[0].bar_open));
  if (start > end) return <span>暂无走势</span>;
  return <PhaseStripCells rows={rows} start={start} end={end} mini />;
}

function CycleDetails({ row }: { row: Cycle }) {
  const retail = (value: number) => `散户 ${phaseNumber(value)}`;
  const top = (value: number) => `大户 ${phaseNumber(value)}`;
  const snapshots = {
    起爆: [
      segment(row.l_vol_x, value => `成交 ${phaseNumber(value, '×')}`),
      segment(row.l_oi_vs_launch, value => `OI ${phasePercent(value)}`),
      segment(row.l_ls, value => `散户 ${flow(row.l_ls_pre, value)}`),
      segment(row.l_tp, value => `大户 ${flow(row.l_tp_pre, value)}`),
      segment(row.l_fund_1d, periodFunding),
    ],
    见顶: [
      peakTiming(row.hours_to_peak, row.days_to_peak), segment(row.p_price_x, value => `${phaseNumber(value, '×')} 基准`),
      segment(row.p_oi_vs_launch, value => `OI 比起爆前 ${phasePercent(value)}`),
      segment(row.p_ls, retail), segment(row.p_tp, top), segment(row.p_fund_1d, periodFunding),
    ],
    下跌: [
      segment(row.d_drawdown, value => `离最高点 ${phasePercent(value)}`),
      segment(row.d_oi_vs_peak, value => `OI 比最高点 ${phasePercent(value)}`),
      segment(row.d_ls, retail), segment(row.d_tp, top),
    ],
  };
  return <div className="phase-details cycle-details">
    {Object.entries(snapshots).map(([name, parts]) =>
      <p key={name}><strong>{name}</strong> {parts.filter(Boolean).join(' · ') || '—'}</p>,
    )}
    <Link to={`/markets/${row.symbol}`}>查看合约</Link>
  </div>;
}

export default function CycleLibrary({ phone }: { phone: boolean }) {
  const [filter, setFilter] = useState<keyof typeof filters>('全部');
  const [expanded, setExpanded] = useState<string | null>(null);
  const query = useQuery({
    queryKey: ['phase-cycles', filter],
    queryFn: async ({ signal }) => (await m2Http.get<Response>('/opportunity-model/cycles', {
      params: filters[filter], signal,
    })).data,
    refetchInterval: 60_000,
  });
  const summary = query.data?.summary;
  const historyDays = summary?.history_from
    ? Math.min(60, Math.max(1, (beijingDayStart(Date.now()) - beijingDayStart(Date.parse(summary.history_from))) / dayMs + 1))
    : 0;
  return <section className="cycle-library" aria-label="周期库">
    <header className="sg-panel phase-distribution">
      {summary && <p className="cycle-summary">最近 {historyDays} 天：{summary.count} 个周期，翻倍 {summary.doubled} 个，中位 {phaseNumber(summary.median_days_to_peak)} 天见顶，最高中位 {phaseNumber(summary.median_peak_x, '×')}</p>}
      <p className="op-muted">周期按阶段规则自动识别，只描述走势，不是买卖信号</p>
      <div className="phase-legend" role="group" aria-label="周期筛选">
        {filterNames.map(name => <button className="sg-button" key={name} type="button" aria-pressed={filter === name}
          onClick={() => { setFilter(name); setExpanded(null); }}>{name}</button>)}
      </div>
    </header>
    {query.isPending ? <p role="status" className="sg-panel op-loading">读取周期…</p> :
      query.isError ? <div role="alert" className="sg-panel op-error">
        <p>周期库暂时不可用</p><button className="sg-button" type="button" onClick={() => void query.refetch()}>重试</button>
      </div> : !query.data.rows.length ? <p className="sg-panel op-empty">暂无周期</p> : <>
        <PhaseLegend />
        {phone ? <div className="phase-cards">
          {query.data.rows.map(row => {
            const key = `${row.symbol}:${row.launch_bar}`;
            return <article key={key} className="sg-panel phase-card">
              <button className="phase-card-toggle" type="button" aria-label={contractBase(row.symbol)}
                aria-expanded={expanded === key} onClick={() => setExpanded(expanded === key ? null : key)}>
                <span className="phase-card-heading"><strong>{contractBase(row.symbol)}</strong><CycleStatus row={row} /></span>
                <span className="phase-card-summary">{phaseTime.format(Date.parse(row.launch_bar))} · <CyclePeak row={row} /> · {peakTiming(row.hours_to_peak, row.days_to_peak)} · 回撤 {phasePercent(row.max_drawdown)}</span>
              </button>
              <div className="cycle-card-strip"><CycleStrip cycle={row} /></div>
              {expanded === key && <div className="phase-card-extra"><CycleDetails row={row} /></div>}
            </article>;
          })}
        </div> : <div className="sg-panel phase-table cycle-table"><table>
          <thead><tr>{columns.map(label => <th key={label} scope="col">{label}</th>)}</tr></thead>
          <tbody>{query.data.rows.map(row => {
            const key = `${row.symbol}:${row.launch_bar}`;
            const toggle = () => setExpanded(expanded === key ? null : key);
            return <Fragment key={key}>
              <tr onClick={toggle}>
                <td><button type="button" className="phase-coin" aria-expanded={expanded === key}
                  onClick={event => { event.stopPropagation(); toggle(); }}>{contractBase(row.symbol)}</button></td>
                <td>{phaseTime.format(Date.parse(row.launch_bar))}</td>
                <td><CyclePeak row={row} /></td><td>{peakTiming(row.hours_to_peak, row.days_to_peak)}</td>
                <td>{phasePercent(row.max_drawdown)}</td><td><CycleStatus row={row} /></td>
                <td><CycleStrip cycle={row} /></td>
              </tr>
              {expanded === key && <tr><td colSpan={columns.length}><CycleDetails row={row} /></td></tr>}
            </Fragment>;
          })}</tbody>
        </table></div>}
      </>}
  </section>;
}

function CycleStatus({ row }: { row: Cycle }) {
  if (row.status === 'open' && row.live) {
    const phase = row.live.phase;
    const label = livePhaseLabels[phase];
    return <span className="phase-chip" data-phase={phase}>进行中 · {phase === 'launch' || phase === 'unknown' ? label : `盘中${label}`}</span>;
  }
  const label = row.status === 'open' ? `进行中 第 ${phaseDuration(row.hours, row.days)}`
    : `已结束：${row.end_reason === 'base' ? '回到基准' : '见顶后 30 天'}`;
  return <span className="phase-chip" data-phase={row.status === 'open' ? 'rally' : 'range'}>{label}</span>;
}

function CyclePeak({ row }: { row: Cycle }) {
  return <>{phaseNumber(row.peak_x, '×')}{row.doubled && <> <span className="phase-chip" data-phase="rally">翻倍</span></>}</>;
}
