import { Fragment, useState, type ReactNode } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { m2Http } from '../m2';
import { contractBase } from '../signal/opportunities';
import { PhaseChip, PhaseDetails } from '../signal/PhaseView';
import { livePhaseKeys, livePhaseLabels, phaseDuration, phaseHistoryNote, phaseLine, phaseNumber, phasePercent, phaseTime, type LivePhaseKey, type PhaseRow } from '../signal/phase';
import CycleLibrary from './CycleLibrary';
import { KindSegment, type OpportunityKind } from './ConsensusSignals';

const runLabels = { running: '计算中', ok: '已更新', partial: '部分数据缺失', failed: '计算失败' };
interface Response {
  bar_open: string | null;
  run: { status: keyof typeof runLabels; finished_at: string | null; started_at: string } | null;
  counts: Record<LivePhaseKey, number>;
  rows: PhaseRow[];
}

const phaseOf = (row: PhaseRow) => row.live?.phase ?? 'unknown';
const phaseOrder: LivePhaseKey[] = ['launch', 'rally', 'pullback', 'decline', 'ended', 'range', 'unknown'];

function phaseAge(row: PhaseRow) {
  switch (phaseOf(row)) {
    case 'launch':
    case 'rally':
      return row.hour_in_cycle ?? (row.day_in_cycle == null ? null : row.day_in_cycle * 24);
    case 'pullback':
    case 'decline':
      return row.hours_since_peak ?? (row.days_since_peak == null ? null : row.days_since_peak * 24);
    default:
      return null;
  }
}

const oiChange = (row: PhaseRow) =>
  row.phase === 'pullback' || row.phase === 'decline' ? row.oi_vs_peak : row.oi_vs_launch;
type SortValue = string | number | null;

const columns: { label: string; value: (row: PhaseRow) => SortValue; text?: (row: PhaseRow) => ReactNode }[] = [
  { label: '币', value: row => row.symbol },
  { label: '阶段', value: row => phaseOrder.indexOf(phaseOf(row)) },
  { label: '周期 / 离峰', value: row => row.hour_in_cycle ?? row.day_in_cycle, text: row => `${phaseDuration(row.hour_in_cycle, row.day_in_cycle)} / ${phaseDuration(row.hours_since_peak, row.days_since_peak)}` },
  { label: '价格', value: row => row.live?.x ?? null, text: row => phaseNumber(row.live?.x ?? null, '×') },
  { label: '回撤', value: row => row.live?.drawdown ?? null, text: row => phasePercent(row.live?.drawdown ?? null) },
  { label: '成交', value: row => row.vol_x, text: row => phaseNumber(row.vol_x, '×') },
  { label: 'OI 变化', value: oiChange, text: row => phasePercent(oiChange(row)) },
  { label: '散户', value: row => row.ls, text: row => phaseNumber(row.ls) },
  { label: '大户', value: row => row.tp, text: row => phaseNumber(row.tp) },
  { label: '资金费 14 天均', value: row => row.fund_14d, text: row => <span title="近 14 天每期资金费率的均值">{phasePercent(row.fund_14d, 4)}</span> },
];

function compare(a: SortValue, b: SortValue, descending: boolean) {
  if (a == null) return b == null ? 0 : 1;
  if (b == null) return -1;
  const order = typeof a === 'number' && typeof b === 'number' ? a - b : String(a).localeCompare(String(b));
  return descending ? -order : order;
}

export default function Phases({ containerRef, phone, onKind }: {
  containerRef: (node: HTMLDivElement | null) => void;
  phone: boolean;
  onKind: (kind: OpportunityKind) => void;
}) {
  const [view, setView] = useState<'today' | 'cycles'>('today');
  const [filter, setFilter] = useState<LivePhaseKey | null>(null);
  const [expanded, setExpanded] = useState<string | null>(null);
  const [sort, setSort] = useState({ column: 1, descending: false });
  const query = useQuery({
    queryKey: ['phases'],
    enabled: view === 'today',
    queryFn: async ({ signal }) => (await m2Http.get<Response>('/opportunity-model/phases', { signal })).data,
    refetchInterval: 60_000,
  });
  const data = query.data;
  const rows = (data?.rows ?? []).filter(row => !filter || phaseOf(row) === filter).sort((a, b) =>
    compare(columns[sort.column].value(a), columns[sort.column].value(b), sort.descending) ||
    (sort.column === 1 ? Number(Boolean(b.live?.changed)) - Number(Boolean(a.live?.changed)) ||
      compare(phaseAge(a), phaseAge(b), false) : 0) ||
    a.symbol.localeCompare(b.symbol),
  );
  const toggleRow = (symbol: string) => setExpanded(current => current === symbol ? null : symbol);
  const coinButton = (row: PhaseRow) => <button className="phase-coin" type="button" aria-expanded={expanded === row.symbol}
    onClick={() => toggleRow(row.symbol)}>{contractBase(row.symbol)}</button>;
  const details = (row: PhaseRow) => <><PhaseDetails row={row} /><Link to={`/markets/${row.symbol}`}>查看合约</Link></>;
  const total = data?.rows.length ?? 0;
  const run = data?.run;
  return <div ref={containerRef} className={`sg op-page phase-page${phone ? ' op-phone' : ''}`}>
    <header className="op-heading">
      <div><h1>机会</h1><p className="op-lead">小时收盘 · 分钟更新 · {run ? `${runLabels[run.status]} · ${phaseTime.format(new Date(run.finished_at ?? run.started_at))}` : view === 'today' ? '等待计算' : '周期库'}</p></div>
      <div className="op-controls"><KindSegment kind="phase" onChange={onKind} /></div>
    </header>
    <div className="phase-legend" role="group" aria-label="阶段视图">
      <button className="sg-button" type="button" aria-pressed={view === 'today'} onClick={() => setView('today')}>今天</button>
      <button className="sg-button" type="button" aria-pressed={view === 'cycles'} onClick={() => setView('cycles')}>周期库</button>
    </div>
    {view === 'cycles' ? <CycleLibrary phone={phone} /> : <>
    {query.isPending && <p className="sg-panel op-loading" role="status">读取阶段…</p>}
    {query.isError && <div className="sg-panel op-error" role="alert">
      <p>阶段数据暂时不可用</p><button type="button" className="sg-button" onClick={() => void query.refetch()}>重试</button>
    </div>}
    {data && <>
      <section className="sg-panel phase-distribution" aria-label="阶段分布">
        <div className="phase-bar" aria-hidden="true">{livePhaseKeys.map(key => data.counts[key] > 0 &&
          <span key={key} data-phase={key} style={{ flexGrow: data.counts[key] }} />,
        )}</div>
        <div className="phase-legend">
          <button className="sg-button" type="button" aria-pressed={filter === null} onClick={() => setFilter(null)}>全部 {total}</button>
          {livePhaseKeys.map(key => <button key={key} type="button" className="phase-chip" data-phase={key}
            aria-pressed={filter === key} onClick={() => setFilter(filter === key ? null : key)}>{livePhaseLabels[key]} {data.counts[key]}</button>)}
        </div>
      </section>
      {rows.length === 0 ? <p className="sg-panel op-empty">{total ? '该阶段暂无合约' : '暂无阶段数据'}</p> : phone ?
        <div className="phase-cards">
          <label>排序 <select value={sort.column} onChange={event => setSort({ column: Number(event.target.value), descending: false })}>
            {columns.map((column, i) => <option key={column.label} value={i}>{column.label}</option>)}
          </select></label>
          <button className="sg-button" type="button" onClick={() => setSort({ ...sort, descending: !sort.descending })}>{sort.descending ? '降序' : '升序'}</button>
          {rows.map(row => {
            const name = contractBase(row.symbol);
            const summaryId = `phase-summary-${row.symbol}`;
            const note = phaseHistoryNote(row.phase);
            return <article className="sg-panel phase-card" key={row.symbol}>
              <button className="phase-card-toggle" type="button" aria-label={name} aria-describedby={summaryId}
                aria-expanded={expanded === row.symbol} onClick={() => toggleRow(row.symbol)}>
                <span className="phase-card-heading"><strong>{name}</strong><PhaseChip value={row} /></span>
                <span id={summaryId} className="phase-card-summary">{phaseLine(row)}</span>
              </button>
              {expanded === row.symbol && <div className="phase-card-extra">
                {note && <small>{note}</small>}
                <Link to={`/markets/${row.symbol}`}>查看合约</Link>
              </div>}
            </article>;
          })}
        </div> : <div className="sg-panel phase-table"><table>
          <thead><tr>{columns.map((column, i) => <th scope="col" key={column.label} aria-sort={sort.column === i ? sort.descending ? 'descending' : 'ascending' : undefined}>
            <button className="phase-sort" type="button" onClick={() => setSort({ column: i, descending: sort.column === i && !sort.descending })}>
              {column.label}{sort.column === i && <span aria-hidden="true">{sort.descending ? ' ↓' : ' ↑'}</span>}
            </button>
          </th>)}</tr></thead>
          <tbody>{rows.map(row => <Fragment key={row.symbol}>
            <tr onClick={() => toggleRow(row.symbol)}>
              <td onClick={event => event.stopPropagation()}>{coinButton(row)}</td><td><PhaseChip value={row} /></td>
              {columns.slice(2).map(column => <td key={column.label}>{column.text?.(row)}</td>)}
            </tr>
            {expanded === row.symbol && <tr><td colSpan={columns.length}>{details(row)}</td></tr>}
          </Fragment>)}</tbody>
        </table></div>}
    </>}
    </>}
  </div>;
}
