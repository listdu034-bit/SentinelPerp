import { Fragment, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { m2Http } from '../m2';
import { contractBase } from '../signal/opportunities';
import { PhaseChip, PhaseDetails } from '../signal/PhaseView';
import { phaseKeys, phaseLabels, phaseNumber, phasePercent, phaseTime, type PhaseKey, type PhaseRow } from '../signal/phase';
import { KindSegment, type OpportunityKind } from './ConsensusSignals';

const runLabels = { running: '计算中', ok: '已更新', partial: '部分数据缺失', failed: '计算失败' };
interface Response {
  bar_open: string | null;
  run: { status: keyof typeof runLabels; finished_at: string | null; started_at: string } | null;
  counts: Record<PhaseKey, number>;
  rows: PhaseRow[];
}

const phaseOf = (row: PhaseRow) => row.phase ?? 'insufficient';
const oiChange = (row: PhaseRow) => row.oi30 ?? (
  row.phase === 'pullback' || row.phase === 'decline' ? row.oi_vs_peak : row.oi_vs_launch
);
type SortValue = string | number | null;

const columns: { label: string; value: (row: PhaseRow) => SortValue; text?: (row: PhaseRow) => string }[] = [
  { label: '币', value: row => row.symbol },
  { label: '阶段', value: row => phaseKeys.indexOf(phaseOf(row)) },
  { label: '周期 / 离峰', value: row => row.day_in_cycle, text: row => `${phaseNumber(row.day_in_cycle, ' 天')} / ${phaseNumber(row.days_since_peak, ' 天')}` },
  { label: '价格', value: row => row.price_x, text: row => phaseNumber(row.price_x, '×') },
  { label: '回撤', value: row => row.drawdown, text: row => phasePercent(row.drawdown) },
  { label: '成交', value: row => row.vol_x, text: row => phaseNumber(row.vol_x, '×') },
  { label: 'OI 变化', value: oiChange, text: row => phasePercent(oiChange(row)) },
  { label: '散户', value: row => row.ls, text: row => phaseNumber(row.ls) },
  { label: '大户', value: row => row.tp, text: row => phaseNumber(row.tp) },
  { label: '资金费 14 天', value: row => row.fund_14d, text: row => phasePercent(row.fund_14d, 4) },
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
  const [filter, setFilter] = useState<PhaseKey | null>(null);
  const [expanded, setExpanded] = useState<string | null>(null);
  const [sort, setSort] = useState({ column: 1, descending: false });
  const query = useQuery({
    queryKey: ['phases'],
    queryFn: async ({ signal }) => (await m2Http.get<Response>('/opportunity-model/phases', { signal })).data,
    refetchInterval: 600_000,
  });
  const data = query.data;
  const rows = (data?.rows ?? []).filter(row => !filter || phaseOf(row) === filter).sort((a, b) =>
    compare(columns[sort.column].value(a), columns[sort.column].value(b), sort.descending) || a.symbol.localeCompare(b.symbol),
  );
  const coinButton = (row: PhaseRow) => <button className="phase-coin" type="button" aria-expanded={expanded === row.symbol}
    onClick={() => setExpanded(expanded === row.symbol ? null : row.symbol)}>{contractBase(row.symbol)}</button>;
  const details = (row: PhaseRow) => <><PhaseDetails row={row} /><Link to={`/markets/${row.symbol}`}>查看合约</Link></>;
  const total = data?.rows.length ?? 0;
  const run = data?.run;
  return <div ref={containerRef} className={`sg op-page phase-page${phone ? ' op-phone' : ''}`}>
    <header className="op-heading">
      <div><h1>机会</h1><p className="op-lead">北京日线 · {run ? `${runLabels[run.status]} · ${phaseTime.format(new Date(run.finished_at ?? run.started_at))}` : '等待计算'}</p></div>
      <div className="op-controls"><KindSegment kind="phase" onChange={onKind} /></div>
    </header>
    {query.isPending && <p className="sg-panel op-loading" role="status">读取阶段…</p>}
    {query.isError && <div className="sg-panel op-error" role="alert">
      <p>阶段数据暂时不可用</p><button type="button" className="sg-button" onClick={() => void query.refetch()}>重试</button>
    </div>}
    {data && <>
      <section className="sg-panel phase-distribution" aria-label="阶段分布">
        <div className="phase-bar" aria-hidden="true">{phaseKeys.map(key => data.counts[key] > 0 &&
          <span key={key} data-phase={key} style={{ flexGrow: data.counts[key] }} />,
        )}</div>
        <div className="phase-legend">
          <button className="sg-button" type="button" aria-pressed={filter === null} onClick={() => setFilter(null)}>全部 {total}</button>
          {phaseKeys.map(key => <button key={key} type="button" className="phase-chip" data-phase={key}
            aria-pressed={filter === key} onClick={() => setFilter(filter === key ? null : key)}>{phaseLabels[key]} {data.counts[key]}</button>)}
        </div>
      </section>
      {rows.length === 0 ? <p className="sg-panel op-empty">{total ? '该阶段暂无合约' : '暂无阶段数据'}</p> : phone ?
        <div className="phase-cards">
          <label>排序 <select value={sort.column} onChange={event => setSort({ column: Number(event.target.value), descending: false })}>
            {columns.map((column, i) => <option key={column.label} value={i}>{column.label}</option>)}
          </select></label>
          <button className="sg-button" type="button" onClick={() => setSort({ ...sort, descending: !sort.descending })}>{sort.descending ? '降序' : '升序'}</button>
          {rows.map(row => <article className="sg-panel phase-card" key={row.symbol}>
            <header>{coinButton(row)}<PhaseChip value={row} /></header>
            <dl>{columns.slice(2).map(column => <div key={column.label}><dt>{column.label}</dt><dd>{column.text?.(row)}</dd></div>)}</dl>
            {expanded === row.symbol && details(row)}
          </article>)}
        </div> : <div className="sg-panel phase-table"><table>
          <thead><tr>{columns.map((column, i) => <th scope="col" key={column.label} aria-sort={sort.column === i ? sort.descending ? 'descending' : 'ascending' : undefined}>
            <button className="phase-sort" type="button" onClick={() => setSort({ column: i, descending: sort.column === i && !sort.descending })}>
              {column.label}{sort.column === i && <span aria-hidden="true">{sort.descending ? ' ↓' : ' ↑'}</span>}
            </button>
          </th>)}</tr></thead>
          <tbody>{rows.map(row => <Fragment key={row.symbol}>
            <tr onClick={() => setExpanded(expanded === row.symbol ? null : row.symbol)}>
              <td onClick={event => event.stopPropagation()}>{coinButton(row)}</td><td><PhaseChip value={row} /></td>
              {columns.slice(2).map(column => <td key={column.label}>{column.text?.(row)}</td>)}
            </tr>
            {expanded === row.symbol && <tr><td colSpan={columns.length}>{details(row)}</td></tr>}
          </Fragment>)}</tbody>
        </table></div>}
    </>}
  </div>;
}
