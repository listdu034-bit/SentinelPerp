import { useQuery } from '@tanstack/react-query';
import { Fragment, type ReactNode } from 'react';
import { Link, useNavigate, useSearchParams } from 'react-router-dom';
import ContractName from '../components/ContractName';
import { comparisonSide, comparisonTone, duration, findings, groups, percent, segmentLabels, segmentNames, share, value, type Cycle, type CycleSummary } from '../signal/cycles';
import { localMinute } from '../signal/data';
import { useContainerWidth } from '../signal/layout';
import { libraryGet } from '../signal/library';
import { Icon } from '../signal/Value';
import '../signal/directionalCycles.css';

const pageSize = 50;
const filters = [
  { key: 'direction', label: '方向', options: [['all', '全部'], ['up', '上涨'], ['down', '下跌']] },
  { key: 'kind', label: '类型', options: [['all', '全部'], ['fast', '快速'], ['multi', '多日']] },
  { key: 'status', label: '状态', options: [['all', '全部'], ['open', '进行中'], ['closed', '已结束']] },
  { key: 'market', label: '大盘', options: [['all', '全部'], ['independent', '独立行情'], ['market_wide', '大盘联动']] },
];
interface CyclePage { cycles: Cycle[]; total: number }
const cyclePath = (id: number) => `/library/cycles/${id}`;
export const kindLabel = (kind: Cycle['kind']) => kind === 'fast' ? '快速' : '多日';
export const statusLabel = (status: Cycle['status']) => status === 'open' ? '进行中' : '已结束';
export const cycleTime = (time: string | null) => time ? localMinute(time) : '—';
export const endLabel = (row: Cycle) => row.end_reason === 'retrace' ? '回吐 90%' :
  row.end_reason === 'stale' ? `7 天无新${row.direction === 'up' ? '高' : '低'}` : statusLabel(row.status);
export const MarketFlag = () => <span className="sg-tag cycle-market-flag">大盘联动</span>;
export const DirectionBadge = ({ direction }: { direction: Cycle['direction'] }) =>
  <span className={`sg-tag cycle-direction cycle-${direction}`}>{direction === 'up' ? '↑ 上涨' : '↓ 下跌'}</span>;

const fields: [string, (row: Cycle) => ReactNode][] = [
  ['方向', row => <DirectionBadge direction={row.direction} />],
  ['类型', row => kindLabel(row.kind)],
  ['状态', row => statusLabel(row.status)],
  ['起点', row => cycleTime(row.start_at)],
  ['到顶/到底用时', row => duration(row.start_at, row.extreme_at)],
  ['幅度', row => <span className={`sg-number cycle-${row.direction}`}>{value(row.move_pct, percent)}</span>],
  ['回撤/反弹', endLabel],
  ['同期周期', row => <span className="cycle-peers"><span className="sg-number">{row.peers_6h}</span>{row.market_wide && <MarketFlag />}</span>],
  ['BTC 同期', row => <span className="sg-number">{value(row.btc_move_pct, percent)}</span>],
  ['来源', row => row.sources.map(source => source === 'detector' ? '自动' : '旧案例').join(' / ') || '—'],
];

function CycleRows({ rows, phone }: { rows: Cycle[]; phone: boolean }) {
  const navigate = useNavigate();
  const symbol = (row: Cycle) => <Link to={cyclePath(row.id)} aria-label={row.symbol} onClick={event => event.stopPropagation()}><ContractName symbol={row.symbol} /></Link>;
  if (phone) return <div className="cycle-cards">{rows.map(row =>
    <article className="sg-panel cycle-card" key={row.id}>
      <div className="cycle-card-heading">
        <h2>{symbol(row)}</h2><DirectionBadge direction={row.direction} />
        <strong className={`sg-number cycle-${row.direction}`}>{value(row.move_pct, percent)}</strong>
        {row.sources.includes('legacy') && <span className="sg-tag cycle-card-legacy">旧案例</span>}
      </div>
      <div className="cycle-card-line">
        <span>{kindLabel(row.kind)}</span><span>{statusLabel(row.status)}</span>
        <span>起点 {cycleTime(row.start_at)}</span>
      </div>
      <div className="cycle-card-line">
        <span>{duration(row.start_at, row.extreme_at)}</span>
        {row.end_reason && <span>{endLabel(row)}</span>}
        <span className="cycle-peers">同期 {row.peers_6h}{row.market_wide && <MarketFlag />}</span>
        <span>BTC {value(row.btc_move_pct, percent)}</span>
      </div>
    </article>)}</div>;
  return <div className="sg-panel lib-table cycle-table-wrap"><table aria-label="周期">
    <thead><tr><th scope="col">币种</th>{fields.map(([label]) => <th scope="col" key={label}>{label}</th>)}</tr></thead>
    <tbody>{rows.map(row => <tr key={row.id} onClick={() => navigate(cyclePath(row.id))}>
      <th scope="row">{symbol(row)}</th>{fields.map(([label, render]) => <td key={label}>{render(row)}</td>)}
    </tr>)}</tbody>
  </table></div>;
}

function CommonPatterns({ report, direction }: { report: CycleSummary; direction: Cycle['direction'] }) {
  const names = segmentNames(direction);
  const highlights = findings(report, names);
  return <>
    <section className="sg-panel cycle-panel cycle-findings">
      <h2>{report.cycles} 个周期</h2>
      {highlights.length > 0 && <ul>{highlights.map(({ text }) => <li key={text}>{text}</li>)}</ul>}
      {!highlights.length && <p className="sg-muted">暂无达到阈值的共同点</p>}
    </section>
    <div className="sg-panel lib-table cycle-matrix"><table aria-label="共同点">
      <thead><tr><th scope="col">指标</th>{names.map(name => <th scope="col" key={name}>{segmentLabels[name]}</th>)}</tr></thead>
      <tbody>{groups.slice(0, 4).map(group => <Fragment key={group.label}>
        <tr className="cycle-group"><th colSpan={7}>{group.label}</th></tr>
        {group.metrics.map(([key, label, format]) => <tr key={key}><th scope="row">{label}</th>
          {names.map(name => {
            const segment = report.segments[name];
            const comparison = segment?.vs_pre?.[key];
            const higher = comparison?.higher_share;
            const side = higher == null ? null : comparisonSide(higher);
            return <td key={name} data-comparison={comparisonTone(comparison)}>
              <span className="sg-number">{value(segment?.medians[key], format)}</span>
              {comparison && <small>{side
                ? `${side.arrow} ${share(side.majority)} ${side.label}`
                : '— 高于前段'} · n={comparison.n}</small>}
            </td>;
          })}
        </tr>)}
      </Fragment>)}</tbody>
    </table></div>
  </>;
}

export default function DirectionalCycles() {
  const [params, setParams] = useSearchParams();
  const summary = params.get('tab') === 'common';
  const { containerRef, width } = useContainerWidth();
  const phone = width !== null && width < 700;
  const defaults: Record<string, string> = summary ? { direction: 'up', market: 'independent' } : {};
  const selections = Object.fromEntries(filters.map(({ key, options }) => {
    const stored = params.get(key);
    const fallback = defaults[key] ?? 'all';
    return [key, options.some(([option]) => option === stored) && !(summary && key === 'direction' && stored === 'all') ? stored! : fallback];
  }));
  const symbol = params.get('symbol') ?? '';
  const requestedPage = Number(params.get('page') ?? '1');
  const page = Number.isSafeInteger(requestedPage * pageSize) && Number.isInteger(requestedPage) && requestedPage >= 1 ? requestedPage : 1;
  const apiFilters = Object.fromEntries(Object.entries(selections).filter(([, selected]) => selected !== 'all'));
  if (summary && selections.market === 'all') apiFilters.market = 'all';
  if (symbol.trim()) apiFilters.symbol = symbol.trim();
  const paging = { limit: pageSize, offset: (page - 1) * pageSize };
  const list = useQuery({
    queryKey: ['library', 'cycles', apiFilters, paging], enabled: !summary,
    queryFn: ({ signal }) => libraryGet<CyclePage>('/cycles', signal, { ...apiFilters, ...paging }),
  });
  const common = useQuery({
    queryKey: ['library', 'cycles', 'summary', apiFilters], enabled: summary,
    queryFn: ({ signal }) => libraryGet<CycleSummary>('/cycles/summary', signal, apiFilters),
  });
  const query = summary ? common : list;
  function setFilter(key: string, selected: string) {
    const next = new URLSearchParams(params);
    if (selected && selected !== (defaults[key] ?? 'all')) next.set(key, selected);
    else next.delete(key);
    next.delete('page');
    setParams(next, { replace: key === 'symbol' });
  }
  function setPage(selected: number) {
    const next = new URLSearchParams(params);
    if (selected === 1) next.delete('page');
    else next.set('page', String(selected));
    setParams(next);
  }
  function tabPath(commonTab: boolean) {
    const next = new URLSearchParams(params);
    next.delete('page');
    if (commonTab) next.set('tab', 'common');
    else next.delete('tab');
    return '/library' + (next.size ? `?${next}` : '');
  }
  const total = list.data?.total ?? 0;
  const pages = Math.max(1, Math.ceil(total / pageSize));
  return <div className="sg lib-page directional-cycles" ref={containerRef}>
    <nav className="cc-tabs" aria-label="特征库视图">
      <Link className="cc-tab" aria-current={!summary ? 'page' : undefined} to={tabPath(false)}>周期</Link>
      <Link className="cc-tab" aria-current={summary ? 'page' : undefined} to={tabPath(true)}>共同点</Link>
      <Link className="cc-tab" to="/library/cases">旧案例</Link>
    </nav>
    <div className="sg-panel cycle-filters" role="group" aria-label="周期筛选">
      {filters.map(({ key, label, options }) => <label key={key}>{label}
        <select className="sg-button" value={selections[key]} onChange={event => setFilter(key, event.target.value)}>
          {options.filter(([option]) => !(summary && key === 'direction' && option === 'all'))
            .map(([option, text]) => <option key={option} value={option}>{text}</option>)}
        </select>
      </label>)}
      <label className="cycle-search"><Icon kind="search" /><input className="sg-button" type="search" aria-label="币种搜索"
        placeholder="币种搜索" value={symbol} maxLength={100} onChange={event => setFilter('symbol', event.target.value)} /></label>
    </div>
    {query.isPending ? <p role="status">读取周期…</p> : query.isError ? <div role="alert" className="sg-panel cycle-panel">
      周期暂时不可用 <button className="sg-button" onClick={() => void query.refetch()}>重试</button>
    </div> : summary && common.data ? <CommonPatterns report={common.data} direction={selections.direction === 'down' ? 'down' : 'up'} /> :
      list.data && <>
        {list.data.cycles.length ? <CycleRows rows={list.data.cycles} phone={phone} /> : <p className="sg-panel cycle-panel">暂无周期</p>}
        <footer className="cycle-pagination" aria-label="周期分页">
          <span>共 {total} 个周期 · 第 {page} / {pages} 页</span>
          <button className="sg-button" disabled={page <= 1} onClick={() => setPage(Math.min(page - 1, pages))}>上一页</button>
          <button className="sg-button" disabled={page >= pages} onClick={() => setPage(page + 1)}>下一页</button>
        </footer>
      </>}
  </div>;
}
