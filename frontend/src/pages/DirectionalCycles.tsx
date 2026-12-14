import { useQuery } from '@tanstack/react-query';
import { Link, useSearchParams } from 'react-router-dom';
import { libraryGet } from '../signal/library';
import { localMinute } from '../signal/data';
import { coin, duration, percent, type Cycle } from '../signal/directionalCycles';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/library.css';
import '../signal/directionalCycles.css';

const limit = 50;
const headers = ['币种', '涨幅', '跌幅', '上涨用时', '下跌用时', '见顶时间', 'AI 分析'];
const cyclePath = (id: number) => `/library/cycles/${id}`;
const analysis = (row: Cycle) => row.analysis_status === 'completed' || row.has_legacy ? '有'
  : row.analysis_status === 'failed' ? '失败' : '生成中';

export default function DirectionalCycles() {
  const [params, setParams] = useSearchParams();
  const symbol = params.get('symbol') ?? '';
  const page = Math.max(0, Number(params.get('page')) || 0);
  const query = useQuery({
    queryKey: ['library', 'cycles', symbol, page],
    queryFn: ({ signal }) => libraryGet<{ cycles: Cycle[]; total: number }>('/cycles', signal, {
      symbol: symbol.trim().slice(0, 100), offset: page * limit, limit,
    }),
    refetchInterval: state => state.state.data?.cycles.some(row => analysis(row) === '生成中') ? 15000 : false,
  });
  const rows = query.data?.cycles ?? [];
  function changePage(next: number) {
    setParams(symbol ? { symbol, page: String(next) } : { page: String(next) });
  }
  return <main className="sg lib-page directional-cycles">
    <header className="cycle-page-heading">
      <h1>特征库</h1>
      <input className="sg-button" type="search" aria-label="搜索币种" placeholder="搜索币种"
        value={symbol} maxLength={100}
        onChange={event => setParams(event.target.value ? { symbol: event.target.value } : {}, { replace: true })} />
    </header>
    {query.isPending && <p role="status">读取周期…</p>}
    {query.isError && <p role="alert">周期暂时无法读取。</p>}
    {query.isSuccess && !rows.length && <p>没有符合条件的周期。</p>}
    {!!rows.length && <>
      <div className="sg-panel lib-table cycle-table-wrap">
        <table aria-label="已完成周期">
          <thead><tr>{headers.map(label => <th key={label}>{label}</th>)}</tr></thead>
          <tbody>{rows.map(row => <tr key={row.id}>
            <th scope="row"><Link to={cyclePath(row.id)}>{coin(row.symbol)}</Link></th>
            <td className="cycle-gain">{percent(row.rise_pct)}</td>
            <td className="cycle-loss">{percent(row.fall_pct)}</td>
            <td>{duration(row.hours_up)}</td><td>{duration(row.hours_down)}</td>
            <td>{localMinute(row.top_at)}</td><td>{analysis(row)}</td>
          </tr>)}</tbody>
        </table>
      </div>
      <div className="cycle-cards">{rows.map(row =>
        <Link className="sg-panel cycle-card" key={row.id} to={cyclePath(row.id)}>
          <span><strong>{coin(row.symbol)}</strong><span className="cycle-gain">涨 {percent(row.rise_pct)}</span>
            <span className="cycle-loss">跌 {percent(row.fall_pct)}</span><span>AI {analysis(row)}</span></span>
          <span><time dateTime={row.top_at}>{localMinute(row.top_at)}</time>
            <span>{duration(row.hours_up)} ↑ · {duration(row.hours_down)} ↓</span></span>
        </Link>
      )}</div>
    </>}
    {!!query.data && (page > 0 || query.data.total > limit) &&
      <nav className="cycle-pagination" aria-label="周期分页">
        <button className="sg-button" disabled={!page} onClick={() => changePage(page - 1)}>上一页</button>
        <span>{page + 1} / {Math.max(1, Math.ceil(query.data.total / limit))}</span>
        <button className="sg-button" disabled={(page + 1) * limit >= query.data.total} onClick={() => changePage(page + 1)}>下一页</button>
      </nav>}
  </main>;
}
