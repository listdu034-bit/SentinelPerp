import { useQuery } from '@tanstack/react-query';
import { Link, useSearchParams } from 'react-router-dom';
import { libraryGet } from '../signal/library';
import { localMinute } from '../signal/data';
import {
  PRE_LIVE_DATA_NOTE,
  coin,
  cycleTypes,
  duration,
  fallTypes,
  number,
  percent,
  riseBucketLabels,
  riseTypeLabels,
  signedPercent,
  topTypeLabels,
  type Cycle,
  type CycleStats,
  type CycleType,
  type FallType,
  type FallTypeBasis,
  type OpenCyclesResponse,
  type RiseType,
  type TopType,
} from '../signal/directionalCycles';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/library.css';
import '../signal/directionalCycles.css';

const limit = 50;
const headers = ['币种', '类型', '下跌形态', '涨幅', '跌幅', '上涨用时', '下跌用时', '见顶时间', 'AI 分析'];
const openHeaders = ['币种', '起涨至今', '距高点', '触发至今', '触发时间'];
const cyclePath = (id: number) => `/library/cycles/${id}`;
const marketPath = (symbol: string) => `/markets/${encodeURIComponent(symbol)}`;
const analysis = (row: Cycle) => row.analysis_status === 'completed' || row.has_legacy ? '有'
  : row.analysis_status === 'failed' ? '失败' : '生成中';
const openDuration = (hours: number | null) =>
  hours == null ? '—' : hours > 0 && hours < 1 ? '<1 小时' : duration(hours);

export function CycleTypeTag({
  type,
  insufficient,
}: {
  type: CycleType | null | undefined;
  insufficient?: boolean;
}) {
  if (!type || !Object.hasOwn(cycleTypes, type)) {
    return <span className="cycle-fall-empty">{insufficient ? PRE_LIVE_DATA_NOTE : '—'}</span>;
  }
  const { label, rule } = cycleTypes[type];
  return <span className="cycle-type-tag" title={rule}>{label}</span>;
}

export function FallTypeTag({
  fallType,
  basis,
  insufficient,
}: {
  fallType: FallType | null | undefined;
  basis?: FallTypeBasis | null;
  insufficient?: boolean;
}) {
  if (!fallType || !Object.hasOwn(fallTypes, fallType)) {
    return (
      <span className="cycle-fall-empty" title={insufficient ? PRE_LIVE_DATA_NOTE : undefined}>
        —
      </span>
    );
  }
  const { label, rule, tone } = fallTypes[fallType];
  const priceOnly = basis === 'price_only';
  const title = priceOnly ? `${rule}（仅价格特征，未评估逼空反抽）` : rule;
  return (
    <span className={`cycle-fall-tag tone-${tone}`} title={title}>
      <span>{label}</span>
      {priceOnly && <span className="cycle-fall-basis">仅价格</span>}
    </span>
  );
}

function StatsHeader({ columns }: { columns: (readonly [full: string, short?: string])[] }) {
  return <thead><tr>{columns.map(([full, short]) =>
    <th key={full} scope="col" title={short ? full : undefined} aria-label={short ? full : undefined}>
      {short ? <><span className="cycle-stat-label-full">{full}</span>
        <span className="cycle-stat-label-short">{short}</span></> : full}
    </th>)}</tr></thead>;
}

function Stats({ data }: { data: CycleStats }) {
  const tiles = [
    ['已完成周期', number(data.total), null],
    ['涨幅中位数', percent(data.median_rise_pct), data.median_hours_up],
    ['跌幅中位数', percent(data.median_fall_pct), data.median_hours_down],
    ['跌回起涨价', percent(data.round_trip_pct), null],
  ] as const;
  return <section className="cycle-stats" aria-labelledby="cycle-stats-heading">
    <h2 id="cycle-stats-heading">全部已完成周期</h2>
    <dl className="cycle-stats-tiles">
      {tiles.map(([label, value, hours]) => <div className="sg-panel" key={label}>
        <dt>{label}</dt>
        <dd><strong>{value}</strong>{hours != null && <span>（用时 {duration(hours)}）</span>}</dd>
      </div>)}
    </dl>
    <div className="cycle-stats-tables">
      <div className="sg-panel lib-table">
        <table>
          <caption>按涨幅</caption>
          <StatsHeader columns={[['涨幅'], ['个数'], ['跌幅中位数', '跌幅'], ['下跌用时', '用时']]} />
          <tbody>{data.by_rise.map(row => <tr key={row.bucket}>
            <th scope="row">{riseBucketLabels[row.bucket]}</th><td>{number(row.count)}</td>
            <td>{percent(row.median_fall_pct)}</td><td>{duration(row.median_hours_down)}</td>
          </tr>)}</tbody>
        </table>
      </div>
      <div className="sg-panel lib-table">
        <table>
          <caption>按类型</caption>
          <StatsHeader columns={[
            ['类型'], ['个数'], ['涨幅中位数', '涨幅'], ['跌幅中位数', '跌幅'],
            ['下跌用时', '用时'], ['跌回起涨价', '跌回'],
          ]} />
          <tbody>{data.by_type.map(row => <tr key={row.type}>
            <th scope="row">{cycleTypes[row.type].label}</th><td>{number(row.count)}</td>
            <td>{percent(row.median_rise_pct)}</td><td>{percent(row.median_fall_pct)}</td>
            <td>{duration(row.median_hours_down)}</td><td>{percent(row.round_trip_pct)}</td>
          </tr>)}</tbody>
        </table>
      </div>
    </div>
    <p className="cycle-tracking">
      <Link to="/library?tab=open">还在跟踪 {number(data.open.total)} 个</Link>
      <span>（其中 {number(data.open.topped_over_72h)} 个见顶超过 3 天还没跌够），未计入上面统计。</span>
      {data.stale > 0 && ` ${number(data.stale)} 个见顶 30 天未回落已放弃。`}
    </p>
  </section>;
}

export default function DirectionalCycles() {
  const [params, setParams] = useSearchParams();
  const rawTab = params.get('tab');
  const tab: 'complete' | 'open' = rawTab === 'open' ? 'open' : 'complete';
  const symbol = params.get('symbol') ?? '';
  const rawType = params.get('type');
  const type = rawType && Object.hasOwn(cycleTypes, rawType) ? rawType as CycleType : '';
  const rawRiseType = params.get('rise_type');
  const riseType = rawRiseType && Object.hasOwn(riseTypeLabels, rawRiseType) ? rawRiseType as RiseType : '';
  const rawTopType = params.get('top_type');
  const topType = rawTopType && Object.hasOwn(topTypeLabels, rawTopType) ? rawTopType as TopType : '';
  const rawFallType = params.get('fall_type');
  const fallType = rawFallType && Object.hasOwn(fallTypes, rawFallType) ? rawFallType as FallType : '';
  const stats = useQuery({
    queryKey: ['library', 'cycles', 'stats'],
    queryFn: ({ signal }) => libraryGet<CycleStats>('/cycles/stats', signal),
    enabled: tab === 'complete',
  });
  const page = Math.max(0, Number(params.get('page')) || 0);
  const query = useQuery({
    queryKey: ['library', 'cycles', 'v2', symbol, type, riseType, topType, fallType, page],
    queryFn: ({ signal }) => libraryGet<{ cycles: Cycle[]; total: number }>('/cycles', signal, {
      symbol: symbol.trim().slice(0, 100),
      ...(type ? { type } : {}),
      ...(riseType ? { rise_type: riseType } : {}),
      ...(topType ? { top_type: topType } : {}),
      ...(fallType ? { fall_type: fallType } : {}),
      offset: page * limit,
      limit,
    }),
    enabled: tab === 'complete',
    refetchInterval: state => tab === 'complete' && state.state.data?.cycles.some(row => analysis(row) === '生成中') ? 15000 : false,
  });
  const openQuery = useQuery({
    queryKey: ['library', 'cycles', 'open', 'v2', symbol],
    queryFn: ({ signal }) => libraryGet<OpenCyclesResponse>('/cycles/open', signal, {
      ...(symbol.trim() ? { symbol: symbol.trim().slice(0, 100) } : {}),
    }),
    enabled: tab === 'open',
    refetchInterval: tab === 'open' ? 30000 : false,
  });
  const rows = query.data?.cycles ?? [];
  const openRows = openQuery.data?.cycles ?? [];
  function changeTab(nextTab: 'complete' | 'open') {
    setParams(current => {
      const next = new URLSearchParams(current);
      if (nextTab === 'open') {
        next.set('tab', nextTab);
        next.delete('type');
        next.delete('rise_type');
        next.delete('top_type');
        next.delete('fall_type');
      } else {
        next.delete('tab');
      }
      next.delete('page');
      return next;
    });
  }
  function changeFilters(name: 'symbol' | 'type' | 'rise_type' | 'top_type' | 'fall_type', value: string) {
    setParams(current => {
      const next = new URLSearchParams(current);
      if (value) next.set(name, value);
      else next.delete(name);
      next.delete('page');
      return next;
    }, { replace: name === 'symbol' });
  }
  function changePage(pageIndex: number) {
    setParams(current => {
      const next = new URLSearchParams(current);
      next.set('page', String(pageIndex));
      return next;
    });
  }
  return <div className="sg lib-page directional-cycles">
    {tab === 'complete' && (stats.data ? <Stats data={stats.data} /> :
      stats.isError && <p role="status">周期统计暂时无法读取。</p>)}
    <div className="cycle-page-search">
      <div className="lib-segment cycle-tabs" role="tablist" aria-label="周期状态">
        <button type="button" role="tab" aria-selected={tab === 'complete'}
          onClick={() => changeTab('complete')}>已完成</button>
        <button type="button" role="tab" aria-selected={tab === 'open'}
          onClick={() => changeTab('open')}>进行中</button>
      </div>
      <input className="sg-button" type="search" aria-label="搜索币种" placeholder="搜索币种"
        value={symbol} maxLength={100}
        onChange={event => changeFilters('symbol', event.target.value)} />
      {tab === 'complete' && <>
        <select className="sg-button" aria-label="周期类型" value={type}
          onChange={event => changeFilters('type', event.target.value)}>
          <option value="">全部</option>
          {Object.entries(cycleTypes).map(([key, item]) =>
            <option key={key} value={key}>{item.label}</option>)}
        </select>
        <select className="sg-button" aria-label="涨法" value={riseType}
          onChange={event => changeFilters('rise_type', event.target.value)}>
          <option value="">全部涨法</option>
          {Object.entries(riseTypeLabels).map(([key, label]) =>
            <option key={key} value={key}>{label}</option>)}
        </select>
        <select className="sg-button" aria-label="见顶" value={topType}
          onChange={event => changeFilters('top_type', event.target.value)}>
          <option value="">全部见顶</option>
          {Object.entries(topTypeLabels).map(([key, label]) =>
            <option key={key} value={key}>{label}</option>)}
        </select>
        <select className="sg-button" aria-label="下跌形态" value={fallType}
          onChange={event => changeFilters('fall_type', event.target.value)}>
          <option value="">全部下跌</option>
          {Object.entries(fallTypes).map(([key, item]) =>
            <option key={key} value={key}>{item.label}</option>)}
        </select>
        <p className="cycle-tracking">类型只做描述：回测中按类型做空没有优势，不能用来判断方向。</p>
      </>}
      {tab === 'open' && (
        <p className="cycle-tracking">
          正在跟踪 {number(openQuery.data?.total ?? 0)} 个上涨周期（每 30 秒自动刷新；点击币种进入合约详情）。
        </p>
      )}
    </div>
    {tab === 'complete' && <>
      {query.isPending && <p role="status">读取周期…</p>}
      {query.isError && <p role="alert">周期暂时无法读取。</p>}
      {query.isSuccess && !rows.length && (
        <p>
          {stats.data?.total === 0 && !symbol && !type && !riseType && !topType && !fallType
            ? '数据积累中，暂无已完成周期。'
            : '没有符合条件的周期。'}
        </p>
      )}
      {!!rows.length && <>
        <div className="sg-panel lib-table cycle-table-wrap">
          <table aria-label="已完成周期">
            <thead><tr>{headers.map(label => <th key={label}>{label}</th>)}</tr></thead>
            <tbody>{rows.map(row => <tr key={row.id}>
              <th scope="row"><Link to={cyclePath(row.id)}>{coin(row.symbol)}</Link></th>
              <td><CycleTypeTag type={row.type} insufficient={row.type_insufficient} /></td>
              <td><FallTypeTag fallType={row.fall_type} basis={row.fall_type_basis} insufficient={row.type_insufficient} /></td>
              <td className="cycle-gain">{percent(row.rise_pct)}</td>
              <td className="cycle-loss">{percent(row.fall_pct)}</td>
              <td>{duration(row.hours_up)}</td><td>{duration(row.hours_down)}</td>
              <td>{localMinute(row.top_at)}</td><td>{analysis(row)}</td>
            </tr>)}</tbody>
          </table>
        </div>
        <div className="cycle-cards">{rows.map(row =>
          <Link className="sg-panel cycle-card" key={row.id} to={cyclePath(row.id)}>
            <span><strong>{coin(row.symbol)}</strong><CycleTypeTag type={row.type} insufficient={row.type_insufficient} /><span className="cycle-gain">涨 {percent(row.rise_pct)}</span>
              <span className="cycle-loss">跌 {percent(row.fall_pct)}</span><span>AI {analysis(row)}</span></span>
            <span><time dateTime={row.top_at}>{localMinute(row.top_at)}</time>
              <span>{duration(row.hours_up)} ↑ · {duration(row.hours_down)} ↓</span>
              {(row.fall_type || row.type_insufficient) && (
                <FallTypeTag fallType={row.fall_type} basis={row.fall_type_basis} insufficient={row.type_insufficient} />
              )}</span>
          </Link>
        )}</div>
      </>}
      {!!query.data && (page > 0 || query.data.total > limit) &&
        <nav className="cycle-pagination" aria-label="周期分页">
          <button className="sg-button" disabled={!page} onClick={() => changePage(page - 1)}>上一页</button>
          <span>{page + 1} / {Math.max(1, Math.ceil(query.data.total / limit))}</span>
          <button className="sg-button" disabled={(page + 1) * limit >= query.data.total} onClick={() => changePage(page + 1)}>下一页</button>
        </nav>}
    </>}
    {tab === 'open' && <>
      {openQuery.isPending && <p role="status">读取进行中周期…</p>}
      {openQuery.isError && <p role="alert">进行中周期暂时无法读取。</p>}
      {openQuery.isSuccess && !openRows.length && <p>当前没有进行中的上涨周期。</p>}
      {!!openRows.length && <>
        <div className="sg-panel lib-table cycle-table-wrap">
          <table aria-label="进行中周期">
            <thead><tr>{openHeaders.map(label => <th key={label}>{label}</th>)}</tr></thead>
            <tbody>{openRows.map(row => <tr key={row.id}>
              <th scope="row">
                <Link to={marketPath(row.symbol)}>{coin(row.symbol)}</Link>
                {row.padding_until && <span className="cycle-padding-badge">等待补足 7 天</span>}
              </th>
              <td className={row.rise_now_pct != null && row.rise_now_pct < 0 ? 'cycle-loss' : 'cycle-gain'}>
                {signedPercent(row.rise_now_pct)}
              </td>
              <td className={row.drawdown_from_high_pct != null && row.drawdown_from_high_pct < 0 ? 'cycle-loss' : ''}>
                {signedPercent(row.drawdown_from_high_pct)}
              </td>
              <td>{openDuration(row.hours_since_trigger)}</td>
              <td><time dateTime={row.trigger_at}>{localMinute(row.trigger_at)}</time></td>
            </tr>)}</tbody>
          </table>
        </div>
        <div className="cycle-cards">{openRows.map(row =>
          <Link className="sg-panel cycle-card cycle-open-card" key={row.id} to={marketPath(row.symbol)}>
            <span>
              <strong>{coin(row.symbol)}</strong>
              {row.padding_until && <span className="cycle-padding-badge">等待补足 7 天</span>}
              <span className={row.rise_now_pct != null && row.rise_now_pct < 0 ? 'cycle-loss' : 'cycle-gain'}>
                涨 {signedPercent(row.rise_now_pct)}
              </span>
              <span className={row.drawdown_from_high_pct != null && row.drawdown_from_high_pct < 0 ? 'cycle-loss' : ''}>
                距高 {signedPercent(row.drawdown_from_high_pct)}
              </span>
              <span>{openDuration(row.hours_since_trigger)}</span>
            </span>
            <span>
              <time dateTime={row.trigger_at}>{localMinute(row.trigger_at)}</time>
            </span>
          </Link>
        )}</div>
      </>}
    </>}
  </div>;
}
