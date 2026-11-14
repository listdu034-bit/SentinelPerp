import { Link } from 'react-router-dom';
import { errorMessage } from '../api';
import { focusWindows, metrics, minutes, validValue, type CrossSectionRow, type FocusWindow, type Metric } from '../screener';
import { useRollingPoint } from './data';
import { SymbolLink, Unavailable, Value } from './Value';

export const fundingMetric: Metric = { id: 'funding', title: '资金费率 7d 分位', key: 'funding_percentile_7d', status: 'funding_percentile_7d_status', window: '24h', format: value => value.toFixed(1) };
export function Inspector({ selected, time, window }: { selected: CrossSectionRow; time: string; window: FocusWindow }) {
  const query = useRollingPoint(selected.symbol, time), point = query.data?.[0];
  const price = metrics(window)[0];
  const matrix = [['price', '价格 %'], ['oi', 'OI %'], ['bid', '买深度 %'], ['ask', '卖深度 %'], ['volume', '成交额'], ['delta', '净流入']];
  return <section className="sg-inspector" aria-label="合约透视">
    <header className="sg-inspector-header"><span>合约透视</span><SymbolLink row={selected} /></header>
    <div className="sg-inspector-headline"><span>价格 · {window}</span><div><Value row={selected} metric={price} /></div></div>
    {query.isPending ? <div className="sg-matrix-skeleton" role="status" aria-label="加载合约透视">{Array.from({ length: 42 }, (_, i) => <i key={i} />)}</div> : query.isError ? <div className="sg-inline-error" role="alert"><p>{errorMessage(query.error)}</p><button className="sg-button" onClick={() => void query.refetch()}>重试</button></div> : point ? <>
      <div className="sg-matrix-scroll"><table className="sg-matrix" role="table"><thead role="rowgroup"><tr role="row"><th role="columnheader">指标</th>{focusWindows.map(w => <th role="columnheader" key={w} className={w === window ? 'sg-current' : ''}>{w}</th>)}</tr></thead><tbody role="rowgroup">
        {matrix.map(([id, label]) => {
          const values = focusWindows.flatMap(w => { const metric = metrics(w).find(m => m.id === id); const value = metric && validValue(point, metric); return value === undefined ? [] : [Math.abs(value)]; }).sort((a, b) => a - b);
          const scale = values[Math.max(0, Math.ceil(values.length * .95) - 1)] ?? 0;
          return <tr role="row" key={id}><th role="rowheader" scope="row">{label}</th>{focusWindows.map(w => {
            const metric = metrics(w).find(m => m.id === id);
            return <td role="cell" key={w}>{!metric || (['volume', 'delta'].includes(id) && minutes[w] > 360) ? <Unavailable /> : <Value row={point} metric={metric} heat={!!metric.signed} scale={scale} />}</td>;
          })}</tr>;
        })}
      </tbody></table></div>
      <div className="sg-inspector-extra">
        {[['longLiq', '多头清算'], ['shortLiq', '空头清算']].map(([id, label]) => {
          const metric = metrics(window).find(metric => metric.id === id);
          return <div key={id}><span>{label} · {window}</span>{metric ? <Value row={point} metric={metric} /> : <Unavailable />}</div>;
        })}
        <div><span>OI 加速度 · 24h</span><Value row={point} metric={metrics('24h').find(m => m.id === 'acceleration')!} /></div><div><span>资金费率 7d 分位</span><Value row={point} metric={fundingMetric} /></div></div>
    </> : <p className="sg-muted">该分钟没有特征数据</p>}
    <p className="sg-inspector-note">24h / 72h 成交与清算窗口和需第二步小时汇总，以 — 表示，不代表 0。</p>
    <Link className="sg-button sg-open-market" to={`/markets/${encodeURIComponent(selected.symbol)}`}>打开合约详情 →</Link>
  </section>;
}
