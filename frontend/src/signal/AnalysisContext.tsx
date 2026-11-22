import { Link } from 'react-router-dom';
import { analysisURL, reason, sourceNames, usd, utcMinute, type AnalysisSnapshot, type ExplanationRow } from '../analysis';

export function Line({ values, label, tone }: { values: (number | null)[]; label: string; tone: string }) {
  const valid = values.filter((v): v is number => v !== null), lo = Math.min(...valid), hi = Math.max(...valid), range = hi - lo || 1;
  const segments: string[][] = []; let segment: string[] = [];
  values.forEach((v, i) => {
    if (v === null) { if (segment.length) segments.push(segment); segment = []; }
    else segment.push(`${2 + i * 256 / Math.max(values.length - 1, 1)},${40 - (v - lo) / range * 34}`);
  });
  if (segment.length) segments.push(segment);
  return <svg role="img" aria-label={label} viewBox="0 0 260 44" className={`an-spark an-line-${tone}`}>
    {segments.map((points, i) => points.length === 1 ? <circle key={i} cx={points[0].split(',')[0]} cy={points[0].split(',')[1]} r="2"/> : <polyline key={i} data-segment points={points.join(' ')} fill="none" strokeWidth="2" strokeLinejoin="round"/>)}
  </svg>;
}
export function AnalysisContext({ snapshot }: { snapshot: AnalysisSnapshot }) {
  const { series, quality } = snapshot, last = series.at(-1);
  const maximum = Math.max(1, ...series.map(p => Math.abs(p.delta_usd ?? 0))), step = 256 / Math.max(series.length, 1);
  return <>
    <section className="sg-panel an-context" aria-label="24 小时走势"><div className="an-context-title"><h2>24 小时走势</h2><small>每小时末值 · 只含最终分钟</small></div>
      <div className="an-chart-row"><div><small>价格</small><b className="sg-number">{last?.price_close == null ? '—' : last.price_close.toPrecision(6)}</b></div><Line label="价格走势" values={series.map(p => p.price_close)} tone="price"/></div>
      <div className="an-chart-row"><div><small>持仓 USD</small><b className="sg-number">{last?.oi_usd == null ? '—' : usd(last.oi_usd)}</b></div><Line label="持仓走势" values={series.map(p => p.oi_usd)} tone="oi"/></div>
      <div className="an-chart-row"><div><small>净主动额 / 时</small><b className="sg-number">{last?.delta_usd == null ? '—' : usd(last.delta_usd)}</b></div><svg className="an-spark" viewBox="0 0 260 44" role="img" aria-label="每小时净主动额"><line x1="0" x2="260" y1="22" y2="22" className="an-zero-line"/>{series.map((p, i) => p.delta_usd === null ? null : <rect key={p.hour} x={2 + i * step} y={p.delta_usd > 0 ? 22 - p.delta_usd / maximum * 19 : 22} width={Math.max(1, step - 2)} height={Math.max(1, Math.abs(p.delta_usd) / maximum * 19)} rx="1.5" className={p.delta_usd > 0 ? 'an-bar-up' : p.delta_usd < 0 ? 'an-bar-down' : 'an-bar-zero'}/>)}</svg></div>
    </section>
    <section className="sg-panel an-quality" aria-label="窗口数据质量"><h2>窗口数据质量</h2><div className="an-quality-row"><span>最终分钟</span><b className="sg-number">{quality.final_rows} / {quality.expected_rows}</b></div>
      {Object.entries(quality.sources).map(([source, count]) => <div key={source} className="an-quality-row"><span>{sourceNames[source] ?? source}</span><span className={`sg-number ${count.non_valid ? 'an-reason' : ''}`}>{count.valid} 有效{(count.not_collected??count.statuses.NOT_COLLECTED??0)>0&&<span className="sg-muted"> · {count.not_collected??count.statuses.NOT_COLLECTED} 未采集</span>}{count.non_valid ? ` · ${count.non_valid} 非有效` : ''}</span></div>)}
      {quality.non_valid_minutes.length > 0 && <ul className="an-gap-minutes">{quality.non_valid_minutes.map((m, i) => <li key={i}>{sourceNames[m.source] ?? m.source} · {utcMinute(m.time)} UTC · {reason(m.status)}</li>)}</ul>}
      <p className="sg-muted">输入非有效时规则给“数据不足”，不按 0 计算。</p>
    </section>
  </>;
}
export function RecentAnalyses({ rows }: { rows: ExplanationRow[] }) {
  return <section className="sg-panel an-recent" aria-label="最近分析"><h2>最近分析</h2>{rows.length ? rows.map(row => <Link key={row.id} to={analysisURL(row.symbol, row.time)}><b className="sg-number">{row.symbol.replace('-USDT-SWAP', '')}</b><span className="sg-number">{utcMinute(row.time)}</span><span>{row.triggered_count} 触发{row.insufficient_count > 0 && ` · ${row.insufficient_count} 数据不足`}</span></Link>) : <p className="sg-muted">暂无分析存档</p>}</section>;
}
