import { compact } from '../format';
import { metrics, minutes, summary, validValue, type CrossSectionRow, type FocusWindow } from '../screener';
import { medianLabel, priceDistribution } from './data';

const money = (value?: number) => value === undefined ? '—' : value === 0 ? '$0' : `$${compact(value)}`;
export function Distribution({ rows, window }: { rows: CrossSectionRow[]; window: FocusWindow }) {
  const data = priceDistribution(rows, window), max = Math.max(1, ...data.bins.map(b => b.count));
  return <div className="sg-distribution">
    <div className="sg-histogram" role="img" aria-label={`${data.count}个有效价格变化，${medianLabel(data.median)}，范围≤−6%至≥+6%`}>
      {data.bins.map((bin, i) => <span key={i} className={Math.abs(bin.center) <= .125 ? 'sg-bin-neutral' : bin.center > 0 ? 'sg-bin-up' : 'sg-bin-down'} style={{ height: `${bin.count / max * 100}%` }} />)}
      {data.medianPosition !== undefined && <i className="sg-median-marker" style={{ left: `${data.medianPosition * 100}%` }} />}
    </div>
    <div className="sg-hist-axis sg-number"><span>≤−6%</span><span>0</span><span>≥+6%</span></div>
  </div>;
}
function Split({ first, second, kind = 'breadth' }: { first: number; second: number; kind?: 'breadth' | 'liquidation' }) {
  return <div className={`sg-split sg-split-${kind}`} aria-hidden="true"><span style={{ flexGrow: first, flexBasis: 0 }} /><span style={{ flexGrow: second, flexBasis: 0 }} /></div>;
}
export function Pulse({ rows, window, phone }: { rows: CrossSectionRow[]; window: FocusWindow; phone: boolean }) {
  const stats = summary(rows, window), short = minutes[window] <= 360;
  const volumeMetric = metrics(window).find(m => m.id === 'delta');
  const delta = volumeMetric ? rows.flatMap(row => { const value = validValue(row, volumeMetric); return value === undefined ? [] : [value]; }) : [];
  const deltaSum = delta.length ? delta.reduce((a, b) => a + b, 0) : undefined;
  const distribution = priceDistribution(rows, window);
  const incomplete = rows.filter(row => row[`trade_status_${window}`] === 'INCOMPLETE').length;
  const totalLiq = (stats.longLiq.value ?? 0) + (stats.shortLiq.value ?? 0);
  const breadthPercent = stats.priceCount ? stats.up / stats.priceCount * 100 : undefined;
  if (phone) return <section className="sg-pulse-phone sg-panel" aria-label="市场脉搏">
    <div className="sg-phone-breadth"><span>广度 · {window} <b className="sg-number sg-up">{stats.up}</b> / <b className="sg-number sg-down">{stats.down}</b></span><span className="sg-number">{medianLabel(stats.median)}</span></div>
    <Distribution rows={rows} window={window} /><Split first={stats.up} second={stats.down} />
    <div className="sg-pulse-note">有效 {stats.priceCount}/{rows.length} · 上涨 {breadthPercent === undefined ? '—' : `${breadthPercent.toFixed(1)}%`}</div>
    <div className="sg-phone-totals">成交 <b className="sg-number">{short ? money(stats.volume.value) : '—'}</b> · 清算 多 <b className="sg-number">{short ? money(stats.longLiq.value) : '—'}</b> / 空 <b className="sg-number">{short ? money(stats.shortLiq.value) : '—'}</b></div>
    {!short && <p className="sg-pulse-note">24h/72h 窗口和需第二步小时汇总</p>}
  </section>;
  return <section className="sg-pulse" aria-label="市场脉搏">
    <div><header>广度 · {window}</header><div className="sg-pulse-figure sg-number"><span className="sg-up">{stats.up}</span><span className="sg-muted"> / </span><span className="sg-down">{stats.down}</span></div><Split first={stats.up} second={stats.down} /><p className="sg-pulse-note">上涨 {breadthPercent === undefined ? '—' : `${breadthPercent.toFixed(1)}%`} · 有效 {stats.priceCount}/{rows.length}</p></div>
    <div><header>价格变化分布 · {window}<span className="sg-number">{medianLabel(distribution.median)}</span></header><Distribution rows={rows} window={window} /></div>
    <div><header>成交额 · {window}</header><div className="sg-pulse-figure sg-number">{short ? money(stats.volume.value) : '—'}</div><div className="sg-pulse-delta">净流入 <span className={`sg-number ${deltaSum && deltaSum > 0 ? 'sg-up' : deltaSum && deltaSum < 0 ? 'sg-down' : ''}`}>{short && deltaSum !== undefined ? volumeMetric!.format(deltaSum) : '—'}</span></div><p className="sg-pulse-note">{short ? `有效 ${stats.volume.count}/${rows.length} · ${incomplete} 个窗口不全` : '24h/72h 窗口和需第二步小时汇总'}</p></div>
    <div><header>清算 · {window}</header><div className="sg-liquidation-figure sg-number">多 <span className="sg-down">{short ? money(stats.longLiq.value) : '—'}</span> · 空 <span className="sg-up">{short ? money(stats.shortLiq.value) : '—'}</span></div><Split first={short ? stats.longLiq.value ?? 0 : 0} second={short ? stats.shortLiq.value ?? 0 : 0} kind="liquidation" /><p className="sg-pulse-note">{short ? `多头清算占 ${totalLiq ? ((stats.longLiq.value ?? 0) / totalLiq * 100).toFixed(1) + '%' : '—'} · 有效 ${stats.longLiq.count}/${rows.length}` : '24h/72h 窗口和需第二步小时汇总'}</p></div>
  </section>;
}
