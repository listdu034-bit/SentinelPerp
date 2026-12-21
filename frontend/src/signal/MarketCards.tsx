import { useState } from 'react';
import { focusWindows, metrics, type FocusWindow } from '../screener';
import { errorMessage } from '../api';
import { Windows } from './Controls';
import { useRollingPoint } from './data';
import { fundingMetric } from './Inspector';
import { Value } from './Value';
import { clockMinute, MarketCell, StateTag } from './marketCells';
import { sourceState, type MinuteRow } from './marketData';

const matrixRows = [
  ['price','价格'],['oi','持仓'],['bid','买盘深度'],['ask','卖盘深度'],
  ['volume','成交额'],['delta','净流入'],['longLiq','多头清算'],['shortLiq','空头清算'],
] as const;
export const rollingFootnote = 'n/W：窗口内有效分钟不足，不给窗口和。缺失：T−W 那一分钟没有行。深度为 ±10bps 价格带。';
export function RollingCard({symbol,time,phone}:{symbol:string;time?:string;phone:boolean}) {
  const query = useRollingPoint(symbol,time), point=query.data?.[0];
  const [window,setWindow] = useState<FocusWindow>('1h');
  const value = (id:string,w:FocusWindow) => <Value row={point!} metric={metrics(w).find(m=>m.id===id)!} compact/>;
  return <section className="sg-panel mk-card mk-rolling" aria-label="滚动窗口">
    <header className="mk-card-heading"><h2>滚动窗口</h2><span className="sg-number">T {time?clockMinute(time):'—'}</span></header>
    {!time ? <p className="mk-empty">暂无 final 分钟</p> : query.isPending ? <p role="status">加载滚动窗口…</p> :
      query.isError ? <div role="alert"><p>{errorMessage(query.error)}</p><button className="sg-button" onClick={()=>void query.refetch()}>重试</button></div> :
      !point ? <p className="mk-empty">该分钟没有滚动结果</p> : <>
        {phone ? <><Windows label="滚动窗口选择" value={window} onChange={setWindow}/><dl className="mk-window-list">{matrixRows.map(([id,label])=><div key={id}><dt>{label}</dt><dd>{value(id,window)}</dd></div>)}</dl></> :
          <table className="mk-matrix"><thead><tr><th scope="col">指标</th>{focusWindows.map(w=><th scope="col" key={w}>{w}</th>)}</tr></thead><tbody>{matrixRows.map(([id,label])=><tr key={id}><th scope="row">{label}</th>{focusWindows.map(w=><td key={w}>{value(id,w)}</td>)}</tr>)}</tbody></table>}
        <div className="mk-tiles"><div><span>持仓加速 · 24h</span><Value row={point} metric={metrics('24h').find(m=>m.id==='acceleration')!}/></div><div><span>资金费率 7d 分位</span><Value row={point} metric={fundingMetric}/></div></div>
      </>}
    <p className="mk-footnote">{rollingFootnote}</p>
  </section>;
}
export function CurrentMinute({row,unit='张'}:{row?:MinuteRow;unit?:'张'|'币'}) {
  return <section className="sg-panel mk-card" aria-label="当前分钟"><header className="mk-card-heading"><h2>当前分钟</h2>{row && <span className="sg-number">{clockMinute(row.time)} · {row.is_final?'final':'未 final'} · 质量 <MarketCell row={row} field="quality"/></span>}</header>
    {!row ? <p className="mk-empty">暂无分钟结果</p> : <dl className="mk-current">
      <div><dt>成交</dt><dd><StateTag state={sourceState(row,'trade_status')} label="成交"/><span><MarketCell row={row} field="volume_usd" showStatus={false}/> · <MarketCell row={row} field="delta_usd" showStatus={false}/></span></dd></div>
      <div><dt>盘口</dt><dd><StateTag state={sourceState(row,'book_status')} label="盘口"/><span>OBI <MarketCell row={row} field="obi_10bps" showStatus={false}/> · 点差 <MarketCell row={row} field="spread_bps" showStatus={false}/></span></dd></div>
      <div><dt>持仓</dt><dd><StateTag state={sourceState(row,'oi_status')} label="持仓"/><span><MarketCell row={row} field="oi" showStatus={false}/>{sourceState(row,'oi_status')==='VALID'?` ${unit}`:''}</span></dd></div>
      <div><dt>资金费率</dt><dd><StateTag state={sourceState(row,'funding_status')} label="资金费率"/><MarketCell row={row} field="funding_rate" showStatus={false}/></dd></div>
      <div><dt>基差 mark/index</dt><dd><StateTag state={sourceState(row,'basis_status')} label="基差"/><span><MarketCell row={row} field="basis_mark_index_bps" showStatus={false}/>{sourceState(row,'basis_status')==='VALID'?' bps':''}</span></dd></div>
      <div><dt>清算</dt><dd><StateTag state={sourceState(row,'liq_status')} label="清算"/>{sourceState(row,'liq_status')==='NONE_OBSERVED'?<span className="sg-muted">公开频道未见</span>:<MarketCell row={row} field="liquidations" showStatus={false}/>}</dd></div>
    </dl>}
  </section>;
}
