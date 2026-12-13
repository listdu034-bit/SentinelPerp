import { useState, type ReactNode } from 'react';
import type { SystemStatusResponse } from '../types';
import { bytes, clockTime, shortTime } from '../format';
import { useCollectionModes } from './CollectionModes';
import { booksHeartbeatLevel, healthCell, missingRows, pipelineNumber as n, pipelineSources, referenceBaseNames, sourceNonValid, statusPresentation, statusOrder, storageRowCount, type CollectorLoop, type PipelineStatus, type SourceKey } from './pipeline';

export const localClock=(value?:string|null)=>value?shortTime(value).slice(6):'—';
const utcClock=(value:string)=>new Date(value).toISOString().slice(11,16);
export function StatusPanel({title,meta,children,className=''}:{title:string;meta?:ReactNode;children:ReactNode;className?:string}){
  return <section className={'sg-panel st-panel '+className} aria-label={title}><div className="st-panel-heading"><h2>{title}</h2><span>{meta}</span></div>{children}</section>;
}
function distributionMark(status:string,source:SourceKey,count:number,bases:string){
  const presentation=statusPresentation(status,source);
  const reference=status==='NOT_COLLECTED';
  const unit='unit' in presentation?presentation.unit:'';
  const suffix=[unit,reference?bases:''].filter(Boolean).join(' · ');
  const title=`${presentation.label} ${n(count)}${suffix?` ${suffix}`:''}`;
  return {status,presentation,title,suffix,reference};
}
export function SourcePanel({data,phone}:{data:PipelineStatus;phone:boolean}){
  const [expanded,setExpanded]=useState(false);
  const bases=referenceBaseNames(useCollectionModes().data?.reference_symbols);
  const sources=phone&&!expanded?pipelineSources.slice(0,4):pipelineSources;
  const window=data.window;
  return <StatusPanel title="来源状态" className="st-sources" meta={phone?'最近 60 分钟':`最近 60 个最终分钟 · ${localClock(window?.start)}–${localClock(window?.end)} 本地`}>
    {!data.sources||!data.minutes?<p className="st-unavailable">60 分钟来源统计暂不可用</p>:<>
      <div className="st-source-head"><span>来源</span><span>状态分布（60 × {n(data.expected_symbols)} 行）</span><span>非有效</span><span>每分钟 · {window?`${utcClock(window.start)}–${utcClock(window.end)} UTC`:'—'}</span></div>
      {sources.map(source=>{
        const distribution=data.sources![source.key],nonValid=sourceNonValid(source.key,distribution);
        const entries=Object.entries(distribution??{}).sort(([a],[b])=>(statusOrder.includes(a)?statusOrder.indexOf(a):99)-(statusOrder.includes(b)?statusOrder.indexOf(b):99)||a.localeCompare(b)),total=entries.reduce((sum,[,count])=>sum+count,0);
        return <div className="st-source-row" key={source.key} data-source={source.key}>
          <div className="st-source-name"><span>{source.name}</span><small title={source.column}>{source.column}</small></div>
          <div className="st-distribution"><div className="st-stack" aria-hidden="true">{entries.map(([status,count])=>{const mark=distributionMark(status,source.key,count,bases);return <span key={status} className={'st-status-'+mark.presentation.className} style={{width:`${total?count/total*100:0}%`}} title={mark.title}/>;})}</div><div className="st-tags">{entries.length?entries.map(([status,count])=>{const mark=distributionMark(status,source.key,count,bases);return <span key={status} className={'st-tag'+(mark.reference?' st-tag-reference':'')} title={mark.title}><i aria-hidden="true" className={'st-status-'+mark.presentation.className}/>{mark.presentation.label}<b>{n(count)}</b>{mark.suffix&&<small className="st-muted">{mark.suffix}</small>}</span>;}):<span className="st-muted">{distribution?'暂无行':'—'}</span>}</div></div>
          <div className={'st-source-count '+(nonValid!==null&&nonValid>0?'st-warn':'')}><span>非有效 </span>{n(nonValid)}</div>
          <div className="st-strip" role="img" aria-label={`${source.name} 每分钟非有效行`} title={window?`${localClock(window.start)}–${localClock(window.end)} 本地 · ${utcClock(window.start)}–${utcClock(window.end)} UTC`:undefined}>{data.minutes!.map(minute=>{
            const value=minute.non_valid[source.key],level=healthCell(value,data.expected_symbols);
            const title=`${shortTime(minute.time)} 本地 · 非有效 ${n(value)} · 行数 ${n(minute.rows)}`;
            return <span key={minute.time} className={'st-cell-'+level} title={title} aria-label={title}/>;
          })}</div>
        </div>;
      })}
      {phone&&<button className="sg-button st-expand" aria-expanded={expanded} onClick={()=>setExpanded(value=>!value)}>{expanded?'收起其余来源':`展开其余 ${pipelineSources.length-4} 个来源`}</button>}
    </>}
  </StatusPanel>;
}
export function HeatmapPanel({data,phone,numbers}:{data:PipelineStatus;phone:boolean;numbers:boolean}){
  const rows:[string,SourceKey|'missing'|'provisional'][]=[['缺行','missing'],['待定','provisional'],...pipelineSources.filter(source=>source.key!=='liq').map(source=>[source.name,source.key] as [string,SourceKey])];
  return <StatusPanel title={phone?'24 小时':'24 小时 · 每小时非有效行'} className="st-hours" meta={phone?'每小时非有效行':`每格 = 1 小时 × ${n(data.expected_symbols)} 合约 · 数字为行数`}>
    {data.hours===null?<p className="st-unavailable">24 小时统计暂不可用（统计超时）</p>:<><div className="st-heat-scroll"><div className="st-heat" role="table" aria-label="24 小时每小时非有效行"><div className="st-heat-row st-hour-head" role="row"><span/>{data.hours.map((hour,index)=><span key={hour.hour} title={shortTime(hour.hour)}>{!phone||index%6===0?localClock(hour.hour).slice(0,2):''}</span>)}</div>
      {rows.map(([label,key])=><div className="st-heat-row" role="row" key={key}><span role="rowheader">{label}</span>{data.hours!.map(hour=>{
        const value=key==='missing'?missingRows(hour.expected_rows,hour.rows):key==='provisional'?hour.provisional:hour.non_valid?.[key]??null;
        const level=healthCell(value,hour.expected_rows,.01,key==='provisional');
        const title=`${shortTime(hour.hour)} 本地 · ${label} ${n(value)}`;
        return <span role="cell" key={hour.hour} className={'st-heat-cell st-cell-'+level} title={title} aria-label={title}>{value===null?'—':numbers&&value>0?n(value):''}</span>;
      })}</div>)}
    </div></div><div className="st-heat-legend"><span><i className="st-cell-clean"/>全部有效</span><span><i className="st-cell-warn"/>非有效 &lt; 1%</span><span><i className="st-cell-bad"/>非有效 ≥ 1%</span><span><i className="st-cell-provisional"/>待定（未定稿）</span></div></>}
  </StatusPanel>;
}
export function CollectorPanel({data,phone}:{data:PipelineStatus;phone:boolean}){
  const c=data.collector;
  const books=c?.book_process;
  const separate=books?.mode==='separate';
  const booksHeartbeat=booksHeartbeatLevel(books);
  const booksDown=booksHeartbeat==='bad';
  const booksLate=booksHeartbeat==='warn';
  const streamNames=[['成交','trade'],['盘口','orderbook'],['持仓','open_interest'],['清算','liquidation'],['资金费率','funding'],['K 线','candle']];
  const duration=(value:number|null|undefined,digits=1)=>value==null?'—':n(value,digits)+'s';
  const kv=(label:string,value:ReactNode,note='',className='')=><div className="st-kv" key={label}><dt>{label}</dt><dd className={className}>{value}{note&&<small>{note}</small>}</dd></div>;
  const group=(title:string,items:ReactNode)=><section className="st-collector-group" key={title}><h3>{title}</h3><dl>{items}</dl></section>;
  const loopRows=(loop?:CollectorLoop|null)=><>
    {kv('CPU',loop?.process_cpu_percent==null?'—':n(loop.process_cpu_percent)+'%')}
    {kv('循环延迟 p95 / 最大',`${loop?.lag_p95_seconds==null?'—':n(loop.lag_p95_seconds*1000)} / ${loop?.lag_max_seconds==null?'—':n(loop.lag_max_seconds*1000)} ms`)}
  </>;
  const body=!c?<p className="st-bad">采集器无心跳</p>:<>
    <div className="st-collector-groups">
      {group('各数据流最近一条消息',streamNames.map(([name,key])=>{
        const stamp=c.streams?.[key],age=stamp==null?null:Math.max(0,Date.parse(data.time)/1000-stamp);
        return kv(name,age===null?'—':duration(age)+' 前','',key==='liquidation'?'':age!==null&&age>300?'st-bad':age!==null&&age>120?'st-warn':'');
      }))}
      {group('写入',<>{kv('背压',c.write?.paused==null?'—':c.write.paused?'已暂停':'未暂停','',c.write?.paused?'st-bad':c.write?.paused===false?'st-ok':'')}{kv('队列',`${n(c.write?.queue_size)} / ${n(c.write?.queue_capacity)}`)}{kv('待写',n(c.write?.pending_writes))}{kv('成交采集模式',c.trade_ingest_mode??'—')}{kv('累计暂停',c.write?.pause_count==null?'—':n(c.write.pause_count)+' 次','',c.write?.pause_count?'st-warn':'')}</>)}
      {group(separate?'事件循环（采集器）':'事件循环',<>
        {kv('事件循环类型',c.event_loop??'—')}
        {loopRows(c.loop)}
      </>)}
      {group(separate?'盘口 REST（独立进程）':'盘口 REST（收盘前快照）',<>
        {kv('上次 sweep',duration(c.book_rest?.last_sweep_seconds))}
        {kv('漏分钟',n(c.book_rest?.minutes_missed),'累计')}
        {kv('截止未到达',n(c.book_rest?.not_reached),'累计')}
        {kv('限频',n(c.book_rest?.rate_limits),'累计')}
        {kv('进程',booksDown?'盘口进程无心跳':separate?`独立进程 · 心跳 ${duration(books?.heartbeat_age_seconds,0)}`:'采集器内','',booksDown?'st-bad':booksLate?'st-warn':'')}
        {separate&&loopRows(books?.loop)}
        {kv('免除欠账',`${n(c.book_rest?.forgiven_count)} 次 / ${n(c.book_rest?.forgiven_seconds,2)} s`,'累计')}
        {books?.symbols_state==='waiting_symbols'&&kv('合约列表','等待合约列表','','st-warn')}
        {books?.symbols_state==='symbols_stale'&&kv('合约列表','合约列表过期','','st-warn')}
        {books?.owner===false&&kv('采集锁','未持有采集锁','','st-warn')}
      </>)}
      {group('标记价 / 指数 K 线',<>{kv('上次 pass',`${duration(c.mark_index?.last_pass_seconds)} / 60s 槽`)}{kv('跳过的槽',n(c.mark_index?.skipped_slots),'累计')}{kv('失败',n(c.mark_index?.failures),'累计')}</>)}
      {group('多空比',<>{kv('上次轮询',duration(c.long_short?.last_round_seconds,0))}{kv('失败',n(c.long_short?.failures),'累计')}</>)}
      {group('补全',<>{kv('缺 K 线分钟（近期）',n(c.completeness?.missing_candle_minutes_recent))}{kv('成交修复失败',n(c.completeness?.trade_repair_failures),'累计')}</>)}
    </div>
    {c.trade_process==='separate'&&<section className="st-trade-shards" aria-label="成交分片（独立进程）">
      <h3>成交分片（独立进程）</h3>
      <div className="st-collector-groups">
        {c.trade_shards?.map(shard=>group(`分片 ${shard.shard_index}`,<>
          {kv('心跳',duration(shard.heartbeat_age_seconds,0),'',shard.stale?'st-bad':'')}
          {kv('事件循环类型',shard.event_loop??'—')}
          {loopRows(shard.loop)}
          {kv('合约数',n(shard.symbols_count))}
          {kv('待写 / 队列',`${n(shard.write?.pending_writes)} / ${n(shard.write?.queue_size)} / ${n(shard.write?.queue_capacity)}`)}
          {kv('累计暂停',n(shard.write?.pause_count))}
          {kv('去重 below_max_inserted',n(shard.below_max_inserted),'',(shard.below_max_inserted??0)>0?'st-bad':'')}
          {kv('最近成交',shard.last_trade==null?'—':duration(Math.max(0,Date.parse(data.time)/1000-shard.last_trade))+' 前')}
        </>))}
      </div>
    </section>}
    <p className="st-note">累计值从采集器进程启动起算。心跳缺失超过 2 分钟时整块显示为“采集器无心跳”。{separate&&'盘口独立进程的累计值从该进程启动起算。'}</p>
  </>;
  const healthy=c!==null&&c.heartbeat_age_seconds!==null&&c.heartbeat_age_seconds<=120;
  const paused=c?.write?.paused;
  const late=booksLate||(c?.heartbeat_age_seconds??0)>30;
  const word=!healthy?'无心跳':booksDown?'盘口进程无心跳':paused?'异常':booksLate?'注意':paused==null?'未评估':late?'注意':'正常';
  if(phone)return <details className="sg-panel st-panel st-collector"><summary><h2>采集器</h2><span className={!healthy||booksDown||paused===true?'st-bad':paused==null||late?'st-warn':'st-ok'} title={c?`采集写入 ${c.write?.paused==null?'—':c.write.paused?'已暂停':'未暂停'} · 队列 ${n(c.write?.queue_size)}/${n(c.write?.queue_capacity)}`:undefined}><small className="st-summary-write">{paused==null?'—':paused?'已暂停':'未暂停'} · </small>● {word} ▾</span></summary>{body}</details>;
  return <StatusPanel title="采集器" className="st-collector" meta={c?.heartbeat_age_seconds==null?'心跳 —':`心跳 ${clockTime(new Date(Date.parse(data.time)-c.heartbeat_age_seconds*1000).toISOString())}`}>{body}</StatusPanel>;
}
const storageNames:Record<string,string>={trades:'成交',orderbook_snapshots:'盘口快照',market_features_1m:'分钟特征',open_interest:'持仓',candles:'K 线',mark_index_prices:'标记/指数',funding_rates:'资金费率',quality_logs:'质量日志',liquidations:'清算'};
export function StoragePanel({data,phone,pending,error,onRetry}:{data?:SystemStatusResponse;phone:boolean;pending:boolean;error?:string;onRetry:()=>void}){
  const body=pending?<p role="status">加载存储统计…</p>:error?<div role="alert"><p>{error}</p><button className="sg-button" onClick={onRetry}>重试存储</button></div>:<><div className="st-storage-grid">{Object.entries(data?.collection??{}).map(([name,value])=><div className="st-storage-row" key={name}><span>{storageNames[name]??name}{name==='market_features_1m'&&<small>核心</small>}</span><b>{storageRowCount(value.count)}</b><span>{bytes(data?.database.table_bytes?.[name])}</span></div>)}<dl>{<><div className="st-kv"><dt>数据库连接</dt><dd>{n(data?.database.connections)}</dd></div><div className="st-kv"><dt>Redis 内存</dt><dd>{bytes(data?.redis.used_memory)}</dd></div><div className="st-kv"><dt>Redis 键</dt><dd>{n(data?.redis.keys)}</dd></div></>}</dl></div><p className="st-note">行数为目录估算，不扫描原始表。</p></>;
  if(phone)return <details className="sg-panel st-panel st-storage"><summary><h2>存储</h2><span className="st-muted">{pending?'加载中':error?'不可用':'估算'} ▾</span></summary>{body}</details>;
  return <StatusPanel title="存储" className="st-storage" meta="估算">{body}</StatusPanel>;
}
