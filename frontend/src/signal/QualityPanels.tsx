import { useState, type ReactNode } from 'react';
import { clockTime, shortTime } from '../format';
import { pipelineNumber as n, type PipelineStatus } from './pipeline';
import { checks, checkState, checkSummary, dur, eventKey, eventMeaning, finalImpact, isSilence, queueHistory, queueWait, queueWaitText, runSlots, sortEventGroups, sourceName, type CheckState, type QualityOverview } from './quality';

export function QualityPanel({title,meta,children}:{title:string;meta?:ReactNode;children:ReactNode}){
  return <section className="sg-panel q-panel" aria-label={title}><div className="q-panel-heading"><h2>{title}</h2><span>{meta}</span></div>{children}</section>;
}
const stateWords:Record<CheckState,string>={pass:'通过',fail:'发现问题',timeout:'检查超时','not-run':'未运行'};
const checkStates:CheckState[]=['pass','fail','timeout','not-run'];
export function IntegrityPanel({data,phone,now}:{data:QualityOverview;phone:boolean;now:number}){
  const [expanded,setExpanded]=useState(false),runs=data.integrity.runs,latest=data.integrity.latest;
  const first=runs?.length?runs.reduce((a,b)=>Date.parse(a.time)<Date.parse(b.time)?a:b):null;
  const total=latest&&Object.keys(latest.durations_ms).length?Object.values(latest.durations_ms).reduce((a,b)=>a+b,0)/1000:null;
  return <QualityPanel title="完整性检查" meta={phone?'24 小时':<>{latest?`${clockTime(latest.time)} · 回看 2 小时 · 耗时 ${n(total,1)}s`:'每 15 分钟一次'}{first&&now-Date.parse(first.time)<86400000?` · 记录自 ${shortTime(first.time)}`:''}</>}>
    {runs===null?<p className="q-unavailable">完整性检查记录暂不可用</p>:!runs.length?<p className="q-unavailable">部署或 Redis 重启后尚无检查记录，下次检查在 :00/:15/:30/:45</p>:null}
    <div className="q-check-head"><span>检查</span><span>示例合约</span><span>最近一次</span><span>耗时</span><span>24 小时</span><span>每 15 分钟一次</span></div>
    {(phone&&!expanded?checks.slice(0,4):checks).map(check=>{
      const state=checkState(latest,check.key),failure=latest?.failures[check.key],summary=checkSummary(runs,check.key,now),duration=latest?.durations_ms[check.key];
      return <div className="q-check-row" key={check.key} data-check={check.key}>
        <div className="q-check-name"><b>{check.title}</b><small>{check.meaning}</small></div>
        <span className="q-examples" title={failure?.symbols?.join(', ')}>{failure?.symbols?.join(', ')||'—'}</span>
        <span className={'q-tag q-'+state}>{failure?'发现 '+n(failure.count):stateWords[state]}</span>
        <span className={'q-duration '+(duration!==undefined&&duration>10000?'q-warn':'')}>{duration===undefined?'—':n(duration/1000,1)+'s'}</span>
        <span className="q-check-summary">{summary?summary.fail||summary.timeout?<>{summary.fail>0&&<span className="q-bad">{summary.fail} 次发现</span>}{summary.fail>0&&summary.timeout>0?' · ':''}{summary.timeout>0&&<span className="q-warn">{summary.timeout} 次超时</span>}</>:summary.pass?`${summary.pass} 次全部通过`:'未运行':'—'}</span>
        <div className="q-phone-check-meta">{summary?summary.fail||summary.timeout?<>{summary.fail>0&&<span className="q-bad">{summary.fail} 次发现</span>}{summary.fail>0&&summary.timeout>0?' · ':''}{summary.timeout>0&&<span className="q-warn">{summary.timeout} 次超时</span>}</>:summary.pass?`${summary.pass} 次全部通过`:'未运行':'—'}{failure?.symbols?.length?' · '+failure.symbols.join(', '):''}</div>
        <div className="q-run-strip" role="img" aria-label={check.title+' 24 小时检查结果'}>{runSlots(runs,check.key,now).map(slot=><span key={slot.time} className={'q-slot-'+slot.state} title={clockTime(new Date(slot.time).toISOString())+' '+stateWords[slot.state]} aria-label={stateWords[slot.state]}/>)}</div>
      </div>;
    })}
    {phone&&<button className="sg-button q-expand" aria-expanded={expanded} onClick={()=>setExpanded(!expanded)}>{expanded?'收起其余检查':'展开其余 4 项检查'}</button>}
    <div className="q-legend">{checkStates.map(key=><span key={key}><i className={'q-slot-'+key}/>{stateWords[key]}{key==='timeout'&&!phone?'（20 秒上限，结果未知）':''}</span>)}</div>
  </QualityPanel>;
}
export function QueuePanel({data,now}:{data:QualityOverview;now:number}){
  const queue=data.queue,history=queueHistory(data.integrity.runs,now),wait=queueWait(queue,now);
  const time=(value:string)=>clockTime(value).slice(0,5);
  const kv=(label:string,value:ReactNode,tone='')=><div className="q-kv" key={label}><dt>{label}</dt><dd className={tone}>{value}</dd></div>;
  const liquidationRows=queue?.liquidation?.rows??0;
  const empty=queue&&queue.feature.minutes===0&&queue.basis.rows===0&&queue.cvd.rows===0&&liquidationRows===0;
  return <QualityPanel title="重算队列" meta="迟到数据触发的最终行重算">
    {!queue?<p className="q-unavailable">重算队列暂不可用</p>:<>
      {empty?<strong className="q-queue-number q-ok">无积压</strong>:<>
        <div className="q-queue-number">{n(queue.feature.minutes)}<small>分钟待重算</small></div>
        <p className="q-queue-meta">{n(queue.feature.symbols)} 个合约 · 最早分钟 {queue.feature.oldest_minute?time(queue.feature.oldest_minute):'—'} · <span className={wait!==null&&wait>15?'q-warn':''}>已等待 {queueWaitText(wait)}</span></p>
      </>}
      <div className="q-queue-strip" role="img" aria-label={'24 小时待重算分钟，峰值 '+(history.peak??'—')}>
        {history.slots.map(slot=><span key={slot.time} title={time(new Date(slot.time).toISOString())+(slot.minutes===null?' · 队列快照不可用':slot.minutes===0?' · 无积压':` · 待重算 ${slot.minutes} 分钟 · 等待 ${queueWaitText(slot.wait)}`)}>
          {slot.minutes!==null&&<i className={slot.warn?'q-queue-bar q-warn':slot.minutes===0?'q-queue-bar q-queue-zero':'q-queue-bar'} style={{height:slot.minutes===0?1:Math.max(1,Math.sqrt(slot.minutes/Math.max(1,history.peak??0))*40)}}/>}
        </span>)}
      </div>
      <div className="q-queue-caption"><span>24 小时前</span><span>现在</span></div>
      <p className="q-queue-sampling">每 15 分钟检查一次的快照</p>
      <dl>{kv('最长等待 · 24 小时',history.maxWait?<>{queueWaitText(history.maxWait.wait)}<small>{time(history.maxWait.time)}</small></>:'—',history.maxWait&&history.maxWait.wait>15?'q-warn':'')}
        {kv('超过 15 分钟未处理',history.overCount===null?'—':`${history.overCount} 次 / ${history.checkCount} 次检查`,history.overCount!==null&&history.overCount>0?'q-warn':'')}
        {kv('近 6 小时（优先）',queue.feature.recent?<>{n(queue.feature.recent.minutes)} 分钟 · 最早 {queue.feature.recent.oldest_minute?shortTime(queue.feature.recent.oldest_minute):'—'}</>:'—')}
        {kv('基差重算',n(queue.basis.rows))}{kv('CVD 重算',n(queue.cvd.rows))}{kv('爆仓补算',n(liquidationRows))}</dl>
      <p className="q-note">迟到的数据（如重启后补回的成交、迟到盘口）会让已定稿的分钟重新计算；重算完成前显示的仍是旧的最终值。队列通常几分钟内清空，等待超过 15 分钟才算积压。“最长等待”取自每 15 分钟一次的检查快照，实际峰值可能略高。</p>
    </>}
  </QualityPanel>;
}
export function EventsPanel({data,pipeline,phone}:{data:QualityOverview;pipeline?:PipelineStatus;phone:boolean}){
  const [expanded,setExpanded]=useState(false),groups=sortEventGroups(data.events?.groups??[]),others=groups.filter(group=>!isSilence(group)),hidden=Math.max(0,others.length-5);
  const visible=phone&&!expanded?[...others.slice(0,5),...groups.filter(isSilence)]:groups;
  return <QualityPanel title={phone?'采集事件':'采集事件 · 24 小时'} meta={phone?'24 小时':data.events?`${shortTime(data.events.start)}–${clockTime(data.events.end)} 本地`:'最近 24 小时'}>
    {!data.events?<p className="q-unavailable">采集事件统计暂不可用（统计超时）</p>:<>
      <div className="q-event-head"><span>来源</span><span>问题</span><span>含义</span><span>事件数</span><span>合约数</span><span>最近</span><span>每小时</span><span>最终行非有效</span></div>
      {visible.map(group=>{
        const silence=isSilence(group),meaning=eventMeaning(group),impact=finalImpact(group,pipeline),peak=Math.max(1,...group.hours);
        return <div className={'q-event-row '+(silence?'q-silence':'')} key={eventKey(group)} data-event={eventKey(group)}>
          <div className="q-event-label"><span className="q-event-source">{sourceName(group.data_type)}</span><span className={'q-tag q-event-issue '+(silence?'q-info':'q-warn')}>{meaning.label}</span></div>
          {(!phone||silence)&&<span className="q-event-meaning">{meaning.meaning}</span>}
          <span className="q-event-count">{n(group.count)}{group.suppressed>0&&<small>+{n(group.suppressed)} 限流</small>}</span>
          <span className="q-event-symbols"><small>合约 </small>{n(group.symbols)}</span><span className="q-event-last"><small>最近 </small>{clockTime(group.last_time).slice(0,5)}</span>
          <div className="q-hour-bars" role="img" aria-label={sourceName(group.data_type)+' '+meaning.label+' 每小时事件数'}>{group.hours.map((count,index)=><span key={index} title={shortTime(new Date(Date.parse(data.events!.start)+index*3600000).toISOString())+' · '+n(count)} style={{height:Math.max(1,count/peak*22)}}/>)}</div>
          <span className={'q-impact '+(impact!==null&&impact>0?'q-warn':'')}><small>最终行非有效 </small>{n(impact)}</span>
        </div>;
      })}
      {!groups.length&&<p className="q-muted">最近 24 小时没有采集事件</p>}
      {phone&&hidden>0&&<button className="sg-button q-expand" aria-expanded={expanded} onClick={()=>setExpanded(!expanded)}>{expanded?'收起其余事件':`展开其余 ${hidden} 类`}</button>}
    </>}
    <p className="q-note">事件是采集过程中的提示，不等于坏分钟。“最终行非有效”是同一 24 小时该来源最终分钟行中状态非有效的行数（来自状态页同一统计），用来判断事件是否真的影响了结果。同一合约同类提示 60 秒内只记一条，其余计入“限流”。</p>
  </QualityPanel>;
}
