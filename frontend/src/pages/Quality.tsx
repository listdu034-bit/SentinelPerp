import { useQualityOverview, usePipelineStatus, errorMessage } from '../api';
import { clockTime } from '../format';
import { boardLayoutForWidth, useContainerWidth } from '../signal/layout';
import { useCollectionModes } from '../signal/CollectionModes';
import { healthWords, referenceBaseNames } from '../signal/pipeline';
import { qualityVerdict } from '../signal/quality';
import { EventsPanel, IntegrityPanel, QueuePanel } from '../signal/QualityPanels';
import QualityLogs from '../signal/QualityLogs';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/quality.css';

export default function Quality(){
  const {containerRef,width}=useContainerWidth(),query=useQualityOverview(),pipeline=usePipelineStatus();
  const layout=width===null?'measuring':boardLayoutForWidth(width),phone=layout==='phone',data=query.data,now=Date.now();
  const verdict=qualityVerdict(data,now),failureCount=Object.keys(data?.integrity.latest?.failures??{}).length;
  const candleNames=referenceBaseNames(useCollectionModes().data?.candles_only_symbols);
  return <div className={'sg q-page q-'+layout} data-layout={layout} ref={containerRef}>
    <div className="q-heading"><div><h1>数据质量</h1><p>{phone?'':'完整性检查与最终分钟结果 · '}最近检查 {data?.integrity.latest?clockTime(data.integrity.latest.time).slice(0,5):'—'} · 快照 {data?clockTime(data.time):'—'}{phone?'':'（本地时间）· 每 30 秒刷新'}</p></div><div className={'q-verdict q-'+verdict.level} role="status" title={verdict.reasons.join(' · ')}><i/><b>{healthWords[verdict.level]}</b><span>{phone&&verdict.level==='bad'&&failureCount>0?`${failureCount} 项检查发现问题`:verdict.reasons.join(' · ')}</span></div></div>
    {candleNames?<p className="sg-muted cm-note">仅 K 线：{candleNames}。未采集的来源不计为缺失。</p>:null}
    {query.isError&&<div className="sg-panel q-error" role="alert"><p>{errorMessage(query.error)}</p><button className="sg-button" onClick={()=>void query.refetch()}>重试质量统计</button></div>}
    {query.isPending||width===null?<p className="sg-panel q-unavailable" role="status">加载数据质量…</p>:data?<><div className="q-workspace"><IntegrityPanel data={data} phone={phone} now={now}/><QueuePanel data={data} now={now}/></div><EventsPanel data={data} phone={phone} pipeline={pipeline.isError?undefined:pipeline.data}/></>:!query.isError&&<p className="q-unavailable">质量统计暂不可用</p>}
    {width!==null&&<QualityLogs phone={phone} groups={data?.events?.groups??[]}/>}
    <p className="q-footnote">完整性检查直接核对原始表与最终分钟行，发现问题即为异常；检查超时表示该检查本轮没有结果，不等于通过。采集事件是过程提示，是否影响结果以“最终行非有效”为准。</p>
  </div>;
}
