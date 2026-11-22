import { CollectionModes } from '../signal/CollectionModes';
import { useContainerWidth, boardLayoutForWidth } from '../signal/layout';
import { usePipelineStatus, useStatus, errorMessage } from '../api';
import { clockTime } from '../format';
import { CollectorPanel, HeatmapPanel, localClock, SourcePanel, StoragePanel } from '../signal/StatusPanels';
import { expectedWindowRows, finalLag, healthCell, healthWords, lagLevel, missingRows, pipelineNumber as n, pipelineVerdict, type HealthLevel } from '../signal/pipeline';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/status.css';

export default function Status(){
  const {containerRef,width}=useContainerWidth(),query=usePipelineStatus(),storage=useStatus();
  const layout=width===null?'measuring':boardLayoutForWidth(width),phone=layout==='phone';
  const data=query.data,now=Date.now(),verdict=pipelineVerdict(data,now);
  const lag=data?finalLag(data,now):null,expected=data?expectedWindowRows(data):null;
  const missing=data?missingRows(expected,data.window_rows):null;
  const rowsLevel=healthCell(missing,expected);
  const tile=(label:string,value:string,sub:string,level:HealthLevel|'accent',word:string)=><div className="sg-panel st-kpi" key={label}><div><span>{label}</span><span className={'st-'+level}>● {word}</span></div><strong>{value}</strong><small>{sub}</small></div>;
  return <div className={'sg st-page st-'+layout} data-layout={layout} ref={containerRef}>
    <div className="st-heading"><div><h1>系统状态</h1><p>{phone?'':'每分钟最终结果的生成健康度 · '}最新最终分钟 {localClock(data?.latest_final_minute)} · 快照 {data?clockTime(data.time):'—'}{phone?'':'（本地时间）· 每 30 秒刷新'}</p></div>{data&&<div className={'st-verdict st-'+verdict.level} role="status" title={verdict.reasons.join('；')}><i/><b>{healthWords[verdict.level]}</b><span>{verdict.reasons[0]}</span></div>}</div>
    {query.isError&&<div className="sg-panel st-error" role="alert"><p>{errorMessage(query.error)}</p><button className="sg-button" onClick={()=>void query.refetch()}>重试状态</button></div>}
    {query.isPending||width===null?<div className="sg-panel st-loading" role="status">加载系统状态…</div>:data?<>
      <div className="st-kpis">
        {tile('最新最终分钟',localClock(data.latest_final_minute),`落后 ${n(lag,1)} 分钟 · 预期约 7`,lagLevel(lag),healthWords[lagLevel(lag)])}
        {tile('最近 60 分钟行数',n(data.window_rows),`应有 ${n(expected)}（${n(data.expected_symbols)} × 60）`,rowsLevel==='bad'?'bad':rowsLevel==='clean'?'ok':'warn',missing===0?'齐全':missing===null?'未评估':`缺 ${n(missing)} 行`)}
        {tile('待定行',n(data.provisional_rows),`${data.latest_final_minute?localClock(new Date(Date.parse(data.latest_final_minute)+60000).toISOString()):'—'}–${localClock(data.latest_minute)} · 约 7 分钟后定稿`,'accent',data.provisional_rows===null?'未评估':'计算中')}
        {tile('平均质量分',n(data.quality_avg,3),'最近 60 个最终分钟 · 覆盖率 × 异常扣减',data.quality_avg===1?'ok':'warn',data.quality_avg===null?'未评估':data.quality_avg===1?'正常':'注意')}
        {!phone&&tile('采集写入',data.collector?.write?.paused==null?'—':data.collector.write.paused?'已暂停':'未暂停',`队列 ${n(data.collector?.write?.queue_size)}/${n(data.collector?.write?.queue_capacity)} · 累计暂停 ${n(data.collector?.write?.pause_count)} 次`,data.collector?.write?.paused==null?'warn':data.collector.write.paused?'bad':'ok',data.collector?.write?.paused==null?'未评估':data.collector.write.paused?'异常':'正常')}
      </div>
      <div className="st-workspace"><SourcePanel data={data} phone={phone}/><HeatmapPanel data={data} phone={phone} numbers={layout==='wide'}/><CollectorPanel data={data} phone={phone}/><StoragePanel data={storage.data} phone={phone} pending={storage.isPending} error={storage.isError?errorMessage(storage.error):undefined} onRetry={()=>void storage.refetch()}/></div>
      <CollectionModes/>
      <p className="st-footnote">有效：成交 VALID/ZERO、OBI VALID/ZERO、清算 OBSERVED/NONE_OBSERVED，其余来源 VALID。零值与“未见清算”是有效状态，单独着色，不与缺失混在一起；公开频道未见清算不证明真实为零。过期/不全为降级，缺失/无效/无K线为异常，未评估（NULL）为历史行。</p>
    </>:!query.isError&&<p className="st-unavailable">系统状态暂不可用</p>}
  </div>;
}
