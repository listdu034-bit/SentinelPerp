import { AI_SYNC_TIMEOUT_MS } from '../timeouts';
import {useState} from 'react';
import {Link} from 'react-router-dom';
import {useQuery} from '@tanstack/react-query';
import {Button,Empty,Grid,Select,Skeleton,Table} from 'antd';
import {useCandles} from '../api';
import {demoMode,request,stageName,phases,opportunityWindow,useOpportunityCandles,type Case,type Opportunity,type Feature} from '../m2';
import CandleChart from '../components/CandleChart';
import QueryNotice from '../components/QueryNotice';
import M2Notice from '../components/M2Notice';
import ContractName from '../components/ContractName';
import StatusTag from '../components/StatusTag';
import Expiry from '../components/Expiry';
import {decimal,shortTime} from '../format';
import FeatureGroups from '../components/FeatureGroups';
import {embeddingsUnconfigured} from '../embeddingStatus';
import {useAIConfigStatus} from '../aiConfigStatus';
import {opportunityEmptyReason,type OpportunityEmptyReason} from '../opportunityEmpty';

function OpportunityDetail({selected}:{selected:Opportunity}) {
  const detail=useQuery({queryKey:['opportunities','detail',selected.symbol],initialData:selected,staleTime:0,
    queryFn:({signal})=>request<Opportunity>('get',`/opportunities/${encodeURIComponent(selected.symbol)}`,undefined,signal)});
  // Retain the selected list snapshot if the detail endpoint expires or returns 404.
  const opportunity=detail.data || selected;
  const bounds=opportunityWindow(opportunity);
  const similar=useQuery({queryKey:['cases','search',bounds],queryFn:({signal})=>request<Case[]>('get','/cases/search',{...bounds,limit:10,min_similarity:.7},signal,AI_SYNC_TIMEOUT_MS)});
  const features=useQuery({queryKey:['features',bounds],queryFn:({signal})=>request<Feature[]>('get',`/features/${encodeURIComponent(opportunity.symbol)}`,{start_time:bounds.start_time,end_time:bounds.end_time,limit:60},signal)});
  const candles=useCandles(demoMode?'':opportunity.symbol,'1m');
  const mockCandles=useOpportunityCandles(opportunity.symbol);
  const rows=demoMode?mockCandles.data||[]:candles.data?.items||[];
  const candleQuery=demoMode?mockCandles:candles;
  const current=features.data?.[0];
  const needsEmbeddingSetup=similar.isError&&embeddingsUnconfigured(similar.error);
  return <><aside className="panel opportunity-detail"><h2 className="panel-heading"><ContractName symbol={opportunity.symbol}/> · <StatusTag value={opportunity.stage} label={stageName(opportunity.stage)}/></h2><div className="panel-body">
    <QueryNotice query={detail}/><p className="note">当前识别：{stageName(opportunity.stage)} · {shortTime(opportunity.observed_at)}（本地）</p><p className="note">历史匹配：{opportunity.matches.length} · 对比最近一小时特征；API 未提供历史数值快照。</p>
    <h3>相似历史案例</h3>{needsEmbeddingSetup?<p>相似案例需要配置支持向量的 AI 服务，<Link to="/settings">前往 AI 设置</Link>。</p>:<><QueryNotice query={similar}/>{similar.isPending?<Skeleton active/>:similar.data?.length?similar.data.map(item=><details key={item.id} className="similar-case"><summary>{item.title} · {decimal(item.similarity*100)}% · {item.outcome==='success'?'✓ 成功':item.outcome==='failure'?'✕ 失败':'未标注'}</summary><p>{item.analysis.summary}</p>{phases(item.analysis).map((phase,i)=><p key={i}>{phase.stage} · {shortTime(phase.start_time)} — {shortTime(phase.end_time)} · {phase.description}</p>)}</details>):!similar.isError&&<Empty description="没有相似历史案例，可稍后刷新或选择其他机会"/>}</>}
    <h3>当前特征</h3><QueryNotice query={features}/>{features.isPending?<Skeleton active/>:current?<FeatureGroups feature={current}/>:<Empty description="该机会窗口没有特征数据，请稍后刷新"/>}
    <p className="note">历史数据不代表未来收益，仅供研究参考。</p>
  </div></aside><section className="panel opportunity-chart"><h2 className="panel-heading"><ContractName symbol={opportunity.symbol}/> · K 线与阶段识别</h2><QueryNotice query={candleQuery}/>{candleQuery.isPending?<Skeleton active/>:rows.length?<CandleChart rows={rows} currentStage={{time:opportunity.observed_at,label:stageName(opportunity.stage)}}/>:<Empty description="当前暂无 K 线数据，请稍后刷新"/>}</section></>;
}
function OpportunityEmpty({reason,onReset}:{reason:OpportunityEmptyReason;onReset:()=>void}) {
  return <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description={<>
    <p>{reason.message}</p>
    {reason.explanation&&<p className="note">{reason.explanation}</p>}
    {reason.link&&<Link to={reason.link.to}>{reason.link.label}</Link>}
    {reason.reset&&<Button onClick={onReset}>重置筛选</Button>}
  </>}/>;
}
export default function Opportunities() {
  const mobile=Grid.useBreakpoint().md===false;
  const [confidence,setConfidence]=useState(0),[success,setSuccess]=useState(0),[hours,setHours]=useState(24);
  const [selected,setSelected]=useState<Opportunity>();
  // Fetch the same unfiltered candidate pool for all three local filters.
  const query=useQuery<Opportunity[]>({queryKey:['opportunities','list'],queryFn:({signal})=>request<Opportunity[]>('get','/opportunities',{min_confidence:0,limit:1000},signal)});
  const aiStatus=useAIConfigStatus();
  const visible=(query.data||[]).filter(item=>item.confidence>=confidence&&(success===0||(item.historical_success_rate!=null&&item.historical_success_rate>=success))&&Date.parse(item.observed_at)>=Date.now()-hours*3600000&&Date.parse(item.expires_at)>Date.now()).sort((a,b)=>b.confidence-a.confidence);
  const active=visible.find(item=>item.symbol===selected?.symbol) ?? visible[0];
  const pending=query.isPending||aiStatus.isPending;
  const reason=opportunityEmptyReason({aiStatus:aiStatus.data,aiError:aiStatus.isError,total:query.data?.length??0,visible:visible.length});
  const emptyReason=query.isError&&!aiStatus.isError&&aiStatus.data?.embeddings_enabled===true?{message:'无法读取机会数据'}:reason;
  const resetFilters=()=>{setConfidence(0);setSuccess(0);setHours(24);setSelected(undefined);};
  return <><M2Notice/><div className="toolbar opportunity-filters">{[
    {label:'最低置信度',value:confidence,change:setConfidence,values:[0,.6,.7,.8,.9]},
    {label:'最低成功率',value:success,change:setSuccess,values:[0,.5,.6,.7,.8]},
    {label:'时间范围',value:hours,change:setHours,values:[1,4,24,168]},
  ].map(filter=><label key={filter.label}>{filter.label}<Select aria-label={filter.label} value={filter.value} onChange={filter.change} options={filter.values.map(value=>({value,label:filter.label==='时间范围'?`最近 ${value} 小时`:`${value*100}%`}))}/></label>)}</div>
    <p className="note">筛选最多 1000 条未过期候选；未标注案例不参与成功率估计。</p><QueryNotice query={query}/><QueryNotice query={aiStatus}/>
    <div className="opportunity-layout"><section className="panel opportunity-list mobile-key-table">{pending?<Skeleton active/>:<Table<Opportunity> size="small" rowKey="symbol" dataSource={visible} pagination={{pageSize:20,hideOnSinglePage:true}} scroll={mobile?undefined:{x:650}} tableLayout={mobile?'fixed':'auto'} expandable={mobile?{columnWidth:24,expandedRowRender:row=><p className="event-details">合约：{row.symbol} · 相似度：{decimal(row.similarity*100)}% · 历史成功率：{row.historical_success_rate==null?'未标注':`${decimal(row.historical_success_rate*100)}%`} · 已标注样本：{row.labeled_cases}</p>}:undefined} rowClassName={row=>row.symbol===active?.symbol?'selected-row':''} onRow={row=>({onClick:()=>setSelected(row),tabIndex:0,onKeyDown:event=>{if(event.target===event.currentTarget&&(event.key==='Enter'||event.key===' ')){event.preventDefault();setSelected(row);}}})} locale={{emptyText:emptyReason?<OpportunityEmpty reason={emptyReason} onReset={resetFilters}/>:null}} columns={[
      {title:'合约',dataIndex:'symbol',render:symbol=><ContractName symbol={symbol} compactOnMobile/>,sorter:(a,b)=>a.symbol.localeCompare(b.symbol)},
      {title:'阶段',dataIndex:'stage',render:value=><StatusTag value={value} label={stageName(value)}/>,sorter:(a,b)=>a.stage.localeCompare(b.stage)},
      {title:'置信度',dataIndex:'confidence',align:'right',className:'numeric',defaultSortOrder:'descend',sorter:(a,b)=>a.confidence-b.confidence,render:value=><span className="confidence-value"><span className="confidence-bar"><span style={{width:`${value*100}%`}}/></span>{decimal(value*100)}%</span>},
      {title:'相似度',dataIndex:'similarity',align:'right',responsive:['md'],sorter:(a,b)=>a.similarity-b.similarity,render:value=>`${decimal(value*100)}%`},
      {title:'历史成功率',dataIndex:'historical_success_rate',align:'right',responsive:['md'],sorter:(a,b)=>(a.historical_success_rate??-1)-(b.historical_success_rate??-1),render:value=>value==null?'未标注':`${decimal(value*100)}%`},
      {title:'已标注样本',dataIndex:'labeled_cases',align:'right',responsive:['md'],sorter:(a,b)=>a.labeled_cases-b.labeled_cases},
      {title:'剩余时间',dataIndex:'expires_at',align:'right',className:'numeric',sorter:(a,b)=>Date.parse(a.expires_at)-Date.parse(b.expires_at),render:value=><Expiry expiresAt={value}/>},
    ]}/>}</section>{pending?<aside className="panel panel-body"><Skeleton active/></aside>:active?<OpportunityDetail key={active.symbol} selected={active}/>:emptyReason&&<aside className="panel panel-body" aria-label="机会详情"><Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description={emptyReason.message}/></aside>}</div>
  </>;
}
