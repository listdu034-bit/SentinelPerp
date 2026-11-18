import { useEffect, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import * as Select from '@radix-ui/react-select';
import { Link } from 'react-router-dom';
import { get, errorMessage } from '../api';
import { clockTime } from '../format';
import ContractName from '../components/ContractName';
import type { Page, QualityLogResponse } from '../types';
import { checks, detail, issueWords, logIssueName, logParams, sourceMap, sourceName, type EventGroup, type LogFilters } from './quality';
import { QualityPanel } from './QualityPanels';
import QualityLogDetails from './QualityLogDetails';

function FilterSelect({label,value,onChange,options}:{label:string;value?:string;onChange:(value:string|undefined)=>void;options:[string,string][]}){
  return <div className="q-filter-field"><span>{label}</span><Select.Root value={value||'__all__'} onValueChange={value=>onChange(value==='__all__'?undefined:value)}><Select.Trigger className="sg-button q-filter" aria-label={label}><Select.Value/><span aria-hidden="true">▾</span></Select.Trigger><Select.Portal><Select.Content className="sg sg-select" position="popper" sideOffset={6}><Select.Viewport><Select.Item className="sg-select-item" value="__all__"><Select.ItemText>全部{label}</Select.ItemText></Select.Item>{options.map(([value,text])=><Select.Item className="sg-select-item" key={value} value={value}><Select.ItemText>{text}</Select.ItemText></Select.Item>)}</Select.Viewport></Select.Content></Select.Portal></Select.Root></div>;
}
export default function QualityLogs({phone,groups}:{phone:boolean;groups:EventGroup[]}){
  const [filters,setFilters]=useState<LogFilters>({hide_trade_silence:true}),[symbol,setSymbol]=useState(''),[page,setPage]=useState(1),[loaded,setLoaded]=useState<{key:string;items:QualityLogResponse[]}>({key:'',items:[]}),[expanded,setExpanded]=useState<string|null>(null);
  const filterKey=JSON.stringify(filters);
  const change=(patch:Partial<LogFilters>)=>{setFilters(current=>({...current,...patch}));setPage(1);setExpanded(null);};
  useEffect(()=>{
    if((symbol.trim()||undefined)===filters.symbol)return;
    const timer=setTimeout(()=>{setFilters(current=>({...current,symbol:symbol.trim()||undefined}));setPage(1);},300);
    return ()=>clearTimeout(timer);
  },[symbol,filters.symbol]);
  const query=useQuery({queryKey:['quality','bounded-logs',filters,page],queryFn:({signal})=>get<Page<QualityLogResponse>>('/quality/logs',signal,logParams(filters,page,Date.now())),refetchInterval:30000});
  useEffect(()=>{
    const data=query.data;if(!data)return;
    setLoaded(previous=>{
      const items=page===1||previous.key!==filterKey?data.items:[...previous.items,...data.items];
      return {key:filterKey,items:[...new Map(items.map(row=>[row.event_id,row])).values()]};
    });
  },[query.data,page,filterKey]);
  const rows=phone?(loaded.key===filterKey?loaded.items:query.data?.items??[]):query.data?.items??[];
  const sources=[...new Set([...Object.keys(sourceMap),'integrity',...groups.map(group=>group.data_type)])].map(key=>[key,sourceName(key)] as [string,string]);
  const issues=[...new Set([...Object.keys(issueWords),...checks.map(check=>'integrity_'+check.key),...groups.map(group=>group.issue_type)])].map(key=>[key,logIssueName(key)] as [string,string]);
  return <QualityPanel title="事件日志" meta="最近 24 小时 · 每页 20 条">
    <div className="q-filters"><FilterSelect label="来源" value={filters.data_type} onChange={data_type=>change({data_type})} options={sources}/><FilterSelect label="问题" value={filters.issue_type} onChange={issue_type=>change({issue_type})} options={issues}/><FilterSelect label="级别" value={filters.severity} onChange={severity=>change({severity})} options={[["warning","警告"],["error","错误"]]}/><label className="q-filter-field q-contract-field"><span>合约</span><input className="sg-input q-contract-filter" aria-label="合约" placeholder="合约，如 BTC" value={symbol} onChange={event=>setSymbol(event.target.value)}/></label><label className="q-switch-label"><button className="q-switch" role="switch" aria-label="隐藏成交静默" aria-checked={filters.hide_trade_silence} onClick={()=>change({hide_trade_silence:!filters.hide_trade_silence})}><span/></button>隐藏成交静默</label></div>
    {query.isError&&<div role="alert" className="q-unavailable">日志暂不可用：{errorMessage(query.error)} <button className="sg-button" onClick={()=>void query.refetch()}>重试日志</button></div>}
    {query.isPending&&rows.length===0&&<p role="status" className="q-muted">加载事件日志…</p>}
    <div className="q-log-head"><span>时间（本地）</span><span>合约</span><span>来源</span><span>问题</span><span>详情</span><span>级别</span></div>
    {rows.map(row=>{
      const open=expanded===row.event_id;
      return <div className="q-log-entry" key={row.event_id}>
        <div className="q-log-row" onClick={()=>setExpanded(open?null:row.event_id)}>
          <span className="q-log-time">{clockTime(row.time)}</span><span className="q-log-contract">{row.symbol==='__system__'?'系统':<Link to={'/markets/'+encodeURIComponent(row.symbol)} onClick={event=>event.stopPropagation()}><ContractName symbol={row.symbol}/></Link>}</span>
          <span className="q-log-source">{sourceName(row.data_type)}</span><span className={'q-tag q-log-issue '+(row.severity==='error'?'q-bad':'q-warn')}>{row.data_type==='trade'&&row.issue_type==='staleness'&&'silence_seconds' in row.details?'静默':logIssueName(row.issue_type)}</span>
          <span className={'q-tag q-phone-log-category '+(row.severity==='error'?'q-bad':'q-warn')}>{sourceName(row.data_type)} · {row.data_type==='trade'&&row.issue_type==='staleness'&&'silence_seconds' in row.details?'静默':logIssueName(row.issue_type)}</span>
          <button className="q-detail" aria-expanded={open} aria-label={'展开详情 '+row.event_id} onClick={event=>{event.stopPropagation();setExpanded(open?null:row.event_id);}}>{detail(row)}</button><span className={'q-log-level '+(row.severity==='error'?'q-bad':'q-warn')}>{row.severity==='error'?'错误':'警告'}</span>
        </div>{open&&<QualityLogDetails row={row}/>}
      </div>;
    })}
    {!query.isPending&&!query.isError&&rows.length===0&&<p className="q-unavailable">当前筛选下没有质量事件</p>}
    <div className="q-pagination"><span>{query.data?`共 ${query.data.total.toLocaleString()} 条`:'—'}</span>{phone?<button className="sg-button" disabled={query.isFetching||!query.data||page>=query.data.pages} onClick={()=>setPage(page+1)}>{query.isFetching?'加载中…':'加载更多'}</button>:<><button className="sg-button" disabled={page===1||query.isFetching} onClick={()=>setPage(page-1)}>上一页</button><span>{page} / {query.data?.pages||1}</span><button className="sg-button" disabled={query.isFetching||!query.data||page>=query.data.pages} onClick={()=>setPage(page+1)}>下一页</button></>}</div>
  </QualityPanel>;
}
