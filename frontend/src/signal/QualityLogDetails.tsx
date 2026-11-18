import { useState, type ReactNode } from 'react';
import { Link } from 'react-router-dom';
import ContractName from '../components/ContractName';
import { clockTime, shortTime } from '../format';
import type { QualityLogResponse } from '../types';
import { checks, detailLabels, detailSymbols, detailValue, dur, integrityKey, integrityQuantity, integrityWait, pageLimit, utcDetailTime } from './quality';

export default function QualityLogDetails({row}:{row:QualityLogResponse}){
  const [raw,setRaw]=useState(false),d=row.details;
  const fields:[string,ReactNode][]=[];
  if(row.data_type==='integrity'){
    const key=integrityKey(row),check=checks.find(item=>item.key===key);
    fields.push(['检查',<><strong>{check?.title??key}</strong>{check&&<span className="q-muted"> — {check.meaning}</span>}</>]);
    if('check_error' in d){
      fields.push(['结果',d.check_error==='TimeoutError'?'超过 20 秒期限，本轮没有结论；不代表发现了问题':'查询出错：'+String(d.check_error)]);
    }else{
      const start=typeof d.start==='string'?d.start:undefined,end=typeof d.end==='string'?d.end:undefined;
      fields.push(['区间',`${shortTime(start)}–${shortTime(end).split(' ').at(-1)} 本地 · ${utcDetailTime(start)}–${utcDetailTime(end)} UTC · 不含结束分钟`]);
      fields.push(key==='oldest_invalidation'?['最早标记',`${typeof d.oldest_pending==='string'?clockTime(d.oldest_pending):'—'} 本地，检查时已等 ${dur(integrityWait(row))}`]:['数量',integrityQuantity(row)]);
      const symbols=detailSymbols(d);
      fields.push(['合约',symbols.length?<div className="q-detail-symbols">{symbols.map(symbol=><Link className="q-detail-symbol" to={'/markets/'+encodeURIComponent(symbol)} key={symbol}><ContractName symbol={symbol}/></Link>)}{symbols.length>=20&&<span className="q-muted">最多列出 20 个</span>}</div>:'—']);
    }
  }else if(row.data_type==='trade'&&row.issue_type==='trade_gap_unrepaired'){
    const limit=pageLimit(d.error);
    fields.push(['分钟',`${shortTime(typeof d.minute==='string'?d.minute:undefined)} 本地 · ${utcDetailTime(d.minute,true)} UTC`],['原因',limit?`OKX 成交历史超过 ${limit} 页上限，无法补拉`:String(d.error??'—')],['处理','已记为不可修复，采集器重启后不再重试']);
  }else{
    fields.push(...Object.entries(d).map(([key,value]):[string,ReactNode]=>[detailLabels[key]??key,detailValue(key,value)]));
  }
  return <div className="q-log-expanded"><dl className="q-detail-grid">{fields.map(([label,value])=><div className="q-detail-field" key={label}><dt>{label}</dt><dd>{value}</dd></div>)}</dl><button className="q-raw-toggle" aria-expanded={raw} onClick={()=>setRaw(!raw)}>原始 JSON {raw?'▾':'▸'}</button>{raw&&<pre className="q-json">{JSON.stringify(d,null,2)}</pre>}</div>;
}
