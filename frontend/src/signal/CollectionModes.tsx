import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import * as Dialog from '@radix-ui/react-dialog';
import { http, errorMessage } from '../api';
import { resolveMarket } from './marketData';
import './collectionModes.css';

export interface ModeInterval {symbol:string;mode:'reference';valid_from:string;valid_to:string|null;note:string|null}
export interface ModeSnapshot {time:string;reference_symbols:string[];current?:ModeInterval[];history:ModeInterval[]}
export const useCollectionModes=()=>useQuery({queryKey:['collection-modes'],queryFn:async({signal})=>(await http.get<ModeSnapshot>('/collection/modes',{signal})).data,refetchInterval:false,refetchOnMount:'always',refetchOnWindowFocus:false,refetchOnReconnect:false,retry:false});
export function ReferenceNote(){
  const {data}=useCollectionModes();
  return data?.reference_symbols.length?<p className="sg-muted cm-note">{data.reference_symbols.map(s=>s.replace('-USDT-SWAP','')).join('、')} 为参考币，不参与排名</p>:null;
}
const utc=(time:string)=>new Date(time).toISOString().slice(11,16);
const since=(time:string)=>new Date(time).toISOString().slice(5,16).replace('T',' ')+' UTC 起';
export function CollectionModes(){
  const query=useCollectionModes(),[symbol,setSymbol]=useState(''),[pending,setPending]=useState<{symbol:string;mode:'full'|'reference'}>(),[saving,setSaving]=useState(false),[message,setMessage]=useState(''),[error,setError]=useState('');
  const choose=(value:string,mode:'full'|'reference')=>{const resolved=resolveMarket(value);if(!resolved){setError('请输入有效的 USDT 永续合约');return;}setError('');setPending({symbol:resolved,mode});};
  const effective=new Date(Math.floor(Date.now()/60000)*60000+180000).toISOString();
  const save=async()=>{
    if(!pending)return;
    setSaving(true);setError('');
    try{
      const result=await http.put<{effective_minute:string}>('/collection/modes/'+encodeURIComponent(pending.symbol),{mode:pending.mode});
      setMessage(pending.symbol+' 将于 '+utc(result.data.effective_minute)+' UTC 生效');setPending(undefined);setSymbol('');await query.refetch();
    }catch(e){setError(errorMessage(e));}finally{setSaving(false);}
  };
  const pendingRows=(query.data?.history??[]).filter(row=>Date.parse(row.valid_from)>Date.now()||(row.valid_to&&Date.parse(row.valid_to)>Date.now()));
  return <section className="sg-panel cm-panel" aria-label="采集范围"><h2>采集范围</h2><p className="sg-muted">参考币保留 K 线、持仓、资金费率、清算、基差、多空比和盘口；只停止逐笔成交。</p>
    {query.isPending?<p role="status">加载采集范围…</p>:query.isError?<p role="alert">采集范围暂不可用 <button className="sg-button" onClick={()=>void query.refetch()}>重试</button></p>:<>
      {!query.data?.reference_symbols.length&&<p className="sg-muted">暂无参考币，所有合约均采集成交</p>}
      <ul>{query.data?.reference_symbols.map(name=>{const interval=(query.data.current??query.data.history).find(r=>r.symbol===name&&Date.parse(r.valid_from)<=Date.now()&&(!r.valid_to||Date.parse(r.valid_to)>Date.now()));return <li key={name}><span className="cm-symbol">{name}<small>{interval?since(interval.valid_from):'历史见接口'}</small></span><div className="cm-mode-actions"><span className="cm-mode-tag">参考模式</span><button className="sg-button" aria-label={'恢复采集成交 '+name} onClick={()=>choose(name,'full')}>恢复采集成交</button></div></li>;})}</ul>
      {pendingRows.map(row=><p className="sg-muted" key={row.symbol+row.valid_from}>{row.symbol} · {row.valid_to?'恢复采集成交':'切换参考模式'} · 将于 {utc(row.valid_to??row.valid_from)} UTC 生效</p>)}
      <form className="cm-add" onSubmit={e=>{e.preventDefault();choose(symbol,'reference');}}><label>新增参考币<input aria-label="新增参考币" placeholder="BTC 或 BTC-USDT-SWAP" value={symbol} onChange={e=>setSymbol(e.target.value)}/></label><button className="sg-button" type="submit">设为参考币</button></form>
    </>}
    {message&&<p role="status">{message}</p>}{error&&!pending&&<p role="alert">{error}</p>}
    <Dialog.Root open={!!pending} onOpenChange={open=>{if(!open&&!saving)setPending(undefined);}}><Dialog.Portal><Dialog.Overlay className="sg cm-overlay"/><Dialog.Content className="sg sg-panel cm-dialog"><Dialog.Title>确认采集范围变更</Dialog.Title><Dialog.Description>{pending?.mode==='reference'?`将停止采集 ${pending.symbol} 的逐笔成交，预计自 ${utc(effective)} UTC 起成交相关特征为“未采集”，期间的成交之后无法补回`:`将恢复采集 ${pending?.symbol} 的逐笔成交，预计自 ${utc(effective)} UTC 起生效，首个分钟可能需要修复；当天 CVD 仍为空。`}</Dialog.Description>{error&&<p role="alert">{error}</p>}<p className="sg-muted">准确生效分钟以提交后的服务端回执为准。其他数据源保持采集。</p><div><button className="sg-button" disabled={saving} onClick={()=>setPending(undefined)}>取消</button><button className="sg-button" disabled={saving} onClick={()=>void save()}>{saving?'保存中…':'确认切换'}</button></div></Dialog.Content></Dialog.Portal></Dialog.Root>
  </section>;
}
