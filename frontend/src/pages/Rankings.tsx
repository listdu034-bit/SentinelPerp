import { useRef, useState } from 'react';
import { Link } from 'react-router-dom';
import * as Tooltip from '@radix-ui/react-tooltip';
import { isAxiosError } from 'axios';
import { activeTask, demoMode, useAnalyses, useCreateAnalysis } from '../m2';
import { errorMessage } from '../api';
import { useCrossSection, metrics, type FocusWindow } from '../screener';
import ContractName from '../components/ContractName';
import { TimeControl, Windows } from '../signal/Controls';
import { localMinute } from '../signal/data';
import { boardLayoutForWidth, useContainerWidth } from '../signal/layout';
import { boardDefinitions, liquidationBar, rankingBoards, rankingTask, secondaryText, type BoardId, type RankingBoard } from '../signal/rankings';
import { taskLabel } from '../labels';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/rankings.css';

export default function Rankings() {
  const {containerRef,width}=useContainerWidth();
  const layout=width===null?'measuring':boardLayoutForWidth(width),phone=layout==='phone';
  const [window,setWindow]=useState<FocusWindow>('1h'),[time,setTime]=useState<string>();
  const [active,setActive]=useState<BoardId>('gain');
  const [notice,setNotice]=useState<{error:boolean;text:string}>();
  const tabs=useRef<(HTMLButtonElement|null)[]>([]);
  const query=useCrossSection(time,window),tasks=useAnalyses(),create=useCreateAnalysis();
  const boards=rankingBoards(query.data??[],window),stamp=query.data?.[0]?.time;
  const notFound=query.isError&&isAxiosError(query.error)&&query.error.response?.status===404;
  const money=metrics(window).find(metric=>metric.id==='volume')!.format;
  const analysis=(symbol:string)=>{
    const task=rankingTask(tasks.data??[],symbol,window);
    const disabled=window==='72h'||!stamp||create.isPending||!!(task&&activeTask(task));
    return <div className="rk-actions"><span title={window==='72h'?'分析窗口最长 24h':undefined}><button className="rk-analysis" disabled={disabled} title={window==='72h'?'分析窗口最长 24h':undefined}
      onClick={()=>{if(window==='72h'||!stamp)return;setNotice(undefined);create.mutate({symbol,timeframe:window,endTime:stamp},{onSuccess:()=>setNotice({error:false,text:'已添加分析任务'}),onError:error=>setNotice({error:true,text:errorMessage(error)})});}}>{create.isPending&&create.variables?.symbol===symbol?'提交中…':'分析'}</button></span>
      {task&&<Link title={taskLabel(task.status)} to={`/feature-analysis?id=${encodeURIComponent(task.id)}`}>查看分析</Link>}
    </div>;
  };
  const panel=(board:RankingBoard)=><section key={board.id} className="sg-panel rk-board" aria-label={`${board.title}榜`} role={phone?'tabpanel':undefined} id={`rk-panel-${board.id}`} aria-labelledby={phone?`rk-tab-${board.id}`:undefined} tabIndex={phone?0:undefined}>
    <div className="rk-board-heading"><h2>{board.title}<span>{window} · {board.unit}</span></h2><span className={board.excluded?'rk-excluded':''}>{board.excluded?`${board.excluded} 个状态不全未参与`:`参与 ${board.participants}/${board.total}`}</span></div>
    {board.top.length?<ol>{board.top.map((item,index)=>{
      const split=liquidationBar(item,board.maximum);
      return <li key={item.row.symbol} data-symbol={item.row.symbol}>
        <span className="rk-rank sg-number">{String(index+1).padStart(2,'0')}</span>
        <div className="rk-contract"><Link aria-label={item.row.symbol} to={`/markets/${encodeURIComponent(item.row.symbol)}`}><ContractName symbol={item.row.symbol}/></Link>
          <div className={`rk-bar rk-bar-${board.tone||'accent'}`} aria-hidden="true">{board.id==='liq'?<><i className="rk-long" style={{width:`${split.long}%`}}/><i className="rk-short" style={{width:`${split.short}%`}}/></>:<i style={{width:`${board.maximum?Math.abs(item.value)/board.maximum*100:0}%`}}/>}</div>
        </div>
        <div className="rk-values sg-number"><strong className={board.tone?`sg-${board.tone}`:''}>{board.id==='liq'?money(item.value):board.primary.format(item.value)}</strong>
          <small>{board.id==='liq'?<><span className="sg-down">多 {money(item.long!)}</span><span> · </span><span className="sg-up">空 {money(item.short!)}</span></>:<><span>{board.secondary==='volume'?'成交额':'价格'}</span> <span>{secondaryText(item,board.secondaryMetric!)}</span></>}</small>
        </div>
        {!phone&&analysis(item.row.symbol)}
      </li>;
    })}</ol>:<p className="rk-empty">{board.empty}</p>}
  </section>;
  return <Tooltip.Provider delayDuration={180}><div className={`sg rk-page rk-${layout}`} ref={containerRef} data-layout={layout}>
    {demoMode&&<p className="sg-demo" role="status">演示模式 · 所有数据为模拟结果</p>}
    <div className="rk-heading"><div><h1>榜单</h1><p>OKX USDT 永续 · 每分钟最终结果 · T <span className="sg-number">{localMinute(stamp??time)}</span>（本地时间）· 各榜前 10</p></div><div className="rk-controls"><Windows label="榜单窗口" value={window} onChange={value=>{setWindow(value);setNotice(undefined);}}/><TimeControl time={time} onChange={setTime}/></div></div>
    {notice&&<p className={notice.error?'rk-error':'rk-feedback'} role={notice.error?'alert':'status'}>{notice.text}</p>}
    {tasks.isError&&<div className="sg-inline-error" role="alert"><p>分析任务读取失败：{errorMessage(tasks.error)}</p><button className="sg-button" onClick={()=>void tasks.refetch()}>重试分析任务</button></div>}
    {query.isPending||width===null?<div className="sg-panel rk-loading" role="status">加载榜单…</div>:query.isError?<div className="sg-inline-error sg-panel" role="alert"><p>{notFound?'最近 30 分钟没有已 final 的特征分钟，采集或计算可能中断':errorMessage(query.error)}</p>{notFound?<Link to="/status">系统状态</Link>:<button className="sg-button" onClick={()=>void query.refetch()}>重试</button>}</div>:<>
      {phone&&<div className="rk-tabs" role="tablist" aria-label="榜单">{boardDefinitions.map((board,index)=><button key={board.id} ref={node=>{tabs.current[index]=node;}} type="button" role="tab" id={`rk-tab-${board.id}`} aria-controls={`rk-panel-${board.id}`} aria-selected={active===board.id} tabIndex={active===board.id?0:-1} onClick={()=>setActive(board.id)} onKeyDown={event=>{
        const next=event.key==='Home'?0:event.key==='End'?boards.length-1:event.key==='ArrowRight'?(index+1)%boards.length:event.key==='ArrowLeft'?(index+boards.length-1)%boards.length:undefined;
        if(next!==undefined){event.preventDefault();setActive(boards[next].id);tabs.current[next]?.focus();tabs.current[next]?.scrollIntoView?.({block:'nearest',inline:'nearest'});}
      }}>{board.title}</button>)}</div>}
      <div className="rk-grid">{(phone?boards.filter(board=>board.id===active):boards).map(panel)}</div>
      <p className="rk-footnote">只有该窗口状态为有效的合约参与排名；不全、过期、缺失等状态不计为 0，按榜单分别计数。清算条：<span className="sg-down">多头</span> / <span className="sg-up">空头</span>。点击合约进入合约详情；“分析”沿用旧榜单的分析任务。</p>
    </>}
  </div></Tooltip.Provider>;
}
