import { useEffect, useMemo, useRef, useState, type FormEvent } from 'react';
import * as Tooltip from '@radix-ui/react-tooltip';
import * as ToggleGroup from '@radix-ui/react-toggle-group';
import { useNavigate, useParams } from 'react-router-dom';
import { useCandles, errorMessage } from '../api';
import { compact, percent, price } from '../format';
import { windowChange } from '../rankingWindow';
import CandleChart from '../components/CandleChart';
import { useContainerWidth } from '../signal/layout';
import { CurrentMinute, RollingCard } from '../signal/MarketCards';
import { MarketMinutes } from '../signal/MarketMinutes';
import { clockMinute, MarketCell } from '../signal/marketCells';
import { marketTier, newestFinal, newestFirst, resolveMarket, useMinuteRows } from '../signal/marketData';
import { Icon } from '../signal/Value';
import type { CandleResponse, Interval } from '../types';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/market.css';

export function dailyQuote(rows: CandleResponse[]) {
  const sorted = [...rows]
    .sort((a, b) => Date.parse(a.time) - Date.parse(b.time)).slice(-24);
  if (sorted.length !== 24 || sorted.some((row, i) =>
    !Number.isFinite(Date.parse(row.time)) ||
    ![row.open, row.high, row.low, row.close, row.volume].every(Number.isFinite) ||
    (i > 0 && Date.parse(row.time) - Date.parse(sorted[i - 1].time) !== 3600000))) {
    return null;
  }
  return {
    open: sorted[0].open,
    high: Math.max(...sorted.map(row => row.high)),
    low: Math.min(...sorted.map(row => row.low)),
    volume: sorted.reduce((sum, row) => sum + row.volume, 0),
    change: windowChange(sorted, 24),
  };
}


function Notice({query}:{query:{isError:boolean;error:unknown;refetch:()=>unknown}}) {
  return query.isError?<div className="mk-error" role="alert">数据暂时不可用：{errorMessage(query.error)} <button className="sg-button" onClick={()=>void query.refetch()}>重试</button></div>:null;
}
export default function Market() {
  const {symbol='BTC-USDT-SWAP'}=useParams();
  const navigate=useNavigate(),searchRef=useRef<HTMLInputElement>(null);
  const [interval,setIntervalValue]=useState<Interval>('1m');
  const [search,setSearch]=useState(''),[error,setError]=useState('');
  const [now,setNow]=useState(Date.now);
  const {containerRef,width}=useContainerWidth();
  const tier=width===null?'measuring':marketTier(width),phone=tier==='phone';
  const candles=useCandles(symbol,interval),hourly=useCandles(symbol,'1h'),features=useMinuteRows(symbol);
  const minutes=useMemo(()=>newestFirst(features.data??[]),[features.data]);
  const current=minutes[0],final=newestFinal(minutes,now);
  const rows=candles.data?.items??[];
  const latest=rows.slice().sort((a,b)=>Date.parse(b.time)-Date.parse(a.time))[0];
  const daily=dailyQuote(hourly.data?.items??[]),change=daily?.change;
  const tone=change!=null&&change>0?'sg-up':change!=null&&change<0?'sg-down':'';
  useEffect(()=>{const timer=window.setInterval(()=>setNow(Date.now()),60000);return()=>clearInterval(timer);},[]);
  useEffect(()=>{setSearch('');setError('');},[symbol]);
  useEffect(()=>{
    const shortcut=(event:KeyboardEvent)=>{
      if(event.key!=='/'||event.ctrlKey||event.altKey||event.metaKey||document.querySelector('[role="dialog"]'))return;
      if(event.target instanceof HTMLElement&&event.target.closest('input,textarea,select,[contenteditable="true"]'))return;
      event.preventDefault();searchRef.current?.focus();
    };
    window.addEventListener('keydown',shortcut);return()=>window.removeEventListener('keydown',shortcut);
  },[]);
  const submit=(event:FormEvent)=>{event.preventDefault();const next=resolveMarket(search);
    if(!next){setError('请输入有效合约代码，例如 ETH 或 ETH-USDT-SWAP。');return;}
    setError('');navigate('/markets/'+encodeURIComponent(next));
  };
  return <Tooltip.Provider delayDuration={180}><div className={'sg mk-page mk-'+tier} data-layout={tier} ref={containerRef}><div className="mk-inner">
    <header className="mk-header" aria-label="合约行情">
      <div className="mk-quote"><div className="mk-identity"><h1>{symbol}</h1><span className="sg-tag">USDT 永续</span></div><div className={'mk-last '+tone}><strong>{price(latest?.close)}</strong><span>{change==null?'—':(change>0?'▲ ':change<0?'▼ ':'· ')+percent(change)} <small>24h</small></span></div></div>
      <dl className="mk-stats"><div><dt>24h 高</dt><dd>{price(daily?.high)}</dd></div><div><dt>24h 低</dt><dd>{price(daily?.low)}</dd></div><div><dt>24h 成交量（张）</dt><dd>{compact(daily?.volume)}</dd></div><div><dt>资金费率</dt><dd>{current?<MarketCell row={current} field="funding_rate"/>:'—'}</dd></div><div><dt>持仓（张）</dt><dd>{current?<MarketCell row={current} field="oi"/>:'—'}</dd></div></dl>
      <div className="mk-header-right"><span className="mk-latest-final">最新 final <b>{final?clockMinute(final.time):'—'}</b></span><form className="mk-search-form" onSubmit={submit}><label className="sg-search mk-search"><Icon kind="search"/><input ref={searchRef} aria-label="切换合约" placeholder="切换合约，如 ETH" value={search} onChange={event=>{setSearch(event.target.value.toUpperCase());setError('');}} aria-invalid={!!error} aria-describedby={error?'market-search-error':undefined}/><kbd>/</kbd></label>{error&&<p role="alert" id="market-search-error">{error}</p>}</form></div>
    </header>
    {!/^[A-Z0-9]+-USDT-SWAP$/.test(symbol)&&<p className="mk-error" role="alert">请输入有效合约代码，例如 BTC-USDT-SWAP。</p>}
    <Notice query={candles}/><Notice query={hourly}/><Notice query={features}/>
    {tier==='measuring'?<p role="status">加载合约布局…</p>:<div className="mk-grid">
      <section className="sg-panel mk-chart-panel" aria-label="K 线"><div className="mk-chart-toolbar"><ToggleGroup.Root className="sg-windows" type="single" aria-label="K 线周期" value={interval} onValueChange={next=>{if(next)setIntervalValue(next as Interval);}}>{(['1m','5m','1h','1d'] as const).map(value=><ToggleGroup.Item key={value} value={value}>{value}</ToggleGroup.Item>)}</ToggleGroup.Root><span>空心为涨 · 实心为跌 · 本地时间</span><div className="mk-strip-legend" aria-label="分钟质量图例"><span><i className="mk-strip-complete"/>完整</span><span><i className="mk-strip-partial"/>不全</span><span><i className="mk-strip-missing"/>缺失</span><span><i className="mk-strip-pending"/>未 final</span></div></div>
        {rows.length?<CandleChart rows={rows} quality={minutes} height={phone?300:402}/>:<p className="mk-empty" role={candles.isPending?'status':undefined}>{candles.isPending?'加载 K 线…':'当前窗口没有 K 线数据'}</p>}
      </section>
      <aside className="mk-rail" aria-label="滚动窗口与当前分钟"><RollingCard symbol={symbol} time={final?.time} phone={phone}/><CurrentMinute row={current}/></aside>
      <div className="mk-table-slot">{features.isPending&&!features.data?<p role="status">加载分钟结果…</p>:<MarketMinutes rows={minutes} phone={phone}/>}</div>
    </div>}
  </div></div></Tooltip.Provider>;
}
