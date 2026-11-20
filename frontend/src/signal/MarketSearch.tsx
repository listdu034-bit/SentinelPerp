import { useEffect, useRef, useState, type FormEvent } from 'react';
import { useNavigate } from 'react-router-dom';
import { resolveMarket } from './marketData';
import { Icon } from './Value';

/** Keep keystrokes local: the chart and minute table do not own search state. */
export function MarketSearch({symbol}:{symbol:string}) {
  const navigate=useNavigate(),searchRef=useRef<HTMLInputElement>(null);
  const [search,setSearch]=useState(''),[error,setError]=useState('');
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
  return <form className="mk-search-form" onSubmit={submit}><label className="sg-search mk-search"><Icon kind="search"/><input ref={searchRef} aria-label="切换合约" placeholder="切换合约，如 ETH" value={search} onChange={event=>{setSearch(event.target.value.toUpperCase());setError('');}} aria-invalid={!!error} aria-describedby={error?'market-search-error':undefined}/><kbd>/</kbd></label>{error&&<p role="alert" id="market-search-error">{error}</p>}</form>;
}
