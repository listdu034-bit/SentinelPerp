// @vitest-environment jsdom
import { Profiler, useEffect, useState } from 'react';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { MarketMinutes } from './MarketMinutes';
import { SignalTable } from './Table';
import type { CrossSectionRow } from '../screener';

// Isolate the real TanStack core from viewport and tooltip measurement updates.
vi.mock('@tanstack/react-virtual',()=>({useVirtualizer:({count}:{count:number})=>({
  getVirtualItems:()=>Array.from({length:count},(_,index)=>({index,start:36+index*38})),
  getTotalSize:()=>count*38,scrollToIndex:()=>{},
})}));
vi.mock('../useTableHeight',()=>({useTableHeight:()=>({tableRef:()=>{},tableHeight:360})}));
vi.mock('./marketCells',()=>({clockMinute:(time:string)=>time,MarketCell:({row,field}:{row:CrossSectionRow;field:string})=><span>{String(row[field]??'—')}</span>}));
vi.mock('./Value',()=>({
  FinalRing:()=>null,
  SymbolLink:({row}:{row:CrossSectionRow})=><span>{row.symbol}</span>,
  Value:({row}:{row:CrossSectionRow})=><span>{String(row.price_change_pct_1h)}</span>,
}));
afterEach(cleanup);
const initial:CrossSectionRow[]=[0,1].map(i=>({
  symbol:i?'ETH-USDT-SWAP':'BTC-USDT-SWAP',time:`2026-11-14T12:0${i}:00Z`,is_final:true,
  price_close:100+i,price_change_pct_1h:i+1,price_change_pct_1h_status:'VALID',
}));
const scales={},sort={id:'price',order:'descend' as const},noop=()=>{};

it.each(['minutes','signal'] as const)('%s settles after new equal-content and equal-length data arrays',async(kind)=>{
  let commits=0;
  function Harness(){
    const [rows,setRows]=useState(initial);
    return <><button onClick={()=>setRows(previous=>[...previous])}>相同数据新引用</button>
      <button onClick={()=>setRows(previous=>previous.map((row,i)=>i?row:{...row,price_close:123,price_change_pct_1h:123}))}>相同行数新数据</button>
      <Profiler id={kind} onRender={()=>{
        commits++;
        // Make the main-branch microtask loop fail promptly instead of hanging CI.
        if(commits>12)throw new Error('TanStack automatic reset loop did not settle');
      }}>{kind==='minutes'?<MarketMinutes rows={rows} phone={false}/>:<SignalTable rows={rows} window="1h" priority={false} sort={sort} onSort={noop} onSelect={noop} onEnter={noop} scales={scales} total={rows.length}/>}</Profiler>
    </>;
  }
  const settle=()=>act(async()=>{for(let i=0;i<4;i++)await new Promise(resolve=>setTimeout(resolve,0));});
  const view=render(<Harness/>);await settle();
  for(const name of ['相同数据新引用','相同行数新数据']){
    commits=0;fireEvent.click(screen.getByRole('button',{name}));await settle();
    expect(commits).toBeLessThanOrEqual(3);
    // No pagination UI exists, so a data update needs only its parent commit.
    // This stronger assertion also catches SignalTable's old redundant reset.
    expect(commits).toBe(1);
    const settled=commits;await settle();expect(commits).toBe(settled);
  }
  expect(view.container.textContent).toContain('123');
});

it.each([false,true])('isolates React 18 passive no-op queue replay (guarded=%s)',async(guarded)=>{
  let commits=0;
  function PassiveReset({version}:{version:number}){
    const [value,setValue]=useState(60);
    useEffect(()=>{if(!guarded||value!==60)setValue(60);},[]);
    return <output>{version}:{value}</output>;
  }
  function Parent(){
    const [version,setVersion]=useState(0);
    return <><button onClick={()=>setVersion(v=>v+1)}>同步父更新</button>
      <Profiler id="passive-reset" onRender={()=>{commits++;if(commits>6)throw new Error('Passive reset did not settle');}}><PassiveReset version={version}/></Profiler></>;
  }
  const settle=()=>act(async()=>{for(let i=0;i<4;i++)await new Promise(resolve=>setTimeout(resolve,0));});
  render(<Parent/>);await settle();commits=0;
  fireEvent.click(screen.getByRole('button',{name:'同步父更新'}));await settle();
  // Eager bailout retains the mount effect's no-op DefaultLane update. The
  // click renders at SyncLane, skips it and schedules one further commit.
  expect(commits).toBe(guarded?1:2);
  const settled=commits;await settle();expect(commits).toBe(settled);
});
