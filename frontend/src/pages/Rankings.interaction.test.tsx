// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from 'vitest';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router-dom';
import MockAdapter from 'axios-mock-adapter';
import { m2Http } from '../m2';
import type { CrossSectionRow } from '../screener';
import Rankings from './Rankings';
const T='2026-11-16T10:42:00Z';
let width=1440,incomplete=true,mock:MockAdapter;
const clients:QueryClient[]=[];
const observers=new Map<Element,ResizeObserverCallback>();
function data(w:string):CrossSectionRow[] {
  if(w==='72h'&&incomplete)return Array.from({length:289},(_,i)=>({symbol:`R${i}-USDT-SWAP`,time:T,is_final:true,price_change_pct_72h:null,price_change_pct_72h_status:'ENDPOINT_MISSING',oi_change_pct_72h:null,oi_change_pct_72h_status:'ENDPOINT_MISSING',volume_usd_72h:null,delta_usd_72h:null,trade_status_72h:'INCOMPLETE',long_liq_usd_72h:null,short_liq_usd_72h:null,liq_status_72h:'INCOMPLETE'}));
  return ['BTC','ETH','SOL'].map((symbol,i)=>({symbol:symbol+'-USDT-SWAP',time:T,is_final:true,
    [`price_change_pct_${w}`]:[2,-3,0][i],[`price_change_pct_${w}_status`]:'VALID',
    [`volume_usd_${w}`]:i===0?null:100,[`delta_usd_${w}`]:i===0?null:10,[`trade_status_${w}`]:i===0?'INCOMPLETE':'VALID',
    [`oi_change_pct_${w}`]:i+1,[`oi_change_pct_${w}_status`]:'VALID',
    [`long_liq_usd_${w}`]:i===0?30:0,[`short_liq_usd_${w}`]:i===0?10:0,[`liq_status_${w}`]:'VALID'}));
}
beforeAll(()=>{
  vi.stubGlobal('ResizeObserver',class {
    constructor(private callback:ResizeObserverCallback){}
    observe(target:Element){observers.set(target,this.callback);if(target.classList.contains('rk-page'))this.callback([{target,contentRect:{width}} as ResizeObserverEntry],this as unknown as ResizeObserver);}
    unobserve(target:Element){observers.delete(target);}
    disconnect(){observers.clear();}
  });
});
afterAll(()=>vi.unstubAllGlobals());
beforeEach(()=>{
  width=1440;incomplete=true;
  vi.spyOn(HTMLElement.prototype,'clientWidth','get').mockImplementation(()=>width);
  mock=new MockAdapter(m2Http);
  mock.onGet('/features/cross-section').reply(config=>[200,data(config.params.windows.split(',')[0])]);
  mock.onGet('/analysis').reply(200,[]);
});
afterEach(()=>{cleanup();for(const client of clients)client.clear();clients.length=0;mock.restore();observers.clear();vi.restoreAllMocks();});
function mount(){
  const client=new QueryClient({defaultOptions:{queries:{retry:false},mutations:{retry:false}}});clients.push(client);
  return render(<QueryClientProvider client={client}><MemoryRouter><Rankings/></MemoryRouter></QueryClientProvider>);
}
async function show(w=1440){width=w;const view=mount();await screen.findByRole('heading',{name:'榜单',level:1});await waitFor(()=>expect(view.container.querySelector('.rk-board')).not.toBeNull());return view;}
it('reads only the cross-section and analysis APIs, showing six boards and contract links',async()=>{
  await show();
  for(const title of ['涨幅','跌幅','成交额','净流入','持仓增幅','清算额'])expect(screen.getByRole('region',{name:title+'榜'})).toBeTruthy();
  const gain=screen.getByRole('region',{name:'涨幅榜'});
  expect(within(gain).getByRole('link',{name:'BTC-USDT-SWAP'}).getAttribute('href')).toBe('/markets/BTC-USDT-SWAP');
  expect(within(gain).getByText('01')).toBeTruthy();
  const row=within(gain).getByRole('listitem');
  expect(within(row).getByText('—')).toBeTruthy();expect(row.textContent).not.toContain('$0');
  const liq=screen.getByRole('region',{name:'清算额榜'});
  expect(liq.querySelector<HTMLElement>('.rk-long')!.style.width).toBe('75%');
  expect(liq.querySelector<HTMLElement>('.rk-short')!.style.width).toBe('25%');
  expect(liq.textContent).toContain('多 $30.0');expect(liq.textContent).toContain('空 $10.0');
  expect(mock.history.get.every(request=>request.url==='/features/cross-section'||request.url==='/analysis')).toBe(true);
  expect(mock.history.get.find(request=>request.url==='/features/cross-section')!.params.windows).toBe('1h,24h');
});
it.each([[1200,'wide'],[1199,'medium'],[700,'medium'],[699,'phone']] as const)('uses measured container %s for %s layout',async(w,layout)=>{
  Object.defineProperty(window,'innerWidth',{configurable:true,value:2000});
  const view=await show(w);
  expect(view.container.querySelector('.rk-page')!.getAttribute('data-layout')).toBe(layout);
  expect(view.container.querySelectorAll('.rk-board')).toHaveLength(layout==='phone'?1:6);
});
it('switches one phone board at a time with tabs and keyboard navigation',async()=>{
  await show(390);
  expect(screen.queryByRole('button',{name:'分析'})).toBeNull();
  const tabs=screen.getByRole('tablist',{name:'榜单'});
  fireEvent.click(within(tabs).getByRole('tab',{name:'跌幅'}));
  const loss=screen.getByRole('tabpanel',{name:'跌幅'});
  expect(within(loss).getByRole('link',{name:'ETH-USDT-SWAP'})).toBeTruthy();
  expect(screen.queryByRole('tabpanel',{name:'涨幅'})).toBeNull();
  fireEvent.keyDown(within(tabs).getByRole('tab',{name:'跌幅'}),{key:'ArrowRight'});
  expect(screen.getByRole('tabpanel',{name:'成交额'})).toBeTruthy();
  const target=screen.getByRole('tab',{name:'成交额'});expect(document.activeElement).toBe(target);
});
it('shows the complete 72h exclusion explanation instead of ranked zeros',async()=>{
  const view=await show();
  fireEvent.click(screen.getByRole('radio',{name:'72h'}));
  expect(await screen.findAllByText('289 个合约 72h 状态不全，未参与排名')).toHaveLength(6);
  expect(view.container.querySelectorAll('.rk-board li')).toHaveLength(0);
  expect(screen.getAllByText('289 个状态不全未参与')).toHaveLength(6);
  expect(view.container.querySelectorAll('.rk-excluded')).toHaveLength(6);
});
it('disables every 72h analysis with the API limit reason',async()=>{
  incomplete=false;await show();fireEvent.click(screen.getByRole('radio',{name:'72h'}));
  await waitFor(()=>expect(mock.history.get.some(request=>request.params?.windows==='72h,24h')).toBe(true));
  await waitFor(()=>expect(screen.getAllByRole('button',{name:'分析'}).every(button=>button.hasAttribute('disabled'))).toBe(true));
  for(const button of screen.getAllByRole('button',{name:'分析'})){expect(button.getAttribute('title')).toBe('分析窗口最长 24h');fireEvent.click(button);}
  expect(mock.history.post).toHaveLength(0);
});
it('submits 15m at the board T and keeps duration-matched analysis links',async()=>{
  const task={id:'a1',symbol:'BTC-USDT-SWAP',start_time:'2026-11-16T09:42:00Z',end_time:T,status:'completed',result:null,error:null,created_at:T,updated_at:T};
  mock.onGet('/analysis').reply(200,[task]);mock.onPost('/analysis/create').reply(202,{...task,start_time:'2026-11-16T10:27:00Z',status:'pending'});
  await show();
  const gain=screen.getByRole('region',{name:'涨幅榜'});
  expect((await within(gain).findByRole('link',{name:'查看分析'})).getAttribute('href')).toBe('/feature-analysis?id=a1');
  fireEvent.click(screen.getByRole('radio',{name:'15m'}));
  await waitFor(()=>expect(within(screen.getByRole('region',{name:'涨幅榜'})).queryByRole('link',{name:'查看分析'})).toBeNull());
  fireEvent.click(within(screen.getByRole('region',{name:'涨幅榜'})).getByRole('button',{name:'分析'}));
  await waitFor(()=>expect(mock.history.post).toHaveLength(1));
  expect(JSON.parse(mock.history.post[0].data)).toEqual({symbol:'BTC-USDT-SWAP',start_time:'2026-11-16T10:27:00.000Z',end_time:'2026-11-16T10:42:00.000Z'});
  expect(await screen.findByText('已添加分析任务')).toBeTruthy();
});
it('keeps history selection and return-to-latest behavior',async()=>{
  await show();fireEvent.click(screen.getByRole('button',{name:'跟随最新'}));
  const input=await screen.findByLabelText('历史分钟');
  fireEvent.change(input,{target:{value:'2026-01-01T12:00'}});
  await waitFor(()=>expect(mock.history.get.some(request=>!!request.params?.time)).toBe(true));
  fireEvent.click(screen.getByRole('button',{name:'回到最新'}));
  await waitFor(()=>expect(mock.history.get.at(-1)?.params?.time).toBeUndefined());
});

it('reacts to container resize without using the window breakpoint',async()=>{
  const view=await show(1200);
  const resize=(next:number)=>act(()=>{
    width=next;
    for(const [target,callback] of observers)if(target.classList.contains('rk-page'))callback([{target,contentRect:{width}} as ResizeObserverEntry],{} as ResizeObserver);
  });
  resize(390);expect(view.container.querySelector('.rk-page')!.getAttribute('data-layout')).toBe('phone');
  expect(screen.getByRole('tablist',{name:'榜单'})).toBeTruthy();
  resize(700);expect(view.container.querySelector('.rk-page')!.getAttribute('data-layout')).toBe('medium');
  expect(view.container.querySelectorAll('.rk-board')).toHaveLength(6);
});
