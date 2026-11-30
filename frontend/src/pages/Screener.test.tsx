// @vitest-environment jsdom
import { http } from '../api';
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeAll, beforeEach, expect, it, vi } from 'vitest';
import { MemoryRouter, useLocation } from 'react-router-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import { AxiosError } from 'axios';
import { m2Http } from '../m2';
import { mockRequest } from '../m2Mock';
import { metrics, type CrossSectionRow } from '../screener';
const state=vi.hoisted(()=>({data:[] as CrossSectionRow[],pending:false,error:null as unknown,calls:[] as unknown[][],tableCommits:0,scaleCalls:0,guardTable:false}));
vi.mock('../screener',async original=>{
  const module=await original<typeof import('../screener')>();
  return {...module,p95:(...args:Parameters<typeof module.p95>)=>{state.scaleCalls++;return module.p95(...args);},useCrossSection:(...args:unknown[])=>{state.calls.push(args);return {data:state.data,isPending:state.pending,isError:!!state.error,error:state.error,refetch:vi.fn()};}};
});
vi.mock('../signal/Table',async original=>{
  const module=await original<typeof import('../signal/Table')>(),{Profiler}=await import('react');
  return {...module,SignalTable:(props:Parameters<typeof module.SignalTable>[0])=><Profiler id="screener-table" onRender={()=>{state.tableCommits++;if(state.guardTable&&state.tableCommits>12)throw new Error('SignalTable did not settle');}}><module.SignalTable {...props}/></Profiler>};
});
import Screener from './Screener';
vi.setConfig({testTimeout:30000});
let mock:MockAdapter;
const clients:QueryClient[]=[];
let containerWidth=1440;
const observers=new Map<Element,ResizeObserverCallback>();
function resizeContainer(width:number){
  containerWidth=width;
  for(const [target,callback] of observers) if(target.classList.contains('sg-page')) callback([{target,contentRect:{width}} as ResizeObserverEntry],{} as ResizeObserver);
}
beforeAll(()=>{
  global.ResizeObserver=class {
    private targets=new Set<Element>();
    constructor(private callback:ResizeObserverCallback){}
    observe(target:Element){this.targets.add(target);observers.set(target,this.callback);if(target.classList.contains('sg-page'))this.callback([{target,contentRect:{width:containerWidth}} as ResizeObserverEntry],this as unknown as ResizeObserver);}
    unobserve(target:Element){this.targets.delete(target);if(observers.get(target)===this.callback)observers.delete(target);}
    disconnect(){for(const target of this.targets)this.unobserve(target);}
  };
  window.PointerEvent=MouseEvent as typeof PointerEvent;
  HTMLElement.prototype.hasPointerCapture=()=>false;
  HTMLElement.prototype.setPointerCapture=()=>{};
  HTMLElement.prototype.releasePointerCapture=()=>{};
  HTMLElement.prototype.scrollIntoView=()=>{};
  HTMLElement.prototype.scrollTo=()=>{};
  Object.defineProperty(HTMLElement.prototype,'clientHeight',{configurable:true,get(){return parseFloat((this as HTMLElement).style.height)||0;}});
  Object.defineProperty(HTMLElement.prototype,'clientWidth',{configurable:true,get(){return (this as HTMLElement).classList.contains('sg-table-scroll')?1100:0;}});
});
let modesMock:MockAdapter;
beforeEach(()=>{modesMock=new MockAdapter(http);modesMock.onGet('/collection/modes').reply(200,{time:new Date().toISOString(),reference_symbols:[],history:[]});state.tableCommits=0;state.scaleCalls=0;state.guardTable=false;containerWidth=1440;Object.defineProperty(window,'innerWidth',{configurable:true,value:2000});Object.defineProperty(window,'innerHeight',{configurable:true,value:900});mock=new MockAdapter(m2Http);mock.onGet(/\/features\/[^/]+\/rolling/).reply(async config=>[200,await mockRequest('get',config.url!,config.params)]);});
afterEach(()=>{cleanup();modesMock.restore();for(const client of clients)client.clear();clients.length=0;mock.restore();state.data=[];state.pending=false;state.error=null;state.calls=[];observers.clear();});
function Location(){return <output aria-label="location">{useLocation().pathname}</output>;}
function mount(){const client=new QueryClient({defaultOptions:{queries:{retry:false}}});clients.push(client);return render(<QueryClientProvider client={client}><MemoryRouter><Screener/><Location/></MemoryRouter></QueryClientProvider>);}
async function show(width=1440){containerWidth=width;state.data=await mockRequest('get','/features/cross-section',{windows:'1h,24h'}) as CrossSectionRow[];return mount();}
const symbols=(root:HTMLElement)=>[...root.querySelectorAll('[data-symbol]')].map(element=>element.getAttribute('data-symbol'));
it('renders the desktop headless grid, neutral valid zero, non-final ring and valid-only pulse',async()=>{
  const view=await show();const grid=screen.getByRole('grid');
  expect(within(grid).getByRole('columnheader',{name:/买深度/})).toBeTruthy();
  expect(within(grid).getByRole('columnheader',{name:/多头清算/})).toBeTruthy();
  expect(view.container.querySelector('[data-symbol="SOL-USDT-SWAP"] [aria-label="该分钟尚未 final，数值可能修订"]')).toBeTruthy();
  expect(screen.getByLabelText('市场脉搏').textContent).toContain('有效 8/12');
  expect(within(grid).getAllByText('+0.00%')[0].classList.contains('sg-up')).toBe(false);
  expect(screen.getByRole('radiogroup',{name:'截面窗口'})).toBeTruthy();
  await waitFor(()=>expect(mock.history.get).toHaveLength(1));
  expect(mock.history.get[0].url).toBe('/features/TON-USDT-SWAP/rolling');
  expect(mock.history.get[0].params).toEqual({start:state.data[0].time,end:state.data[0].time});
  expect(state.calls.at(-1)).toEqual([undefined,'1h']);
});
it('sorts via headers, keeping invalid rows last in both directions',async()=>{
  await show();const grid=screen.getByRole('grid');
  expect(symbols(grid).at(-1)).toBe('XRP-USDT-SWAP');
  fireEvent.click(within(grid).getByRole('button',{name:/价格变化/}));
  expect(symbols(grid)[0]).toBe('ARB-USDT-SWAP');
  expect(symbols(grid).at(-1)).toBe('XRP-USDT-SWAP');
  fireEvent.click(within(grid).getByRole('button',{name:/价格变化/}));
  expect(symbols(grid)[0]).toBe('TON-USDT-SWAP');
});
it('moves keyboard selection and Enter opens the selected market',async()=>{
  state.data=['A-USDT-SWAP','BTC-USDT-SWAP','C-USDT-SWAP'].map((symbol,i)=>({symbol,time:'2026-11-14T05:00:00Z',is_final:true,price_change_pct_1h:3-i,price_change_pct_1h_status:'VALID'}));
  mount();const grid=screen.getByRole('grid');grid.focus();
  fireEvent.keyDown(grid,{key:'ArrowDown'});
  expect(grid.querySelector('[data-symbol="BTC-USDT-SWAP"]')?.getAttribute('aria-selected')).toBe('true');
  fireEvent.keyDown(grid,{key:'ArrowDown'});
  expect(grid.querySelector('[data-symbol="C-USDT-SWAP"]')?.getAttribute('aria-selected')).toBe('true');
  fireEvent.keyDown(grid,{key:'ArrowUp'});
  fireEvent.keyDown(grid,{key:'Enter'});
  expect(screen.getByLabelText('location').textContent).toBe('/markets/BTC-USDT-SWAP');
});
it('shows tablet priorities and opens hidden fields in the inspector sheet',async()=>{
  await show(900);const grid=screen.getByRole('grid');
  expect(within(grid).queryByRole('columnheader',{name:/买深度/})).toBeNull();
  expect(within(grid).queryByRole('columnheader',{name:/多头清算/})).toBeNull();
  expect(within(grid).getByRole('columnheader',{name:/成交额/})).toBeTruthy();
  expect(screen.queryByRole('dialog')).toBeNull();
  fireEvent.click(grid.querySelector('[data-symbol="ETH-USDT-SWAP"]')!);
  const dialog=await screen.findByRole('dialog',{name:'合约透视'});
  expect(await within(dialog).findByText('买深度 %')).toBeTruthy();
  expect(await within(dialog).findByText('多头清算 · 1h')).toBeTruthy();
  expect(within(dialog).getByText('空头清算 · 1h')).toBeTruthy();
  expect(await within(dialog).findByText('历史不足')).toBeTruthy();
  expect(mock.history.get[0].url).toBe('/features/ETH-USDT-SWAP/rolling');
  fireEvent.click(within(dialog).getByRole('button',{name:'关闭合约透视'}));
  await waitFor(()=>expect(screen.queryByRole('dialog')).toBeNull());
});
it('uses phone cards and Radix sort selection, then opens a full-screen inspector on card tap',async()=>{
  const view=await show(390);expect(screen.queryByRole('grid')).toBeNull();
  const list=screen.getByLabelText('市场截面列表');
  expect(symbols(list).at(-1)).toBe('XRP-USDT-SWAP');
  fireEvent.click(screen.getByLabelText('切换为升序'));
  expect(symbols(list)[0]).toBe('ARB-USDT-SWAP');
  fireEvent.click(screen.getByRole('combobox',{name:'排序'}));
  const option=await screen.findByRole('option',{name:'OI 变化'});
  fireEvent.click(option);
  await waitFor(()=>expect(screen.getByRole('combobox',{name:'排序'}).textContent).toContain('OI 变化'));
  fireEvent.click(screen.getByRole('button',{name:'查看 DOGE-USDT-SWAP 合约透视'}));
  const dialog=await screen.findByRole('dialog',{name:'合约透视'});
  expect(dialog.classList.contains('sg-sheet-phone')).toBe(true);
  expect(await within(dialog).findByText('买深度 %')).toBeTruthy();
});
it('limits phone rows to 60 and shows more in batches',async()=>{
  containerWidth=390;
  const source=await mockRequest('get','/features/cross-section',{windows:'1h,24h'}) as CrossSectionRow[];
  state.data=Array.from({length:130},(_,i)=>({...source[0],symbol:`TEST${i}-USDT-SWAP`}));mount();
  const list=screen.getByLabelText('市场截面列表');expect(symbols(list)).toHaveLength(60);
  fireEvent.click(screen.getByRole('button',{name:/显示更多/}));expect(symbols(list)).toHaveLength(120);
});
it.each(['24h','72h'] as const)('shows long-window columns, old API missing cells and rolling sums for %s',async window=>{
  await show();fireEvent.click(screen.getByRole('radio',{name:window}));
  const grid=screen.getByRole('grid');
  expect(within(grid).getByRole('columnheader',{name:/成交额/})).toBeTruthy();
  expect(within(grid).getByRole('columnheader',{name:/净流入/})).toBeTruthy();
  expect(within(grid).getByRole('columnheader',{name:/多头清算/})).toBeTruthy();
  const columns=within(grid).getAllByRole('columnheader');
  const volumeIndex=columns.findIndex(column=>column.textContent?.includes('成交额'));
  const first=grid.querySelector('[data-symbol="BTC-USDT-SWAP"]')! as HTMLElement;
  expect(within(first).getAllByRole('gridcell')[volumeIndex].textContent).toBe('—');
  const matrix=await screen.findByRole('table');
  for(const [id,label] of [['volume','成交额'],['delta','净流入']]){
    const cells=within(matrix).getByRole('rowheader',{name:label}).closest('tr')!.children;
    for(const [w,index,n] of [['24h',4,1440],['72h',5,4320]] as const){
      const field=metrics(w).find(metric=>metric.id===id)!;
      await waitFor(()=>expect(cells[index].textContent).toBe(field.format(n*1931)));
    }
  }
  for(const [id,label] of [['longLiq','多头清算'],['shortLiq','空头清算']]){
    const field=metrics(window).find(metric=>metric.id===id)!;
    const line=screen.getByText(label+' · '+window).parentElement!;
    expect(line.textContent).toContain(field.format((window==='24h'?1440:4320)*1931));
  }
  expect(screen.getByLabelText('市场脉搏').textContent).not.toContain('NaN');
});
it('does not refetch the cached rolling point when only the window changes',async()=>{
  await show();await screen.findByText('84.6');expect(mock.history.get).toHaveLength(1);
  fireEvent.click(screen.getByRole('radio',{name:'6h'}));
  expect(await screen.findByText('84.6')).toBeTruthy();expect(mock.history.get).toHaveLength(1);
});
it('keeps the default symbol when the window and sort change',async()=>{
  await show();
  const grid=screen.getByRole('grid');
  const pinned='TON-USDT-SWAP';
  expect(grid.querySelector(`[data-symbol="${pinned}"]`)?.getAttribute('aria-selected')).toBe('true');
  await waitFor(()=>expect(mock.history.get.map(request=>request.url)).toEqual(['/features/TON-USDT-SWAP/rolling']));
  fireEvent.click(within(grid).getByRole('button',{name:/价格变化/}));
  fireEvent.click(screen.getByRole('radio',{name:'6h'}));
  expect(symbols(grid)[0]).not.toBe(pinned);
  expect(grid.querySelector(`[data-symbol="${pinned}"]`)?.getAttribute('aria-selected')).toBe('true');
  expect(mock.history.get.map(request=>request.url)).toEqual(['/features/TON-USDT-SWAP/rolling']);
});
it('pins an aligned historical minute via native input and can return to latest',async()=>{
  await show();fireEvent.click(screen.getByRole('button',{name:'跟随最新'}));
  const input=await screen.findByLabelText('历史分钟');expect(input.getAttribute('step')).toBe('60');expect(input.getAttribute('max')).toBeTruthy();
  fireEvent.change(input,{target:{value:'2000-01-01T12:34'}});
  expect(state.calls.at(-1)?.[0]).toBe(new Date('2000-01-01T12:34').toISOString());
  fireEvent.click(screen.getByRole('button',{name:'回到最新'}));expect(state.calls.at(-1)).toEqual([undefined,'1h']);
});
it('focuses search on slash, does not steal typing, and filters case-insensitively',async()=>{
  await show(390);fireEvent.keyDown(document.body,{key:'/'});
  const input=await screen.findByLabelText('搜索合约');expect(document.activeElement).toBe(input);
  fireEvent.change(input,{target:{value:'bTc'}});
  expect(symbols(screen.getByLabelText('市场截面列表'))).toEqual(['BTC-USDT-SWAP']);
  fireEvent.keyDown(input,{key:'/'});expect(document.activeElement).toBe(input);
});
it('shows new loading/empty/404 states with a system-status link',async()=>{
  state.pending=true;const view=mount();expect(screen.getByRole('status',{name:'加载市场截面'})).toBeTruthy();
  state.pending=false;view.rerender(<QueryClientProvider client={clients[0]}><MemoryRouter><Screener/><Location/></MemoryRouter></QueryClientProvider>);
  expect(screen.getByText('该分钟没有特征数据')).toBeTruthy();
  expect(screen.getByText('最终分钟可能尚未计算完成').classList.contains('sg-muted')).toBe(true);
  expect(screen.getByRole('link',{name:'系统状态'}).getAttribute('href')).toBe('/status');
  state.error=new AxiosError('404',undefined,undefined,undefined,{status:404} as never);
  view.rerender(<QueryClientProvider client={clients[0]}><MemoryRouter><Screener/><Location/></MemoryRouter></QueryClientProvider>);
  expect(screen.getByRole('alert').textContent).toContain('最近 30 分钟没有已 final 的特征分钟，采集或计算可能中断');
  expect(screen.getByRole('link',{name:'系统状态'}).getAttribute('href')).toBe('/status');
});

it('has a single table focus stop and tablet Enter opens its inspector sheet',async()=>{
  await show(900);const grid=screen.getByRole('grid');
  expect(grid.tabIndex).toBe(0);
  expect(grid.querySelectorAll('a:not([tabindex="-1"]),button:not([tabindex="-1"]),[tabindex="0"]')).toHaveLength(0);
  fireEvent.keyDown(grid,{key:'Enter'});
  const dialog=await screen.findByRole('dialog',{name:'合约透视'});
  fireEvent.keyDown(dialog,{key:'Enter'});
  expect(screen.getByLabelText('location').textContent).toBe('/markets/TON-USDT-SWAP');
});
it('keeps slash search working after a sheet closes on resizing to desktop',async()=>{
  await show(390);fireEvent.click(screen.getByRole('button',{name:'查看 BTC-USDT-SWAP 合约透视'}));
  await screen.findByRole('dialog');
  act(()=>resizeContainer(1440));
  await waitFor(()=>expect(screen.queryByRole('dialog')).toBeNull());
  fireEvent.keyDown(window,{key:'/'});
  expect(document.activeElement).toBe(screen.getByLabelText('搜索合约'));
});
it('shows the histogram center bins and median marker with a descriptive accessible summary',async()=>{
  const view=await show();
  const histogram=screen.getByRole('img',{name:/个有效价格变化/});
  expect(histogram.querySelectorAll('.sg-bin-neutral')).toHaveLength(2);
  expect(histogram.querySelectorAll(':scope > span')).toHaveLength(48);
  expect(histogram.querySelector('.sg-median-marker')).toBeTruthy();
  expect(histogram.getAttribute('aria-label')).toContain('≤−6%至≥+6%');
});

it.each([
  [1440,'inline',true,true],
  [1439,'full',true,false],
  [1360,'full',true,false],
  [1040,'full',true,false],
  [1039,'priority',false,false],
  [700,'priority',false,false],
  [699,'phone',false,false],
] as const)('uses measured content width %i for %s layout independently of the viewport',async(width,layout,full,inline)=>{
  const view=await show(width);
  expect(window.innerWidth).toBe(2000);
  expect(view.container.querySelector('.sg-page')?.getAttribute('data-layout')).toBe(layout);
  expect(!!view.container.querySelector('.sg-inspector-panel')).toBe(inline);
  if(layout==='phone'){
    expect(screen.queryByRole('grid')).toBeNull();expect(screen.getByLabelText('市场截面列表')).toBeTruthy();
  }else{
    const grid=screen.getByRole('grid');
    expect(!!within(grid).queryByRole('columnheader',{name:/买深度/})).toBe(full);
    expect(!!within(grid).queryByRole('columnheader',{name:/多头清算/})).toBe(full);
    expect(within(grid).getByRole('columnheader',{name:/成交额/})).toBeTruthy();
    if(!inline){fireEvent.click(grid.querySelector('[data-symbol="BTC-USDT-SWAP"]')!);await screen.findByRole('dialog',{name:'合约透视'});}
  }
});
it.each([[1200,1010],[900,658]] as const)('shares a flexible header/body grid at content width %i with only the real column minimum',async(width,minimum)=>{
  await show(width);const grid=screen.getByRole('grid');
  const header=grid.querySelector<HTMLElement>('.sg-table-head [role="row"]')!;
  const row=grid.querySelector<HTMLElement>('.sg-data-row')!;
  expect(header.style.gridTemplateColumns).toBe(row.style.gridTemplateColumns);
  expect(header.style.gridTemplateColumns).toContain('44px minmax(150px,1.3fr)');
  expect(header.style.gridTemplateColumns).toContain('minmax(112px,1fr)');
  expect(grid.querySelector<HTMLElement>('.sg-table-head')!.style.minWidth).toBe(`${minimum}px`);
  expect(grid.querySelector<HTMLElement>('.sg-table-body')!.style.minWidth).toBe(`${minimum}px`);
  expect(grid.querySelector<HTMLElement>('.sg-table-body')!.style.width).toBe('100%');
});
it('responds to container changes through all four layouts without a viewport resize',async()=>{
  const view=await show(1440);
  for(const [width,layout] of [[1200,'full'],[900,'priority'],[390,'phone'],[1440,'inline']] as const){
    act(()=>resizeContainer(width));
    expect(view.container.querySelector('.sg-page')?.getAttribute('data-layout')).toBe(layout);
  }
});

it('filters three keystrokes with bounded table commits and no heat-scale recomputation',async()=>{
  containerWidth=1040;state.guardTable=true;
  state.data=['BTC-USDT-SWAP','ETH-USDT-SWAP','SOL-USDT-SWAP'].map((symbol,i)=>({symbol,time:'2026-11-14T05:00:00Z',is_final:true,price_change_pct_1h:3-i,price_change_pct_1h_status:'VALID'}));
  mount();
  const settle=()=>act(async()=>{for(let i=0;i<4;i++)await new Promise(resolve=>setTimeout(resolve,0));});
  await settle();
  const scalesBefore=state.scaleCalls;
  for(const value of ['b','bt','btc']){
    state.tableCommits=0;
    fireEvent.change(screen.getByLabelText('搜索合约'),{target:{value}});
    await settle();
    expect(symbols(screen.getByRole('grid'))).toEqual(['BTC-USDT-SWAP']);
    expect(state.tableCommits).toBeGreaterThan(0);expect(state.tableCommits).toBeLessThanOrEqual(3);
    const settled=state.tableCommits;await settle();expect(state.tableCommits).toBe(settled);
    expect(state.scaleCalls).toBe(scalesBefore);
  }
  fireEvent.change(screen.getByLabelText('搜索合约'),{target:{value:''}});await settle();
  expect(symbols(screen.getByRole('grid'))).toHaveLength(3);
});

it('explains a reference search, a missed search, and restores the first page on clear',async()=>{
  modesMock.onGet('/collection/modes').reply(200,{time:new Date().toISOString(),reference_symbols:['BTC-USDT-SWAP','ETH-USDT-SWAP'],history:[]});
  state.data=[{symbol:'SOL-USDT-SWAP',time:'2026-11-14T05:00:00Z',is_final:true,price_change_pct_1h:1,price_change_pct_1h_status:'VALID'}];
  mount();
  fireEvent.change(screen.getByLabelText('搜索合约'),{target:{value:'btc'}});
  const title=await screen.findByText('BTC 是参考币，不参与截面排名');
  expect(title.classList.contains('sg-empty-title')).toBe(true);
  expect(title.closest('.sg-empty')?.classList.contains('sg-panel')).toBe(false);
  expect(screen.getByRole('link',{name:'查看行情'}).getAttribute('href')).toBe('/markets/BTC-USDT-SWAP');
  expect(screen.getByRole('link',{name:'特征分析'}).getAttribute('href')).toBe('/feature-analysis?symbol=BTC-USDT-SWAP');
  fireEvent.change(screen.getByLabelText('搜索合约'),{target:{value:'zzz'}});
  expect(screen.getByText('没有匹配「zzz」的合约')).toBeTruthy();
  fireEvent.click(screen.getByRole('button',{name:'清除搜索'}));
  expect(symbols(screen.getByRole('grid'))).toEqual(['SOL-USDT-SWAP']);
  expect((screen.getByLabelText('搜索合约') as HTMLInputElement).value).toBe('');
});

it('resets the phone page size when a missed search is cleared',async()=>{
  containerWidth=390;
  const source=await mockRequest('get','/features/cross-section',{windows:'1h,24h'}) as CrossSectionRow[];
  state.data=Array.from({length:130},(_,i)=>({...source[0],symbol:`TEST${i}-USDT-SWAP`}));
  mount();
  fireEvent.click(screen.getByRole('button',{name:/显示更多/}));
  expect(symbols(screen.getByLabelText('市场截面列表'))).toHaveLength(120);
  fireEvent.click(screen.getByRole('button',{name:'打开搜索'}));
  fireEvent.change(screen.getByLabelText('搜索合约'),{target:{value:'zzzz'}});
  const missed=screen.getByText('没有匹配「zzzz」的合约');
  expect(missed.closest('.sg-empty')?.classList.contains('sg-panel')).toBe(true);
  fireEvent.click(screen.getByRole('button',{name:'清除搜索'}));
  expect(symbols(screen.getByLabelText('市场截面列表'))).toHaveLength(60);
});

it('places the muted reference note beneath the subtitle',async()=>{
  modesMock.onGet('/collection/modes').reply(200,{time:new Date().toISOString(),reference_symbols:['BTC-USDT-SWAP'],history:[]});
  await show();
  const note=await screen.findByText('BTC 为参考币，不参与排名');
  expect(note.classList.contains('sg-muted')).toBe(true);
  expect(note.closest('.sg-title')?.contains(screen.getByRole('heading',{name:'市场截面',level:1}))).toBe(true);
  expect(note.previousElementSibling?.tagName).toBe('P');
  expect(note.previousElementSibling?.textContent).toContain('每分钟最终结果');
});
