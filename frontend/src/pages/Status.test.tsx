// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from 'vitest';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { MemoryRouter } from 'react-router-dom';
import MockAdapter from 'axios-mock-adapter';
import fixture from '../../e2e/fixtures/pipeline.json';
import storageFixture from '../../e2e/fixtures/status-storage.json';
import { http } from '../api';
import type { BookProcess, PipelineStatus } from '../signal/pipeline';
import Shell from '../signal/Shell';
import Status from './Status';
vi.mock('../components/ConnectionStatus',()=>({default:()=> <span>实时</span>}));
let data:PipelineStatus,width=1440,mock:MockAdapter;
const clients:QueryClient[]=[];
beforeAll(()=>{
  window.matchMedia=vi.fn().mockImplementation(()=>({matches:width>=900,addEventListener(){},removeEventListener(){}}));
  vi.stubGlobal('ResizeObserver',class {
    constructor(private callback:ResizeObserverCallback){}
    observe(target:Element){if(target.classList.contains('st-page'))this.callback([{target,contentRect:{width}} as ResizeObserverEntry],this as unknown as ResizeObserver);}
    unobserve(){} disconnect(){}
  });
});
afterAll(()=>vi.unstubAllGlobals());
beforeEach(()=>{
  width=1440;data=structuredClone(fixture) as PipelineStatus;
  vi.spyOn(Date,'now').mockReturnValue(Date.parse(fixture.time));
  vi.spyOn(HTMLElement.prototype,'clientWidth','get').mockImplementation(()=>width);
  mock=new MockAdapter(http);mock.onGet('/collection/modes').reply(200,{time:fixture.time,reference_symbols:[],history:[]});mock.onGet('/status/pipeline').reply(()=>[200,data]);mock.onGet('/status').reply(200,storageFixture);
});
afterEach(()=>{cleanup();for(const client of clients)client.clear();clients.length=0;mock.restore();vi.restoreAllMocks();});
async function show(w=1440,shell=false){
  width=w;const client=new QueryClient({defaultOptions:{queries:{retry:false}}});clients.push(client);
  const page=<Status/>;
  const view=render(<QueryClientProvider client={client}><MemoryRouter initialEntries={['/status']}>{shell?<Shell username="operator" loggingOut={false} logoutError="" onLogout={async()=>{}}>{page}</Shell>:page}</MemoryRouter></QueryClientProvider>);
  await waitFor(()=>expect(view.container.querySelector('.st-kpi')).not.toBeNull());return view;
}
it('renders one page-owned h1 and only the Shell banner, with two status sources plus the collection-scope source',async()=>{
  const view=await show(1440,true);
  expect(screen.getAllByRole('heading',{level:1})).toHaveLength(1);expect(screen.getByRole('heading',{name:'系统状态'})).toBeTruthy();
  expect(screen.getAllByRole('banner')).toHaveLength(1);
  expect(view.container.querySelector('.st-verdict')!.textContent).toContain('注意');
  await waitFor(()=>expect(mock.history.get.map(request=>request.url).sort()).toEqual(['/collection/modes','/status','/status/pipeline']));
  expect(screen.getByRole('region',{name:'采集范围'})).toBeTruthy();
  expect(screen.getByText('行数为目录估算，不扫描原始表。')).toBeTruthy();
});
it('labels uncollected reference symbol-minutes instead of failed trades',async()=>{
  data.sources!.trade={VALID:16167,ZERO:1173,NOT_COLLECTED:120};
  mock.onGet('/collection/modes').reply(200,{time:fixture.time,reference_symbols:['BTC-USDT-SWAP','ETH-USDT-SWAP'],history:[]});
  const view=await show();
  const trade=view.container.querySelector('[data-source=trade]')!;
  const tag=()=>[...trade.querySelectorAll('.st-tag')].find(element=>element.textContent?.includes('未采集（参考币，按设计）'))!;
  expect(tag().textContent).toContain('120');
  expect(tag().textContent).toContain('合约分钟');
  expect(tag().querySelector('i')!.className).toBe('st-status-null');
  expect(tag().className).not.toContain('st-bad');
  expect(trade.querySelector('.st-source-count')!.className).not.toContain('st-warn');
  await waitFor(()=>expect(tag().getAttribute('title')).toBe('未采集（参考币，按设计） 120 合约分钟 · BTC、ETH'));
  expect(tag().textContent).toContain('BTC、ETH');
});
it('keeps valid zero tags distinct and draws 60 minute cells with the agreed red 15/289 cell',async()=>{
  const view=await show();
  expect(view.container.querySelectorAll('.st-source-row')).toHaveLength(10);
  const book=view.container.querySelector('[data-source=book]')!;
  expect(book.querySelectorAll('.st-strip>span')).toHaveLength(60);
  const bad=book.querySelector('.st-strip>.st-cell-bad')!;
  expect(bad.getAttribute('title')).toContain('非有效 15');
  expect(screen.getByText('无成交')).toBeTruthy();expect(screen.getByText('零失衡')).toBeTruthy();expect(screen.getByText('未见清算')).toBeTruthy();
});
it('does not draw an all-clean heatmap when hours are unavailable',async()=>{
  data.hours=null;const view=await show();
  expect(screen.getByText('24 小时统计暂不可用（统计超时）')).toBeTruthy();expect(view.container.querySelectorAll('.st-heat-cell')).toHaveLength(0);
});
it('shows the missing collector warning instead of zero counters',async()=>{
  data.collector=null;await show();
  const panel=screen.getByRole('region',{name:'采集器'});
  expect(within(panel).getByText('采集器无心跳')).toBeTruthy();expect(panel.querySelectorAll('dd')).toHaveLength(0);
});
it('expands the remaining phone sources and uses details for collector and storage',async()=>{
  const view=await show(390);
  expect(view.container.querySelectorAll('.st-kpi')).toHaveLength(4);expect(view.container.querySelectorAll('.st-source-row')).toHaveLength(4);
  fireEvent.click(screen.getByRole('button',{name:'展开其余 6 个来源'}));expect(view.container.querySelectorAll('.st-source-row')).toHaveLength(10);
  const position=view.container.querySelector('[data-source=tps]')!;
  expect(within(position as HTMLElement).getByText('大户持仓比（金额）')).toBeTruthy();
  const details=view.container.querySelectorAll('details');expect(details).toHaveLength(2);
  expect(details[0].querySelector('summary')!.textContent).toContain('采集器');expect(details[1].querySelector('summary')!.textContent).toContain('存储');
  expect(view.container.querySelector('.st-heat-cell')!.textContent).toBe('');
});
it('uses the container tiers for desktop, tablet and phone',async()=>{
  const view=await show(1024);expect(view.container.querySelector('.st-page')!.getAttribute('data-layout')).toBe('medium');expect(view.container.querySelectorAll('.st-kpi')).toHaveLength(5);
  expect([...view.container.querySelectorAll('.st-heat-cell')].every(cell=>!cell.textContent)).toBe(true);
});
it('keeps null KPI values and collector counters as dashes',async()=>{
  data.latest_final_minute=null;data.latest_minute=null;data.expected_symbols=null;data.window=null;data.window_rows=null;data.window_final_rows=null;data.quality_avg=null;data.provisional_rows=null;data.sources=null;data.minutes=null;data.hours=null;
  data.collector={heartbeat_age_seconds:null,instruments:null,streams:null,write:null,loop:null,book_rest:null,mark_index:null,long_short:null,completeness:null};
  const view=await show();expect([...view.container.querySelectorAll('.st-kpi>strong')].map(cell=>cell.textContent)).toEqual(['—','—','—','—','—']);
  expect([...view.container.querySelectorAll('.st-collector dd')].some(cell=>cell.textContent==='0')).toBe(false);
});

const separateBooks:BookProcess={
  mode:'separate',heartbeat_age_seconds:3,owner:true,symbols_state:'ok',
  loop:{process_cpu_percent:14,lag_p95_seconds:.018,lag_max_seconds:.047},
};

it('shows inline book sampling with the original collector loop label',async()=>{
  data.collector!.book_process={mode:'inline',heartbeat_age_seconds:null,owner:true,symbols_state:null,loop:null};
  await show();
  expect(screen.getByRole('heading',{name:'盘口 REST（收盘前快照）'})).toBeTruthy();
  expect(screen.getByText('采集器内')).toBeTruthy();
  expect(screen.getByRole('heading',{name:/^事件循环$/})).toBeTruthy();
});

it('shows the separate books process heartbeat, loop and cumulative forgiven debt',async()=>{
  data.collector!.book_process=separateBooks;
  Object.assign(data.collector!.book_rest!,{forgiven_count:2,forgiven_seconds:.53});
  vi.mocked(Date.now).mockReturnValue(Date.parse(fixture.time)+35000);
  const view=await show();
  const group=screen.getByRole('heading',{name:'盘口 REST（独立进程）'}).parentElement!;
  expect(within(group).getByText('独立进程 · 心跳 3s')).toBeTruthy();
  expect(view.container.querySelector('.st-verdict')!.getAttribute('title')).not.toContain('盘口进程');
  expect(within(group).getByText('14%')).toBeTruthy();
  expect(within(group).getByText('18 / 47 ms')).toBeTruthy();
  expect(within(group).getByText('2 次 / 0.53 s')).toBeTruthy();
  expect(screen.getByRole('heading',{name:'事件循环（采集器）'})).toBeTruthy();
  expect(screen.getByText(/盘口独立进程的累计值从该进程启动起算。/)).toBeTruthy();
});

it.each([null,121])('flags a separate books heartbeat age of %s in the phone summary',async(age)=>{
  data.collector!.book_process={...separateBooks,heartbeat_age_seconds:age};
  const view=await show(390);
  const panel=view.container.querySelector<HTMLElement>('.st-collector')!;
  const summary=panel.querySelector('summary')!;
  expect(within(summary).getByText(/盘口进程无心跳/).classList.contains('st-bad')).toBe(true);
  const verdict=view.container.querySelector('.st-verdict')!;
  expect(verdict.classList.contains('st-bad')).toBe(true);
  expect(verdict.getAttribute('title')).toContain('盘口进程无心跳');
  fireEvent.click(summary);
  expect(within(panel).getByText('盘口进程无心跳',{exact:true}).classList.contains('st-bad')).toBe(true);
});

it('warns at 35 seconds in the books row, phone summary and verdict',async()=>{
  data.collector!.book_process={...separateBooks,heartbeat_age_seconds:35};
  const view=await show(390);
  const panel=view.container.querySelector<HTMLElement>('.st-collector')!;
  const summary=panel.querySelector('summary')!;
  expect(within(summary).getByText(/注意/).classList.contains('st-warn')).toBe(true);
  fireEvent.click(summary);
  expect(within(panel).getByText('独立进程 · 心跳 35s').classList.contains('st-warn')).toBe(true);
  const verdict=view.container.querySelector('.st-verdict')!;
  expect(verdict.classList.contains('st-warn')).toBe(true);
  expect(verdict.getAttribute('title')).toContain('盘口进程心跳超过 30 秒');
  expect(verdict.getAttribute('title')).not.toContain('盘口进程无心跳');
});

it('warns when the separate process is waiting for symbols and ownership',async()=>{
  data.collector!.book_process={...separateBooks,symbols_state:'waiting_symbols',owner:false};
  await show();
  for(const label of ['等待合约列表','未持有采集锁']){
    expect(screen.getByText(label).classList.contains('st-warn')).toBe(true);
  }
});

it.each([
  [1440,12000,'12.0K 行'],[390,12000,'12.0K 行'],
  [1440,12,'12 行'],[390,12,'12 行'],
] as const)('keeps translated storage names, human bytes and %s/%s row counts',(width,count,formatted)=>{
  mock.onGet('/status').reply(200,{
    ...storageFixture,
    collection:{candles:{count,latest_time:null}},
    database:{table_bytes:{candles:24576}},
  });
  return show(width).then(async view=>{
    const panel=view.container.querySelector<HTMLElement>('.st-storage')!;
    if(width<700)fireEvent.click(panel.querySelector('summary')!);
    const storage=within(panel);
    expect(await storage.findByText('24.0 KB')).toBeTruthy();
    expect(storage.getByText('K 线')).toBeTruthy();
    expect(storage.getByText(formatted)).toBeTruthy();
    expect(storage.queryByText('0.0M 行')).toBeNull();
  });
});

it.each([1440,1024])('keeps source column names unwrapped with full titles at %s',async width=>{
  const view=await show(width);
  for(const label of view.container.querySelectorAll('.st-source-name>small'))expect(label.getAttribute('title')).toBe(label.textContent);
  const css=readFileSync(resolve(__dirname,'../signal/status.css'),'utf8');
  expect(css).toMatch(/grid-template-columns:148px/);
  expect(css).toMatch(/\.st-source-name>small\s*\{[^}]*white-space:nowrap;overflow:hidden;text-overflow:ellipsis/);
});
it.each([1440,1024,390])('renders partially unknown hours as dashes at %s',async width=>{
  data.hours![0]={...data.hours![0],rows:null,provisional:null,non_valid:null};data.degraded=true;
  const view=await show(width),unknown=view.container.querySelectorAll('.st-heat-cell.st-cell-unknown');
  expect(unknown.length).toBeGreaterThan(0);for(const cell of unknown)expect(cell.textContent).toBe('—');
});

it('shows shard metrics and marks stale heartbeats and below-max inserts',async()=>{
  data.collector!.trade_process='separate';
  data.collector!.trade_shards=[{
    shard_index:0,heartbeat_age_seconds:121,stale:true,symbols_count:143,
    loop:{process_cpu_percent:51,lag_p95_seconds:.041,lag_max_seconds:.097},
    write:{pending_writes:8000,queue_size:7800,queue_capacity:10000,pause_count:3},
    below_max_inserted:2,last_trade:Date.parse(data.time)/1000-130,
  }];
  await show();
  const group=within(screen.getByRole('region',{name:'成交分片（独立进程）'}));
  expect(group.getByText('121s').classList.contains('st-bad')).toBe(true);
  expect(group.getByText('2').classList.contains('st-bad')).toBe(true);
  expect(group.getByText('51%')).toBeTruthy();
  expect(group.getByText('130.0s 前')).toBeTruthy();
});

it('hides the trade shard group in inline mode',async()=>{
  data.collector!.trade_process='inline';
  data.collector!.trade_shards=[];
  await show();
  expect(screen.queryByRole('region',{name:'成交分片（独立进程）'})).toBeNull();
});
