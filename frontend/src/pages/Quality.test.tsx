// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from 'vitest';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router-dom';
import MockAdapter from 'axios-mock-adapter';
import fixture from '../../e2e/fixtures/quality-overview.json';
import burstFixture from '../../e2e/fixtures/quality-queue-bursts.json';
import logFixture from '../../e2e/fixtures/quality-logs.json';
import pipelineFixture from '../../e2e/fixtures/quality-pipeline.json';
import { http } from '../api';
import type { QualityOverview } from '../signal/quality';
import Shell from '../signal/Shell';
import Quality from './Quality';
vi.mock('../components/ConnectionStatus',()=>({default:()=> <span>实时</span>}));
let data:QualityOverview,width=1440,mock:MockAdapter;
const clients:QueryClient[]=[];
beforeAll(()=>{
  window.PointerEvent=MouseEvent as typeof PointerEvent;
  HTMLElement.prototype.hasPointerCapture=()=>false;
  HTMLElement.prototype.setPointerCapture=()=>{};
  HTMLElement.prototype.releasePointerCapture=()=>{};
  HTMLElement.prototype.scrollIntoView=()=>{};
  window.matchMedia=vi.fn().mockImplementation(()=>({matches:width>=900,addEventListener(){},removeEventListener(){}}));
  vi.stubGlobal('ResizeObserver',class {
    constructor(private callback:ResizeObserverCallback){}
    observe(target:Element){if(target.classList.contains('q-page'))this.callback([{target,contentRect:{width}} as ResizeObserverEntry],this as unknown as ResizeObserver);}
    unobserve(){}disconnect(){}
  });
});
afterAll(()=>vi.unstubAllGlobals());
beforeEach(()=>{
  width=1440;data=structuredClone(fixture) as unknown as QualityOverview;
  vi.spyOn(Date,'now').mockReturnValue(Date.parse(fixture.time));
  vi.spyOn(HTMLElement.prototype,'clientWidth','get').mockImplementation(()=>width);
  mock=new MockAdapter(http);mock.onGet('/quality/overview').reply(()=>[200,data]);mock.onGet('/status/pipeline').reply(200,pipelineFixture);mock.onGet('/collection/modes').reply(200,{time:fixture.time,reference_symbols:[],candles_only_symbols:[],history:[]});
  mock.onGet('/quality/logs').reply(200,{items:logFixture,total:logFixture.length,page:1,size:20,pages:1});
});
afterEach(()=>{cleanup();for(const client of clients)client.clear();clients.length=0;mock.restore();vi.restoreAllMocks();});
async function show(w=1440,shell=false){
  width=w;const client=new QueryClient({defaultOptions:{queries:{retry:false}}});clients.push(client);
  const page=<Quality/>;
  const view=render(<QueryClientProvider client={client}><MemoryRouter initialEntries={['/quality']}>{shell?<Shell username="operator" loggingOut={false} logoutError="" onLogout={async()=>{}}>{page}</Shell>:page}</MemoryRouter></QueryClientProvider>);
  await waitFor(()=>expect(view.container.querySelector('.q-check-row')).not.toBeNull());
  await waitFor(()=>expect(view.container.querySelector('.q-log-row')).not.toBeNull());return view;
}
it('names candles-only symbols and does not call their missing sources a failure',async()=>{
  mock.onGet('/collection/modes').reply(200,{time:fixture.time,reference_symbols:['BTC-USDT-SWAP','ETH-USDT-SWAP'],candles_only_symbols:['BTC-USDT-SWAP','ETH-USDT-SWAP'],history:[]});
  await show();
  expect(await screen.findByText('仅 K 线：BTC、ETH。未采集的来源不计为缺失。')).toBeTruthy();
});
it('owns one h1 with only the Shell banner and renders eight checks with recorded summaries',async()=>{
  const view=await show(1440,true);
  expect(screen.getAllByRole('heading',{level:1})).toHaveLength(1);expect(screen.getAllByRole('banner')).toHaveLength(1);
  expect(screen.getByRole('heading',{name:'数据质量'})).toBeTruthy();expect(view.container.querySelectorAll('.q-check-row')).toHaveLength(8);
  expect(view.container.querySelectorAll('.q-run-strip>span')).toHaveLength(8*96);
  expect(view.container.querySelector('[data-check=missing_candles]')!.textContent).toContain('JCT-USDT-SWAP');
  expect(view.container.querySelector('.q-slot-not-run')).not.toBeNull();
  expect(screen.getByText(/记录自/)).toBeTruthy();
});
it('uses actual scope errors and a muted last silence row with an explanation',async()=>{
  data.integrity.latest!.errors.outside_crypto_scope='TimeoutError';
  const view=await show();const scope=view.container.querySelector('[data-check=outside_crypto_scope]')!;
  expect(within(scope as HTMLElement).getByText('检查超时')).toBeTruthy();
  const groups=view.container.querySelectorAll('.q-event-row');expect(groups[groups.length-1].classList.contains('q-silence')).toBe(true);
  expect(groups[groups.length-1].textContent).toContain('冷门合约常态，不是故障');
});
it('shows unknown parts as unavailable, without fabricated queue zeros or clean strips',async()=>{
  data.integrity={runs:null,latest:null};data.queue=null;data.events=null;data.degraded=true;
  const view=await show();expect(screen.getByText('完整性检查记录暂不可用')).toBeTruthy();expect(screen.getByText('重算队列暂不可用')).toBeTruthy();expect(screen.getByText('采集事件统计暂不可用（统计超时）')).toBeTruthy();expect(view.container.querySelectorAll('.q-run-strip>.q-slot-pass')).toHaveLength(0);expect(view.container.querySelectorAll('.q-run-strip>.q-slot-not-run')).toHaveLength(8*96);expect(view.container.querySelectorAll('.q-legend .q-slot-pass')).toHaveLength(1);expect(view.container.querySelectorAll('.q-kv')).toHaveLength(0);
});
it('expands phone checks and events, retaining the silence explanation and all filters',async()=>{
  const view=await show(390);expect(view.container.querySelector('.q-page')!.getAttribute('data-layout')).toBe('phone');
  expect(view.container.querySelectorAll('.q-check-row')).toHaveLength(4);
  fireEvent.click(screen.getByRole('button',{name:'展开其余 4 项检查'}));expect(view.container.querySelectorAll('.q-check-row')).toHaveLength(8);
  expect(view.container.querySelectorAll('.q-event-row')).toHaveLength(6);
  const expand=screen.getByRole('button',{name:/展开其余 \d+ 类/});fireEvent.click(expand);expect(view.container.querySelectorAll('.q-event-row')).toHaveLength(data.events!.groups.length);
  expect(view.container.querySelector('.q-silence .q-event-meaning')!.textContent).toContain('无成交为有效零');
  for(const label of ['来源','问题','级别'])expect(screen.getByRole('combobox',{name:label})).toBeTruthy();
  expect(screen.getByRole('textbox',{name:'合约'})).toBeTruthy();expect(screen.getByRole('switch',{name:'隐藏成交静默'}).getAttribute('aria-checked')).toBe('true');
});
it('sends bounded filters, translates sources and issues, and expands full details JSON',async()=>{
  const view=await show();const request=mock.history.get.find(request=>request.url==='/quality/logs')!;
  expect(request.params).toMatchObject({hide_trade_silence:true,size:20,page:1,start_time:new Date(Date.parse(fixture.time)-86400000).toISOString()});
  fireEvent.click(screen.getByRole('switch',{name:'隐藏成交静默'}));
  await waitFor(()=>expect(mock.history.get.filter(request=>request.url==='/quality/logs').at(-1)!.params.hide_trade_silence).toBe(false));
  fireEvent.keyDown(screen.getByRole('combobox',{name:'来源'}),{key:'ArrowDown'});fireEvent.click(await screen.findByRole('option',{name:'成交'}));
  await waitFor(()=>expect(mock.history.get.filter(request=>request.url==='/quality/logs').at(-1)!.params.data_type).toBe('trade'));
  expect(view.container.querySelector('.q-log-source')!.textContent).toBe('清算');
  expect(view.container.querySelector('.q-log-issue')!.textContent).toBe('延迟');
  expect(screen.getAllByText('系统').length).toBeGreaterThan(0);
  fireEvent.click(view.container.querySelector('.q-detail')!);expect(view.container.querySelector('.q-json')).toBeNull();
  expect(within(view.container.querySelector('.q-log-expanded') as HTMLElement).getByText('延迟')).toBeTruthy();
  fireEvent.click(screen.getByRole('button',{name:'原始 JSON ▸'}));expect(view.container.querySelector('.q-json')!.textContent).toContain('latency_ms');
});
it('uses the medium tier without hiding the event meaning',async()=>{
  const view=await show(1024);expect(view.container.querySelector('.q-page')!.getAttribute('data-layout')).toBe('medium');expect(view.container.querySelector('.q-event-meaning')).not.toBeNull();
});
it('loads another phone page and clears accumulated rows when a filter changes',async()=>{
  const firstPage=Array.from({length:20},(_,index)=>({...logFixture[index%logFixture.length],event_id:'first-page-'+index}));
  mock.onGet('/quality/logs').reply(config=>[200,{items:config.params.page===2?[{...logFixture[0],event_id:'next-page',symbol:'NEXT-USDT-SWAP'}]:firstPage,total:21,page:config.params.page,size:20,pages:2}]);
  const view=await show(390);fireEvent.click(screen.getByRole('button',{name:'加载更多'}));await waitFor(()=>expect(view.container.querySelectorAll('.q-log-row')).toHaveLength(21));
  fireEvent.click(screen.getByRole('switch',{name:'隐藏成交静默'}));await waitFor(()=>expect(view.container.querySelectorAll('.q-log-row')).toHaveLength(20));expect(screen.queryByText('NEXT')).toBeNull();
});
it('shows unknown historical waits and checks as dashes without snapshots',async()=>{
  data.integrity.runs=[];await show();
  const queue=screen.getByRole('region',{name:'重算队列'});
  for(const label of ['最长等待 · 24 小时','超过 15 分钟未处理'])expect(within(queue).getByText(label).nextElementSibling!.textContent).toBe('—');
});
it.each([1440,390])('renders burst snapshots without false amber backlog at width %s',async(width)=>{
  data=structuredClone(burstFixture) as unknown as QualityOverview;
  vi.mocked(Date.now).mockReturnValue(Date.parse(data.time));
  await show(width);const queue=screen.getByRole('region',{name:'重算队列'});
  expect(queue.textContent).toContain('已等待 9 分');
  expect(within(queue).getByText('最长等待 · 24 小时').nextElementSibling!.textContent).toContain('9 分');
  expect(within(queue).getByText('超过 15 分钟未处理').nextElementSibling!.textContent).toBe('0 次 / 6 次检查');
  expect(queue.querySelectorAll('.q-warn')).toHaveLength(0);
  for(const text of ['未在减少','排空速度','预计排空'])expect(screen.queryByText(text)).toBeNull();
  const strip=within(queue).getByRole('img',{name:'24 小时待重算分钟，峰值 229'});
  expect(strip.children).toHaveLength(96);expect(strip.querySelectorAll('i')).toHaveLength(6);
  expect(strip.querySelectorAll('.q-queue-zero')).toHaveLength(2);
  const bars=strip.querySelectorAll<HTMLElement>('i');expect(parseFloat(bars[0].style.height)).toBeCloseTo(Math.sqrt(141/229)*40);
  expect(strip.lastElementChild!.getAttribute('title')).toContain('待重算 229 分钟 · 等待 9 分');
});
it('warns only for waits over 15 minutes and shows the maximum snapshot time',async()=>{
  data=structuredClone(burstFixture) as unknown as QualityOverview;
  data.queue!.feature.oldest_pending_since='2026-11-22T08:59:00Z';
  data.integrity.runs!.at(-1)!.queue!.feature.oldest_pending_since='2026-11-22T08:59:00Z';
  data.integrity.runs!.at(-1)!.failures.oldest_invalidation={count:1,symbols:[]};
  vi.mocked(Date.now).mockReturnValue(Date.parse(data.time));await show();
  const queue=screen.getByRole('region',{name:'重算队列'});
  expect(within(queue).getByText('已等待 16 分').classList.contains('q-warn')).toBe(true);
  const longest=within(queue).getByText('最长等待 · 24 小时').nextElementSibling!;
  expect(longest.textContent).toContain('16 分');expect(longest.querySelector('small')!.textContent).toBe(new Date(data.integrity.runs!.at(-1)!.time).toLocaleTimeString('en-GB',{hour:'2-digit',minute:'2-digit',hourCycle:'h23'}));expect(longest.classList.contains('q-warn')).toBe(true);
  expect(within(queue).getByText('1 次 / 6 次检查').classList.contains('q-warn')).toBe(true);
  expect(queue.querySelectorAll('.q-queue-bar.q-warn')).toHaveLength(1);
});
it('shows no backlog only when every recompute queue is empty',async()=>{
  data.queue!.feature.minutes=0;data.queue!.basis.rows=0;data.queue!.cvd.rows=0;
  data.queue!.liquidation={rows:0,oldest_pending_since:null};
  await show();
  const queue=screen.getByRole('region',{name:'重算队列'});
  expect(within(queue).getByText('无积压').classList.contains('q-ok')).toBe(true);
  expect(within(queue).getByText('爆仓补算').nextElementSibling!.textContent).toBe('0');
});
it('retains a pending headline when only the liquidation queue has work',async()=>{
  data.queue!.feature.minutes=0;data.queue!.basis.rows=0;data.queue!.cvd.rows=0;
  data.queue!.liquidation={rows:4,oldest_pending_since:null};
  await show();
  const queue=screen.getByRole('region',{name:'重算队列'});
  expect(screen.queryByText('无积压')).toBeNull();
  expect(within(queue).getByText('爆仓补算').nextElementSibling!.textContent).toBe('4');
});
it('retains a pending headline when only the basis queue has work',async()=>{
  data.queue!.feature.minutes=0;data.queue!.basis.rows=1;data.queue!.cvd.rows=0;
  await show();expect(screen.queryByText('无积压')).toBeNull();expect(screen.getByText('分钟待重算')).toBeTruthy();
});
it('shows recent-priority minutes and their oldest minute in the queue panel',async()=>{
  data.queue!.feature.recent={symbols:2,minutes:123,oldest_minute:'2026-11-17T02:01:00Z'};
  await show();
  const label=within(screen.getByRole('region',{name:'重算队列'})).getByText('近 6 小时（优先）');
  expect(label.nextElementSibling!.textContent).toContain('123 分钟');
  expect(label.nextElementSibling!.textContent).toContain('最早');
  expect(label.nextElementSibling!.textContent).not.toContain('—');
});
it('keeps the recent lane unknown for an old overview without that optional field',async()=>{
  await show();
  const label=within(screen.getByRole('region',{name:'重算队列'})).getByText('近 6 小时（优先）');
  expect(label.nextElementSibling!.textContent).toBe('—');
});
