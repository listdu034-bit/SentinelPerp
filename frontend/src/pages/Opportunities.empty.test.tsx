// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { ConfigProvider } from 'antd';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeAll, beforeEach, expect, it, vi } from 'vitest';
import MockAdapter from 'axios-mock-adapter';
import { authHttp } from '../auth';
import { m2Http, type Opportunity } from '../m2';
import { opportunityExplanation } from '../opportunityEmpty';
vi.mock('../components/CandleChart',()=>({default:()=> <div>K 线</div>}));
vi.mock('../api',async original=>({...await original<typeof import('../api')>(),useCandles:()=>({data:{items:[]},isPending:false,isError:false,error:null,refetch:vi.fn(),dataUpdatedAt:0,isFetching:false})}));
import Opportunities from './Opportunities';
vi.setConfig({testTimeout:30000});
beforeAll(()=>{
  window.matchMedia=vi.fn().mockImplementation(()=>({matches:true,addListener(){},removeListener(){},addEventListener(){},removeEventListener(){}}));
  global.ResizeObserver=class { observe(){} unobserve(){} disconnect(){} };
});
let mock:MockAdapter,statusMock:MockAdapter;
let rows:Opportunity[]=[];
const clients:QueryClient[]=[];
const unconfigured='机会扫描需要支持向量接口的 AI 服务（OpenAI 协议），当前未配置，扫描已跳过。';
beforeEach(()=>{
  rows=[];mock=new MockAdapter(m2Http);statusMock=new MockAdapter(authHttp);
  statusMock.onGet('/api/settings/ai-config/status').reply(200,{configured:true,provider:'openai',embeddings_enabled:true});
  mock.onGet('/opportunities').reply(()=>[200,rows]);
  mock.onGet(/\/opportunities\/.+/).reply(config=>[200,rows.find(row=>config.url!.endsWith(row.symbol))]);
  mock.onGet('/cases/search').reply(200,[]);mock.onGet(/\/features\//).reply(200,[]);
});
afterEach(()=>{cleanup();for(const client of clients)client.clear();clients.length=0;mock.restore();statusMock.restore();});
function mount(){
  const client=new QueryClient({defaultOptions:{queries:{retry:false,refetchInterval:false}}});clients.push(client);
  return render(<ConfigProvider theme={{token:{motion:false}}}><QueryClientProvider client={client}><MemoryRouter><Opportunities/></MemoryRouter></QueryClientProvider></ConfigProvider>);
}
function list(view:ReturnType<typeof render>){return within(view.container.querySelector('.opportunity-list')! as HTMLElement);}
async function select(label:string,option:string){
  fireEvent.mouseDown(screen.getByRole('combobox',{name:label}));
  const item=await waitFor(()=>{
    const dropdowns=document.querySelectorAll('.ant-select-dropdown:not(.ant-select-dropdown-hidden)');
    const dropdown=dropdowns[dropdowns.length-1];
    const item=dropdown?.querySelector(`.ant-select-item-option[title="${option}"]`);
    if(!item)throw new Error(`Unable to find visible select option: ${option}`);
    return item;
  });
  fireEvent.click(item);
}
it('says scanning was skipped and links to settings without blaming the filters',async()=>{
  statusMock.onGet('/api/settings/ai-config/status').reply(200,{configured:false});
  const view=mount(),table=list(view);
  expect(await table.findByText(unconfigured)).toBeTruthy();
  expect(table.getByRole('link',{name:'前往 AI 设置'}).getAttribute('href')).toBe('/settings');
  expect(table.getByText(opportunityExplanation)).toBeTruthy();
  expect(within(screen.getByRole('complementary',{name:'机会详情'})).getByText(unconfigured)).toBeTruthy();
  expect(screen.queryByText(/调整筛选/)).toBeNull();
});
it('reports hidden rows and resets confidence, success rate and time range together',async()=>{
  rows=['BTC','ETH'].map(symbol=>({symbol:symbol+'-USDT-SWAP',stage:'markup',confidence:.7,historical_success_rate:.6,labeled_cases:1,similarity:.8,observed_at:new Date(Date.now()-2*3600000).toISOString(),expires_at:new Date(Date.now()+600000).toISOString(),matches:[]}));
  const view=mount(),table=list(view);
  expect(await table.findByRole('row',{name:/BTC/})).toBeTruthy();
  await select('最低置信度','90%');await select('最低成功率','80%');await select('时间范围','最近 1 小时');
  expect(await table.findByText('当前筛选隐藏了 2 条机会')).toBeTruthy();
  fireEvent.click(table.getByRole('button',{name:'重置筛选'}));
  expect(await table.findByRole('row',{name:/BTC/})).toBeTruthy();expect(table.getByRole('row',{name:/ETH/})).toBeTruthy();
  const filters=[...view.container.querySelectorAll('.opportunity-filters label')];
  expect(filters.map(filter=>filter.querySelector('.ant-select-selection-item')?.textContent)).toEqual(['0%','0%','最近 24 小时']);
  expect(mock.history.get.filter(request=>request.url==='/opportunities')).toHaveLength(1);
  expect(mock.history.get.find(request=>request.url==='/opportunities')!.params).toEqual({min_confidence:0,limit:1000});
});
it('keeps the QueryNotice error and an unknown cause when status lookup fails',async()=>{
  statusMock.onGet('/api/settings/ai-config/status').reply(500);
  const view=mount();expect(await list(view).findByText('无法确认 AI 配置状态')).toBeTruthy();
  expect(screen.getByRole('alert')).toBeTruthy();expect(screen.getByRole('button',{name:/重.*试/})).toBeTruthy();
  expect(screen.queryByText(/扫描已跳过/)).toBeNull();expect(screen.queryByText(/调整筛选/)).toBeNull();
});
it('waits for the status response before choosing an empty message',async()=>{
  let finish!: (reply:[number,unknown])=>void;
  statusMock.onGet('/api/settings/ai-config/status').reply(()=>new Promise<[number,unknown]>(resolve=>{finish=resolve;}));
  const view=mount();await waitFor(()=>expect(mock.history.get.filter(request=>request.url==='/opportunities')).toHaveLength(1));
  expect(screen.queryByText(unconfigured)).toBeNull();expect(screen.queryByText(/当前没有未过期的机会/)).toBeNull();
  await waitFor(()=>expect(finish).toBeTypeOf('function'));
  await act(async()=>{finish([200,{configured:false}]);});
  expect(await list(view).findByText(unconfigured)).toBeTruthy();
});
it('also waits for the opportunity list before choosing an empty message',async()=>{
  let finish!: (reply:[number,Opportunity[]])=>void;
  statusMock.onGet('/api/settings/ai-config/status').reply(200,{configured:false});
  mock.onGet('/opportunities').reply(()=>new Promise<[number,Opportunity[]]>(resolve=>{finish=resolve;}));
  const view=mount();await waitFor(()=>expect(statusMock.history.get).toHaveLength(1));
  expect(screen.queryByText(unconfigured)).toBeNull();
  await waitFor(()=>expect(finish).toBeTypeOf('function'));
  await act(async()=>{finish([200,[]]);});
  expect(await list(view).findByText(unconfigured)).toBeTruthy();
});
