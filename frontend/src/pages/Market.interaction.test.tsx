// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { m2Http } from '../m2';
import type { MinuteRow } from '../signal/marketData';
const fixture=vi.hoisted(()=>({width:1440,exchange:'OKX',rows:[] as MinuteRow[],rolling:vi.fn(),minutes:vi.fn(),chart:vi.fn()}));
vi.mock('../signal/layout',()=>({useContainerWidth:()=>({containerRef:()=>{},width:fixture.width})}));
vi.mock('../signal/marketData',async importOriginal=>({...await importOriginal<typeof import('../signal/marketData')>(),useMinuteRows:()=>({data:fixture.rows,isPending:false,isError:false,refetch:vi.fn()})}));
vi.mock('../signal/data',async importOriginal=>({...await importOriginal<typeof import('../signal/data')>(),useRollingPoint:(symbol:string,time?:string)=>{fixture.rolling(symbol,time);return {data:[],isPending:false,isError:false};}}));
vi.mock('../api',async importOriginal=>({...await importOriginal<typeof import('../api')>(),useCandles:()=>({data:{items:[{symbol:'BTC-USDT-SWAP',exchange:fixture.exchange,interval:'1m',time:'2026-11-14T12:00:00Z',open:100,high:110,low:90,close:101,volume:12}]},isPending:false,isError:false,refetch:vi.fn()})}));
vi.mock('../components/CandleChart',()=>({default:({height}:{height:number})=>{fixture.chart();return <div data-testid="candle-chart" data-height={height}/>;}}));
vi.mock('../signal/MarketMinutes',async importOriginal=>{
  const original=await importOriginal<typeof import('../signal/MarketMinutes')>();
  return {MarketMinutes:(props:Parameters<typeof original.MarketMinutes>[0])=>{fixture.minutes();return <original.MarketMinutes {...props}/>;}};
});
import Market from './Market';
const now=Date.parse('2026-11-14T12:00:00Z');
const minute=(age:number,final=true):MinuteRow=>({symbol:'BTC-USDT-SWAP',time:new Date(now-age*60000).toISOString(),is_final:final,price_close:100,trade_status:'ZERO',book_status:'VALID',obi_10bps_status:'VALID',oi_status:'VALID',funding_status:'VALID',basis_status:'VALID',liq_status:'NONE_OBSERVED',quality:1,custom_field:'完整保留'});
function Location(){return <output aria-label="当前路径">{useLocation().pathname}</output>;}
let mock: MockAdapter;
function page(symbol = 'BTC-USDT-SWAP') {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={client}>
    <MemoryRouter initialEntries={[`/markets/${symbol}`]}>
      <Routes><Route path="/markets/:symbol" element={<><Market/><Location/></>}/></Routes>
    </MemoryRouter>
  </QueryClientProvider>);
}
beforeEach(() => {
  mock = new MockAdapter(m2Http);
  for (const symbol of ['BTC-USDT-SWAP', 'ETH-USDT-SWAP']) {
    mock.onGet(`/opportunity-model/phases/${symbol}`).reply(200, { symbol, rows: [] });
  }
});
beforeEach(()=>{vi.spyOn(Date,'now').mockReturnValue(now);fixture.width=1440;fixture.exchange='OKX';fixture.rows=[minute(0,false),minute(1),minute(2)];fixture.rolling.mockClear();fixture.minutes.mockClear();fixture.chart.mockClear();});
afterEach(()=>{cleanup();mock.restore();vi.restoreAllMocks();});
it.each([[1440,'wide',10,402],[1000,'medium',10,402],[390,'phone',5,300]] as const)('uses container width %s for %s layout',(width,tier,columns,height)=>{
  fixture.width=width;const view=page();expect(view.container.querySelector('.mk-page')?.getAttribute('data-layout')).toBe(tier);
  const table=within(screen.getByRole('region',{name:'分钟结果'})).getByRole('table');
  expect(within(table).getAllByRole('columnheader')).toHaveLength(columns);
  expect(screen.getByTestId('candle-chart').getAttribute('data-height')).toBe(String(height));
});
it('phone minute sheet opens with every actual field and closes',()=>{
  fixture.width=390;page();const section=screen.getByRole('region',{name:'分钟结果'});
  fireEvent.click(within(section).getAllByRole('row')[1]);
  const dialog=screen.getByRole('dialog');expect(within(dialog).getByText('custom_field')).toBeTruthy();expect(within(dialog).getByText('完整保留')).toBeTruthy();
  fireEvent.click(within(dialog).getByRole('button',{name:'关闭分钟结果'}));expect(screen.queryByRole('dialog')).toBeNull();
});
it('slash focuses search, invalid input stays inline, eth navigates uppercase',()=>{
  page();const input=screen.getByRole('textbox',{name:'切换合约'});
  fireEvent.keyDown(window,{key:'/'});expect(document.activeElement).toBe(input);
  fireEvent.change(input,{target:{value:'ETH/USDT'}});fireEvent.submit(input.closest('form')!);
  expect(screen.getByRole('alert').textContent).toContain('请输入有效合约代码');expect(screen.getByLabelText('当前路径').textContent).toBe('/markets/BTC-USDT-SWAP');
  fireEvent.change(input,{target:{value:'eth'}});fireEvent.submit(input.closest('form')!);
  expect(screen.getByLabelText('当前路径').textContent).toBe('/markets/ETH-USDT-SWAP');
});
it('queries rolling at newest recent final, then disables rolling for stale finals',()=>{
  const view=page();expect(fixture.rolling).toHaveBeenLastCalledWith('BTC-USDT-SWAP',minute(1).time);
  view.unmount();fixture.rows=[minute(0,false),minute(30)];page();
  expect(fixture.rolling).toHaveBeenLastCalledWith('BTC-USDT-SWAP',undefined);
  expect(screen.getByText('暂无 final 分钟')).toBeTruthy();
});
it('shows 60 newest rows initially and expands in batches',()=>{
  fixture.rows=Array.from({length:65},(_,i)=>minute(i));page();
  const table=within(screen.getByRole('region',{name:'分钟结果'})).getByRole('table');
  expect(within(table).getAllByRole('row')).toHaveLength(61);fireEvent.click(screen.getByRole('button',{name:'显示更多（剩余 5）'}));expect(within(table).getAllByRole('row')).toHaveLength(66);
});

it('keeps three search keystrokes local without rendering minutes or candles',async()=>{
  page();
  await act(async()=>{for(let i=0;i<3;i++)await new Promise(resolve=>setTimeout(resolve,0));});
  fixture.minutes.mockClear();fixture.chart.mockClear();fixture.rolling.mockClear();
  const input=screen.getByRole('textbox',{name:'切换合约'}) as HTMLInputElement;
  for(const value of ['e','et','eth'])fireEvent.change(input,{target:{value}});
  await act(async()=>{for(let i=0;i<3;i++)await new Promise(resolve=>setTimeout(resolve,0));});
  expect(input.value).toBe('ETH');
  expect(fixture.minutes).not.toHaveBeenCalled();expect(fixture.chart).not.toHaveBeenCalled();
  expect(fixture.rolling).not.toHaveBeenCalled();
  fireEvent.submit(input.closest('form')!);
  expect(screen.getByLabelText('当前路径').textContent).toBe('/markets/ETH-USDT-SWAP');
  expect((screen.getByRole('textbox',{name:'切换合约'}) as HTMLInputElement).value).toBe('');
});

it.each([1440,390])('explains reference collection under the market header at %s',width=>{
  fixture.width=width;
  fixture.rows=fixture.rows.map(row=>({...row,trade_status:'NOT_COLLECTED',volume_usd:null,delta_usd:null,cvd:null,cvd_status:'NOT_COLLECTED'}));
  const view=page();
  const note=screen.getByText('参考币：用作大盘背景，不采集逐笔成交（成交量、CVD、买卖比为空）');
  expect(note.classList.contains('sg-muted')).toBe(true);
  expect(view.container.querySelector('.mk-header')!.nextElementSibling).toBe(note);
});

it('explains candles-only collection when trades and open interest are both uncollected',()=>{
  fixture.rows=fixture.rows.map(row=>({...row,trade_status:'NOT_COLLECTED',oi_status:'NOT_COLLECTED',volume_usd:null,oi:null}));
  page();
  expect(screen.getByText('仅 K 线：只采集 1 分钟 K 线，其余来源为未采集，不计为缺失')).toBeTruthy();
  expect(screen.queryByText('参考币：用作大盘背景，不采集逐笔成交（成交量、CVD、买卖比为空）')).toBeNull();
});

it('shows a dated 60-day phase strip and a text legend on the phone', async () => {
  fixture.width = 390;
  const symbol = 'BICO-USDT-SWAP';
  mock.onGet(`/opportunity-model/phases/${symbol}`).reply(200, {
    symbol, rows: [{ symbol, bar_open: '2026-11-12T16:00:00Z', phase: 'range' }],
  });
  page(symbol);
  const region = within(screen.getByRole('region', { name: '60 天阶段' }));
  const latest = await region.findByTitle('2026-11-13 · 未起爆');
  expect(latest.getAttribute('data-phase')).toBe('range');
  expect(region.getAllByRole('listitem')).toHaveLength(60);
  expect(region.getByText('数据不足', { exact: true })).toBeTruthy();
});

it('shows accumulating empty state when no phase rows exist on fresh start', async () => {
  page('BTC-USDT-SWAP');
  const region = within(screen.getByRole('region', { name: '60 天阶段' }));
  expect(await region.findByText('数据积累中，暂无阶段历史')).toBeTruthy();
});

it('uses 币 units instead of 张 across Market header, CurrentMinute, and MarketMinutes on Binance', () => {
  fixture.exchange = 'BINANCE';
  fixture.rows = [{ ...minute(0, true), oi: 2_500_000 }];
  const view = page('BTC-USDT-SWAP');
  expect(screen.getByText('24h 成交量（币）')).toBeTruthy();
  expect(screen.getAllByText('持仓（币）').length).toBeGreaterThanOrEqual(2);
  expect(screen.getByRole('region', { name: '当前分钟' }).textContent).toContain('2.5M 币');
  expect(view.container.textContent).not.toContain('张');
});
