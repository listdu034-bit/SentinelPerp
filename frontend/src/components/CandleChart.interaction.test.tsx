// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { URL as NodeURL } from 'node:url';
import { act, cleanup, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
const chart = vi.hoisted(() => {
  const scale = { applyOptions: vi.fn(), scrollToRealTime: vi.fn(),fitContent:vi.fn(),
    getVisibleRange:vi.fn(()=>null as {from:number;to:number}|null),height:vi.fn(()=>26),
    subscribeVisibleTimeRangeChange:vi.fn(),unsubscribeVisibleTimeRangeChange:vi.fn() };
  return { scale, crosshair: undefined as undefined | ((event: {time?: number;point?:{x:number;y:number}}) => void),
    options: undefined as any, setData: vi.fn(), histograms:[] as ReturnType<typeof vi.fn>[], markers:vi.fn(), removeSeries:vi.fn(), remove: vi.fn() };
});
vi.mock('lightweight-charts', () => ({ ColorType: { Solid: 'solid' }, TickMarkType:{Year:0,Month:1,DayOfMonth:2,Time:3,TimeWithSeconds:4},createChart: (_container: unknown, options: unknown) => {
  chart.options = options;
  return { addCandlestickSeries: () => ({setData: chart.setData, setMarkers: chart.markers}),
    addHistogramSeries: () => {const setData=vi.fn();chart.histograms.push(setData);return {setData};}, priceScale: () => ({applyOptions: vi.fn()}),
    timeScale: () => chart.scale, subscribeCrosshairMove: (fn: typeof chart.crosshair) => {chart.crosshair = fn;},
    applyOptions:vi.fn(),removeSeries:chart.removeSeries,unsubscribeCrosshairMove: vi.fn(), remove: chart.remove };
} }));
import CandleChart from './CandleChart';
import {chartTime} from '../format';
const rows = [2, 1].map(minute => ({symbol:'BTC-USDT-SWAP', exchange:'OKX', interval:'1m',
  time:`2026-11-04T11:0${minute}:00Z`, open:minute, high:minute+1, low:minute-1, close:minute+.5, volume:minute*10}));
afterEach(() => { cleanup(); vi.clearAllMocks();chart.histograms=[];chart.scale.getVisibleRange.mockReturnValue(null); });
it('shows latest OHLCV before hover, selected candle on crosshair, latest on leave', () => {
  const view = render(<CandleChart rows={rows} />);
  expect(screen.getByRole('status').textContent).toContain('开 2.000');
  act(() => chart.crosshair?.({time:Date.parse(rows[1].time)/1000}));
  expect(screen.getByRole('status').textContent).toContain('开 1.000');
  expect(screen.getByRole('status').textContent).toContain('量 10.0 张');
  act(() => chart.crosshair?.({}));
  expect(screen.getByRole('status').textContent).toContain('开 2.000');
  expect(chart.options.layout.attributionLogo).toBe(false);
  expect(chart.options.timeScale).toMatchObject({barSpacing:6,rightOffset:5});
  expect(chart.options.localization.timeFormatter(Date.parse(rows[0].time)/1000)).toBe(chartTime(Date.parse(rows[0].time)/1000));
  const tickTime=Date.parse(rows[0].time)/1000;
  expect(chart.options.timeScale.tickMarkFormatter(tickTime,3)).toBe(chartTime(tickTime).slice(6));
  expect(chart.options.timeScale.tickMarkFormatter(tickTime,2)).toBe(chartTime(tickTime).slice(0,5));
  expect(chart.options.timeScale.tickMarkFormatter(tickTime,1)).toBe(new Intl.DateTimeFormat('zh-CN',{month:'short'}).format(new Date(tickTime*1000)));
  expect(chart.options.timeScale.tickMarkFormatter(tickTime,0)).toBe(String(new Date(tickTime*1000).getFullYear()));
  view.rerender(<CandleChart rows={rows.map(row => ({...row, interval:'5m'}))} />);
  expect(chart.scale.scrollToRealTime).toHaveBeenCalledTimes(2);
  expect(screen.getByRole('link').getAttribute('href')).toBe('https://www.tradingview.com/');
});
it('fits sparse history but keeps dense history at readable candle spacing',()=>{
  const width=vi.spyOn(HTMLElement.prototype,'clientWidth','get').mockReturnValue(600);
  const view=render(<CandleChart rows={rows}/>);
  expect(chart.scale.fitContent).toHaveBeenCalledTimes(1);
  expect(chart.scale.scrollToRealTime).not.toHaveBeenCalled();
  const dense=Array.from({length:500},(_,i)=>({...rows[0],time:new Date(Date.parse(rows[0].time)+i*60000).toISOString()}));
  view.rerender(<CandleChart rows={dense}/>);
  expect(chart.scale.scrollToRealTime).toHaveBeenCalledTimes(1);
  expect(chart.scale.applyOptions).toHaveBeenCalledWith({barSpacing:6,rightOffset:5});
  width.mockRestore();
});

it('quality is optional: only 1m gets a separate strip, while phases/currentStage still create markers',()=>{
  const quality=rows.map(row=>({symbol:row.symbol,time:row.time,is_final:true,trade_status:'VALID',book_status:'VALID',oi_status:'VALID',basis_status:'VALID',volume_usd:120}));
  const view=render(<CandleChart rows={rows} quality={quality} currentStage={{time:rows[0].time,label:'观察'}}/>);
  expect(chart.histograms).toHaveLength(2);
  expect(chart.histograms[0].mock.calls.at(-1)?.[0][0].value).toBe(120);
  expect(chart.histograms[1].mock.calls.at(-1)?.[0].every((bar:{value:number})=>bar.value===1)).toBe(true);
  expect(chart.markers).toHaveBeenLastCalledWith(expect.arrayContaining([expect.objectContaining({text:'当前识别：观察'})]));
  view.rerender(<CandleChart rows={rows.map(row=>({...row,interval:'5m'}))} quality={quality}/>);
  expect(chart.removeSeries).toHaveBeenCalledTimes(1);
  expect(chart.histograms).toHaveLength(2);
  expect(chart.histograms[0].mock.calls.at(-1)?.[0][0].value).toBe(10);
});

it('legacy phase markers remain available without the quality prop',()=>{
  render(<CandleChart rows={rows} phases={[{stage:'积累',start_time:rows[1].time,end_time:rows[0].time,description:'阶段'}]}/>);
  expect(chart.histograms).toHaveLength(1);
  expect(chart.markers).toHaveBeenLastCalledWith(expect.arrayContaining([expect.objectContaining({text:'积累'})]));
  expect(screen.getByRole('status')).toBeTruthy();
});

it('crosshair quality popover uses source states and unobserved liquidation copy',()=>{
  const width=vi.spyOn(HTMLElement.prototype,'clientWidth','get').mockReturnValue(600);
  render(<CandleChart rows={rows} quality={[{symbol:rows[0].symbol,time:rows[0].time,is_final:false,trade_status:'PARTIAL',volume_usd:12,basis_status:'INVALID',liq_status:'NONE_OBSERVED'}]}/>);
  act(()=>chart.crosshair?.({time:Date.parse(rows[0].time)/1000,point:{x:580,y:100}}));
  const tip=screen.getByRole('tooltip');expect(tip.textContent).toContain('未 final');expect(tip.textContent).toContain('不全');expect(tip.textContent).toContain('无效');expect(tip.textContent).toContain('未见');expect(tip.style.left).toBe('352px');
  act(()=>chart.crosshair?.({}));expect(screen.queryByRole('tooltip')).toBeNull();width.mockRestore();
});

it('USD and quality axis labels track the visible 1m range and disappear at 5m',()=>{
  const first=Date.parse(rows[1].time)/1000,last=Date.parse(rows[0].time)/1000;
  chart.scale.getVisibleRange.mockReturnValue({from:first,to:last});
  const quality=rows.map((row,index)=>({symbol:row.symbol,time:row.time,is_final:true,trade_status:'VALID',volume_usd:index===0?32640000:100}));
  const view=render(<CandleChart rows={rows} quality={quality}/>);
  expect(screen.getByLabelText('可见区域最大成交额').textContent).toBe('$32.64M');
  expect(screen.getByText('分钟质量')).toBeTruthy();
  expect(screen.getByRole('link').textContent?.trim()).toBe('TradingView Lightweight Charts™ · Copyright (с) 2024 TradingView, Inc.');
  act(()=>{
    chart.scale.getVisibleRange.mockReturnValue({from:first,to:first});
    chart.scale.subscribeVisibleTimeRangeChange.mock.calls.at(-1)?.[0]();
  });
  expect(screen.getByLabelText('可见区域最大成交额').textContent).toBe('$100.0');
  view.rerender(<CandleChart rows={rows.map(row=>({...row,interval:'5m'}))} quality={quality}/>);
  expect(screen.queryByLabelText('可见区域最大成交额')).toBeNull();
  expect(screen.queryByText('分钟质量')).toBeNull();
});

it('hides the quality axis label in the phone tier so price ticks remain clear',()=>{
  const quality=rows.map(row=>({symbol:row.symbol,time:row.time,is_final:true,trade_status:'VALID',volume_usd:100}));
  render(<div className="mk-phone"><CandleChart rows={rows} quality={quality}/></div>);
  const label=screen.getByText('分钟质量');
  expect(label.classList.contains('mk-chart-quality-label')).toBe(true);
  expect(label.closest('.mk-phone')).not.toBeNull();
  // Read from disk to bypass Vitest CSS processing; use Node's URL in jsdom.
  const marketStyles = readFileSync(new NodeURL('../signal/market.css', import.meta.url), 'utf8');
  // jsdom does not lay out the chart; assert the phone-tier hiding rule.
  expect(marketStyles).toMatch(/\.mk-phone\s+\.mk-chart-quality-label\s*\{\s*display:\s*none;?\s*\}/);
});

it('uses 币 volume unit for Binance candles in legend', () => {
  render(<CandleChart rows={rows.map(row => ({ ...row, exchange: 'BINANCE' }))} />);
  expect(screen.getByRole('status').textContent).toContain('量 20.0 币');
});
