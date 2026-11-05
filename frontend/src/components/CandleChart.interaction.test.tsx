// @vitest-environment jsdom
import { act, cleanup, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
const chart = vi.hoisted(() => {
  const scale = { applyOptions: vi.fn(), scrollToRealTime: vi.fn(),fitContent:vi.fn() };
  return { scale, crosshair: undefined as undefined | ((event: {time?: number}) => void),
    options: undefined as any, setData: vi.fn(), remove: vi.fn() };
});
vi.mock('lightweight-charts', () => ({ ColorType: { Solid: 'solid' }, TickMarkType:{Year:0,Month:1,DayOfMonth:2,Time:3,TimeWithSeconds:4},createChart: (_container: unknown, options: unknown) => {
  chart.options = options;
  return { addCandlestickSeries: () => ({setData: chart.setData, setMarkers: vi.fn()}),
    addHistogramSeries: () => ({setData: vi.fn()}), priceScale: () => ({applyOptions: vi.fn()}),
    timeScale: () => chart.scale, subscribeCrosshairMove: (fn: typeof chart.crosshair) => {chart.crosshair = fn;},
    unsubscribeCrosshairMove: vi.fn(), remove: chart.remove };
} }));
import CandleChart from './CandleChart';
import {chartTime} from '../format';
const rows = [2, 1].map(minute => ({symbol:'BTC-USDT-SWAP', exchange:'OKX', interval:'1m',
  time:`2026-11-04T11:0${minute}:00Z`, open:minute, high:minute+1, low:minute-1, close:minute+.5, volume:minute*10}));
afterEach(() => { cleanup(); vi.clearAllMocks(); });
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
