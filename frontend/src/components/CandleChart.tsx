import { useEffect, useRef, useState } from "react";
import { ColorType, createChart, TickMarkType, type Time, type UTCTimestamp } from "lightweight-charts";
import { chartColors } from "../colors";
import { chartTime, compact, price } from "../format";
import type { Phase } from "../m2";
import type { CandleResponse } from "../types";
import * as Tooltip from '@radix-ui/react-tooltip';
import { MarketCell, StateTag, clockMinute, money } from '../signal/marketCells';
import { minuteVolumes, qualityPalette, stripColor, tooltipPosition, visibleVolumeMaximum } from '../signal/marketChart';
import { sourceState, type MinuteRow } from '../signal/marketData';
const EMPTY_PHASES: Phase[] = [];
const timeSeconds = (time:Time) => typeof time === 'number' ? time : Date.parse(typeof time === 'string' ? time : `${time.year}-${String(time.month).padStart(2,'0')}-${String(time.day).padStart(2,'0')}`) / 1000;
export const candleTime = (time:Time) => chartTime(timeSeconds(time));
export function candleTick(time:Time,type:TickMarkType) {
  const date=new Date(timeSeconds(time)*1000);
  if(!Number.isFinite(date.getTime())) return '—';
  if(type===TickMarkType.Year) return String(date.getFullYear());
  if(type===TickMarkType.Month) return new Intl.DateTimeFormat('zh-CN',{month:'short'}).format(date);
  if(type===TickMarkType.DayOfMonth) return candleTime(time).slice(0,5);
  const clock=candleTime(time).slice(6);
  return type===TickMarkType.TimeWithSeconds?`${clock}:${String(date.getSeconds()).padStart(2,'0')}`:clock;
}
export function candleSeries(rows: CandleResponse[]) {
  const unique = new Map<number, CandleResponse>();
  for (const row of rows) {
    const time = Math.floor(Date.parse(row.time) / 1000);
    if (
      Number.isFinite(time) &&
      [row.open, row.high, row.low, row.close].every(Number.isFinite)
    )
      unique.set(time, row);
  }
  return [...unique]
    .sort(([a], [b]) => a - b)
    .map(([time, row]) => ({
      time: time as UTCTimestamp,
      open: row.open,
      high: row.high,
      low: row.low,
      close: row.close,
    }));
}
export default function CandleChart({
  rows,
  phases = EMPTY_PHASES,
  currentStage,
  quality,
  height = 400,
  unit,
}: {
  quality?: MinuteRow[];
  height?: number;
  unit?: '张' | '币';
  rows: CandleResponse[];
  phases?: Phase[];
  currentStage?: { time: string; label: string };
}) {
  const container = useRef<HTMLDivElement>(null);
  const [hover, setHover] = useState<CandleResponse>();
  const [pointer, setPointer] = useState<{x:number;y:number}>();
  const strip = useRef<ReturnType<ReturnType<typeof createChart>["addHistogramSeries"]>>();
  const chartRef = useRef<ReturnType<typeof createChart>>();
  const visibleVolumes = useRef<ReturnType<typeof minuteVolumes>>([]);
  const [axis,setAxis] = useState<{maximum?:number;paneHeight:number}>({paneHeight:height});
  const updateAxis = useRef(() => {});
  updateAxis.current = () => {
    const chart = chartRef.current;
    if (!chart) return;
    const scale = chart.timeScale(),range = scale.getVisibleRange();
    const maximum = visibleVolumeMaximum(visibleVolumes.current,range ? {from:timeSeconds(range.from),to:timeSeconds(range.to)} : null);
    const paneHeight = Math.max(0,height-scale.height());
    setAxis(previous => previous.maximum === maximum && previous.paneHeight === paneHeight ? previous : {maximum,paneHeight});
  };
  const rowsRef = useRef(rows);
  rowsRef.current = rows;
  const volume = useRef<ReturnType<ReturnType<typeof createChart>["addHistogramSeries"]>>();
  const series =
    useRef<
      ReturnType<ReturnType<typeof createChart>["addCandlestickSeries"]>
    >();
  const previousRange = useRef<string>("");
  const updateViewport = useRef(() => {});
  updateViewport.current = () => {
    if (!chartRef.current || !container.current) return;
    const data = candleSeries(rowsRef.current);
    const width = container.current.clientWidth;
    const fit = (data.length + 5) * 6 <= width - 70;
    const key = `${rowsRef.current[0]?.symbol}-${rowsRef.current[0]?.interval}-${fit ? `fit-${width}-${data.length}` : 'recent'}`;
    if (previousRange.current === key) return;
    if (fit) chartRef.current.timeScale().fitContent();
    else {
      chartRef.current.timeScale().applyOptions({ barSpacing:6, rightOffset:5 });
      chartRef.current.timeScale().scrollToRealTime();
    }
    previousRange.current = key;
  };
  useEffect(() => {
    if (!container.current) return;
    const colors = chartColors();
    const chart = createChart(container.current, {
      autoSize: true,
      height,
      layout: { attributionLogo: false, background: { type: ColorType.Solid, color: colors.background }, textColor: colors.text },
      grid: { vertLines: { color: colors.grid }, horzLines: { color: colors.grid } },
      rightPriceScale: { borderColor: colors.line, scaleMargins: { top: .12, bottom: .25 } },
      timeScale: { timeVisible: true, secondsVisible: false, barSpacing: 6, rightOffset: 5, tickMarkFormatter:candleTick },
      localization: { locale: "zh-CN", timeFormatter: candleTime },
    });
    chartRef.current = chart;
    series.current = chart.addCandlestickSeries({
      priceFormat: { type: 'custom', formatter: price, minMove: 1e-12 },
      upColor: colors.transparent,
      downColor: colors.down,
      borderVisible: true,
      borderUpColor: colors.up,
      borderDownColor: colors.down,
      wickUpColor: colors.up,
      wickDownColor: colors.down,
    });
    volume.current = chart.addHistogramSeries({ priceScaleId: 'volume', priceFormat: { type: 'volume' }, lastValueVisible: false, priceLineVisible: false });
    chart.priceScale('volume').applyOptions({ visible: false, scaleMargins: { top: .84, bottom: 0 } });
    const crosshair = (event: { time?: unknown; point?: {x:number;y:number} }) => {
      const row = rowsRef.current.find(row => Math.floor(Date.parse(row.time) / 1000) === event.time);
      setHover(row);
      setPointer(row ? event.point : undefined);
    };
    chart.subscribeCrosshairMove(crosshair);
    const visibleRangeChanged = () => updateAxis.current();
    chart.timeScale().subscribeVisibleTimeRangeChange(visibleRangeChanged);
    const observer = typeof ResizeObserver === 'undefined' ? undefined : new ResizeObserver(() => {updateViewport.current();updateAxis.current();});
    observer?.observe(container.current);
    return () => {
      observer?.disconnect();
      chart.unsubscribeCrosshairMove(crosshair);
      chart.timeScale().unsubscribeVisibleTimeRangeChange(visibleRangeChanged);
      chart.remove();
      strip.current = undefined;
      volume.current = undefined;
      series.current = undefined;
      chartRef.current = undefined;
      previousRange.current = "";
    };
  }, []);
  useEffect(() => {
    const data = candleSeries(rows);
    series.current?.setData(data);
    const colors = chartColors();
    const chart = chartRef.current;
    const minuteQuality = quality !== undefined && rows[0]?.interval === '1m';
    if (minuteQuality && chart) {
      const palette = qualityPalette();
      const normalized = data.map(candle => [...rows].reverse().find(row => Math.floor(Date.parse(row.time)/1000) === candle.time)!);
      visibleVolumes.current = minuteVolumes(normalized,quality!,palette);
      volume.current?.setData(visibleVolumes.current.map(bar=>({...bar,time:bar.time as UTCTimestamp})));
      if (!strip.current) strip.current = chart.addHistogramSeries({priceScaleId:'quality',lastValueVisible:false,priceLineVisible:false,autoscaleInfoProvider:()=>({priceRange:{minValue:0,maxValue:1}})});
      const indexed = new Map(quality!.map(row=>[Math.floor(Date.parse(row.time)/1000),row]));
      strip.current.setData(data.map(candle=>({time:candle.time,value:1,color:stripColor(indexed.get(Number(candle.time)),palette)})));
      chart.priceScale('quality').applyOptions({visible:false,scaleMargins:{top:.95,bottom:.03}});
      chart.priceScale('volume').applyOptions({visible:false,scaleMargins:{top:.78,bottom:.06}});
    } else {
      visibleVolumes.current = [];
      if (strip.current && chart) {chart.removeSeries(strip.current);strip.current=undefined;}
      chart?.priceScale('volume').applyOptions({visible:false,scaleMargins:{top:.84,bottom:0}});
      volume.current?.setData(data.map(candle => {
        const row = [...rows].reverse().find(row => Math.floor(Date.parse(row.time) / 1000) === candle.time);
        return {time:candle.time,value:Number.isFinite(row?.volume)?row!.volume:0,color:candle.close>=candle.open?colors.volumeUp:colors.volumeDown};
      }));
    }
    const markers = new Map<number, string>();
    for (const phase of phases) {
      const start = Date.parse(phase.start_time) / 1000;
      if (
        !Number.isFinite(start) ||
        !data.length ||
        start < Number(data[0].time) ||
        start > Number(data[data.length - 1].time)
      )
        continue;
      const candle = data.find((row) => Number(row.time) >= start);
      if (candle) markers.set(Number(candle.time), phase.stage);
    }
    if (currentStage) {
      const observed = Date.parse(currentStage.time) / 1000;
      const candle = [...data]
        .reverse()
        .find((row) => Number(row.time) <= observed);
      if (candle && observed - Number(candle.time) < 120)
        markers.set(Number(candle.time), `当前识别：${currentStage.label}`);
    }
    series.current?.setMarkers(
      [...markers]
        .sort(([a], [b]) => a - b)
        .map(([time, text]) => ({
          time: time as UTCTimestamp,
          position: "aboveBar" as const,
          shape: "arrowDown" as const,
          color: colors.accent,
          text,
        })),
    );
    updateViewport.current();
    updateAxis.current();
  }, [rows, phases, currentStage, quality]);
  useEffect(()=>{chartRef.current?.applyOptions({height});updateAxis.current();},[height]);
  const selected = hover && rows.find(row=>row.time===hover.time);
  const displayed = selected ?? rows.reduce<CandleResponse | undefined>(
    (latest, row) => !latest || Date.parse(row.time) > Date.parse(latest.time) ? row : latest, undefined,
  );
  const feature = displayed && rows[0]?.interval==='1m' ? quality?.find(row=>Date.parse(row.time)===Date.parse(displayed.time)) : undefined;
  const popupRow: MinuteRow | undefined = feature ?? (displayed ? {symbol:displayed.symbol,time:displayed.time,is_final:false} : undefined);
  const position = pointer ? tooltipPosition(pointer.x,pointer.y,container.current?.clientWidth??0,height) : undefined;
  const qtyUnit = unit ?? (displayed?.exchange?.toUpperCase() === 'BINANCE' ? '币' : '张');
  return (
    <div className={'chart-box'+(quality!==undefined?' sg mk-chart':'')}>
      {quality===undefined && <div className="chart-legend" role="status">{displayed ? `开 ${price(displayed.open)} 高 ${price(displayed.high)} 低 ${price(displayed.low)} 收 ${price(displayed.close)} 量 ${compact(displayed.volume)} ${qtyUnit}` : '暂无 K 线数据'}</div>}
      <div className="chart-canvas" ref={container} style={{height}} role="img" aria-label="市场 OHLC K 线图" />
      {quality!==undefined && rows[0]?.interval==='1m' && <>
        <span className="mk-chart-axis-label" aria-label="可见区域最大成交额" style={{top:axis.paneHeight*.78-5}}>{axis.maximum===undefined?'—':money(axis.maximum)}</span>
        <span className="mk-chart-axis-label mk-chart-quality-label" style={{top:axis.paneHeight*.96-5}}>分钟质量</span>
      </>}
      {quality!==undefined && pointer && displayed && <Tooltip.Provider><div className="mk-chart-tip" role="tooltip" style={position}>
        <header>{clockMinute(displayed.time)} · {feature?feature.is_final?'final':'未 final':rows[0]?.interval==='1m'?'无分钟结果':'分钟状态仅 1m 提供'}</header>
        <dl>{([['开',displayed.open],['高',displayed.high],['低',displayed.low],['收',displayed.close]] as const).map(([label,value])=><div key={label}><dt>{label}</dt><dd>{price(value)}</dd></div>)}
          {popupRow && <><div><dt>成交额</dt><dd>{sourceState(popupRow,'trade_status')==='ZERO'&&<StateTag state="ZERO" label="成交"/>}<MarketCell row={popupRow} field="volume_usd"/></dd></div><div><dt>基差 bps</dt><dd><MarketCell row={popupRow} field="basis_mark_index_bps"/></dd></div><div><dt>清算 多/空</dt><dd><MarketCell row={popupRow} field="liquidations"/></dd></div></>}
        </dl>
      </div></Tooltip.Provider>}
      <a className="chart-credit" href="https://www.tradingview.com/" target="_blank" rel="noreferrer">
        TradingView Lightweight Charts™ · Copyright (с) 2024 TradingView, Inc.
      </a>
    </div>
  );
}
