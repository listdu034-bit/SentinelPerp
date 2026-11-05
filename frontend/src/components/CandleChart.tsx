import { useEffect, useRef, useState } from "react";
import { ColorType, createChart, TickMarkType, type Time, type UTCTimestamp } from "lightweight-charts";
import { chartColors } from "../colors";
import { chartTime, compact, price } from "../format";
import type { Phase } from "../m2";
import type { CandleResponse } from "../types";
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
}: {
  rows: CandleResponse[];
  phases?: Phase[];
  currentStage?: { time: string; label: string };
}) {
  const container = useRef<HTMLDivElement>(null);
  const [hover, setHover] = useState<CandleResponse>();
  const rowsRef = useRef(rows);
  rowsRef.current = rows;
  const volume = useRef<ReturnType<ReturnType<typeof createChart>["addHistogramSeries"]>>();
  const series =
    useRef<
      ReturnType<ReturnType<typeof createChart>["addCandlestickSeries"]>
    >();
  const chartRef = useRef<ReturnType<typeof createChart>>();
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
      height: 400,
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
    const crosshair = (event: { time?: unknown }) => setHover(rowsRef.current.find(row => Math.floor(Date.parse(row.time) / 1000) === event.time));
    chart.subscribeCrosshairMove(crosshair);
    const observer = typeof ResizeObserver === 'undefined' ? undefined : new ResizeObserver(() => updateViewport.current());
    observer?.observe(container.current);
    return () => {
      observer?.disconnect();
      chart.unsubscribeCrosshairMove(crosshair);
      chart.remove();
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
    volume.current?.setData(data.map(candle => {
      const row = [...rows].reverse().find(row => Math.floor(Date.parse(row.time) / 1000) === candle.time);
      return { time: candle.time, value: Number.isFinite(row?.volume) ? row!.volume : 0, color: candle.close >= candle.open ? colors.volumeUp : colors.volumeDown };
    }));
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
  }, [rows, phases, currentStage]);
  const displayed = hover && rows.includes(hover) ? hover : rows.reduce<CandleResponse | undefined>(
    (latest, row) => !latest || Date.parse(row.time) > Date.parse(latest.time) ? row : latest, undefined,
  );
  return (
    <div className="chart-box">
      <div className="chart-legend" role="status">{displayed ? `开 ${price(displayed.open)} 高 ${price(displayed.high)} 低 ${price(displayed.low)} 收 ${price(displayed.close)} 量 ${compact(displayed.volume)} 张` : '暂无 K 线数据'}</div>
      <div className="chart-canvas" ref={container} role="img" aria-label="市场 OHLC K 线图" />
      <a className="chart-credit" href="https://www.tradingview.com/" target="_blank" rel="noreferrer">
        TradingView Lightweight Charts™ · Copyright (с) 2024 TradingView, Inc.
      </a>
    </div>
  );
}
