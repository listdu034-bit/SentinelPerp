import { useEffect, useRef } from 'react';
import { ColorType, createChart, LineStyle, type Time, type UTCTimestamp } from 'lightweight-charts';
import { chartColors, color } from '../colors';
import { qualityPalette, translucent } from './marketChart';
import { cumulativeDelta, isHealthyStatus, markers, percentSeries, priceAxisFormat, utcText, type CaseHour, type PhaseWindow, type Points, type Series } from './library';

const seconds = (time: string) => (Date.parse(time) / 1000) as UTCTimestamp;
const symbolsColor = (index: number) => color(index === 0 ? 'accent' : index % 2 ? 'tx-2' : 'neutral');
const stripBands = {
  oi: { top: .74, bottom: .20, label: '持仓量', swatch: 'tx-2' },
  funding: { top: .82, bottom: .12, label: '资金费', swatch: 'warn' },
  delta: { top: .90, bottom: .05, label: '累计主动买卖差', swatch: 'up' },
} as const;

function paint(name: string, fallback: string) {
  return color(name) || fallback;
}

function phaseTint(time: string, phases: PhaseWindow) {
  const at = Date.parse(time);
  if (!Number.isFinite(at)) return '';
  const hit = (start: string, end: string) => at >= Date.parse(start) && at < Date.parse(end);
  if (hit(phases.fall.start, phases.fall.end)) return paint('down-bg', 'rgba(255,107,107,.14)');
  if (hit(phases.rise.start, phases.rise.end)) return paint('up-bg', 'rgba(69,212,131,.14)');
  if (hit(phases.pre.start, phases.pre.end)) return paint('accent-bg', 'rgba(122,162,255,.14)');
  return '';
}

function bandPoint(time: string, value: number | null) {
  const at = seconds(time);
  return value === null || !Number.isFinite(value) ? { time: at } : { time: at, value };
}

export default function LibraryChart({ series, symbol, points, relative, onMinute, hourly, phases }: {
  series: Series; symbol: string; points: Points; relative?: boolean; onMinute?: (time: string) => void;
  hourly?: CaseHour[]; phases?: PhaseWindow;
}) {
  const host = useRef<HTMLDivElement>(null);
  const line = useRef<ReturnType<ReturnType<typeof createChart>['addLineSeries']>>();
  const click = useRef(onMinute);
  click.current = onMinute;
  const symbols = Object.keys(series);
  const strips = hourly !== undefined;
  const chartHeight = strips ? 480 : 310;

  useEffect(() => {
    const container = host.current;
    if (!container) return;
    const colors = chartColors();
    let width = container.clientWidth;
    const priceMargins = strips
      ? { top: .06, bottom: .28 }
      : { top: .12, bottom: relative ? .14 : .08 };
    const chart = createChart(container, {
      autoSize: false, width, height: chartHeight,
      layout: { attributionLogo: false, background: { type: ColorType.Solid, color: colors.background }, textColor: colors.text },
      grid: { vertLines: { color: colors.grid }, horzLines: { color: colors.grid } },
      timeScale: { timeVisible: true, secondsVisible: false, minBarSpacing: .01, lockVisibleTimeRangeOnResize: true },
      localization: { timeFormatter: (time: Time) => typeof time === 'number' ? utcText(new Date(time * 1000).toISOString()) + ' UTC' : String(time) },
      rightPriceScale: { scaleMargins: priceMargins },
    });
    if (phases && series[symbol]) {
      const shade = chart.addHistogramSeries({
        priceScaleId: 'phases', priceLineVisible: false, lastValueVisible: false,
        autoscaleInfoProvider: () => ({ priceRange: { minValue: 0, maxValue: 1 } }),
      });
      chart.priceScale('phases').applyOptions({ visible: false, scaleMargins: priceMargins });
      shade.setData(series[symbol].map(point => {
        const tint = phaseTint(point.time, phases);
        const time = seconds(point.time);
        return tint ? { time, value: 1, color: tint } : { time };
      }));
    }
    Object.entries(series).forEach(([key, rows], index) => {
      const main = key === symbol;
      const track = chart.addLineSeries({
        color: symbolsColor(index), lineWidth: main ? 2 : 1,
        lineStyle: main ? LineStyle.Solid : index % 2 ? LineStyle.Dashed : LineStyle.Dotted,
        priceLineVisible: false, lastValueVisible: false, priceScaleId: 'right',
        priceFormat: relative
          ? { type: 'custom', formatter: (value: number) => value.toFixed(2) + '%' }
          : priceAxisFormat(rows),
      });
      if (main) line.current = track;
      track.setData((relative ? percentSeries(rows) : rows).map(({ time, close }) =>
        close === null ? { time: seconds(time) } : { time: seconds(time), value: close }));
    });
    if (hourly) {
      const totals = cumulativeDelta(hourly.map(row => row.delta_usd));
      ([
        { id: 'oi' as const, values: hourly.map(row => row.oi_usd), tint: paint('tx-2', '#A3ABB7') },
        { id: 'funding' as const, values: hourly.map(row => row.funding_avg), tint: paint('warn', '#F5B544') },
        { id: 'delta' as const, values: totals, tint: paint('up', '#45D483') },
      ]).forEach(band => {
        const track = chart.addLineSeries({
          color: band.tint, lineWidth: 1, priceLineVisible: false, lastValueVisible: false, priceScaleId: band.id,
        });
        chart.priceScale(band.id).applyOptions({ visible: false, scaleMargins: { top: stripBands[band.id].top, bottom: stripBands[band.id].bottom } });
        track.setData(hourly.map((row, index) => bandPoint(row.hour, band.values[index])));
      });
    }
    if (relative && series[symbol]) {
      const palette = qualityPalette();
      const strip = chart.addHistogramSeries({ priceScaleId: 'quality', priceLineVisible: false, lastValueVisible: false });
      chart.priceScale('quality').applyOptions({ visible: false, scaleMargins: { top: .97, bottom: 0 } });
      strip.setData(series[symbol].map(point => {
        const bad = Object.entries(point.statuses ?? {})
          .filter(([source,state])=>!isHealthyStatus(source,state)).map(([,state])=>state);
        const tint = !point.present || bad.some(state => state !== 'STALE' && state !== 'PARTIAL')
          ? palette.warn : bad.length ? translucent(palette.warn, .45) : palette.complete;
        return { time: seconds(point.time), value: 1, color: tint };
      }));
    }
    chart.subscribeClick(event => {
      if (typeof event.time === 'number') click.current?.(new Date(event.time * 1000).toISOString());
    });
    if (width > 0) chart.timeScale().fitContent();
    const resize = () => {
      const nextWidth = container.clientWidth;
      if (nextWidth <= 0 || nextWidth === width) return;
      const needsInitialFit = width === 0;
      width = nextWidth;
      chart.resize(width, chartHeight, true);
      if (needsInitialFit) chart.timeScale().fitContent();
    };
    const observer = typeof ResizeObserver === 'undefined' ? undefined : new ResizeObserver(resize);
    if (observer) observer.observe(container);
    else window.addEventListener('resize', resize);
    return () => {
      observer?.disconnect();
      window.removeEventListener('resize', resize);
      line.current = undefined;
      chart.remove();
    };
  }, [series, symbol, relative, hourly, phases, strips, chartHeight]);

  useEffect(() => {
    const rows = relative ? percentSeries(series[symbol] ?? []) : series[symbol] ?? [];
    const available = new Set(rows.filter(row => row.close !== null).map(row => seconds(row.time)));
    line.current?.setMarkers(markers.flatMap((key, i) => {
      const time = points[key];
      if (!time || !available.has(seconds(time))) return [];
      return [{
        time: seconds(time), position: i === 1 ? 'aboveBar' as const : 'belowBar' as const,
        shape: i === 1 ? 'arrowDown' as const : 'arrowUp' as const,
        color: color('accent'), text: i === 1 ? '顶' : '底',
      }];
    }).sort((a, b) => a.time - b.time));
  }, [points, series, symbol, relative]);

  const label = strips
    ? (relative ? '窗口收盘价变化与阶段指标' : '窗口收盘价与阶段指标')
    : (relative ? '窗口收盘价变化与分钟质量' : '窗口收盘价');
  return <>
    {(relative || strips) && <div className="lib-legend" aria-label={strips ? '图例' : '合约图例'}>{relative && symbols.map((key, index) =>
      <span key={key}><i style={{ borderColor: symbolsColor(index), borderStyle: index === 0 ? 'solid' : index % 2 ? 'dashed' : 'dotted' }}/>{key}</span>)}
      {strips && (Object.keys(stripBands) as (keyof typeof stripBands)[]).map(id =>
        <span key={id}><i style={{ borderColor: color(stripBands[id].swatch) }}/>{stripBands[id].label}</span>)}</div>}
    <div ref={host} className={strips ? 'lib-chart strips' : 'lib-chart'} aria-label={label}/>
    {relative && <p className="lib-muted">分钟质量条 · 缺口以警示色显示</p>}
    <a className="lib-chart-credit" href="https://www.tradingview.com/" target="_blank" rel="noreferrer">图表由 TradingView 提供</a>
  </>;
}
