import { useEffect, useRef } from 'react';
import { ColorType, createChart, LineStyle, type Time, type UTCTimestamp } from 'lightweight-charts';
import { chartColors, color } from '../colors';
import { qualityPalette, translucent } from './marketChart';
import { isHealthyStatus, markers, percentSeries, priceAxisFormat, utcText, type Points, type Series } from './library';

const seconds = (time: string) => (Date.parse(time) / 1000) as UTCTimestamp;
const symbolsColor = (index: number) => color(index === 0 ? 'accent' : index % 2 ? 'tx-2' : 'neutral');
const height = 310;

export default function LibraryChart({ series, symbol, points, relative, onMinute }: {
  series: Series; symbol: string; points: Points; relative?: boolean; onMinute?: (time: string) => void;
}) {
  const host = useRef<HTMLDivElement>(null);
  const line = useRef<ReturnType<ReturnType<typeof createChart>['addLineSeries']>>();
  const click = useRef(onMinute);
  click.current = onMinute;
  const symbols = Object.keys(series);

  useEffect(() => {
    const container = host.current;
    if (!container) return;
    const colors = chartColors();
    let width = container.clientWidth;
    const chart = createChart(container, {
      autoSize: false, width, height,
      layout: { attributionLogo: false, background: { type: ColorType.Solid, color: colors.background }, textColor: colors.text },
      grid: { vertLines: { color: colors.grid }, horzLines: { color: colors.grid } },
      timeScale: { timeVisible: true, secondsVisible: false, minBarSpacing: .01, lockVisibleTimeRangeOnResize: true },
      localization: { timeFormatter: (time: Time) => typeof time === 'number' ? utcText(new Date(time * 1000).toISOString()) + ' UTC' : String(time) },
      rightPriceScale: { scaleMargins: { top: .12, bottom: relative ? .14 : .08 } },
    });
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
      chart.resize(width, height, true);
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
  }, [series, symbol, relative]);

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

  return <>
    {relative && <div className="lib-legend" aria-label="合约图例">{symbols.map((key, index) =>
      <span key={key}><i style={{ borderColor: symbolsColor(index), borderStyle: index === 0 ? 'solid' : index % 2 ? 'dashed' : 'dotted' }}/>{key}</span>)}</div>}
    <div ref={host} className="lib-chart" aria-label={relative ? '窗口收盘价变化与分钟质量' : '窗口收盘价'}/>
    {relative && <p className="lib-muted">分钟质量条 · 缺口以警示色显示</p>}
    <a className="lib-chart-credit" href="https://www.tradingview.com/" target="_blank" rel="noreferrer">图表由 TradingView 提供</a>
  </>;
}
