import { useEffect, useRef } from 'react';
import { ColorType, createChart, LineStyle, type AutoscaleInfoProvider, type Time, type UTCTimestamp } from 'lightweight-charts';
import { chartColors, color } from '../colors';
import { qualityPalette, translucent } from './marketChart';
import { cumulativeDelta, isHealthyStatus, markers, percentSeries, priceAxisFormat, utcText, type CaseHour, type PhaseWindow, type Points, type Series } from './library';

const seconds = (time: string) => (Date.parse(time) / 1000) as UTCTimestamp;
const symbolsColor = (index: number) => color(index === 0 ? 'accent' : index % 2 ? 'tx-2' : 'neutral');
const priceHeight = 310;
const priceStripHeight = 236;
const stripHeight = 74;
const stripTimeHeight = 100;
const scaleWidth = 76;
const phaseKeys = ['pre', 'rise', 'fall'] as const;
const strips = [
  { id: 'oi', label: '持仓量 (USD)', swatch: 'accent', fallback: '#7AA2FF', zero: false, format: 'usd' },
  { id: 'funding', label: '资金费', swatch: 'warn', fallback: '#F5B544', zero: true, format: 'funding' },
  { id: 'delta', label: '累计主动买卖差', swatch: 'tx-2', fallback: '#A3ABB7', zero: true, format: 'usd' },
] as const;

type ChartApi = ReturnType<typeof createChart>;
type LineApi = ReturnType<ChartApi['addLineSeries']>;
type Sample = { time: number; value: number };

function paint(name: string, fallback: string) {
  return color(name) || fallback;
}

function usdAxis(value: number) {
  const sign = value < 0 ? '-' : '';
  const abs = Math.abs(value);
  const scaled = abs >= 1e9 ? abs / 1e9 : abs >= 1e6 ? abs / 1e6 : abs >= 1e3 ? abs / 1e3 : abs;
  const suffix = abs >= 1e9 ? 'B' : abs >= 1e6 ? 'M' : abs >= 1e3 ? 'K' : '';
  return `${sign}$${suffix ? scaled.toFixed(1) : scaled.toFixed(0)}${suffix}`;
}

function fundingAxis(value: number) {
  return `${(value * 100).toFixed(3)}%`;
}

function axisFormat(kind: 'usd' | 'funding') {
  return {
    type: 'custom' as const,
    minMove: kind === 'funding' ? 1e-8 : 1,
    formatter: kind === 'funding' ? fundingAxis : usdAxis,
  };
}

// Separate charts space bars by index. Project hourly samples onto the price
// minute index so every pane shares one time axis, and keep a null as a gap.
function project(clock: string[], rows: { hour: string }[], values: (number | null)[]) {
  const runs: Sample[][] = [];
  let run: Sample[] = [];
  rows.forEach((row, index) => {
    const value = values[index];
    const time = Date.parse(row.hour);
    if (typeof value !== 'number' || !Number.isFinite(value) || !Number.isFinite(time)) {
      if (run.length) runs.push(run);
      run = [];
      return;
    }
    run.push({ time, value });
  });
  if (run.length) runs.push(run);
  const source = clock.length ? clock : rows.map(row => row.hour);
  return source.map(stamp => {
    const at = Date.parse(stamp);
    const time = seconds(stamp);
    if (!Number.isFinite(at)) return { time };
    for (const segment of runs) {
      const last = segment[segment.length - 1];
      if (at < segment[0].time || at > last.time) continue;
      if (segment.length === 1 || at === segment[0].time) return { time, value: segment[0].value };
      let upper = 1;
      while (upper < segment.length - 1 && segment[upper].time < at) upper += 1;
      const left = segment[upper - 1];
      const right = segment[upper];
      if (at >= right.time || right.time === left.time) return { time, value: right.value };
      const mix = (at - left.time) / (right.time - left.time);
      return { time, value: left.value + (right.value - left.value) * mix };
    }
    return { time };
  });
}

const includeZero: AutoscaleInfoProvider = original => {
  const info = original();
  const minValue = Math.min(info?.priceRange.minValue ?? 0, 0);
  const maxValue = Math.max(info?.priceRange.maxValue ?? 0, 0);
  if (minValue === maxValue) return { priceRange: { minValue: -1, maxValue: 1 } };
  return { priceRange: { minValue, maxValue } };
};

function placeBands(chart: ChartApi, root: HTMLDivElement | null, phases: PhaseWindow | undefined, points: Points) {
  if (!root || !phases) return;
  const scale = chart.timeScale();
  root.style.bottom = `${typeof scale.height === 'function' ? scale.height() : 0}px`;
  const x = (time: string | null | undefined) => {
    if (!time || typeof scale.timeToCoordinate !== 'function') return null;
    const at = Date.parse(time);
    if (!Number.isFinite(at)) return null;
    const coord = scale.timeToCoordinate(seconds(time));
    return typeof coord === 'number' ? coord : null;
  };
  phaseKeys.forEach(key => {
    const node = root.querySelector(`[data-phase="${key}"]`);
    if (!(node instanceof HTMLElement)) return;
    const left = x(phases[key].start);
    const right = x(phases[key].end);
    if (left === null || right === null || right <= left) {
      node.style.display = 'none';
      return;
    }
    node.style.display = 'block';
    node.style.left = `${left}px`;
    node.style.width = `${right - left}px`;
  });
  markers.forEach(key => {
    const node = root.querySelector(`[data-divider="${key}"]`);
    if (!(node instanceof HTMLElement)) return;
    const at = x(points[key]);
    if (at === null) {
      node.style.display = 'none';
      return;
    }
    node.style.display = 'block';
    node.style.left = `${at}px`;
  });
}

function PhaseBands({ phases, points, bandsRef }: {
  phases: PhaseWindow;
  points: Points;
  bandsRef: (node: HTMLDivElement | null) => void;
}) {
  return <div className="lib-bands" ref={bandsRef} aria-hidden="true">
    {phaseKeys.map(key => <div key={key} className={`lib-band lib-band-${key}`} data-phase={key} data-start={phases[key].start} data-end={phases[key].end}/>)}
    {markers.map(key => points[key] ? <div key={key} className="lib-divider" data-divider={key}/> : null)}
  </div>;
}

export default function LibraryChart({ series, symbol, points, relative, onMinute, hourly, phases }: {
  series: Series; symbol: string; points: Points; relative?: boolean; onMinute?: (time: string) => void;
  hourly?: CaseHour[]; phases?: PhaseWindow;
}) {
  const host = useRef<HTMLDivElement>(null);
  const priceBands = useRef<HTMLDivElement | null>(null);
  const stripHosts = useRef<(HTMLDivElement | null)[]>([]);
  const stripBandHosts = useRef<(HTMLDivElement | null)[]>([]);
  const line = useRef<LineApi>();
  const click = useRef(onMinute);
  const pointsRef = useRef(points);
  const phasesRef = useRef(phases);
  const placeRef = useRef<() => void>(() => {});
  click.current = onMinute;
  pointsRef.current = points;
  phasesRef.current = phases;
  const symbols = Object.keys(series);
  const showStrips = hourly !== undefined;
  const chartHeight = showStrips ? priceStripHeight : priceHeight;

  useEffect(() => {
    const container = host.current;
    if (!container) return;
    const colors = chartColors();
    let width = container.clientWidth;
    const priceMargins = showStrips
      ? { top: .08, bottom: relative ? .08 : .06 }
      : { top: .12, bottom: relative ? .14 : .08 };
    const background = phases ? 'transparent' : colors.background;
    const panes: { chart: ChartApi; bands: HTMLDivElement | null }[] = [];
    const make = (element: HTMLDivElement, height: number, timeVisible: boolean, margins: { top: number; bottom: number }) => {
      const chart = createChart(element, {
        autoSize: false, width, height,
        handleScroll: element === container,
        handleScale: element === container,
        layout: {
          attributionLogo: false, fontSize: 11,
          background: { type: ColorType.Solid, color: background }, textColor: colors.text,
        },
        grid: { vertLines: { color: colors.grid }, horzLines: { color: colors.grid } },
        timeScale: {
          visible: timeVisible, timeVisible: true, secondsVisible: false,
          minBarSpacing: .01, lockVisibleTimeRangeOnResize: true,
        },
        localization: { timeFormatter: (time: Time) => typeof time === 'number' ? utcText(new Date(time * 1000).toISOString()) + ' UTC' : String(time) },
        rightPriceScale: { minimumWidth: scaleWidth, scaleMargins: margins },
      });
      return chart;
    };
    const chart = make(container, chartHeight, !showStrips, priceMargins);
    panes.push({ chart, bands: priceBands.current });
    Object.entries(series).forEach(([key, rows], index) => {
      const main = key === symbol;
      const track = chart.addLineSeries({
        color: symbolsColor(index), lineWidth: main ? 2 : 1,
        lineStyle: main ? LineStyle.Solid : index % 2 ? LineStyle.Dashed : LineStyle.Dotted,
        priceLineVisible: false, lastValueVisible: false, priceScaleId: 'right',
        priceFormat: relative
          ? { type: 'custom', formatter: (value: number) => value.toFixed(2) + '%', minMove: .01 }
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
          .filter(([source, state]) => !isHealthyStatus(source, state)).map(([, state]) => state);
        const tint = !point.present || bad.some(state => state !== 'STALE' && state !== 'PARTIAL')
          ? palette.warn : bad.length ? translucent(palette.warn, .45) : palette.complete;
        return { time: seconds(point.time), value: 1, color: tint };
      }));
    }
    const clock = (series[symbol] ?? []).map(row => row.time);
    if (hourly) {
      const values = {
        oi: hourly.map(row => row.oi_usd),
        funding: hourly.map(row => row.funding_avg),
        delta: cumulativeDelta(hourly.map(row => row.delta_usd)),
      };
      strips.forEach((spec, index) => {
        const element = stripHosts.current[index];
        if (!element) return;
        const pane = make(element, spec.id === 'delta' ? stripTimeHeight : stripHeight, spec.id === 'delta', { top: .28, bottom: .08 });
        panes.push({ chart: pane, bands: stripBandHosts.current[index] });
        const track = pane.addLineSeries({
          color: paint(spec.swatch, spec.fallback), lineWidth: 1,
          priceLineVisible: false, lastValueVisible: false,
          priceFormat: axisFormat(spec.format),
          autoscaleInfoProvider: spec.zero ? includeZero : undefined,
        });
        if (spec.zero && typeof track.createPriceLine === 'function') {
          track.createPriceLine({
            price: 0, color: paint('line-2', '#2A303A'), lineWidth: 1,
            lineStyle: LineStyle.Dashed, axisLabelVisible: false, title: '',
          });
        }
        track.setData(project(clock, hourly, values[spec.id]));
      });
    }
    const sync = () => {
      const scale = chart.timeScale();
      const range = typeof scale.getVisibleLogicalRange === 'function' ? scale.getVisibleLogicalRange() : null;
      if (!range) return;
      panes.slice(1).forEach(pane => {
        const target = pane.chart.timeScale();
        if (typeof target.setVisibleLogicalRange === 'function') target.setVisibleLogicalRange(range);
      });
    };
    const place = () => {
      panes.forEach(pane => placeBands(pane.chart, pane.bands, phasesRef.current, pointsRef.current));
    };
    placeRef.current = place;
    chart.subscribeClick(event => {
      if (typeof event.time === 'number') click.current?.(new Date(event.time * 1000).toISOString());
    });
    const scale = chart.timeScale();
    const onRange = () => { sync(); place(); };
    if (typeof scale.subscribeVisibleLogicalRangeChange === 'function') scale.subscribeVisibleLogicalRangeChange(onRange);
    if (width > 0) {
      scale.fitContent();
      sync();
    }
    place();
    const frame = requestAnimationFrame(() => placeRef.current());
    const resize = () => {
      const nextWidth = container.clientWidth;
      if (nextWidth <= 0 || nextWidth === width) return;
      const needsInitialFit = width === 0;
      width = nextWidth;
      chart.resize(width, chartHeight, true);
      panes.slice(1).forEach((pane, index) => pane.chart.resize(width, index === strips.length - 1 ? stripTimeHeight : stripHeight, true));
      if (needsInitialFit) {
        chart.timeScale().fitContent();
        sync();
      }
      place();
    };
    const observer = typeof ResizeObserver === 'undefined' ? undefined : new ResizeObserver(resize);
    if (observer) observer.observe(container);
    else window.addEventListener('resize', resize);
    return () => {
      cancelAnimationFrame(frame);
      if (typeof scale.unsubscribeVisibleLogicalRangeChange === 'function') scale.unsubscribeVisibleLogicalRangeChange(onRange);
      observer?.disconnect();
      window.removeEventListener('resize', resize);
      line.current = undefined;
      placeRef.current = () => {};
      panes.forEach(pane => pane.chart.remove());
    };
  }, [series, symbol, relative, hourly, phases, showStrips, chartHeight]);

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
    placeRef.current();
  }, [points, series, symbol, relative]);

  const label = showStrips
    ? (relative ? '窗口收盘价变化与阶段指标' : '窗口收盘价与阶段指标')
    : (relative ? '窗口收盘价变化与分钟质量' : '窗口收盘价');
  return <>
    {relative && <div className="lib-legend" aria-label="合约图例">{symbols.map((key, index) =>
      <span key={key}><i style={{ borderColor: symbolsColor(index), borderStyle: index === 0 ? 'solid' : index % 2 ? 'dashed' : 'dotted' }}/>{key}</span>)}</div>}
    <div className={showStrips ? 'lib-stack' : undefined}>
      <div className={showStrips ? 'lib-pane' : 'lib-pane lib-pane-time'}>
        {phases && <PhaseBands phases={phases} points={points} bandsRef={node => { priceBands.current = node; }}/>}
        <div ref={host} className={showStrips ? 'lib-chart strips' : 'lib-chart'} aria-label={label}/>
      </div>
      {showStrips && strips.map((spec, index) => <div key={spec.id} className={spec.id === 'delta' ? 'lib-pane lib-pane-time' : 'lib-pane'}>
        {phases && <PhaseBands phases={phases} points={points} bandsRef={node => { stripBandHosts.current[index] = node; }}/>}
        <span className="lib-pane-label">{spec.label}</span>
        <div className={spec.id === 'delta' ? 'lib-chart lib-strip lib-strip-time' : 'lib-chart lib-strip'} ref={node => { stripHosts.current[index] = node; }}/>
      </div>)}
    </div>
    {relative && <p className="lib-muted">分钟质量条 · 缺口以警示色显示</p>}
    <a className="lib-chart-credit" href="https://www.tradingview.com/" target="_blank" rel="noreferrer">图表由 TradingView 提供</a>
  </>;
}
