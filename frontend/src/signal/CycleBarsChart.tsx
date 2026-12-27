import { useEffect, useMemo, useRef, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import {
  ColorType,
  createChart,
  TickMarkType,
  type CandlestickData,
  type HistogramData,
  type IChartApi,
  type ISeriesApi,
  type LineData,
  type LogicalRange,
  type MouseEventParams,
  type SeriesMarker,
  type Time,
  type UTCTimestamp,
  type WhitespaceData,
} from 'lightweight-charts';
import { chartColors } from '../colors';
import { chartTime, compact, price } from '../format';
import {
  number,
  phases,
  type BarTf,
  type CycleBarsColumns,
  type CycleBarsResponse,
  type CycleDetail,
  type Phase,
} from './directionalCycles';
import { libraryGet } from './library';

const BEIJING_TZ = 'Asia/Shanghai';
const MAIN_HEIGHT = 320;
const SUB_HEIGHT = 110;
const PRICE_SCALE_WIDTH = 74;

const UP_COLOR = '#34b798';
const DOWN_COLOR = '#ef7a78';
const CYAN_COLOR = '#59a8ee';
const VIOLET_COLOR = '#aa91ee';
const AMBER_COLOR = '#e4bd70';
const TOP_ACCOUNT_LIVE_START_SEC = Date.UTC(2026, 11, 27, 9, 0, 0) / 1000;

const PHASE_COLORS: Record<Phase, string> = {
  pre: '#8393aa',
  launch: '#e4bd70',
  rise: UP_COLOR,
  top: VIOLET_COLOR,
  fall: DOWN_COLOR,
};
const PHASE_ORDER: Phase[] = ['pre', 'launch', 'rise', 'top', 'fall'];

export const BAR_TIMEFRAMES: { key: BarTf; label: string }[] = [
  { key: '1m', label: '1分钟' },
  { key: '5m', label: '5分钟' },
  { key: '15m', label: '15分钟' },
  { key: '1h', label: '1小时' },
  { key: '1d', label: '1天' },
];

function timeSeconds(time: Time): number {
  if (typeof time === 'number') return time;
  if (typeof time === 'string') return Date.parse(time) / 1000;
  return Date.UTC(time.year, time.month - 1, time.day) / 1000;
}

export function beijingDateTime(value?: string | number | null): string {
  if (value == null) return '—';
  const ms = typeof value === 'number' ? value * 1000 : Date.parse(value);
  if (!Number.isFinite(ms)) return '—';
  const parts = new Intl.DateTimeFormat('en-GB', {
    timeZone: BEIJING_TZ,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(new Date(ms));
  const part = (name: string) => parts.find(item => item.type === name)?.value ?? '00';
  return `${part('year')}-${part('month')}-${part('day')} ${part('hour')}:${part('minute')}`;
}

export function cycleBarTime(time: Time): string {
  return chartTime(timeSeconds(time), BEIJING_TZ);
}

export function cycleBarTick(time: Time, type: TickMarkType): string {
  const seconds = timeSeconds(time);
  const date = new Date(seconds * 1000);
  if (!Number.isFinite(date.getTime())) return '—';
  if (type === TickMarkType.Year) {
    return new Intl.DateTimeFormat('en-GB', { timeZone: BEIJING_TZ, year: 'numeric' }).format(date);
  }
  if (type === TickMarkType.Month) {
    return new Intl.DateTimeFormat('zh-CN', { timeZone: BEIJING_TZ, month: 'short' }).format(date);
  }
  const formatted = chartTime(seconds, BEIJING_TZ);
  if (type === TickMarkType.DayOfMonth) return formatted.slice(0, 5);
  const clock = formatted.slice(6);
  if (type === TickMarkType.TimeWithSeconds) {
    const sec = new Intl.DateTimeFormat('en-GB', {
      timeZone: BEIJING_TZ,
      second: '2-digit',
    }).format(date);
    return `${clock}:${sec}`;
  }
  return clock;
}

export function formatRangeCaption(
  windowStart?: string | null,
  windowEnd?: string | null,
  dataDays?: number | null,
): string {
  if (!windowStart || !windowEnd) return '';
  const startText = beijingDateTime(windowStart);
  const endText = beijingDateTime(windowEnd);
  const days = dataDays != null && Number.isFinite(dataDays) ? dataDays : 0;
  const whole = Math.max(0, Math.round(days));
  if (days >= 29.5) {
    return `${startText} → ${endText}（北京时间，共 ${whole} 天）`;
  }
  return `${startText} → ${endText}（北京时间，数据只有 ${whole} 天）`;
}

function nearestBarTimestamp(
  timestamps: number[],
  iso: string | null | undefined,
): UTCTimestamp | null {
  if (!iso || !timestamps.length) return null;
  const target = Date.parse(iso) / 1000;
  if (!Number.isFinite(target)) return null;
  let lo = 0;
  let hi = timestamps.length - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (timestamps[mid] < target) lo = mid + 1;
    else hi = mid;
  }
  let best = timestamps[lo];
  if (lo > 0 && Math.abs(timestamps[lo - 1] - target) < Math.abs(best - target)) {
    best = timestamps[lo - 1];
  }
  return best as UTCTimestamp;
}

function buildFallbackBars(cycle: CycleDetail): CycleBarsResponse | null {
  if (!cycle.hourly.length) return null;
  const bars: CycleBarsColumns = {
    t: [],
    o: [],
    h: [],
    l: [],
    c: [],
    volume_usd: [],
    oi_usd: [],
    funding_bps: [],
    account_ls: [],
    top_position_ls: [],
    top_account_ls: [],
    long_liq_usd: [],
    short_liq_usd: [],
  };
  for (const row of cycle.hourly) {
    const sec = Math.floor(Date.parse(row.hour) / 1000);
    if (!Number.isFinite(sec)) continue;
    bars.t.push(sec);
    bars.o.push(row.open);
    bars.h.push(row.high);
    bars.l.push(row.low);
    bars.c.push(row.close);
    bars.volume_usd.push(row.volume_usd);
    bars.oi_usd.push(row.oi_usd);
    bars.funding_bps.push(row.funding_bps);
    bars.account_ls.push(row.account_ls_last);
    bars.top_position_ls.push(row.top_position_ls_last);
    bars.top_account_ls?.push(row.top_account_ls_last ?? null);
    bars.long_liq_usd.push(row.long_liq_usd);
    bars.short_liq_usd.push(row.short_liq_usd);
  }
  if (!bars.t.length) return null;
  const firstIso = cycle.window_start ?? cycle.hourly[0].hour;
  const lastIso = cycle.window_end ?? cycle.hourly[cycle.hourly.length - 1].hour;
  const spanDays = Math.max(0, (Date.parse(lastIso) - Date.parse(firstIso)) / 86_400_000);
  return {
    cycle_id: cycle.id,
    symbol: cycle.symbol,
    status: cycle.status,
    tf: '1h',
    window_start: firstIso,
    window_end: lastIso,
    data_days: Math.round(spanDays * 100) / 100,
    marks: {
      start_at: cycle.start_at,
      top_at: cycle.top_at,
      low_at: cycle.low_at,
    },
    count: bars.t.length,
    bars,
  };
}

function phaseColorAt(
  sec: number,
  bounds: [Phase, number, number][],
): string {
  for (const [phase, lo, hi] of bounds) {
    if (sec >= lo && sec <= hi) return PHASE_COLORS[phase];
  }
  return 'transparent';
}

interface ChartBundle {
  charts: IChartApi[];
  candle: ISeriesApi<'Candlestick'>;
  volume: ISeriesApi<'Histogram'>;
  phase: ISeriesApi<'Histogram'>;
  oi: ISeriesApi<'Line'>;
  funding: ISeriesApi<'Histogram'>;
  accountLs: ISeriesApi<'Line'>;
  topLs: ISeriesApi<'Line'>;
  topAccountLs: ISeriesApi<'Line'>;
  longLiq: ISeriesApi<'Histogram'>;
  shortLiq: ISeriesApi<'Histogram'>;
}

function isFiniteNumber(value: number | null | undefined): value is number {
  return typeof value === 'number' && Number.isFinite(value);
}

function moneyFmt(value: number | null | undefined): string {
  return isFiniteNumber(value) ? `$${compact(value)}` : '—';
}

export default function CycleBarsChart({ cycle }: { cycle: CycleDetail }) {
  const [tf, setTf] = useState<BarTf>('1h');
  const [hoverIndex, setHoverIndex] = useState<number | null>(null);

  const isOkx = cycle.venue === 'okx';
  const barsQuery = useQuery({
    queryKey: ['library', 'cycle-bars', cycle.id, tf],
    queryFn: ({ signal }) =>
      libraryGet<CycleBarsResponse>(
        `/cycles/${encodeURIComponent(String(cycle.id))}/bars`,
        signal,
        { tf },
      ),
    enabled: !isOkx,
    staleTime: 60_000,
    refetchOnWindowFocus: false,
  });

  const fallback = useMemo(() => buildFallbackBars(cycle), [cycle]);
  const data: CycleBarsResponse | null = useMemo(() => {
    if (barsQuery.data) return barsQuery.data;
    if ((isOkx || barsQuery.isError) && fallback) return fallback;
    return null;
  }, [barsQuery.data, barsQuery.isError, isOkx, fallback]);

  const bars = data?.bars ?? null;
  const timeToIndex = useMemo(() => {
    const map = new Map<number, number>();
    if (bars) {
      for (let i = 0; i < bars.t.length; i += 1) {
        map.set(bars.t[i], i);
      }
    }
    return map;
  }, [bars]);

  const phaseBounds = useMemo<[Phase, number, number][]>(() => {
    const out: [Phase, number, number][] = [];
    for (const phase of PHASE_ORDER) {
      const pair = cycle.segments?.[phase];
      if (!pair) continue;
      const lo = Date.parse(pair[0]) / 1000;
      const hi = Date.parse(pair[1]) / 1000;
      if (Number.isFinite(lo) && Number.isFinite(hi)) {
        out.push([phase, lo, hi]);
      }
    }
    return out;
  }, [cycle.segments]);

  const priceRef = useRef<HTMLDivElement>(null);
  const oiRef = useRef<HTMLDivElement>(null);
  const fundingRef = useRef<HTMLDivElement>(null);
  const lsRef = useRef<HTMLDivElement>(null);
  const liqRef = useRef<HTMLDivElement>(null);
  const bundleRef = useRef<ChartBundle | null>(null);

  const barsRef = useRef<CycleBarsColumns | null>(null);
  barsRef.current = bars;
  const timeIndexRef = useRef<Map<number, number>>(new Map());
  timeIndexRef.current = timeToIndex;

  useEffect(() => {
    const containers = [
      priceRef.current,
      oiRef.current,
      fundingRef.current,
      lsRef.current,
      liqRef.current,
    ];
    if (containers.some(el => !el)) return;

    const colors = chartColors();
    const bg = colors.background || '#0d1117';
    const text = colors.text || '#94a3b8';
    const line = colors.line || 'rgba(148,163,184,0.2)';
    const grid = colors.grid || 'rgba(148,163,184,0.08)';
    const up = colors.up || UP_COLOR;
    const down = colors.down || DOWN_COLOR;

    const makeOptions = (height: number, bottomMargin: number) => ({
      autoSize: true,
      height,
      layout: {
        attributionLogo: false,
        background: { type: ColorType.Solid, color: bg },
        textColor: text,
      },
      grid: { vertLines: { color: grid }, horzLines: { color: grid } },
      rightPriceScale: {
        borderColor: line,
        minimumWidth: PRICE_SCALE_WIDTH,
        scaleMargins: { top: 0.1, bottom: bottomMargin },
      },
      timeScale: {
        visible: true,
        timeVisible: true,
        secondsVisible: false,
        borderColor: line,
        tickMarkFormatter: cycleBarTick,
      },
      localization: { locale: 'zh-CN', timeFormatter: cycleBarTime },
    });

    const priceChart = createChart(containers[0]!, makeOptions(MAIN_HEIGHT, 0.24));
    const oiChart = createChart(containers[1]!, makeOptions(SUB_HEIGHT, 0.1));
    const fundingChart = createChart(containers[2]!, makeOptions(SUB_HEIGHT, 0.1));
    const lsChart = createChart(containers[3]!, makeOptions(SUB_HEIGHT, 0.1));
    const liqChart = createChart(containers[4]!, makeOptions(SUB_HEIGHT, 0.1));

    const candle = priceChart.addCandlestickSeries({
      priceFormat: { type: 'custom', formatter: price, minMove: 1e-12 },
      upColor: colors.transparent || 'transparent',
      downColor: down,
      borderVisible: true,
      borderUpColor: up,
      borderDownColor: down,
      wickUpColor: up,
      wickDownColor: down,
    });
    const volume = priceChart.addHistogramSeries({
      priceScaleId: 'volume',
      priceFormat: { type: 'volume' },
      lastValueVisible: false,
      priceLineVisible: false,
    });
    priceChart.priceScale('volume').applyOptions({
      visible: false,
      scaleMargins: { top: 0.8, bottom: 0.04 },
    });
    const phase = priceChart.addHistogramSeries({
      priceScaleId: 'phase',
      lastValueVisible: false,
      priceLineVisible: false,
      autoscaleInfoProvider: () => ({ priceRange: { minValue: 0, maxValue: 1 } }),
    });
    priceChart.priceScale('phase').applyOptions({
      visible: false,
      scaleMargins: { top: 0.96, bottom: 0 },
    });

    const oi = oiChart.addLineSeries({
      color: CYAN_COLOR,
      lineWidth: 2,
      priceFormat: { type: 'custom', formatter: (v: number) => compact(v), minMove: 1 },
      lastValueVisible: false,
      priceLineVisible: false,
    });

    const funding = fundingChart.addHistogramSeries({
      priceFormat: {
        type: 'custom',
        formatter: (v: number) => `${v.toFixed(1)}`,
        minMove: 0.01,
      },
      lastValueVisible: false,
      priceLineVisible: false,
    });

    const accountLs = lsChart.addLineSeries({
      color: CYAN_COLOR,
      lineWidth: 2,
      priceFormat: { type: 'price', precision: 2, minMove: 0.01 },
      lastValueVisible: false,
      priceLineVisible: false,
    });
    const topLs = lsChart.addLineSeries({
      color: VIOLET_COLOR,
      lineWidth: 2,
      priceFormat: { type: 'price', precision: 2, minMove: 0.01 },
      lastValueVisible: false,
      priceLineVisible: false,
    });
    const topAccountLs = lsChart.addLineSeries({
      color: AMBER_COLOR,
      lineWidth: 2,
      priceFormat: { type: 'price', precision: 2, minMove: 0.01 },
      lastValueVisible: false,
      priceLineVisible: false,
    });

    const longLiq = liqChart.addHistogramSeries({
      color: DOWN_COLOR,
      priceFormat: { type: 'custom', formatter: (v: number) => compact(Math.abs(v)), minMove: 1 },
      lastValueVisible: false,
      priceLineVisible: false,
    });
    const shortLiq = liqChart.addHistogramSeries({
      color: UP_COLOR,
      priceFormat: { type: 'custom', formatter: (v: number) => compact(Math.abs(v)), minMove: 1 },
      lastValueVisible: false,
      priceLineVisible: false,
    });

    const charts = [priceChart, oiChart, fundingChart, lsChart, liqChart];

    bundleRef.current = {
      charts,
      candle,
      volume,
      phase,
      oi,
      funding,
      accountLs,
      topLs,
      topAccountLs,
      longLiq,
      shortLiq,
    };

    let syncingRange = false;
    let syncingCrosshair = false;

    const rangeHandlers = charts.map((sourceChart, sourceIdx) => {
      const handler = (range: LogicalRange | null) => {
        if (!range || syncingRange) return;
        syncingRange = true;
        try {
          for (let j = 0; j < charts.length; j += 1) {
            if (j === sourceIdx) continue;
            charts[j].timeScale().setVisibleLogicalRange(range);
          }
        } finally {
          syncingRange = false;
        }
      };
      sourceChart.timeScale().subscribeVisibleLogicalRangeChange(handler);
      return handler;
    });

    const crosshairValueAt = (paneIdx: number, barIdx: number): number => {
      const cur = barsRef.current;
      if (!cur) return 0;
      if (paneIdx === 0) return cur.c[barIdx] ?? 0;
      if (paneIdx === 1) return cur.oi_usd[barIdx] ?? 0;
      if (paneIdx === 2) return cur.funding_bps[barIdx] ?? 0;
      if (paneIdx === 3) {
        return (
          cur.account_ls[barIdx]
          ?? cur.top_position_ls[barIdx]
          ?? cur.top_account_ls?.[barIdx]
          ?? 0
        );
      }
      return cur.long_liq_usd[barIdx] ?? -(cur.short_liq_usd[barIdx] ?? 0);
    };

    const setOtherCrosshair = (paneIdx: number, val: number, time: Time) => {
      const targetChart = charts[paneIdx];
      if (typeof targetChart.setCrosshairPosition !== 'function') return;
      try {
        if (paneIdx === 0) targetChart.setCrosshairPosition(val, time, candle);
        else if (paneIdx === 1) targetChart.setCrosshairPosition(val, time, oi);
        else if (paneIdx === 2) targetChart.setCrosshairPosition(val, time, funding);
        else if (paneIdx === 3) targetChart.setCrosshairPosition(val, time, accountLs);
        else targetChart.setCrosshairPosition(val, time, longLiq);
      } catch {
        // Ignore whitespace positions on auxiliary panes
      }
    };

    const crosshairHandlers = charts.map((sourceChart, sourceIdx) => {
      const handler = (param: MouseEventParams<Time>) => {
        if (syncingCrosshair) return;
        syncingCrosshair = true;
        try {
          if (param.time == null) {
            setHoverIndex(null);
            for (let j = 0; j < charts.length; j += 1) {
              if (j === sourceIdx) continue;
              if (typeof charts[j].clearCrosshairPosition === 'function') {
                charts[j].clearCrosshairPosition();
              }
            }
            return;
          }
          const sec = timeSeconds(param.time);
          const idx = timeIndexRef.current.get(sec);
          setHoverIndex(idx ?? null);
          if (idx != null) {
            for (let j = 0; j < charts.length; j += 1) {
              if (j === sourceIdx) continue;
              setOtherCrosshair(j, crosshairValueAt(j, idx), param.time);
            }
          }
        } finally {
          syncingCrosshair = false;
        }
      };
      sourceChart.subscribeCrosshairMove(handler);
      return handler;
    });

    return () => {
      for (let i = 0; i < charts.length; i += 1) {
        charts[i].timeScale().unsubscribeVisibleLogicalRangeChange(rangeHandlers[i]);
        charts[i].unsubscribeCrosshairMove(crosshairHandlers[i]);
        charts[i].remove();
      }
      bundleRef.current = null;
    };
  }, []);

  useEffect(() => {
    const bundle = bundleRef.current;
    if (!bundle) return;

    setHoverIndex(null);
    const colors = chartColors();
    const volUp = colors.volumeUp || 'rgba(52, 183, 152, 0.35)';
    const volDown = colors.volumeDown || 'rgba(239, 122, 120, 0.35)';

    if (!bars || !bars.t.length) {
      bundle.candle.setData([]);
      bundle.candle.setMarkers([]);
      bundle.volume.setData([]);
      bundle.phase.setData([]);
      bundle.oi.setData([]);
      bundle.funding.setData([]);
      bundle.accountLs.setData([]);
      bundle.topLs.setData([]);
      bundle.topAccountLs.setData([]);
      bundle.longLiq.setData([]);
      bundle.shortLiq.setData([]);
      return;
    }

    const n = bars.t.length;
    const candleData: (CandlestickData<Time> | WhitespaceData<Time>)[] = new Array(n);
    const volumeData: (HistogramData<Time> | WhitespaceData<Time>)[] = new Array(n);
    const phaseData: (HistogramData<Time> | WhitespaceData<Time>)[] = new Array(n);
    const oiData: (LineData<Time> | WhitespaceData<Time>)[] = new Array(n);
    const fundingData: (HistogramData<Time> | WhitespaceData<Time>)[] = new Array(n);
    const accountData: (LineData<Time> | WhitespaceData<Time>)[] = new Array(n);
    const topData: (LineData<Time> | WhitespaceData<Time>)[] = new Array(n);
    const topAccountData: (LineData<Time> | WhitespaceData<Time>)[] = new Array(n);
    const longLiqData: (HistogramData<Time> | WhitespaceData<Time>)[] = new Array(n);
    const shortLiqData: (HistogramData<Time> | WhitespaceData<Time>)[] = new Array(n);

    for (let i = 0; i < n; i += 1) {
      const sec = bars.t[i];
      const time = sec as UTCTimestamp;
      const o = bars.o[i];
      const h = bars.h[i];
      const l = bars.l[i];
      const c = bars.c[i];
      const isUp = isFiniteNumber(o) && isFiniteNumber(c) ? c >= o : true;

      if (isFiniteNumber(o) && isFiniteNumber(h) && isFiniteNumber(l) && isFiniteNumber(c)) {
        candleData[i] = { time, open: o, high: h, low: l, close: c };
      } else {
        candleData[i] = { time };
      }

      const vol = bars.volume_usd[i];
      volumeData[i] = isFiniteNumber(vol)
        ? { time, value: vol, color: isUp ? volUp : volDown }
        : { time };

      const pColor = phaseColorAt(sec, phaseBounds);
      phaseData[i] = pColor !== 'transparent'
        ? { time, value: 1, color: pColor }
        : { time };

      const oiVal = bars.oi_usd[i];
      oiData[i] = isFiniteNumber(oiVal) ? { time, value: oiVal } : { time };

      const fundVal = bars.funding_bps[i];
      fundingData[i] = isFiniteNumber(fundVal)
        ? { time, value: fundVal, color: fundVal >= 0 ? UP_COLOR : DOWN_COLOR }
        : { time };

      const accVal = bars.account_ls[i];
      accountData[i] = isFiniteNumber(accVal) ? { time, value: accVal } : { time };

      const topVal = bars.top_position_ls[i];
      topData[i] = isFiniteNumber(topVal) ? { time, value: topVal } : { time };

      const topAccVal = bars.top_account_ls?.[i];
      topAccountData[i] = isFiniteNumber(topAccVal) ? { time, value: topAccVal } : { time };

      const lliq = bars.long_liq_usd[i];
      longLiqData[i] = isFiniteNumber(lliq)
        ? { time, value: lliq, color: DOWN_COLOR }
        : { time };

      const sliq = bars.short_liq_usd[i];
      shortLiqData[i] = isFiniteNumber(sliq)
        ? { time, value: -sliq, color: UP_COLOR }
        : { time };
    }

    bundle.candle.setData(candleData);
    bundle.volume.setData(volumeData);
    bundle.phase.setData(phaseData);
    bundle.oi.setData(oiData);
    bundle.funding.setData(fundingData);
    bundle.accountLs.setData(accountData);
    bundle.topLs.setData(topData);
    bundle.topAccountLs.setData(topAccountData);
    bundle.longLiq.setData(longLiqData);
    bundle.shortLiq.setData(shortLiqData);

    const marks = data?.marks ?? {
      start_at: cycle.start_at,
      top_at: cycle.top_at,
      low_at: cycle.low_at,
    };
    const rawMarkers: SeriesMarker<Time>[] = [];
    const startTs = nearestBarTimestamp(bars.t, marks.start_at);
    if (startTs != null) {
      rawMarkers.push({
        time: startTs,
        position: 'belowBar',
        color: UP_COLOR,
        shape: 'arrowUp',
        text: '起涨',
      });
    }
    const topTs = nearestBarTimestamp(bars.t, marks.top_at);
    if (topTs != null) {
      rawMarkers.push({
        time: topTs,
        position: 'aboveBar',
        color: VIOLET_COLOR,
        shape: 'arrowDown',
        text: '见顶',
      });
    }
    const lowTs = nearestBarTimestamp(bars.t, marks.low_at);
    if (lowTs != null) {
      rawMarkers.push({
        time: lowTs,
        position: 'belowBar',
        color: DOWN_COLOR,
        shape: 'arrowUp',
        text: '跌完',
      });
    }
    rawMarkers.sort((a, b) => timeSeconds(a.time) - timeSeconds(b.time));
    bundle.candle.setMarkers(rawMarkers);

    const showClock = (data?.tf ?? tf) !== '1d';
    for (const chart of bundle.charts) {
      chart.timeScale().applyOptions({ timeVisible: showClock });
      chart.timeScale().fitContent();
    }
  }, [bars, data, tf, cycle.start_at, cycle.top_at, cycle.low_at, phaseBounds]);

  const activeIdx = useMemo(() => {
    if (!bars || !bars.t.length) return null;
    if (hoverIndex != null && hoverIndex >= 0 && hoverIndex < bars.t.length) {
      return hoverIndex;
    }
    return bars.t.length - 1;
  }, [bars, hoverIndex]);

  const hasLiqData = useMemo(() => {
    if (!bars || !bars.t.length) return false;
    return (
      bars.long_liq_usd.some(isFiniteNumber) || bars.short_liq_usd.some(isFiniteNumber)
    );
  }, [bars]);

  const hasTopAccountLs = useMemo(() => {
    if (!bars || !bars.top_account_ls?.length) return false;
    return bars.top_account_ls.some(isFiniteNumber);
  }, [bars]);

  const showPreLiveLiqNote = Boolean(
    cycle.type_insufficient || (bars && bars.t.length > 0 && !hasLiqData),
  );

  const rangeCaption = formatRangeCaption(
    data?.window_start,
    data?.window_end,
    data?.data_days,
  );

  return (
    <section className="sg-panel cycle-panel cycle-bars-chart" aria-label="周期行情">
      <div className="cycle-bars-toolbar">
        <div className="cycle-bars-tf-group" role="group" aria-label="K 线周期">
          {BAR_TIMEFRAMES.map(item => (
            <button
              key={item.key}
              type="button"
              className="sg-button cycle-bars-tf-btn"
              aria-pressed={tf === item.key}
              disabled={isOkx && item.key !== '1h'}
              onClick={() => setTf(item.key)}
            >
              {item.label}
            </button>
          ))}
        </div>
        <div className="cycle-chart-legend cycle-bars-legend">
          {PHASE_ORDER.map(phase => (
            <span key={phase}>
              <i style={{ background: PHASE_COLORS[phase] }} />
              {phases[phase]}
            </span>
          ))}
        </div>
        {barsQuery.isFetching && (
          <span className="cycle-bars-status" role="status">
            {tf === '1m' ? '正在加载 1 分钟数据…' : '读取中…'}
          </span>
        )}
      </div>

      {barsQuery.isError && !data && (
        <p className="cycle-bars-empty" role="alert">行情数据暂时无法读取。</p>
      )}
      {!barsQuery.isPending && !barsQuery.isError && data && data.count === 0 && (
        <p className="cycle-bars-empty">当前窗口暂无可用行情数据。</p>
      )}

      {bars && activeIdx != null && (
        <div className="cycle-bars-readout" aria-label="当前读数">
          <span><strong>{beijingDateTime(bars.t[activeIdx])}</strong></span>
          <span>开 {price(bars.o[activeIdx])}</span>
          <span>高 {price(bars.h[activeIdx])}</span>
          <span>低 {price(bars.l[activeIdx])}</span>
          <span>收 {price(bars.c[activeIdx])}</span>
          <span>成交额 {moneyFmt(bars.volume_usd[activeIdx])}</span>
          <span>OI {moneyFmt(bars.oi_usd[activeIdx])}</span>
          <span>
            资金费 {isFiniteNumber(bars.funding_bps[activeIdx])
              ? `${number(bars.funding_bps[activeIdx], 2)} bps`
              : '—'}
          </span>
          <span>散户多空比 {number(bars.account_ls[activeIdx], 2)}</span>
          <span>大户持仓比 {number(bars.top_position_ls[activeIdx], 2)}</span>
          <span>
            大户账户多空比 {isFiniteNumber(bars.top_account_ls?.[activeIdx])
              ? number(bars.top_account_ls?.[activeIdx], 2)
              : (!hasTopAccountLs || bars.t[activeIdx] < TOP_ACCOUNT_LIVE_START_SEC)
                ? '未采集'
                : '—'}
          </span>
          <span>
            强平 多 {moneyFmt(bars.long_liq_usd[activeIdx])} / 空 {moneyFmt(bars.short_liq_usd[activeIdx])}
          </span>
        </div>
      )}

      <div className="cycle-bars-panes">
        <div className="cycle-bars-pane cycle-bars-pane-price">
          <div className="cycle-bars-pane-head">
            <span>价格 &amp; 成交额 (USD)</span>
            <span className="cycle-bars-marks-key">
              <i style={{ background: UP_COLOR }} />起涨
              <i style={{ background: VIOLET_COLOR }} />见顶
              <i style={{ background: DOWN_COLOR }} />跌完
            </span>
          </div>
          <div
            ref={priceRef}
            className="cycle-bars-canvas"
            style={{ height: MAIN_HEIGHT }}
            role="img"
            aria-label="价格与成交额"
          />
        </div>

        <div className="cycle-bars-pane">
          <div className="cycle-bars-pane-head">
            <span>OI (USD)</span>
          </div>
          <div
            ref={oiRef}
            className="cycle-bars-canvas"
            style={{ height: SUB_HEIGHT }}
            role="img"
            aria-label="OI (USD)"
          />
        </div>

        <div className="cycle-bars-pane">
          <div className="cycle-bars-pane-head">
            <span>资金费 (bps)</span>
          </div>
          <div
            ref={fundingRef}
            className="cycle-bars-canvas"
            style={{ height: SUB_HEIGHT }}
            role="img"
            aria-label="资金费 (bps)"
          />
        </div>

        <div className="cycle-bars-pane">
          <div className="cycle-bars-pane-head">
            <span>散户多空比 / 大户持仓比 / 大户账户多空比</span>
            <span className="cycle-bars-marks-key">
              <i style={{ background: CYAN_COLOR }} />散户多空比
              <i style={{ background: VIOLET_COLOR }} />大户持仓比
              <i style={{ background: AMBER_COLOR }} />大户账户多空比
              {!hasTopAccountLs && <span className="cycle-bars-pane-note">未采集</span>}
            </span>
          </div>
          <div
            ref={lsRef}
            className="cycle-bars-canvas"
            style={{ height: SUB_HEIGHT }}
            role="img"
            aria-label="散户多空比、大户持仓比与大户账户多空比"
          />
        </div>

        <div className="cycle-bars-pane">
          <div className="cycle-bars-pane-head">
            <span>多 / 空强平 (USD)</span>
            {showPreLiveLiqNote ? (
              <span className="cycle-bars-pane-note">12-21 前无爆仓数据</span>
            ) : (
              <span className="cycle-bars-marks-key">
                <i style={{ background: DOWN_COLOR }} />多强平
                <i style={{ background: UP_COLOR }} />空强平
              </span>
            )}
          </div>
          <div
            ref={liqRef}
            className="cycle-bars-canvas"
            style={{ height: SUB_HEIGHT }}
            role="img"
            aria-label="多空强平 (USD)"
          />
        </div>
      </div>

      {rangeCaption && (
        <p className="cycle-bars-range" aria-label="图表时间范围">
          {rangeCaption}
        </p>
      )}
    </section>
  );
}
