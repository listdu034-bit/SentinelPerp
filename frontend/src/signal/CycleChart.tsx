import { useMemo, useState, type PointerEvent } from 'react';
import { localMinute } from './data';
import { number, phases, type CycleDetail, type Hour, type Phase } from './directionalCycles';

type Metric = Exclude<keyof Hour, 'hour'>;
type Trace = [Metric, string, string];
const up = '#34b798';
const down = '#ef7a78';
const cyan = '#59a8ee';
const violet = '#aa91ee';
const amber = '#e4bd70';
const TOP_ACCOUNT_LIVE_START_MS = Date.UTC(2026, 11, 27, 9, 0, 0);
const panels: { title: string; traces: Trace[]; bars?: boolean }[] = [
  { title: '价格', traces: [['close', '收盘价', cyan]] },
  { title: '成交额 (USD)', traces: [['volume_usd', '成交额 (USD)', cyan]], bars: true },
  { title: 'OI (USD)', traces: [['oi_usd', 'OI (USD)', cyan]] },
  { title: '资金费 (bps)', traces: [['funding_bps', '资金费 (bps)', violet]] },
  { title: '散户多空比 / 大户持仓比 / 大户账户多空比', traces: [
    ['account_ls_last', '散户多空比', cyan],
    ['top_position_ls_last', '大户持仓比', violet],
    ['top_account_ls_last', '大户账户多空比', amber],
  ] },
  { title: '多 / 空强平 (USD)', traces: [
    ['long_liq_usd', '多头强平 (USD)', down], ['short_liq_usd', '空头强平 (USD)', up],
  ], bars: true },
];
const colors: Record<Phase, string> = {
  pre: '#8393aa', launch: '#e4bd70', rise: up, top: violet, fall: down,
};
const plotWidth = 1000;
const hourMs = 3600000;
const compact = new Intl.NumberFormat('zh-CN', { notation: 'compact', maximumFractionDigits: 2 });

export default function CycleChart({
  cycle,
  windowStart,
  windowEnd,
}: {
  cycle: CycleDetail;
  windowStart?: string | null;
  windowEnd?: string | null;
}) {
  const [active, setActive] = useState<number | null>(null);
  const rawWindowStart = windowStart ?? cycle.window_start;
  const rawWindowEnd = windowEnd ?? cycle.window_end;
  const parsedWindowStart = rawWindowStart ? Date.parse(rawWindowStart) : Number.NaN;
  const parsedWindowEnd = rawWindowEnd ? Date.parse(rawWindowEnd) : Number.NaN;
  const startBase = Date.parse(cycle.segments.pre[0]);
  const start = (Number.isFinite(parsedWindowStart) ? Math.min(startBase, parsedWindowStart) : startBase) - hourMs / 2;
  const defaultEnd = Date.parse(cycle.low_at) + 24.5 * hourMs;
  const end = Number.isFinite(parsedWindowEnd) ? Math.max(defaultEnd, parsedWindowEnd + hourMs / 2) : defaultEnd;
  const hours = useMemo(() => cycle.hourly.map(row => ({ row, time: Date.parse(row.hour) })), [cycle.hourly]);
  const x = (time: number) => (time - start) / (end - start) * plotWidth;
  const marks = [['起涨', cycle.start_at], ['见顶', cycle.top_at], ['跌完', cycle.low_at]];
  const selected = active == null ? null : hours[active];
  function selectHour(event: PointerEvent<SVGSVGElement>) {
    const rect = event.currentTarget.getBoundingClientRect();
    const target = start + (event.clientX - rect.left) / rect.width * (end - start);
    let nearest = 0;
    hours.forEach(({ time }, i) => {
      if (Math.abs(time - target) < Math.abs(hours[nearest].time - target)) nearest = i;
    });
    setActive(nearest);
  }
  if (!hours.length) return <p>没有可用的小时行情。</p>;
  return <section className="sg-panel cycle-panel cycle-chart" aria-label="周期行情">
    <div className="cycle-chart-legend">
      {(Object.keys(phases) as Phase[]).map(phase =>
        <span key={phase}><i style={{ background: colors[phase] }} />{phases[phase]}</span>)}
    </div>
    <div className="cycle-chart-panels" onPointerLeave={() => setActive(null)}>
      {panels.map(({ title, traces, bars }, index) => {
        const height = index === 0 ? 260 : 84;
        const metrics = index === 0 ? ['high', 'low'] as const : traces.map(([metric]) => metric);
        const values = hours.flatMap(({ row }) => metrics.flatMap(metric => row[metric] ?? []));
        let min = bars || !values.length ? 0 : Infinity;
        let max = bars || !values.length ? 0 : -Infinity;
        for (const value of values) { min = Math.min(min, value); max = Math.max(max, value); }
        const y = (value: number) => height - 7 - (value - min) / (max - min || 1) * (height - 18);
        const offset = x(start + hourMs) * .32;
        const line = (metric: Metric, shift: number) => {
          let gap = true;
          return hours.map(({ row, time }, i) => {
            const value = row[metric];
            if (value == null) { gap = true; return ''; }
            const reset = gap || time - (hours[i - 1]?.time ?? time) > hourMs;
            gap = false;
            const point = `${x(time) + shift},${y(value)}`;
            return bars ? `M${x(time) + shift},${y(0)}V${y(value)}` : `${reset ? 'M' : 'L'}${point}`;
          }).join(' ');
        };
        return <div className={`cycle-chart-panel${index === 0 ? ' cycle-chart-price' : ''}`} key={title}>
          <div className="cycle-chart-title">{title}<span>{compact.format(max)} / {compact.format(min)}</span></div>
          <div className="cycle-chart-plot">
            <svg viewBox={`0 0 ${plotWidth} ${height}`} preserveAspectRatio="none"
              style={{ height }} role="img" aria-label={title}
              onPointerMove={selectHour} onPointerDown={selectHour}>
              {(Object.keys(phases) as Phase[]).map(phase => {
                const [lo, hi] = cycle.segments[phase].map(Date.parse);
                return <rect key={phase} x={x(lo)} y={0} width={Math.max(0, x(hi) - x(lo))}
                  height={height} fill={colors[phase]} opacity={.09} />;
              })}
              {[.25, .5, .75].map(ratio => <line key={ratio} x2={plotWidth} y1={height * ratio}
                y2={height * ratio} stroke="var(--sg-line-2)" />)}
              {index === 0 ? hours.map(({ row, time }) => {
                const { open, high, low, close } = row;
                if (open == null || high == null || low == null || close == null) return null;
                const color = close >= open ? up : down;
                const center = x(time);
                return <g key={time} fill={color} stroke={color}>
                  <line x1={center} x2={center} y1={y(high)} y2={y(low)} vectorEffect="non-scaling-stroke" />
                  <rect x={center - offset} width={offset * 2} y={Math.min(y(open), y(close))}
                    height={Math.max(1, Math.abs(y(close) - y(open)))} stroke="none" />
                </g>;
              }) : traces.map(([metric, , color], i) => <path key={metric}
                d={line(metric, bars && traces.length > 1 ? offset * (i ? 1 : -1) : 0)}
                fill="none" stroke={color} strokeWidth={bars ? Math.max(1, offset * .55) : 1.5} />)}
              {marks.map(([label, time]) => <line key={label} x1={x(Date.parse(time))} x2={x(Date.parse(time))}
                y2={height} stroke="#a1aebc" strokeDasharray="3 4" />)}
              {selected && <line className="cycle-crosshair" x1={x(selected.time)} x2={x(selected.time)}
                y2={height} stroke="#dbe4ef" vectorEffect="non-scaling-stroke" />}
            </svg>
            {index === 0 && (Object.keys(phases) as Phase[]).map(phase => {
              const [lo, hi] = cycle.segments[phase].map(Date.parse);
              const center = x((lo + hi) / 2) / 10;
              return hi - lo >= 24 * hourMs && <span className="cycle-band-label" key={phase}
                style={{ left: `${center}%`, color: colors[phase] }}>{phases[phase]}</span>;
            })}
            {index === 0 && marks.map(([label, time], i) => <span className="cycle-mark" key={label}
              style={{ left: `${x(Date.parse(time)) / 10}%`, top: 6 + i * 17 }}>{label}</span>)}
          </div>
        </div>;
      })}
      <div className="cycle-chart-axis">{[start, (start + end) / 2, end].map(time =>
        <time key={time}>{localMinute(new Date(time).toISOString()).slice(0, 10)}</time>)}</div>
      {selected && <div role="tooltip" className="cycle-chart-tooltip"
        style={x(selected.time) > 500 ? { left: 10 } : { right: 10 }}>
        <strong>{localMinute(selected.row.hour)}</strong>
        <dl>{([
          ['open', '开盘价', cyan], ['high', '最高价', cyan], ['low', '最低价', cyan],
          ...panels.flatMap(panel => panel.traces),
        ] as Trace[]).map(([metric, label]) =>
          <div key={metric}><dt>{label}</dt><dd>{metric === 'top_account_ls_last' && selected.row[metric] == null && selected.time < TOP_ACCOUNT_LIVE_START_MS
            ? '未采集'
            : number(selected.row[metric], ['open', 'high', 'low', 'close'].includes(metric) ? 8 : 3)}</dd></div>)}</dl>
      </div>}
    </div>
  </section>;
}
