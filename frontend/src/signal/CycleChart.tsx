import { useState } from 'react';
import { bps, segmentLabels, usd, value, type CycleDetail, type Hour } from './cycles';
import { localMinute } from './data';

type Series = { key: keyof Omit<Hour, 'hour'>; label: string; color: string };
const accent = 'var(--sg-accent)';
const up = 'var(--sg-up)';
const down = 'var(--sg-down)';
const panels: { title: string; series: Series[]; format?: (n: number) => string; bars?: boolean }[] = [
  { title: '价格', series: [{ key: 'close', label: '价格', color: accent }],
    format: n => n.toLocaleString(undefined, { maximumSignificantDigits: 5 }) },
  { title: '成交额', series: [{ key: 'volume_usd', label: '成交额', color: accent }], format: usd },
  { title: 'OI', series: [{ key: 'oi_usd', label: 'OI', color: accent }], format: usd },
  { title: '资金费', series: [{ key: 'funding_avg', label: '资金费', color: accent }], format: bps },
  { title: '多空比', series: [
    { key: 'account_ls_last', label: '散户多空比', color: accent },
    { key: 'top_position_ls_last', label: '大户持仓比', color: 'var(--sg-warn)' },
  ] },
  { title: '强平', series: [
    { key: 'long_liq_usd', label: '多头强平', color: down },
    { key: 'short_liq_usd', label: '空头强平', color: up },
  ], format: usd, bars: true },
];

const plotWidth = 1000;
const hourMs = 3600000;
const reading = (hour: Hour, key: Series['key']) => {
  const n = hour[key];
  return n == null ? null : key === 'funding_avg' ? n * 10000 : n;
};

export default function CycleChart({ cycle, names }: { cycle: CycleDetail; names: string[] }) {
  const [active, setActive] = useState<number>();
  const hours = cycle.hourly;
  if (!hours.length) return <section className="sg-panel cycle-panel"><h2>小时走势</h2><p>暂无小时数据</p></section>;
  const first = Date.parse(cycle.segments.pre[0]);
  const last = Math.max(Date.parse(cycle.segments[names[5]][1]), Date.parse(hours[hours.length - 1].hour), first + hourMs);
  const x = (time: number) => plotWidth * (time - first) / (last - first);
  const times = hours.map(hour => Date.parse(hour.hour));
  const selected = active === undefined ? undefined : hours[active];

  return <section className="sg-panel cycle-panel cycle-chart">
    <div className="cycle-chart-head"><h2>小时走势</h2><span className="sg-muted">本地时间</span></div>
    <div className="cycle-chart-grid" tabIndex={0} aria-label="小时走势，使用左右方向键查看各小时数据"
      onFocus={() => setActive(current => current ?? 0)}
      onBlur={() => setActive(undefined)}
      onKeyDown={event => {
        if (event.key === 'Escape') { setActive(undefined); return; }
        if (event.key !== 'ArrowLeft' && event.key !== 'ArrowRight') return;
        event.preventDefault();
        const step = event.key === 'ArrowLeft' ? -1 : 1;
        setActive(current => Math.max(0, Math.min(hours.length - 1, (current ?? 0) + step)));
      }}
      onPointerLeave={event => { if (event.pointerType === 'mouse') setActive(undefined); }}>
      {panels.map(({ title, series, format, bars }, panelIndex) => {
        const plotHeight = panelIndex === 0 ? 136 : 68;
        const readings = series.map(({ key }, i) => hours.map(hour => {
          const n = reading(hour, key);
          return n != null && bars && i === 1 ? -n : n;
        }));
        const points = readings.flat().filter((n): n is number => n != null);
        const bound = bars ? Math.max(1, ...points.map(Math.abs)) : 0;
        const min = bars ? -bound : points.length ? Math.min(...points) : 0;
        const max = bars ? bound : points.length ? Math.max(...points) : 0;
        const y = (n: number) => max === min ? plotHeight / 2 : 4 + (max - n) / (max - min) * (plotHeight - 8);
        return <div className={`cycle-chart-panel${panelIndex === 0 ? ' cycle-chart-price' : ''}`} key={title}>
          <div className="cycle-chart-label"><strong>{title}</strong>
            {series.length > 1 && <div className="cycle-chart-legend">{series.map(line =>
              <span key={line.key}><i style={{ background: line.color }} />{line.label}</span>)}</div>}
          </div>
          <div className="cycle-chart-plot" onPointerMove={event => {
            const box = event.currentTarget.getBoundingClientRect();
            const time = first + (event.clientX - box.left) / box.width * (last - first);
            setActive(times.reduce((nearest, candidate, i) =>
              Math.abs(candidate - time) < Math.abs(times[nearest] - time) ? i : nearest, 0));
          }}>
            {panelIndex === 0 && <div className="cycle-bands" aria-label="周期阶段">
              {names.map((name, i) => {
                const [lo, hi] = cycle.segments[name].map(Date.parse);
                if (lo >= hi) return null;
                const tail = i === names.length - 1;
                const labelAt = tail ? Math.min(hi, Math.max(lo, Date.parse(cycle.segments.after[1]))) : lo;
                return <span key={name} className={`cycle-band cycle-band-${i % 2}${tail ? ' cycle-band-tail' : ''}`}
                  style={{ left: `${x(lo) / 10}%`, width: `${(x(hi) - x(lo)) / 10}%` }}>
                  {name !== 'after' && labelAt < hi && <b style={{ left: `${(labelAt - lo) / (hi - lo) * 100}%` }}>{segmentLabels[name]}</b>}
                </span>;
              })}
            </div>}
            <svg viewBox={`0 0 ${plotWidth} ${plotHeight}`} preserveAspectRatio="none" aria-hidden="true">
              {[4, plotHeight / 2, plotHeight - 4].map(level => <line key={level} x2={plotWidth} y1={level} y2={level} className="cycle-chart-gridline" />)}
              {series.map(({ key, color }, i) => {
                const samples = readings[i];
                if (bars) {
                  const width = Math.min(10, x(first + hourMs) * .8);
                  return <g key={key} fill={color}>{samples.map((n, index) => n == null ? null :
                    <rect key={index} x={x(times[index]) - width / 2} width={width}
                      y={Math.min(y(0), y(n))} height={Math.abs(y(0) - y(n))} />)}</g>;
                }
                const path = samples.map((n, index) => n == null ? '' :
                  `${samples[index - 1] == null || times[index] - times[index - 1] > hourMs ? 'M' : 'L'}${x(times[index])},${y(n)}`).join(' ');
                return <g key={key} stroke={color} fill={color}>
                  <path d={path} fill="none" strokeWidth="1.5" vectorEffect="non-scaling-stroke" />
                  {samples.map((n, index) => n != null && samples[index - 1] == null && samples[index + 1] == null
                    ? <line key={index} x1={x(times[index])} x2={x(times[index])} y1={y(n) - 1} y2={y(n) + 1} strokeWidth="3" vectorEffect="non-scaling-stroke" /> : null)}
                </g>;
              })}
              {active !== undefined && <line className="cycle-crosshair" x1={x(times[active])} x2={x(times[active])} y2={plotHeight} />}
            </svg>
            {!points.length && <span className="cycle-no-data">暂无数据</span>}
          </div>
          <div className="cycle-chart-scale sg-number"><span>{value(points.length ? max : null, format)}</span><span>{value(points.length ? min : null, format)}</span></div>
        </div>;
      })}
      <div className="cycle-chart-panel cycle-time-axis"><span /><div>{[first, (first + last) / 2, last].map(time =>
        <span key={time}>{localMinute(new Date(time).toISOString()).slice(5)}</span>)}</div></div>
      {selected && <div role="tooltip" className="cycle-chart-tip">
        <strong>{localMinute(selected.hour)}</strong>
        <dl>{panels.flatMap(({ series, format }) => series.map(({ key, label }) =>
          <div key={key}><dt>{label}</dt><dd>{value(reading(selected, key), format)}</dd></div>))}</dl>
      </div>}
    </div>
  </section>;
}
