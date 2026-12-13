import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import { tradeReasons } from '../signal/tradeReasons';
import {
  beijing, chartBars, coin, interest, number, price, type Bar, type ChartData,
} from './deskData';

const width = 800;
const heights = { '1H': 3_600_000, '4H': 14_400_000, '1D': 86_400_000 };
const strips = [
  { key: 'ls', label: '散户多空比（人数）', color: '#FFB081', format: number },
  { key: 'tp', label: '大户持仓比（金额）', color: '#9CC3FF', format: number },
  { key: 'oi', label: '持仓量 OI', color: '#D8CEC4', format: interest },
] as const;

function scale(values: (number | null)[], top: number, bottom: number) {
  const known = values.filter((value): value is number => value != null);
  const low = Math.min(...known);
  const spread = Math.max(...known) - low;
  return (value: number) => spread === 0 ? (top + bottom) / 2 :
    bottom - (value - low) / spread * (bottom - top);
}

export function linePath(values: (number | null)[], x: (index: number) => number, top: number, bottom: number) {
  const y = scale(values, top, bottom);
  return values.map((value, index) => value == null ? '' :
    `${index > 0 && values[index - 1] != null ? 'L' : 'M'}${x(index)} ${y(value)}`).join(' ');
}

export function ReturnLine({ values, small = false }: { values: number[]; small?: boolean }) {
  const end = values.at(-1);
  if (end == null) return null;
  return <svg className={small ? 'desk-spark' : 'desk-curve'} viewBox="0 0 300 70"
    preserveAspectRatio="none" role="img" aria-label="真实行情累计收益曲线">
    <path d={linePath(values, index => 300 * index / Math.max(1, values.length - 1), 5, 65)}
      fill="none" stroke={end < 0 ? '#F2654F' : '#3DBE8B'} strokeWidth="2" vectorEffect="non-scaling-stroke" />
  </svg>;
}

function ChartPlot({ data, bar }: { data: ChartData; bar: Bar }) {
  const { buckets, watch_line: line, markers } = data;
  if (!buckets.length || !buckets.some(bucket => bucket.close != null)) {
    return <p className="desk-message" role="status">暂无价格走势</p>;
  }
  const step = width / buckets.length;
  const x = (index: number) => (index + .5) * step;
  const y = scale([
    ...buckets.flatMap(bucket => [bucket.low, bucket.high]), line, ...markers.map(marker => marker.price),
  ], 16, 234);
  const lastClose = [...buckets].reverse().find(bucket => bucket.close != null)?.close ?? null;
  const crossing = line == null ? -1 : buckets.findIndex(bucket => bucket.close != null && bucket.close > line);
  const firstTime = Date.parse(buckets[0].time);
  const grid = [62, 125, 188];

  return <>
    <div className="desk-price-plot">
      <svg viewBox="0 0 800 250" preserveAspectRatio="none" role="img" aria-label="价格 K 线">
        {grid.map(value => <line key={value} x2={width} y1={value} y2={value} stroke="#32261f" />)}
        {line != null && <line x2={width} y1={y(line)} y2={y(line)} stroke="#FF7A2F" strokeDasharray="6 6" />}
        {buckets.map(({ time, open, high, low, close }, index) => {
          if (open == null || high == null || low == null || close == null) return null;
          const fill = close >= open ? '#3DBE8B' : '#F2654F';
          const candleWidth = Math.min(step * .65, 14);
          return <g key={time}>
            <title>{`北京 ${beijing(time, true)} · 开 ${price(open)} · 高 ${price(high)} · 低 ${price(low)} · 收 ${price(close)}`}</title>
            <line x1={x(index)} x2={x(index)} y1={y(high)} y2={y(low)} stroke={fill} />
            <rect x={x(index) - candleWidth / 2} y={y(Math.max(open, close))} width={candleWidth}
              height={Math.max(1.5, Math.abs(y(close) - y(open)))} rx="1.5" fill={fill} />
          </g>;
        })}
        {markers.map((marker, index) => {
          const slot = Math.floor((Date.parse(marker.time) - firstTime) / heights[bar]);
          if (slot < 0 || slot >= buckets.length) return null;
          const center = x(slot);
          const height = y(marker.price);
          const entry = marker.kind === 'entry';
          const action = entry ? '模拟盘开仓' : '真实行情平仓';
          const outcome = marker.real_kind ? ` · ${tradeReasons[marker.real_kind]}` : '';
          return <path key={index} d={`M${center - 8} ${height} L${center} ${height + (entry ? -9 : 9)} L${center + 8} ${height} Z`}
            fill={entry ? '#9CC3FF' : '#FFB081'} stroke="#16110E">
            <title>{`${action}${outcome} · ${marker.side === 'long' ? '多' : '空'} · 北京 ${beijing(marker.time, true)} · ${price(marker.price)}`}</title>
          </path>;
        })}
      </svg>
      {line != null && <span className="desk-watch-line" style={{ top: y(line) }}>30 天最低 ×2</span>}
      {crossing >= 0 && <span className="desk-crossing" style={{
        top: Math.max(25, y(buckets[crossing].high ?? line ?? 0)),
        left: `${Math.min(75, Math.max(24, x(crossing) / 8))}%`,
      }}>涨到 2× · 开始盯</span>}
      {lastClose != null && <span className="desk-price-tag" style={{ top: y(lastClose) }}>{price(lastClose)}</span>}
    </div>
    {strips.map(({ key, label, color, format }) => {
      const values = buckets.map(bucket => bucket[key]);
      const position = scale(values, 4, 36);
      return <div className="desk-strip" key={key}>
        <div className="desk-spread"><span>{label}</span><strong style={{ color }}>{format(values.at(-1) ?? null)}</strong></div>
        <svg viewBox="0 0 800 40" preserveAspectRatio="none" role="img" aria-label={label}>
          <path d={linePath(values, x, 4, 36)} fill="none" stroke={color} strokeWidth="2" vectorEffect="non-scaling-stroke" />
          {values.map((value, index) => value != null && values[index - 1] == null && values[index + 1] == null &&
            <ellipse key={index} cx={x(index)} cy={position(value)} rx="2.5" ry="2" fill={color} />)}
        </svg>
      </div>;
    })}
    <div className="desk-spread desk-axis">
      <span>{beijing(buckets[0].time, true)}</span><span>北京时间</span>
      <span>{beijing(buckets.at(-1)?.time ?? null, true)}</span>
    </div>
  </>;
}

export default function DeskChart({ symbol, bar, setBar, status }: {
  symbol: string | undefined;
  bar: Bar;
  setBar: (value: Bar) => void;
  status: string | undefined;
}) {
  const query = useQuery({
    queryKey: ['desk-chart', symbol, bar],
    queryFn: async ({ signal }) => (await authHttp.get<ChartData>(`/api/desk/chart/${encodeURIComponent(symbol ?? '')}`, {
      signal, params: { bar },
    })).data,
    enabled: Boolean(symbol),
    refetchInterval: 60_000,
    retry: false,
  });
  return <section className="desk-panel desk-chart" aria-label="走势图">
    <div className="desk-spread desk-chart-head">
      <h2>{symbol ? coin(symbol) : '走势图'} <small>{bar === '1H' ? '1 小时' : bar === '4H' ? '4 小时' : '1 天'}</small></h2>
      <div className="desk-buttons">{chartBars.map(value =>
        <button key={value} aria-pressed={bar === value} onClick={() => setBar(value)}>{value}</button>)}</div>
    </div>
    {query.isError ? <p className="desk-message" role="alert">走势图加载失败</p> :
      query.data ? <ChartPlot data={query.data} bar={bar} /> :
      <p className="desk-message" role="status">{status ?? (symbol ? '加载走势…' : '暂无选中币种')}</p>}
  </section>;
}
