import { useQuery, type UseQueryResult } from '@tanstack/react-query';
import { authHttp } from '../auth';
import {
  beijing, chartBars, coin, compactCoins, fundingPercent, price,
  type Bar, type ChartData, type PhasePortrait,
} from './deskData';

const WIDTH = 600;
const PRICE_TOP = 16;
const PRICE_BOTTOM = 166;
const FUND_TOP = 182;
const FUND_MID = 208;
const FUND_HALF = 22;

function scale(values: (number | null)[], top: number, bottom: number) {
  const known = values.filter((value): value is number => value != null);
  if (!known.length) return () => (top + bottom) / 2;
  const low = Math.min(...known);
  const spread = Math.max(...known) - low;
  return (value: number) => spread === 0 ? (top + bottom) / 2 :
    bottom - (value - low) / spread * (bottom - top);
}

export function linePath(
  values: (number | null)[],
  x: (index: number) => number,
  top: number,
  bottom: number,
) {
  const y = scale(values, top, bottom);
  return values.map((value, index) => value == null ? '' :
    `${index > 0 && values[index - 1] != null ? 'L' : 'M'}${x(index).toFixed(1)} ${y(value).toFixed(1)}`).join(' ');
}

export function useDeskChart(symbol: string | undefined, bar: Bar) {
  return useQuery({
    queryKey: ['desk-chart', symbol, bar],
    queryFn: async ({ signal }) => (await authHttp.get<ChartData>(
      `/api/desk/chart/${encodeURIComponent(symbol ?? '')}`,
      { signal, params: { bar } },
    )).data,
    enabled: Boolean(symbol),
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });
}

function CandlesAndOverlays({ data }: { data: ChartData }) {
  const { buckets, watch_line: line } = data;
  if (!buckets.length || !buckets.some(bucket => bucket.close != null)) {
    return <p className="dn-empty" role="status">暂无价格走势</p>;
  }
  const step = WIDTH / buckets.length;
  const x = (index: number) => (index + 0.5) * step;
  const yPrice = scale([
    ...buckets.flatMap(bucket => [bucket.low, bucket.high]), line,
  ], PRICE_TOP, PRICE_BOTTOM);
  const oiValues = buckets.map(bucket => bucket.oi_coins);
  const oiPath = oiValues.some(v => v != null) ? linePath(oiValues, x, PRICE_TOP + 6, PRICE_BOTTOM - 6) : '';
  const fundingValues = buckets.map(bucket => bucket.funding);
  const maxAbsFunding = Math.max(
    0.0005,
    ...fundingValues.map(v => v == null ? 0 : Math.abs(v)),
  );
  const lastOi = [...oiValues].reverse().find(v => v != null) ?? null;
  const lastFunding = [...fundingValues].reverse().find(v => v != null) ?? null;
  const gridY = [36, 80, 124, 166];
  const barWidth = Math.max(2, Math.min(step * 0.65, 11));

  return <>
    <div className="dn-chart-legend">
      <span><span className="dn-up">—</span> K 线价格</span>
      <span><span className="dn-cyan">—</span> 持仓量（币）{compactCoins(lastOi)}</span>
      <span><span className="dn-down">▮</span> 资金费 {fundingPercent(lastFunding, 3)}</span>
    </div>
    <div className="dn-chart-plot">
      <svg className="dn-chart-svg" viewBox={`0 0 ${WIDTH} 238`} role="img" aria-label="价格 K 线与持仓资金费">
        {gridY.map(gy => <line key={gy} x1="0" x2={WIDTH} y1={gy} y2={gy} stroke="#0F1C28" />)}
        {line != null && (
          <line x1="0" x2={WIDTH} y1={yPrice(line)} y2={yPrice(line)} stroke="#FFB020" strokeDasharray="5 5" strokeOpacity=".65" />
        )}
        {oiPath && (
          <path d={oiPath} fill="none" stroke="#2EE6D6" strokeWidth="1.8" strokeOpacity=".85" />
        )}
        {buckets.map(({ time, open, high, low, close }, index) => {
          if (open == null || high == null || low == null || close == null) return null;
          const up = close >= open;
          const fill = up ? '#39FF88' : '#FF3B6B';
          const cx = x(index);
          const topY = yPrice(Math.max(open, close));
          const bodyH = Math.max(1.5, Math.abs(yPrice(close) - yPrice(open)));
          return <g key={time}>
            <title>{`北京 ${beijing(time, true)} · 开 ${price(open)} · 高 ${price(high)} · 低 ${price(low)} · 收 ${price(close)}`}</title>
            <line x1={cx} x2={cx} y1={yPrice(high)} y2={yPrice(low)} stroke={fill} strokeWidth="1.2" />
            <rect x={cx - barWidth / 2} y={topY} width={barWidth} height={bodyH} rx="1" fill={fill} />
          </g>;
        })}
        <line x1="0" x2={WIDTH} y1={FUND_TOP - 4} y2={FUND_TOP - 4} stroke="#142130" />
        <line x1="0" x2={WIDTH} y1={FUND_MID} y2={FUND_MID} stroke="#142130" strokeDasharray="2 4" />
        {buckets.map(({ time, funding }, index) => {
          if (funding == null) return null;
          const h = Math.max(1.5, (Math.abs(funding) / maxAbsFunding) * FUND_HALF);
          const y = funding < 0 ? FUND_MID : FUND_MID - h;
          const fill = funding < 0 ? '#FF3B6B' : '#39FF88';
          return <rect key={`f-${time}`} x={x(index) - barWidth / 2} y={y} width={barWidth} height={h} fill={fill} opacity=".78">
            <title>{`北京 ${beijing(time, true)} · 资金费 ${fundingPercent(funding, 3)}`}</title>
          </rect>;
        })}
      </svg>
    </div>
    <div className="dn-chart-axis">
      <span>{beijing(buckets[0].time, true)}</span>
      <span>北京时间</span>
      <span>{beijing(buckets.at(-1)?.time ?? null, true)}</span>
    </div>
  </>;
}

export function DeskChartPanel({
  symbol, bar, setBar, query, deskStatus,
}: {
  symbol: string | undefined;
  bar: Bar;
  setBar: (value: Bar) => void;
  query: UseQueryResult<ChartData>;
  deskStatus: string | undefined;
}) {
  const spanLabel = bar === '1H' ? '36h' : bar === '4H' ? '6d' : '36d';
  return <section className="dn-panel dn-chart" aria-label="选中币图">
    <div className="dn-panel-head">
      <h2>
        ◆ {symbol ? coin(symbol) : '选中币图'}{' '}
        <span className="dn-panel-head-sub">· 价格 / 持仓量（币） / 资金费 · {spanLabel}</span>
      </h2>
      <div className="dn-bar-group">
        {chartBars.map(value => (
          <button type="button" key={value} className="dn-bar-btn" aria-pressed={bar === value}
            onClick={() => setBar(value)}>
            {value}
          </button>
        ))}
      </div>
    </div>
    <div className="dn-panel-body dn-chart-body">
      {query.isError ? <p className="dn-empty" role="alert">走势图加载失败</p> :
        query.data ? <CandlesAndOverlays data={query.data} /> :
        <p className="dn-empty" role="status">{deskStatus ?? (symbol ? '加载走势…' : '暂无选中币种')}</p>}
    </div>
  </section>;
}

const segmentColors = {
  pre: '#6E8399',
  rise: '#39FF88',
  after_top: '#FF3B6B',
} as const;

function PortraitPlot({ portrait, symbol }: { portrait: PhasePortrait; symbol: string }) {
  const ois = portrait.points.map(pt => pt.oi_coins);
  const closes = portrait.points.map(pt => pt.close);
  const yScale = scale(closes, 22, 190);
  const minOi = Math.min(...ois);
  const spreadOi = Math.max(...ois) - minOi;
  const px = (oi: number) => spreadOi === 0 ? 138 : 30 + ((oi - minOi) / spreadOi) * 216;
  const pts = portrait.points.map(pt => ({
    ...pt,
    x: px(pt.oi_coins),
    y: yScale(pt.close),
    color: segmentColors[pt.segment],
  }));
  const path = pts.map((pt, i) => `${i === 0 ? 'M' : 'L'}${pt.x.toFixed(1)} ${pt.y.toFixed(1)}`).join(' ');
  const afterLabel = portrait.status === 'open' ? '高点后回落' : '见顶后回落';
  const caption = portrait.status === 'open'
    ? '左下 → 右上：放量加仓拉升；红点为高点后回落（进行中周期）'
    : '左下 → 右上：放量加仓拉升；红点为近 7 天已完成周期见顶后回落';

  return <>
    <svg className="dn-phase-svg" viewBox="0 0 260 220" role="img" aria-label={`${coin(symbol)} 价格与持仓量周期相位轨迹`}>
      <line x1="22" y1="196" x2="250" y2="196" stroke="#123044" />
      <line x1="22" y1="14" x2="22" y2="196" stroke="#123044" />
      <path d={path} fill="none" stroke="#2EE6D6" strokeWidth="1.5" strokeDasharray="3 3" strokeOpacity=".75" />
      {pts.map(pt => (
        <circle key={pt.hour} cx={pt.x} cy={pt.y} r="2.6" fill={pt.color}>
          <title>{`北京 ${beijing(pt.hour, true)} · 价格 ${price(pt.close)} · 持仓 ${compactCoins(pt.oi_coins)}`}</title>
        </circle>
      ))}
      <text x="26" y="212" fill="#6E8399" fontSize="9.5" fontFamily="JetBrains Mono,monospace">持仓量（币）→</text>
      <text x="26" y="22" fill="#6E8399" fontSize="9.5" fontFamily="JetBrains Mono,monospace">↑ 价格</text>
    </svg>
    <div className="dn-phase-legend">
      <span><span className="dn-muted">●</span> 起爆前</span>
      <span><span className="dn-up">●</span> 拉升</span>
      <span><span className="dn-down">●</span> {afterLabel}</span>
    </div>
    <p className="dn-phase-caption">{caption}</p>
  </>;
}

export function PhasePortraitPanel({
  symbol, query, deskStatus, accumulating,
}: {
  symbol: string | undefined;
  query: UseQueryResult<ChartData>;
  deskStatus: string | undefined;
  accumulating?: boolean;
}) {
  const portrait = query.data?.phase_portrait ?? null;
  return <section className="dn-panel dn-phase" aria-label="周期相位">
    <div className="dn-panel-head">
      <h2>◆ 周期相位 <span className="dn-panel-head-sub">· {symbol ? coin(symbol) : '—'}</span></h2>
      {portrait && <span className="dn-panel-sub">{portrait.status === 'open' ? '进行中' : '近 7 天'}</span>}
    </div>
    <div className="dn-panel-body dn-phase-body">
      {query.isError ? <p className="dn-empty" role="alert">相位数据加载失败</p> :
        !query.data ? <p className="dn-empty" role="status">{deskStatus ?? (symbol ? '加载相位…' : '暂无选中币种')}</p> :
        portrait && portrait.points.length > 0 && symbol ? <PortraitPlot portrait={portrait} symbol={symbol} /> :
        <p className="dn-empty">{accumulating ? '数据积累中，暂无上涨周期相位数据' : '近 7 天暂无上涨周期相位数据'}</p>}
    </div>
  </section>;
}
