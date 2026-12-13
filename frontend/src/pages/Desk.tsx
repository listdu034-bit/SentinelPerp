import { useState, type ReactNode } from 'react';
import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import { finalLag, healthWords, pipelineVerdict } from '../signal/pipeline';
import { PhaseChip, PhaseDetails } from '../signal/PhaseView';
import { livePhaseLabels, phaseLabels } from '../signal/phase';
import DeskChart, { ReturnLine } from './DeskChart';
import {
  beijing, coin, decision, interest, jointView, money, multiple, number, percent, price, settlement, tone,
  type Bar, type DeskData, type Opportunity, type RadarPoint, type Watch,
} from './deskData';
import './desk.css';

function Panel({ name, title, detail, status, children }: {
  name: string; title: string; detail?: string; status?: string; children: ReactNode;
}) {
  return <section className={`desk-panel desk-${name}`} aria-label={title}>
    <div className="desk-spread desk-panel-head"><h2>{title}</h2>{detail && <small>{detail}</small>}</div>
    {status ? <p className="desk-message" role={status.includes('失败') ? 'alert' : 'status'}>{status}</p> : children}
  </section>;
}

function DeskHeader({ data, status }: { data?: DeskData; status?: string }) {
  const pipeline = data?.header.pipeline;
  const now = Date.now();
  const verdict = pipelineVerdict(pipeline, now);
  const lag = pipeline ? finalLag(pipeline, now) : null;
  return <header className="desk-panel desk-header">
    <div className="desk-brand">
      <div className="desk-logo"><svg width="22" height="22" viewBox="0 0 24 24" fill="none"
        stroke="currentColor" strokeWidth="2.2" aria-hidden="true">
        <circle cx="12" cy="12" r="8" /><circle cx="12" cy="12" r="3" /><path d="M12 4v3M12 17v3M4 12h3M17 12h3" />
      </svg></div>
      <div><h1>交易台</h1>
        <small>OKX 永续 · {data?.header.contracts ?? '—'} 个合约 · 每分钟特征 · 北京 {beijing(data?.header.latest_final_minute ?? null)}</small>
      </div>
    </div>
    <div className="desk-chips">
      <span className={`desk-chip ${data?.header.bot_enabled ? 'desk-green' : ''}`}>模拟盘 · 自动交易{data ? (data.header.bot_enabled ? '开启' : '关闭') : ' —'}</span>
      <span className="desk-chip desk-orange">实盘 · 每单你确认</span>
      <span className={`desk-chip desk-health-${verdict.level}`} title={verdict.reasons.join('；')}>
        采集{pipeline ? healthWords[verdict.level] : ' —'}{lag != null && ` · 延迟 ${Math.max(0, Math.floor(lag))} 分钟`}
      </span>
    </div>
    <div className="desk-headline">
      {data && <ReturnLine values={data.curve} small />}
      <div><strong className={tone(data?.bot.signals.avg_ret ?? null)}>{percent(data?.bot.signals.avg_ret ?? null)}</strong>
        <small>全部 {data?.bot.signals.n ?? '—'} 个信号 · 真实行情每笔平均</small>
        <small>模拟盘已实现 {money(data?.bot.total_pnl ?? null)}（仅参考，小币价格可能失真）</small>
        {status && <small role={status.includes('失败') ? 'alert' : 'status'}>{status}</small>}
      </div>
    </div>
  </header>;
}

function Meter({ label, progress, blue = false }: { label: string; progress: number | null; blue?: boolean }) {
  const value = progress == null ? null : Math.round(progress * 100);
  return <>
    <span>{label}</span>
    <span className="desk-meter" aria-hidden="true"><i className={blue ? 'desk-meter-blue' : ''} style={{ width: `${value ?? 0}%` }} /></span>
    <span>{value == null ? '—' : `${value}%`}</span>
  </>;
}

function WatchList({ rows, symbol, pick }: { rows: Watch[]; symbol?: string; pick: (symbol: string) => void }) {
  return <div className="desk-watch-list">{rows.map(row => {
    const info = jointView(row.stats, row);
    return <button className="desk-watch-row" key={row.symbol} aria-pressed={symbol === row.symbol} onClick={() => pick(row.symbol)}>
      <span className="desk-watch-coin"><b className="desk-initial">{coin(row.symbol).slice(0, 2)}</b>
        <strong>{coin(row.symbol)}</strong><span className="desk-accent">{multiple(row.multiple)}</span>
        {info.stageShort !== '拉升' && <span className={`desk-stage ${row.band === 'lit' ? 'desk-down' : ''}`}>{info.stageShort}</span>}
        <PhaseChip value={row.phase} />
      </span>
      <span className="desk-meters">
        <Meter label="散户转多" progress={info.retailProgress} />
        <Meter label="大户撤退" progress={info.topProgress} blue />
      </span>
    </button>;
  })}</div>;
}

const bands = {
  lit: { color: '#F2654F', label: '见顶红灯亮（内圈）' },
  watch: { color: '#FF7A2F', label: '拉升中' },
  up: { color: '#6EA8FF', label: '机会前 10' },
  other: { color: '#6B5D52', label: '其他' },
};
function point({ symbol, band, score }: RadarPoint) {
  let hash = 2166136261;
  for (const char of symbol) hash = Math.imul(hash ^ char.charCodeAt(0), 16777619);
  const angle = (hash >>> 0) / 2 ** 32 * Math.PI * 2;
  const radius = band === 'lit' ? 40 + 12 * (1 - score) : band === 'watch' ? 57 + 43 * (1 - score) :
    band === 'up' ? 104 + 14 * (1 - score) : 123 + 63 * (1 - score);
  return { x: 200 + radius * Math.cos(angle), y: 200 + radius * Math.sin(angle) };
}

function Radar({ data, symbol, pick }: { data: DeskData; symbol?: string; pick: (symbol: string) => void }) {
  const chips = new Map(data.watch.map(row => [row.symbol, multiple(row.multiple)]));
  for (const row of data.up.slice(0, 3)) chips.set(row.symbol, `#${row.rank}${chips.has(row.symbol) ? ` · ${chips.get(row.symbol)}` : ''}`);
  return <>
    <div className="desk-radar-plot">
      <svg viewBox="0 0 400 400" role="img" aria-label={`${data.header.contracts} 个合约按信号强弱分布的雷达图`}>
        <circle cx="200" cy="200" r="190" fill="#120E0B" stroke="#2B221C" />
        <circle cx="200" cy="200" r="135" fill="none" stroke="#2B221C" strokeDasharray="3 5" />
        <circle cx="200" cy="200" r="80" fill="none" stroke="#3A2A1F" />
        <path d="M200 200 L200 10 A190 190 0 0 1 334 66 Z" fill="#FF7A2F" fillOpacity=".10" />
        <path d="M200 200 L334 66" stroke="#FF7A2F" strokeOpacity=".55" />
        {data.radar.map(dot => {
          const { x, y } = point(dot);
          return <circle key={dot.symbol} cx={x} cy={y} r={dot.band === 'other' ? 2.2 : 5}
            fill={bands[dot.band].color} stroke={dot.symbol === symbol ? '#F2ECE6' : undefined}>
            <title>{dot.symbol} · {bands[dot.band].label} · {dot.phase?.live ? livePhaseLabels[dot.phase.live.phase] : phaseLabels[dot.phase?.phase ?? 'insufficient']}</title>
          </circle>;
        })}
        <circle cx="200" cy="200" r="34" fill="#1D1410" stroke="#FF7A2F" strokeWidth="1.5" />
      </svg>
      <div className="desk-radar-count"><strong>{data.header.contracts}</strong><small>个合约</small></div>
    </div>
    <div className="desk-chips desk-radar-chips">{[...chips].map(([key, note]) =>
      <button key={key} aria-pressed={symbol === key} onClick={() => pick(key)}>{coin(key)} <small>{note}</small></button>)}</div>
    <div className="desk-legend">{Object.values(bands).map(band =>
      <span key={band.label}><i style={{ background: band.color }} />{band.label}</span>)}</div>
  </>;
}

function Selected({ row, watch }: { row: Watch | Opportunity; watch?: Watch }) {
  const { stats } = row;
  const info = jointView(stats, watch);
  const metrics = [
    ['散户多空比（人数）', number(stats.ls)],
    ['大户持仓比（金额）', number(stats.tp)],
    ['资金费率', percent(stats.funding, 4)],
    ['持仓量 OI', interest(stats.oi)],
  ];
  const name = coin(row.symbol);
  return <>
    <div className="desk-spread desk-selected-quote">
      <strong>{name}<small>{row.symbol.slice(name.length)}</small></strong>
      <div><strong>{price(stats.price)}</strong><small>比 30 天最低 {multiple(row.multiple)}</small></div>
    </div>
    <dl className="desk-metrics">{metrics.map(([label, value]) =>
      <div key={label}><dt>{label}</dt><dd>{value}</dd></div>)}</dl>
    <div className="desk-story"><h3>合起来看</h3><p>{info.story}</p>{watch && <strong>{info.stage}</strong>}</div>
    <div className="desk-phase"><PhaseChip value={row.phase} />{row.phase && <PhaseDetails row={row.phase} />}</div>
    {watch && <dl className="desk-conditions">
      <dt>散户条件：多空比 ≥ 1 且 ≥ 11 天最低 ×2</dt><dd>{info.retailText}</dd>
      <dt>大户条件：持仓比比 11 天最高少 30%</dt><dd>{info.topText}</dd>
    </dl>}
    <small className="desk-footer">见顶红灯只提醒，不会自动下单。</small>
  </>;
}

function Opportunities({ data, symbol, pick }: { data: DeskData; symbol?: string; pick: (symbol: string) => void }) {
  return <>
    <div className="desk-table-scroll">
      <table className="desk-table"><thead><tr>{['#', '币', '散户人数比', '大户金额比', '费率', 'OI'].map(label =>
        <th key={label} scope="col">{label}</th>)}</tr></thead>
        <tbody>{data.up.map(row => <tr key={row.symbol} onClick={() => pick(row.symbol)}>
          <td>{row.rank}</td><td><button aria-pressed={symbol === row.symbol} onClick={event => {
            event.stopPropagation();
            pick(row.symbol);
          }}>{coin(row.symbol)}</button> <PhaseChip value={row.phase} /></td>
          <td>{number(row.stats.ls)}</td><td>{number(row.stats.tp)}</td>
          <td>{percent(row.stats.funding, 3)}</td><td>{interest(row.stats.oi)}</td>
        </tr>)}</tbody>
      </table>
    </div>
    {data.backtest.rate != null && data.backtest.base != null &&
      <p className="desk-backtest">回测：前 10 名 48 小时内先涨 20% 的有 {number(data.backtest.rate * 100, 1)}%，全市场平均 {number(data.backtest.base * 100, 1)}%。</p>}
  </>;
}

function DecisionLog({ rows }: { rows: DeskData['log'] }) {
  return <ul className="desk-log-list">{rows.map(row => {
    const { action, reason } = decision(row);
    const real = settlement(row);
    return <li key={row.id}>
      <time dateTime={row.time} title="北京时间">{beijing(row.time, true)}</time>
      <span className={`desk-stage desk-action-${row.status}`}>{action}</span>
      <strong>{coin(row.symbol)} <small>{row.side === 'long' ? '多' : '空'}</small></strong>
      <span className="desk-log-reason">{reason || '—'}</span>
      <div className="desk-results"><small>模拟盘 {money(row.pnl_usdt)}</small>
        <span className={tone(real.ret)}>真实行情 {real.kind ?? ''} {percent(real.ret)}</span></div>
    </li>;
  })}</ul>;
}

function Results({ data }: { data: DeskData }) {
  const max = Math.max(0, ...data.coins.map(row => Math.abs(row.real_ret)));
  return <>
    {data.coins.length ? <ul className="desk-coin-list">{data.coins.map(row =>
      <li key={row.symbol} className={tone(row.real_ret)}><strong>{coin(row.symbol)}</strong>
        <span className="desk-meter" aria-hidden="true"><i style={{ width: `${max ? 100 * Math.abs(row.real_ret) / max : 0}%` }} /></span>
        <span>{percent(row.real_ret)}</span>
      </li>)}</ul> : <p className="desk-message">暂无真实行情结算</p>}
    <dl className="desk-metrics desk-counts">
      <div><dt>下单</dt><dd>{data.bot.ordered} 笔</dd></div>
      <div><dt>跳过</dt><dd>{data.bot.skipped} 笔</dd></div>
      <div><dt>失败</dt><dd>{data.bot.failed} 笔</dd></div>
    </dl>
    <div><small>真实行情累计收益</small><ReturnLine values={data.curve} /></div>
    <small className="desk-footer">模拟盘盈亏仅供参考，小币价格可能失真。</small>
  </>;
}

export default function Desk() {
  const [selection, setSelection] = useState<string>();
  const [bar, setBar] = useState<Bar>('1H');
  const { data, isError } = useQuery({
    queryKey: ['desk'],
    queryFn: async ({ signal }) => (await authHttp.get<DeskData>('/api/desk', { signal })).data,
    refetchInterval: 60_000,
    retry: false,
  });
  const defaultRow = data?.watch.find(row => row.band === 'lit') ?? data?.watch[0] ?? data?.up[0];
  const watch = data?.watch.find(row => row.symbol === selection);
  const row = watch ?? data?.up.find(item => item.symbol === selection) ?? defaultRow;
  const symbol = row?.symbol;
  const selectedWatch = watch ?? data?.watch.find(item => item.symbol === symbol);
  const status = isError ? '交易台数据加载失败' : !data ? '加载交易台数据…' : undefined;

  return <div className="desk-page">
    <DeskHeader data={data} status={status} />
    <div className="desk-grid">
      <Panel name="selected" title="选中" status={status ?? (!row ? '暂无选中币种' : undefined)}>
        {row && <Selected row={row} watch={selectedWatch} />}
      </Panel>
      <Panel name="watch" title="盯盘 · 拉升中" detail="离见顶红灯还差多少" status={status ?? (!data?.watch.length ? '暂无盯盘信号' : undefined)}>
        {data && <WatchList rows={data.watch} symbol={symbol} pick={setSelection} />}
      </Panel>
      <Panel name="radar" title="雷达 · 全市场扫描" detail="越靠中心 = 越接近信号" status={status ?? (!data?.radar.length ? '暂无合约数据' : undefined)}>
        {data && <Radar data={data} symbol={symbol} pick={setSelection} />}
      </Panel>
    </div>
    <div className="desk-grid desk-middle">
      <DeskChart symbol={symbol} bar={bar} setBar={setBar} status={status} />
      <Panel name="opps" title="机会 · 上涨前 8" detail={data?.up_hour ? `北京 ${beijing(data.up_hour)} 整点` : undefined}
        status={status ?? (!data?.up.length ? '暂无上涨排名' : undefined)}>
        {data && <Opportunities data={data} symbol={symbol} pick={setSelection} />}
      </Panel>
    </div>
    <div className="desk-grid desk-bottom">
      <Panel name="log" title="决策日志 · 模拟盘机器人" detail="北京时间" status={status ?? (!data?.log.length ? '暂无决策记录' : undefined)}>
        {data && <DecisionLog rows={data.log} />}
      </Panel>
      <Panel name="pnl" title="盈亏 · 按币" status={status}>{data && <Results data={data} />}</Panel>
    </div>
  </div>;
}
