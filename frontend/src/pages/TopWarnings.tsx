import { useQuery } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { Link } from 'react-router-dom';
import { m2Http } from '../m2';
import { contractBase, signedPct } from '../signal/opportunities';
import { KindSegment, type OpportunityKind } from './ConsensusSignals';
import '../signal/topWarnings.css';

interface DayRow {
  symbol: string;
  date: string;
  close: number;
}

interface Lit extends DayRow {
  lit_at: string | null;
  first: boolean;
  rise: number;
  ls_min: number;
  ls: number;
  ls_multiple: number;
  tp_max: number;
  tp: number;
  tp_drop: number;
  since: number | null;
}

interface Condition {
  current: number | null;
  needed: number | null;
  met: boolean;
}

interface Watch extends DayRow {
  state: 'pump' | 'half';
  rise: number;
  retail: Condition;
  top: Condition;
}

interface History extends DayRow {
  lit_at: string | null;
  cleared_at: string | null;
  change_1d: number | null;
  change_3d: number | null;
  change_7d: number | null;
}

interface Response {
  bar_close: string | null;
  run: { status: keyof typeof statusText; next_at: string };
  lit: Lit[];
  watch: Watch[];
  history: History[];
}

interface PaperSignal {
  id: number;
  symbol: string;
  signal_at: string;
  price: number;
  rise: number;
  vol_x: number;
  result: 'win' | 'lose' | 'neither' | null;
  ret_24h: number | null;
}

interface TopWatchResponse {
  signals: PaperSignal[];
  tally: {
    n: number;
    resolved: number;
    win: number;
    lose: number;
    neither: number;
    mean_short_return_24h: number | null;
  };
}

const statusText = {
  waiting: '等待计算',
  running: '计算中',
  ok: '已更新',
  partial: '部分数据缺失',
  failed: '计算失败',
  stale: '数据未更新',
};

const beijing = new Intl.DateTimeFormat('sv-SE', {
  timeZone: 'Asia/Shanghai', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
});
const price = new Intl.NumberFormat('zh-CN', { maximumSignificantDigits: 8 });

function stamp(value: string | null) {
  if (!value) return '—';
  const parts = beijing.formatToParts(new Date(value));
  const part = (type: Intl.DateTimeFormatPartTypes) => parts.find(item => item.type === type)?.value;
  return `${part('month')}-${part('day')} ${part('hour')}:${part('minute')}`;
}

function Coin({ symbol }: { symbol: string }) {
  return <Link to={`/markets/${symbol}`}>{contractBase(symbol)}</Link>;
}

function Change({ value, missing = '—' }: { value: number | null; missing?: string }) {
  if (value == null) return <span className="op-muted">{missing}</span>;
  return <span className={value > 0 ? 'op-up' : value < 0 ? 'op-down' : undefined}>{signedPct(value)}</span>;
}

function ratio(value: number | null) {
  return value?.toFixed(2) ?? '—';
}

function ConditionValue({ condition, operator }: { condition: Condition; operator: string }) {
  return <>{ratio(condition.current)} / {condition.needed == null ? '—' : `${operator}${ratio(condition.needed)}`}{' '}
    <span aria-label={condition.met ? '达标' : '未达标'}>{condition.met ? '✓' : '—'}</span></>;
}

function Rows({ headings, rows, phone, dateHeading }: {
  headings: string[];
  rows: { key: string; symbol: string; date?: string; at?: string | null; cells: ReactNode[] }[];
  phone: boolean;
  dateHeading?: string;
}) {
  if (phone) return <div className="tw-cards">{rows.map(({ key, symbol, date, at, cells }) =>
    <article className="sg-panel tw-card" key={key}>
      <header><strong><Coin symbol={symbol} /></strong>{(at || date) && <time className="op-muted" dateTime={at ?? date}>{at ? stamp(at) : date}</time>}</header>
      <dl>{cells.map((cell, i) =>
        <div key={headings[i]}><dt>{headings[i]}</dt><dd>{cell}</dd></div>,
      )}</dl>
    </article>,
  )}</div>;
  return <div className="sg-panel tw-table"><table>
    <thead><tr>{dateHeading && <th scope="col">{dateHeading}</th>}<th scope="col">币</th>
      {headings.map(title => <th scope="col" className="tw-num" key={title}>{title}</th>)}
    </tr></thead>
    <tbody>{rows.map(({ key, symbol, date, at, cells }) => <tr key={key}>
      {dateHeading && <td>{at ? stamp(at) : date}</td>}<td><Coin symbol={symbol} /></td>
      {cells.map((cell, i) => <td className="tw-num" key={headings[i]}>{cell}</td>)}
    </tr>)}</tbody>
  </table></div>;
}

const paperResult = { win: '胜', lose: '负', neither: '未触及' };

function TopWatch({ phone }: { phone: boolean }) {
  const query = useQuery({
    queryKey: ['top-watch'],
    queryFn: async ({ signal }) => (await m2Http.get<TopWatchResponse>('/opportunity-model/top-watch', { signal })).data,
    refetchInterval: 60_000,
  });
  const data = query.data;
  return <section aria-labelledby="top-watch-title">
    <h2 id="top-watch-title">见顶观察（试运行，只记录不下单）</h2>
    <p className="op-muted">放量拉升并出现空头集中爆仓后，若一小时内卖盘占优、多头爆仓反超，且价格从高点回落至少 3%，就记录信号。</p>
    {query.isPending && <p className="sg-panel op-loading" role="status">读取见顶观察…</p>}
    {query.isError && <div className="sg-panel op-error" role="alert">
      <p>见顶观察数据暂时不可用</p><button type="button" className="sg-button" onClick={() => void query.refetch()}>重试</button>
    </div>}
    {data && <>
      <p className="op-muted">近 30 天 {data.tally.n} 条 · 已结算 {data.tally.resolved} 条 · 胜 {data.tally.win} / 负 {data.tally.lose} / 未触及 {data.tally.neither} · 平均 24 小时做空收益 <Change value={data.tally.mean_short_return_24h} /></p>
      {data.signals.length ? <Rows phone={phone} dateHeading="时间"
        headings={['信号价', '离 24h 低点', '成交放大', '结果', '24 小时做空收益']}
        rows={data.signals.map(row => ({
          key: String(row.id), symbol: row.symbol, at: row.signal_at,
          cells: [
            price.format(row.price), <Change value={row.rise - 1} />, `×${row.vol_x.toFixed(1)}`,
            row.result == null ? '等待 24 小时' : paperResult[row.result],
            <Change value={row.ret_24h == null ? null : -row.ret_24h} />,
          ],
        }))} /> : <p className="sg-panel op-empty">近 30 天没有见顶观察信号</p>}
    </>}
  </section>;
}

export default function TopWarnings({ containerRef, phone, onKind }: {
  containerRef: (node: HTMLDivElement | null) => void;
  phone: boolean;
  onKind: (kind: OpportunityKind) => void;
}) {
  const query = useQuery({
    queryKey: ['top-warnings'],
    queryFn: async ({ signal }) => (await m2Http.get<Response>('/opportunity-model/top-warnings', { signal })).data,
    refetchInterval: 30_000,
  });
  const data = query.data;
  return <div ref={containerRef} className={`sg op-page tw-page${phone ? ' op-phone' : ''}`}>
    <header className="op-heading">
      <div><h1>机会</h1>
        <p className="op-lead tw-lead">
          <span>滚动数据 · 每分钟更新</span>{data && <>
            {' '}<span>· 最近一次 {stamp(data.bar_close)}</span>
            {' '}<span>· 下次 {stamp(data.run.next_at)}</span>
            {' '}<span>· <strong>{statusText[data.run.status]}</strong></span>
          </>}
        </p>
      </div>
      <div className="op-controls"><KindSegment kind="top" onChange={onKind} /></div>
    </header>
    <p className="op-muted">信号仅供观察。</p>
    <p className="op-muted">散户多空比（人数）= 全部账户里做多人数 ÷ 做空人数；大户持仓比（金额）= 持仓最大的账户里多单金额 ÷ 空单金额。</p>
    {query.isPending && <p className="sg-panel op-loading" role="status">读取见顶红灯…</p>}
    {query.isError && <div className="sg-panel op-error" role="alert">
      <p>见顶红灯数据暂时不可用</p><button type="button" className="sg-button" onClick={() => void query.refetch()}>重试</button>
    </div>}
    {data && <>
      <section>
        <h2>亮灯中</h2>
        {data.lit.length ? <div className="tw-cards">{data.lit.map(row =>
          <article key={`${row.symbol}-${row.date}`} className="sg-panel tw-card">
            <header><b><Coin symbol={row.symbol} /></b><span className="op-mover tw-light"><i aria-hidden="true" />红灯 · {row.first ? '首次' : '持续'}</span></header>
            <p className="op-muted">亮灯时间 {row.lit_at ? stamp(row.lit_at) : row.date}</p>
            <p>已从 30 天低点涨 <Change value={row.rise} /></p>
            <p>散户多空比（人数） {ratio(row.ls_min)} → {ratio(row.ls)}（×{row.ls_multiple.toFixed(1)}）</p>
            <p>大户持仓比（金额） {ratio(row.tp_max)} → {ratio(row.tp)}（{signedPct(-row.tp_drop)}）</p>
            <p>亮灯后 <Change value={row.since} /></p>
          </article>,
        )}</div> : <p className="sg-panel op-empty">当前没有红灯</p>}
      </section>
      <section>
        <h2>拉升中观察</h2>
        {data.watch.length ? <Rows phone={phone} headings={['状态', '涨幅', '散户多空比（人数）', '大户持仓比（金额）']} rows={data.watch.map(row => ({
          key: row.symbol, symbol: row.symbol, cells: [row.state === 'half' ? '半亮' : '拉升', <Change value={row.rise} />,
            <ConditionValue condition={row.retail} operator="≥" />, <ConditionValue condition={row.top} operator="≤" />],
        }))} /> : <p className="sg-panel op-empty">现在没有处于拉升中的币</p>}
      </section>
      <section>
        <h2>过去 60 天亮过的灯</h2>
        {data.history.length ? <Rows phone={phone} dateHeading="亮灯时间" headings={['亮灯价', '1 天后', '3 天后', '7 天后']} rows={data.history.map(row => ({
          key: `${row.symbol}-${row.lit_at ?? row.date}`, symbol: row.symbol, date: row.date, at: row.lit_at, cells: [price.format(row.close),
            ...[row.change_1d, row.change_3d, row.change_7d].map(value => <Change value={value} missing="未到" />)],
        }))} /> : <p className="sg-panel op-empty">过去 60 天没有亮灯记录</p>}
      </section>
    </>}
    <TopWatch phone={phone} />
  </div>;
}
