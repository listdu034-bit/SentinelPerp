import type { ComponentType, KeyboardEvent, ReactNode } from 'react';
import { useQuery } from '@tanstack/react-query';
import { isAxiosError } from 'axios';
import * as Dialog from '@radix-ui/react-dialog';
import { Link } from 'react-router-dom';
import { errorMessage } from '../api';
import { m2Http } from '../m2';
import { hourLabel, type SymbolResponse } from '../signal/opportunities';
import {
  sideLabel,
  actualChip,
  detailKind,
  historyText,
  liveText,
  outcomeText,
  rankText,
  splitSignals,
  streakText,
  summaryText,
  type ConsensusSignal,
  type ConsensusSignalsResponse,
} from '../signal/consensusSignals';
import { signalOrderPath } from '../signal/manualTrading';
import '../signal/consensusSignals.css';

export type PriceChartProps = {
  bars: SymbolResponse['bars'];
  hour: string;
  kind: 'up' | 'move';
  symbol: string;
  compact: boolean;
  bracket?: { side: ConsensusSignal['side'] };
};

type ChartComponent = ComponentType<PriceChartProps>;

export type Tier = 'desktop' | 'tablet' | 'phone';

const FOOTER = '条件由 AI 从特征库提取，标准交易结果由系统计算；实测只算上线后新出现的信号。仅供研究，不构成交易建议';

export const signalKey = (item: ConsensusSignal) => `${item.symbol}|${item.condition_id}`;

function Side({ side, v6 }: { side: ConsensusSignal['side']; v6: boolean }) {
  return <span className={`cs-side is-${side}`}>{sideLabel(side, v6)}</span>;
}

function Streak({ item }: { item: ConsensusSignal }) {
  return <span className="cs-streak">
    {item.episode_start ? <b className="cs-new">新</b> : <span>{streakText(item)}</span>}
    {item.backfill && <small className="cs-tag">回补</small>}
  </span>;
}

function Actuals({ item }: { item: ConsensusSignal }) {
  return <span className="op-chips">{item.clauses.map(clause => <span key={clause.feature + clause.op + clause.value} className="op-chip">{actualChip(clause)}</span>)}</span>;
}

function pick(event: KeyboardEvent, select: () => void) {
  if (event.target === event.currentTarget && (event.key === 'Enter' || event.key === ' ')) {
    event.preventDefault();
    select();
  }
}

function SignalTable({ v6, items, selected, onSelect, muted }: { v6: boolean; items: ConsensusSignal[]; selected: string | null; onSelect: (key: string) => void; muted?: boolean }) {
  return <div className="op-scroll"><table className={`op-table cs-table${muted ? ' is-muted' : ''}`}>
    <thead><tr>
      <th className="cs-col-symbol">合约</th><th>条件</th><th>当时数值</th><th className="cs-col-streak">已持续</th><th>历史 / 实测</th><th className="cs-col-rank">排名</th><th className="cs-col-trade">48 小时交易</th><th>操作</th>
    </tr></thead>
    <tbody>{items.map(item => {
      const key = signalKey(item);
      return <tr key={key} className={`op-pick${selected === key ? ' is-selected' : ''}`} tabIndex={0} aria-selected={selected === key}
        onClick={() => onSelect(key)} onKeyDown={event => pick(event, () => onSelect(key))}>
        <td className="cs-col-symbol"><b className="cs-symbol">{item.symbol.replace('-USDT-SWAP', '')}</b></td>
        <td><span className="cs-stack"><span>{item.name}</span><Side side={item.side} v6={v6} /></span></td>
        <td className="cs-wrap"><Actuals item={item} /></td>
        <td className="cs-col-streak"><Streak item={item} /></td>
        <td className="cs-num"><span className="cs-stack"><span>历史 {historyText(item)}</span><span className="op-muted">实测 {liveText(item)}</span></span></td>
        <td className="cs-col-rank">{rankText(item)}</td>
        <td className="cs-num">{outcomeText(item)}</td>
        <td><Link to={signalOrderPath(item.symbol, item.side)} onClick={event => event.stopPropagation()}>下单</Link></td>
      </tr>;
    })}</tbody>
  </table></div>;
}

function SignalCards({ v6, items, selected, onSelect, detail, muted }: { v6: boolean; items: ConsensusSignal[]; selected: string | null; onSelect: (key: string | null) => void; detail: (item: ConsensusSignal) => ReactNode; muted?: boolean }) {
  return <div className={`cs-cards${muted ? ' is-muted' : ''}`}>{items.map(item => {
    const key = signalKey(item);
    const open = selected === key;
    return <article key={key} className="cs-card sg-panel">
      <button type="button" className="cs-card-head" aria-expanded={open} onClick={() => onSelect(open ? null : key)}>
        <span className="cs-card-title"><b className="cs-symbol">{item.symbol.replace('-USDT-SWAP', '')}</b><Side side={item.side} v6={v6} /></span>
        <span className="cs-card-name">{item.name} · <Streak item={item} /></span>
      </button>
      <Actuals item={item} />
      <dl className="cs-facts">
        <div><dt>历史</dt><dd>{historyText(item)}</dd></div>
        <div><dt>实测</dt><dd>{liveText(item)}</dd></div>
        <div><dt>排名</dt><dd>{rankText(item)}</dd></div>
        <div><dt>48 小时交易</dt><dd>{outcomeText(item)}</dd></div>
      </dl>
      <Link to={signalOrderPath(item.symbol, item.side)}>下单</Link>
      {open && detail(item)}
    </article>;
  })}</div>;
}

function Detail({ v6, item, hour, Chart, phone }: { v6: boolean; item: ConsensusSignal; hour: string; Chart: ChartComponent; phone: boolean }) {
  const kind = detailKind(item.side);
  const query = useQuery({
    queryKey: ['consensus-signal-chart', kind, hour, item.symbol],
    queryFn: async ({ signal }) => (await m2Http.get<SymbolResponse>(`/opportunity-model/symbols/${encodeURIComponent(item.symbol)}`, {
      signal, params: { kind, hour, future_hours: 48 },
    })).data,
  });
  const missing = query.isError && isAxiosError(query.error) && query.error.response?.status === 404;
  return <aside className="op-detail cs-detail" aria-label={`${item.symbol} 详情`}>
    <header>
      {!phone && <h2>{item.symbol}</h2>}
      <div className="op-detail-links">
        <Link to={`/markets/${item.symbol}`}>合约详情</Link>
        <Link to={`/feature-analysis?symbol=${encodeURIComponent(item.symbol)}`}>特征分析</Link>
        <span className="op-quote">{item.name} · {sideLabel(item.side, v6)}</span>
      </div>
    </header>
    {missing ? <p className="op-muted">这个小时没有该合约的走势评分。</p>
      : query.isPending ? <p className="op-muted" role="status">读取走势…</p>
        : query.isError ? <p role="alert">{errorMessage(query.error)}</p>
          : <Chart bars={query.data.bars} hour={hour} kind={kind} symbol={item.symbol} compact={phone} bracket={{ side: item.side }} />}
    <section aria-label="条件与当时数值">
      <p className="op-section-label">条件与当时数值</p>
      <ul className="cs-clauses">{item.clauses.map(clause => <li key={clause.feature + clause.op + clause.value}>{actualChip(clause)}</li>)}</ul>
    </section>
    <section aria-label="历史与实测" className="cs-rates">
      <div><span>历史</span><strong>{historyText(item)}</strong><small>{item.history.n} 次</small></div>
      <div><span>实测</span><strong>{liveText(item)}</strong></div>
    </section>
    {item.cases.length > 0 && <p className="cs-cases"><span className="op-muted">支持案例</span>{item.cases.map(found => <Link key={found.id} to={`/library/cases/${found.id}`}>{found.symbol.replace('-USDT-SWAP', '')}</Link>)}</p>}
    {item.trade && <p>{outcomeText(item)}</p>}
  </aside>;
}

export type OpportunityKind = 'up' | 'move' | 'consensus' | 'top' | 'phase';

export function KindSegment({ kind, onChange }: { kind: OpportunityKind; onChange: (kind: OpportunityKind) => void }) {
  const options: Array<[OpportunityKind, string]> = [['up', '上涨'], ['move', '大波动'], ['consensus', '共识信号'], ['top', '见顶红灯'], ['phase', '阶段']];
  return <div className="op-segment" role="radiogroup" aria-label="模型">
    {options.map(([value, label]) => <button key={value} type="button" role="radio" aria-checked={kind === value} onClick={() => onChange(value)}>{label}</button>)}
  </div>;
}

export default function ConsensusSignals({ tier, hourParam, signalParam, onKind, onHour, onSignal, Chart }: {
  tier: Tier;
  hourParam: string | null;
  signalParam: string | null;
  onKind: (kind: OpportunityKind) => void;
  onHour: (hour: string) => void;
  onSignal: (key: string | null) => void;
  Chart: ChartComponent;
}) {
  const phone = tier === 'phone';
  const query = useQuery({
    queryKey: ['consensus-signals', hourParam],
    queryFn: async ({ signal }) => (await m2Http.get<ConsensusSignalsResponse>('/opportunity-model/consensus-signals', {
      signal, params: hourParam ? { hour: hourParam } : {},
    })).data,
    refetchInterval: hourParam ? false : 60_000,
  });
  const data = query.data;
  const version = data?.run?.prompt_version;
  const v6 = version === 'consensus-v6' || version === 'consensus-v7';
  const { enabled, disabled } = splitSignals(data?.signals ?? []);
  const all = [...enabled, ...disabled];
  const found = signalParam ? all.find(item => signalKey(item) === signalParam) ?? null : null;
  const selected = tier === 'desktop' ? found ?? enabled[0] ?? null : found;
  const selectedKey = selected ? signalKey(selected) : null;
  const hour = data?.hour ?? null;
  const detail = (item: ConsensusSignal) => <Detail v6={v6} item={item} hour={hour ?? ''} Chart={Chart} phone={phone} />;

  let body = <div className="sg-panel op-skeleton" role="status" aria-label="加载共识信号"><i /><i /><i /></div>;
  if (query.isError) {
    body = <div className="sg-panel op-error" role="alert"><p>数据暂时不可用：{errorMessage(query.error)}</p><button className="sg-button" type="button" onClick={() => void query.refetch()}>重试</button></div>;
  } else if (data) {
    const noConditions = data.condition_count === 0;
    const lead = noConditions
      ? <p className="sg-panel op-empty">还没有共识条件 <Link to="/library/cases?tab=consensus">去 特征库 → 共识条件</Link></p>
      : data.enabled_count === 0
        ? <p className="sg-panel op-empty">还没有启用的共识条件，到 特征库 → 共识条件 里启用 <Link to="/library/cases?tab=consensus">去启用</Link></p>
        : enabled.length === 0 ? <p className="sg-panel op-empty">这一小时没有合约满足已启用的条件</p> : null;
    const disabledBlock = disabled.length > 0 && <details className="cs-disabled">
      <summary>未启用条件的触发（{disabled.length}）</summary>
      {phone
        ? <SignalCards v6={v6} items={disabled} selected={selectedKey} onSelect={onSignal} detail={detail} muted />
        : <SignalTable v6={v6} items={disabled} selected={selectedKey} onSelect={onSignal} muted />}
    </details>;
    body = <>
      {!noConditions && <p className="op-note cs-summary"><span className="op-tag">汇总</span><span>{summaryText(data)}</span></p>}
      {lead}
      {enabled.length > 0 && (phone
        ? <SignalCards v6={v6} items={enabled} selected={selectedKey} onSelect={onSignal} detail={detail} />
        : <div className="op-split">
          <section className="op-table-card sg-panel" aria-label="共识信号">
            <SignalTable v6={v6} items={enabled} selected={selectedKey} onSelect={onSignal} />
          </section>
          {tier === 'desktop' && selected && selected.enabled && detail(selected)}
        </div>)}
      {disabledBlock}
      {tier === 'desktop' && selected && !selected.enabled && detail(selected)}
      {tier === 'tablet' && <Dialog.Root open={Boolean(found)} onOpenChange={open => { if (!open) onSignal(null); }}>
        <Dialog.Portal><Dialog.Overlay className="sg sg-sheet-overlay" /><Dialog.Content className="sg sg-sheet op-sheet">
          <Dialog.Title className="sg-sr-only">{found?.symbol} 详情</Dialog.Title>
          <Dialog.Description className="sg-sr-only">这一小时触发的共识条件、走势和实测</Dialog.Description>
          <Dialog.Close asChild><button className="sg-button" type="button">关闭</button></Dialog.Close>
          {found && detail(found)}
        </Dialog.Content></Dialog.Portal>
      </Dialog.Root>}
      <p className="op-footer"><span>{FOOTER}</span></p>
    </>;
  }

  return <div className={`sg op-page${phone ? ' op-phone' : ''}`} data-tier={tier}>
    <header className="op-heading">
      <div><h1>机会</h1><p className="op-lead">已启用的共识条件，在这一小时触发的合约</p></div>
      <div className="op-controls">
        <KindSegment kind="consensus" onChange={onKind} />
        <div className="op-step">
          <button type="button" aria-label="上一小时" disabled={!data?.prev_hour} onClick={() => data?.prev_hour && onHour(data.prev_hour)}>‹</button>
          <span>{data?.hour ? `${hourLabel(data.hour)} 扫描` : '— 扫描'}</span>
          <button type="button" aria-label="下一小时" disabled={!data?.next_hour} onClick={() => data?.next_hour && onHour(data.next_hour)}>›</button>
        </div>
      </div>
    </header>
    {body}
  </div>;
}
