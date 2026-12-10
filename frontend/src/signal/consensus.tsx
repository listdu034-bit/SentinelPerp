/** 特征库 · 共识条件. The shell already renders the page title. */
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { errorMessage } from '../api';
import { m2Http } from '../m2';
import { cstMinute } from './library';
import { clauseChips, type Clause } from './opportunityReasons';
import './consensus.css';

const INFO = '条件由 AI 从案例里提取；涨跌比例由系统在全部山寨合约的历史数据上计算，AI 不写数字。这些条件本来就是从这些行情里找出来的，历史比例会偏乐观，真正的检验要看启用后的实测。';
const EMPTY = '还没有提取过共识条件。AI 会从案例里找出起涨前和从顶点回落 15% 时反复出现的特征，系统再在全部山寨合约上计算涨跌比例。';
const DASH = '\u2014';
const GLYPH = { up: '▲', down: '▼', mixed: '◆', none: '\u2013' } as const;

const SIDES = [
  { id: 'long', title: '起涨前', hint: '用来找做多机会 · 案例起涨前 24 小时' },
  { id: 'short', title: '见顶回落', hint: '用来找做空机会 · 案例从顶点回落 15% 时' },
] as const;

const LEGEND = [
  { lean: 'up', name: '偏多', text: '涨 20% ≥ 基准 2 倍，且 ≥ 跌 20% 的 1.5 倍' },
  { lean: 'down', name: '偏空', text: '跌 20% ≥ 基准 2 倍，且 ≥ 涨 20% 的 1.5 倍' },
  { lean: 'mixed', name: '方向不明', text: '涨跌都 ≥ 基准 2 倍，但分不出方向' },
  { lean: 'none', name: '无效', text: '涨跌都不到基准 1.5 倍' },
  { lean: 'sample', name: '样本不足', text: '出现不到 30 次（同一个币 24 小时内只算 1 次）' },
] as const;

export interface SideSkip {
  missing: number;
  with_data: number;
  skipped: string | null;
}

export interface ConsensusRun {
  id: string;
  created_at: string;
  status: string;
  trigger: string;
  case_count: number;
  prompt_version: string | null;
  model: string | null;
  skipped: { long?: SideSkip; short?: SideSkip };
}

export interface ConsensusStats {
  n: number;
  symbols: number;
  up20: number;
  down20: number;
}

export interface ConsensusBase {
  up20: number;
  down20: number;
  hours: number;
  from: string;
  to: string;
  symbols: number;
}

export interface ConsensusCondition {
  id: string;
  name: string;
  side: 'long' | 'short';
  clauses: Clause[];
  rationale: string;
  support: { count: number; total: number; cases: { id: string; symbol: string }[] };
  stats: ConsensusStats | null;
  verdict: string | null;
  agrees?: boolean;
  unstable: boolean;
  enabled: boolean;
}

export interface ConsensusView {
  run: ConsensusRun | null;
  running: boolean;
  base: ConsensusBase | null;
  conditions: ConsensusCondition[];
  new_cases_since_run: number;
  failure: { error: string | null; error_kind: string | null } | null;
}

type Lean = keyof typeof GLYPH;

function leanOf(verdict: string | null): Lean {
  if (verdict?.startsWith('偏多')) return 'up';
  if (verdict?.startsWith('偏空')) return 'down';
  if (verdict?.startsWith('方向不明')) return 'mixed';
  return 'none';
}

function monthDay(value: string): string {
  const ms = Date.parse(value);
  if (!Number.isFinite(ms)) return DASH;
  const date = new Date(ms);
  const pad = (part: number) => String(part).padStart(2, '0');
  return `${pad(date.getUTCMonth() + 1)}-${pad(date.getUTCDate())}`;
}

function oneDecimal(rate: number): string {
  return `${(rate * 100).toFixed(1)}%`;
}

function barScale(rate: number): string {
  if (!Number.isFinite(rate) || rate <= 0) return '0%';
  return `${Math.min(100, rate * 200)}%`;
}

function times(rate: number, base: number | null): string {
  if (base === null || !(base > 0) || !Number.isFinite(rate)) return DASH;
  return `${(rate / base).toFixed(1)}×`;
}

function autoText(since: number): string {
  const remaining = Math.max(0, 5 - since);
  if (remaining === 0) return '每天 10:40（北京时间）自动重新提取';
  return `新增 ${remaining} 个案例后会在每天 10:40（北京时间）自动重新提取`;
}

function runMeta(run: ConsensusRun, base: ConsensusBase | null): string {
  const parts = [`基于 ${run.case_count} 个案例`, `${cstMinute(run.created_at)} 提取`];
  const model = [run.model, run.prompt_version].filter(Boolean).join(' ');
  if (model) parts.push(model);
  if (base) parts.push(`检验数据 ${monthDay(base.from)} → ${monthDay(base.to)}，${base.symbols} 个山寨合约`);
  return parts.join(' · ');
}

function RateBar({ label, rate, base, tone }: { label: string; rate: number; base: number | null; tone: 'up' | 'down' }) {
  return <div className="cc-rate">
    <span>{label}</span>
    <span className="cc-track">
      <span className={`cc-fill cc-fill-${tone}`} style={{ width: barScale(rate) }}/>
      {base !== null && <i className="cc-tick" style={{ left: barScale(base) }} aria-hidden="true"/>}
    </span>
    <span className="cc-pct">{oneDecimal(rate)}</span>
    <span className="cc-mult">{times(rate, base)}</span>
  </div>;
}

function ConditionCard({ item, base, pending, toggle }: {
  item: ConsensusCondition;
  base: ConsensusBase | null;
  pending: boolean;
  toggle: (id: string, enabled: boolean) => void;
}) {
  const lean = leanOf(item.verdict);
  const side = item.side === 'long' ? '起涨前' : '见顶回落';
  const opposed = item.agrees === false && lean === (item.side === 'long' ? 'down' : 'up');
  const stats = item.stats;
  return <article className={`cc-card cc-${lean}${item.enabled ? ' cc-on' : ' cc-off'}`} aria-label={item.name}>
    <div className="cc-main">
      <div className="cc-title"><span className="cc-side">{side}</span><span className="cc-name">{item.name}</span></div>
      <div className="cc-chips">{clauseChips(item.clauses).map((text, index) => <span className="cc-chip" key={index}>{text}</span>)}</div>
      <p className="cc-why"><span className="cc-ai">AI</span>{item.rationale}</p>
      <p className="cc-support">{item.support.total} 个案例中 <b>{item.support.count}</b> 个{side}出现</p>
      {!!item.support.cases.length && <div className="cc-cases">{item.support.cases.map(row =>
        <Link className="cc-case" key={row.id} to={`/library/${row.id}`}>{row.symbol.split('-')[0]}</Link>)}</div>}
    </div>
    <div className="cc-stats">
      {stats ? <>
        <p className="cc-counts"><span className={stats.n < 30 ? 'cc-low' : undefined}>出现 {stats.n} 次{stats.n < 30 ? '（需 ≥ 30）' : ''}</span><span className="cc-dot" aria-hidden="true">{' · '}</span><span>{stats.symbols} 个币</span><span className="cc-dot" aria-hidden="true">{' · '}</span><span>之后 24 小时</span></p>
        <RateBar label="涨 20%" rate={stats.up20} base={base ? base.up20 : null} tone="up"/>
        <RateBar label="跌 20%" rate={stats.down20} base={base ? base.down20 : null} tone="down"/>
        {base && <p className="cc-base">白线 = 全市场基准（涨 {oneDecimal(base.up20)} / 跌 {oneDecimal(base.down20)}）</p>}
      </> : <p className="cc-wait">检验尚未完成</p>}
    </div>
    <div className="cc-verdict">
      <div className="cc-badge-col">
        {item.verdict && <span className={`cc-badge cc-badge-${lean}`}><span aria-hidden="true">{GLYPH[lean]}</span><span>{item.verdict}</span></span>}
        {opposed && <p className="cc-unstable">{item.side === 'long' ? '历史上更常下跌，与做多方向相反' : '历史上更常继续上涨，与做空方向相反'}</p>}
        {item.unstable && <p className="cc-unstable">前后两段结论不一致</p>}
      </div>
      <button className="cc-switch" type="button" role="switch" aria-checked={item.enabled} aria-label={`启用 ${item.name}`}
        disabled={pending} onClick={() => toggle(item.id, !item.enabled)}>
        <span className={item.enabled ? 'cc-knob cc-knob-on' : 'cc-knob'} aria-hidden="true"/>
        <span>{item.enabled ? '已启用' : '未启用'}</span>
      </button>
    </div>
  </article>;
}

export function ConsensusPanel({ data, pending, failed, error }: {
  data: ConsensusView | undefined;
  pending: boolean;
  failed: boolean;
  error: unknown;
}) {
  const client = useQueryClient();
  const extract = useMutation({
    mutationFn: () => m2Http.post('/library/consensus/runs'),
    onSuccess: () => { void client.invalidateQueries({ queryKey: ['library', 'consensus'] }); },
  });
  const toggle = useMutation({
    mutationFn: (body: { id: string; enabled: boolean }) =>
      m2Http.patch(`/library/consensus/conditions/${body.id}`, { enabled: body.enabled }),
    onSuccess: () => { void client.invalidateQueries({ queryKey: ['library', 'consensus'] }); },
  });
  if (!data) {
    return pending
      ? <p role="status">读取共识条件…</p>
      : <p role="alert">{errorMessage(error)}</p>;
  }
  const busy = data.running || extract.isPending;
  const button = <button className="sg-button cc-extract" type="button" disabled={busy} onClick={() => extract.mutate()}>{busy ? '提取中…' : data.run ? '重新提取' : '开始提取'}</button>;
  const alerts = <>
    {failed && <p role="alert">{errorMessage(error)}</p>}
    {!!data.failure?.error && <p role="alert">{data.failure.error}</p>}
    {extract.isError && <p role="alert">{errorMessage(extract.error)}</p>}
    {toggle.isError && <p role="alert">{errorMessage(toggle.error)}</p>}
  </>;
  if (!data.run) {
    return <section className="cc-page" aria-label="共识条件">
      {alerts}
      <div className="sg-panel cc-empty">
        <p>{EMPTY}</p>
        {button}
      </div>
    </section>;
  }
  const run = data.run;
  return <section className="cc-page" aria-label="共识条件">
    {alerts}
    <div className="cc-top">
      <div className="cc-top-text">
        <h2>共识条件</h2>
        <p className="cc-meta">{runMeta(run, data.base)}</p>
      </div>
      <div className="cc-actions">
        <span className="cc-auto">{autoText(data.new_cases_since_run)}</span>
        {button}
      </div>
    </div>
    <p className="cc-info">{INFO}</p>
    {SIDES.map(side => {
      const skip = run.skipped?.[side.id];
      const rows = data.conditions.filter(item => item.side === side.id);
      return <section className="cc-group" key={side.id} aria-label={side.title}>
        <h3>{side.title}<span className="cc-hint">{side.hint}</span></h3>
        {!!skip?.skipped && <p className="cc-skip">{skip.skipped}</p>}
        {!!skip && skip.missing > 0 && <p className="cc-missing">{skip.missing} 个案例缺少数据</p>}
        {rows.map(item => <ConditionCard key={item.id} item={item} base={data.base} pending={toggle.isPending && toggle.variables?.id === item.id}
          toggle={(id, enabled) => toggle.mutate({ id, enabled })}/>)}
      </section>;
    })}
    <div className="cc-legend">{LEGEND.map(item => <div className="cc-legend-item" key={item.name}>
      <span className={`cc-badge cc-badge-${item.lean}`}>
        {item.lean !== 'sample' && <span aria-hidden="true">{GLYPH[item.lean]}</span>}
        <span>{item.name}</span>
      </span>
      <p>{item.text}</p>
    </div>)}</div>
  </section>;
}
