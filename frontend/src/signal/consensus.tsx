import { useEffect, useState } from 'react';
import { isAxiosError } from 'axios';
/** 特征库 · 共识条件. The shell already renders the page title. */
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { errorMessage } from '../api';
import { m2Http } from '../m2';
import { cstMinute } from './library';
import { clauseChips, clauseLabel, type Clause } from './opportunityReasons';
import './consensus.css';

function sideLabel(side: 'long' | 'short', v6 = false): string {
  if (side === 'short') return '见顶回落·找做空';
  return v6 ? '启动·找做多' : '起涨前·找做多';
}

function signedReturn(value: number | null | undefined, digits = 2): string {
  if (value == null) return '—';
  return `${value < 0 ? '−' : '+'}${(Math.abs(value) * 100).toFixed(digits)}%`;
}

const INFO = '条件由 AI 从案例里提取；涨跌比例由系统在全部山寨合约的历史数据上计算，AI 不写数字。这些条件本来就是从这些行情里找出来的，历史比例会偏乐观，真正的检验要看启用后的实测。';
const BRACKET_INFO = '条件由 AI 从案例里提取。系统用全部山寨合约的历史数据模拟标准交易，并与同方向的随机交易比较。历史结果可能偏乐观，启用后可查看实测。';
const V6_INFO = '共识用前半段案例提取；能不能交易，看后半段的检验结果。';
const V7_INFO = '先提取案例共识，再检验过滤能否区分真假启动。交易结论看检验段。';
const EMPTY = '还没有提取过共识条件。AI 会从案例里找出启动和从顶点回落 15% 时反复出现的特征，系统再模拟标准交易。';
const DASH = '\u2014';
const GLYPH = { ok: '✓', up: '▲', down: '▼', mixed: '◆', none: '\u2013', muted: '', sample: '' } as const;

const SIDES = [
  { id: 'long', title: '起涨前', hint: '用来找做多机会 · 案例起涨前 24 小时' },
  { id: 'short', title: '见顶回落', hint: '用来找做空机会 · 案例从顶点回落 15% 时' },
] as const;

const SIGNIFICANCE = { lean: 'muted', name: '优势不显著', text: '和同一时刻的其他币比，优势可能只是运气' } as const;

const LEGEND = [
  { lean: 'ok', name: '可交易', text: '超额至少 0.5 个百分点，期望为正，且通过分段检验' },
  { lean: 'mixed', name: '比随机好但仍亏', text: '超额至少 0.5 个百分点，但每笔期望不为正' },
  { lean: 'mixed', name: '前后不一致', text: '至少一段有 15 笔交易且期望不为正' },
  { lean: 'muted', name: '不如随机', text: '超额不足 0.5 个百分点' },
  { lean: 'sample', name: '样本不足', text: '完成的交易少于 30 笔' },
] as const;

export interface SideSkip {
  missing: number;
  with_data: number;
  skipped: string | null;
}

interface AgreementFeature {
  name: string;
  direction: 'high' | 'low';
  share: number;
  n: number;
}

type Agreement = Record<'long' | 'short', Record<string, AgreementFeature[]>>;

export interface ConsensusRun {
  id: string;
  created_at: string;
  status: string;
  trigger: string;
  case_count: number;
  prompt_version: string | null;
  model: string | null;
  agreement?: Agreement;
  cutoff?: string;
  holdout_uses?: number;
  train_case_counts?: Record<'long' | 'short', number>;
  holdout_case_counts?: Record<'long' | 'short', number>;
  skipped: { long?: SideSkip; short?: SideSkip };
}

interface SegmentStats {
  n: number;
  ev: number;
  excess: number;
}

interface AdditionalChecks {
  weeks: { week: string; n: number; ev: number }[];
  stress_ev: number | null;
  comparison: { n: number; ev: number; excess: number | null } | null;
}

interface FilterResult {
  clauses: Clause[];
  tried: number;
  message: string | null;
  kept?: number;
  support?: { count: number; total: number };
}

export interface ConsensusStats {
  checks?: AdditionalChecks;
  train?: SegmentStats;
  holdout?: SegmentStats;
  n: number;
  symbols: number;
  up20: number;
  down20: number;
  ev?: number;
  tp_rate?: number;
  sl_rate?: number;
  time_rate?: number;
  base_ev?: number;
  excess?: number;
  per_day?: number;
  too_many?: boolean;
  first?: { ev?: number };
  second?: { ev?: number };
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
  filter?: FilterResult;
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
  const tradeVerdict = LEGEND.find(item => verdict?.split(' · ')[0] === item.name);
  if (tradeVerdict) return tradeVerdict.lean;
  if (verdict?.startsWith(SIGNIFICANCE.name)) return SIGNIFICANCE.lean;
  if (verdict?.startsWith('偏多')) return 'up';
  if (verdict?.startsWith('偏空')) return 'down';
  if (verdict?.startsWith('方向不明')) return 'mixed';
  return 'none';
}

function BracketStats({ stats, side }: { stats: ConsensusStats; side: ConsensusCondition['side'] }) {
  const segments = [
    { label: '先止盈', rate: stats.tp_rate ?? 0, tone: 'up' },
    { label: '先止损', rate: stats.sl_rate ?? 0, tone: 'down' },
    { label: '到期', rate: stats.time_rate ?? 0, tone: 'time' },
  ];
  return <>
    <p className="cc-trigger">触发 {(stats.per_day ?? 0).toFixed(1)} 次/天
      {stats.too_many && <span className="cc-badge cc-badge-mixed">⚠ 触发过多</span>}
    </p>
    <p>标准交易（止盈 10% / 止损 5% / 48h）</p>
    <div className="cc-trade-track" aria-hidden="true">{segments.map(({ rate, tone }) =>
      <span className={`cc-fill-${tone}`} key={tone} style={{ width: oneDecimal(rate) }}/>)}
    </div>
    <p className="cc-trade-values">{segments.map(({ label, rate }) =>
      <span key={label}>{label} {oneDecimal(rate)}</span>)}</p>
    <p className="cc-trade-values">
      <b>每笔期望 {signedReturn(stats.ev)}</b>
      <span>随机{side === 'long' ? '做多' : '做空'} {signedReturn(stats.base_ev)}</span>
      <span>超额 {signedReturn(stats.excess)}</span>
    </p>
    <p>前半段 {signedReturn(stats.first?.ev)} · 后半段 {signedReturn(stats.second?.ev)}</p>
    <p className="cc-base">24h 涨 20% {oneDecimal(stats.up20)} / 跌 20% {oneDecimal(stats.down20)}</p>
  </>;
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
  if (run.holdout_uses != null) parts.push(`检验段已用 ${run.holdout_uses} 次`);
  if (run.cutoff) parts.push(`切分于 ${cstMinute(run.cutoff)}`);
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

const STAGES = [
  ['long', 'bottom_minus_24', '最低点前 24 小时'],
  ['long', 'bottom_minus_1', '最低点前 1 小时'],
  ['long', 'launch', '启动'],
  ['long', 'launch_plus_6', '启动后 6 小时'],
  ['short', 'top', '见顶'],
  ['short', 'rollover', '回落'],
  ['short', 'rollover_plus_6', '回落后 6 小时'],
] as const;

function CaseAgreement({ agreement }: { agreement: Agreement }) {
  return <details className="sg-panel cc-agreement">
    <summary>案例共识一览</summary>
    <p className="cc-hint">随机情况下约 10%</p>
    <div className="cc-stages">{STAGES.map(([side, stage, label]) => {
      const rows = agreement[side]?.[stage] ?? [];
      return <section key={stage}>
        <h3>{label}</h3>
        {rows.length === 0 ? <p className="cc-hint">没有明显共识</p> :
          <ul>{rows.map(row => <li key={row.name + row.direction}>
            <span>{clauseLabel(row.name)} · {row.direction === 'high' ? '偏高' : '偏低'} · {Math.round(row.share * 100)}% 案例</span>
            <span className="cc-track" aria-hidden="true">
              <span className={`cc-fill cc-fill-${row.direction === 'high' ? 'up' : 'down'}`} style={{ width: oneDecimal(row.share) }}/>
            </span>
          </li>)}</ul>}
      </section>;
    })}</div>
  </details>;
}

function SplitStats({ stats, train, holdout }: { stats: ConsensusStats; train: SegmentStats; holdout: SegmentStats }) {
  return <>
    <p className="cc-trigger">触发 {(stats.per_day ?? 0).toFixed(1)} 次/天</p>
    <div className="cc-split-stats">{([['提取段', train], ['检验段', holdout]] as const).map(([label, segment]) =>
      <div key={label}>
        <b>{label}</b>
        <dl>
          <div><dt>笔数</dt><dd>{segment.n}</dd></div>
          <div><dt>每笔</dt><dd>{signedReturn(segment.ev)}</dd></div>
          <div><dt>比随机</dt><dd>{signedReturn(segment.excess)}</dd></div>
        </dl>
      </div>)}</div>
  </>;
}

function MoreChecks({ checks, tried }: { checks: AdditionalChecks; tried: number }) {
  return <details className="cc-checks">
    <summary>更多检验</summary>
    <p className="cc-hint">试过 {tried} 个过滤条件</p>
    {checks.weeks.length ? <table aria-label="每周检验">
      <thead><tr><th scope="col">周起始日</th><th scope="col">笔数</th><th scope="col">每笔</th></tr></thead>
      <tbody>{checks.weeks.map(week => <tr key={week.week}>
        <th scope="row">{week.week}</th><td>{week.n}</td><td>{signedReturn(week.ev)}</td>
      </tr>)}</tbody>
    </table> : <p>检验段暂无每周数据</p>}
    <p>成本提高到 0.6% 时，每笔 {signedReturn(checks.stress_ev)}</p>
    <div className="cc-comparison">
      <b>统计模型对照</b>
      {checks.comparison?.n ? <p>{checks.comparison.n} 笔 · 每笔 {signedReturn(checks.comparison.ev)} · 比随机 {signedReturn(checks.comparison.excess)}</p>
        : <p>检验段暂无对照结果</p>}
    </div>
  </details>;
}

function ConditionCard({ item, v6, base, pending, toggle }: {
  v6: boolean;
  item: ConsensusCondition;
  base: ConsensusBase | null;
  pending: boolean;
  toggle: (id: string, enabled: boolean) => void;
}) {
  const lean = leanOf(item.verdict);
  const side = item.side === 'long' ? (v6 ? '启动' : '起涨前') : '见顶回落';
  const support = item.support;
  const opposed = item.agrees === false && lean === (item.side === 'long' ? 'down' : 'up');
  const stats = item.stats;
  const filter = item.filter;
  const extraCount = filter?.clauses.length ?? 0;
  const candidate = extraCount ? item.clauses.slice(0, -extraCount) : item.clauses;
  return <article className={`cc-card cc-${lean}${item.enabled ? ' cc-on' : ' cc-off'}`} aria-label={item.name}>
    <div className="cc-main">
      <div className="cc-title"><span className="cc-side">{side}</span><span className="cc-name">{item.name}</span></div>
      <div className="cc-chips">{clauseChips(candidate).map((text, index) => <span className="cc-chip" key={index}>{text}</span>)}</div>
      <p className="cc-why"><span className="cc-ai">AI</span>{item.rationale}</p>
      {v6 ? <p className="cc-support cc-support-v6">共识 <b>{support.count} / {support.total}</b> 个案例（{support.total ? Math.round(100 * support.count / support.total) : 0}%）</p>
        : <p className="cc-support">{support.total} 个案例中 <b>{support.count}</b> 个{side}出现</p>}
      {filter && (extraCount ? <div className="cc-filter">
        <div className="cc-chips"><b>过滤</b>{clauseChips(filter.clauses).map(text => <span className="cc-chip" key={text}>{text}</span>)}</div>
        {filter.kept != null && filter.support && <p className="cc-hint">
          过滤后保留 {Math.round(filter.kept * 100)}% 的触发，覆盖 {filter.support.count} / {filter.support.total} 个案例
        </p>}
      </div> : <p className="cc-hint">{filter.message}</p>)}
      {!!item.support.cases.length && <div className="cc-cases">{item.support.cases.map(row =>
        <Link className="cc-case" key={row.id} to={`/library/cases/${row.id}`}>{row.symbol.split('-')[0]}</Link>)}</div>}
    </div>
    <div className="cc-stats">
      {stats?.train && stats.holdout ? <SplitStats stats={stats} train={stats.train} holdout={stats.holdout}/>
        : stats?.ev != null ? <BracketStats stats={stats} side={item.side}/> : stats ? <>
        <p className="cc-counts"><span className={stats.n < 30 ? 'cc-low' : undefined}>出现 {stats.n} 次{stats.n < 30 ? '（需 ≥ 30）' : ''}</span><span className="cc-dot" aria-hidden="true">{' · '}</span><span>{stats.symbols} 个币</span><span className="cc-dot" aria-hidden="true">{' · '}</span><span>之后 24 小时</span></p>
        <RateBar label="涨 20%" rate={stats.up20} base={base ? base.up20 : null} tone="up"/>
        <RateBar label="跌 20%" rate={stats.down20} base={base ? base.down20 : null} tone="down"/>
        {base && <p className="cc-base">白线 = 全市场基准（涨 {oneDecimal(base.up20)} / 跌 {oneDecimal(base.down20)}）</p>}
      </> : <p className="cc-wait">检验尚未完成</p>}
      {stats?.checks && <MoreChecks checks={stats.checks} tried={filter?.tried ?? 0}/>}
    </div>
    <div className="cc-verdict">
      <div className="cc-badge-col">
        {item.verdict && <span className={`cc-badge cc-badge-${lean}`}>{GLYPH[lean] && <span aria-hidden="true">{GLYPH[lean]}</span>}<span>{item.verdict}</span></span>}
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

function isSubmissionTimeout(error: unknown): boolean {
  return isAxiosError(error) && (error.code === 'ECONNABORTED' || error.code === 'ETIMEDOUT');
}

export function ConsensusPanel({ data, pending, failed, error }: {
  data: ConsensusView | undefined;
  pending: boolean;
  failed: boolean;
  error: unknown;
}) {
  const client = useQueryClient();
  const [uncertain, setUncertain] = useState<ConsensusView>();
  useEffect(() => {
    if (!uncertain) return;
    if (data?.running || data?.run?.id !== uncertain.run?.id ||
        data?.failure?.error !== uncertain.failure?.error) {
      setUncertain(undefined);
      return;
    }
    const poll = window.setInterval(() => {
      void client.invalidateQueries({ queryKey: ['library', 'consensus'] });
    }, 5000);
    const stop = window.setTimeout(() => setUncertain(undefined), 30000);
    return () => { window.clearInterval(poll); window.clearTimeout(stop); };
  }, [client, data?.running, data?.run?.id, data?.failure?.error, uncertain]);
  const extract = useMutation({
    mutationFn: () => m2Http.post('/library/consensus/runs'),
    onSuccess: () => { void client.invalidateQueries({ queryKey: ['library', 'consensus'] }); },
    onError: error => {
      if (data && isSubmissionTimeout(error)) {
        setUncertain(data);
        void client.invalidateQueries({ queryKey: ['library', 'consensus'] });
      }
    },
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
  const busy = data.running || extract.isPending || Boolean(uncertain);
  const button = <button className="sg-button cc-extract" type="button" disabled={busy} onClick={() => extract.mutate()}>{busy ? '提取中…' : data.run ? '重新提取' : '开始提取'}</button>;
  const alerts = <>
    {failed && <p role="alert">{errorMessage(error)}</p>}
    {!!data.failure?.error && <p role="alert">{data.failure.error}</p>}
    {extract.isError && (isSubmissionTimeout(extract.error)
      ? (uncertain || data.running) && <p role="status">已提交，正在提取</p>
      : <p role="alert">{errorMessage(extract.error)}</p>)}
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
  const v7 = run.prompt_version === 'consensus-v7';
  const v6 = v7 || run.prompt_version === 'consensus-v6';
  const legend = v6 ? [...LEGEND.map(item => item.name === '前后不一致'
    ? { ...item, text: v7 ? '提取段每笔不为正，或检验段每周表现不稳' : '检验段每笔为正，提取段每笔不为正' } : item), SIGNIFICANCE] : LEGEND;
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
    <p className="cc-info">{v7 ? V7_INFO : v6 ? V6_INFO : run.prompt_version === 'consensus-v5' ? BRACKET_INFO : INFO}</p>
    {run.agreement && <CaseAgreement agreement={run.agreement}/>}
    {SIDES.map(side => {
      const skip = run.skipped?.[side.id];
      const rows = data.conditions.filter(item => item.side === side.id);
      const title = v6 && side.id === 'long' ? sideLabel(side.id, v6) : side.title;
      const hint = v6 && side.id === 'long' ? '从最低点上涨 10% 的首次收盘' : side.hint;
      return <section className="cc-group" key={side.id} aria-label={title}>
        <h3>{title}<span className="cc-hint">{hint}</span></h3>
        {!!skip?.skipped && <p className="cc-skip">{skip.skipped}</p>}
        {!!skip && skip.missing > 0 && <p className="cc-missing">{skip.missing} 个案例缺少数据</p>}
        {rows.map(item => <ConditionCard key={item.id} item={item} v6={v6} base={data.base} pending={toggle.isPending && toggle.variables?.id === item.id}
          toggle={(id, enabled) => toggle.mutate({ id, enabled })}/>)}
      </section>;
    })}
    <div className={v6 ? "cc-legend cc-legend-v6" : "cc-legend"}>{legend.map(item => <div className="cc-legend-item" key={item.name}>
      <span className={`cc-badge cc-badge-${item.lean}`}>
        {GLYPH[item.lean] && <span aria-hidden="true">{GLYPH[item.lean]}</span>}
        <span>{item.name}</span>
      </span>
      <p>{item.text}</p>
    </div>)}</div>
  </section>;
}
