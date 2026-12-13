import { Fragment, type ReactNode } from 'react';
import {
  analysisMeta, driverLabels, evidenceText, findMetric, tagTitle,
  type CaseAnalysisView, type CaseDigest,
} from './library';

const phaseKeys = ['pre', 'rise', 'fall'] as const;
const phaseLabels = { pre: '起涨前 24h', rise: '上涨', fall: '回落' };

function shown(digest: CaseDigest, id: string) {
  return findMetric(digest, id)?.display ?? '—';
}

function volumeText(digest: CaseDigest, phase: string) {
  const rate = findMetric(digest, `${phase}.vol_per_hour`)?.display;
  const ratio = findMetric(digest, `${phase}.vol_ratio`)?.display;
  if (!rate) return '—';
  return ratio ? `${rate} · ${ratio}` : rate;
}

function valueTone(display: string, signed: boolean) {
  const text = display.trim();
  if (signed && text.startsWith('+')) return 'lib-up';
  if (text.startsWith('-') || text.startsWith('−') || text.startsWith('－')) return 'lib-down';
  return '';
}

function ContextCell({ digest, phase, kind }: { digest: CaseDigest; phase: string; kind: 'price' | 'oi' }) {
  const display = shown(digest, `${phase}.${kind}`);
  return <>
    <span className={valueTone(display, true) || undefined}>{display}</span>
    <span className="lib-btc">BTC {shown(digest, `btc.${phase}.${kind}`)}</span>
  </>;
}

function FundingCell({ digest, phase }: { digest: CaseDigest; phase: string }) {
  const avg = shown(digest, `${phase}.funding_avg`);
  return <>
    <span className={valueTone(avg, false) || undefined}>{avg}</span>
    {' / '}
    <span>{shown(digest, `${phase}.funding_max`)}</span>
  </>;
}

export function RuleChip({ title, warn, children }: { title?: string; warn?: boolean; children: ReactNode }) {
  return <span className={warn ? 'lib-chip lib-chip-warn' : 'lib-chip'} title={title}>{children}</span>;
}

export function RuleTagSummary({ tags }: { tags?: string[] }) {
  const list = tags ?? [];
  if (!list.length) return <>—</>;
  const extra = list.length - 2;
  return <>
    {list.slice(0, 2).map((tag, index) => <RuleChip key={`${tag}-${index}`}>{tag}</RuleChip>)}
    {extra > 0 && <span className="lib-muted">+{extra}</span>}
  </>;
}

export function PhaseCompare({ digest, phone }: { digest: CaseDigest; phone: boolean }) {
  const rows: { label: string; phone: boolean; render: (phase: string) => ReactNode }[] = [
    { label: '价格', phone: true, render: phase => <ContextCell digest={digest} phase={phase} kind="price"/> },
    { label: '持仓量 (USD)', phone: true, render: phase => <ContextCell digest={digest} phase={phase} kind="oi"/> },
    { label: '资金费 均值 / 最高', phone: true, render: phase => <FundingCell digest={digest} phase={phase}/> },
    { label: '主动买卖差 合计', phone: true, render: phase => shown(digest, `${phase}.delta`) },
    { label: '每小时成交额', phone: false, render: phase => volumeText(digest, phase) },
    { label: '基差 均值', phone: false, render: phase => shown(digest, `${phase}.basis_avg`) },
    { label: '盘口失衡 10bps', phone: false, render: phase => shown(digest, `${phase}.obi_avg`) },
    { label: '爆仓 多 / 空', phone: true, render: phase => `${shown(digest, `${phase}.liq_long`)} / ${shown(digest, `${phase}.liq_short`)}` },
    { label: '散户多空比（人数） 期末', phone: false, render: phase => shown(digest, `${phase}.ls_end`) },
    { label: '大户多空比（人数） 期末', phone: false, render: phase => shown(digest, `${phase}.top_ls_end`) },
  ];
  const visible = phone ? rows.filter(row => row.phone) : rows;
  return <>
    <div className="lib-tags" aria-label="规则标签">
      <span className="lib-muted">规则标签 {digest.tags_version}</span>
      {(digest.tags ?? []).length ? digest.tags.map((tag, index) => <RuleChip key={`${tag.tag}-${index}`} title={tagTitle(digest, tag)}>{tag.tag}</RuleChip>)
        : <span className="lib-muted">没有触发规则</span>}
    </div>
    {phone ? <div className="lib-phase-cards">{phaseKeys.map(phase => <article key={phase} aria-label={phaseLabels[phase]}>
      <h4>{phaseLabels[phase]}</h4>
      <dl>{visible.map(row => <Fragment key={row.label}><dt>{row.label}</dt><dd>{row.render(phase)}</dd></Fragment>)}</dl>
    </article>)}</div> : <div className="lib-compare"><table aria-label="阶段对比">
      <thead><tr><th scope="col">指标</th>{phaseKeys.map(phase => <th scope="col" key={phase}>{phaseLabels[phase]}</th>)}</tr></thead>
      <tbody>{visible.map(row => <tr key={row.label}><th scope="row">{row.label}</th>{phaseKeys.map(phase => <td key={phase}>{row.render(phase)}</td>)}</tr>)}</tbody>
    </table></div>}
  </>;
}

export function NarrativeCard({ view, digest, phone, busy, fault, regenerate, retry }: {
  view: CaseAnalysisView;
  digest?: CaseDigest;
  phone: boolean;
  busy: boolean;
  fault?: string;
  regenerate: () => void;
  retry: () => void;
}) {
  const row = view.analysis;
  const waiting = row?.status === 'pending' || row?.status === 'running';
  const failed = row?.status === 'failed';
  const button = view.configured && !waiting
    ? <button className="sg-button" type="button" disabled={busy} onClick={failed ? retry : regenerate}>{failed ? '重试' : '重新生成'}</button>
    : null;
  if (!view.configured && !row) return <>
    <h3>AI 周期解读</h3>
    <p>没有配置 AI 时只显示阶段对比和规则标签，不影响保存案例。</p>
  </>;
  const result = row?.result;
  const showResult = !!result && row?.status !== 'failed' && !waiting;
  return <>
    <div className="lib-detail-title"><h3>AI 周期解读</h3>{button}</div>
    {fault && <p role="alert">{fault}</p>}
    {row?.stale && <p className="lib-stale" role="status">已过期。三个标记改动后阶段会变，旧解读标为已过期，自动重新生成。</p>}
    {row && (row.status === 'completed' || row.status === 'failed' || row.stale) && <p className="lib-muted">{analysisMeta(row, phone)}</p>}
    {waiting && <div role="status"><p>生成中</p><p>保存案例后自动开始，通常 10 秒内完成。阶段对比和规则标签不用等 AI，立刻显示。</p></div>}
    {failed && <p role="alert">{row?.error ?? 'AI 解读失败，请重试。'}</p>}
    {!row && <p className="lib-muted">还没有周期解读。</p>}
    {showResult && result && <>
      <p className="lib-lead">{result.summary}</p>
      <p>AI 判断 <RuleChip warn>{driverLabels[result.driver] ?? result.driver}</RuleChip></p>
      <div className={phone ? 'lib-story lib-story-stack' : 'lib-story'}>
        {phaseKeys.map(phase => <div className="lib-story-card" key={phase}>
          <h4 className={`lib-story-${phase}`}>{phaseLabels[phase]}</h4>
          <p>{result.phases[phase]}</p>
        </div>)}
      </div>
      <div className="lib-copy">
        <h4>起涨前与启动时的迹象</h4>
        {result.signals.length ? result.signals.map((signal, index) => <div key={index}>
          <p>{signal.text}</p>
          <div className="lib-tags">{signal.evidence.map(id => <span className="sg-tag" key={id}>{evidenceText(digest, id)}</span>)}</div>
        </div>) : <p className="lib-muted">没有列出启动迹象。</p>}
      </div>
      <div className="lib-copy">
        <h4>数据缺口</h4>
        {result.data_gaps.length ? <ul>{result.data_gaps.map((gap, index) => <li key={index}>{gap}</li>)}</ul> : <p className="lib-muted">没有列出数据缺口。</p>}
      </div>
      <p className="lib-footnote">{phone ? '事后回看：单个案例不代表规律。' : '事后回看：这里只说明这一次发生了什么，单个案例不代表规律。'}</p>
    </>}
  </>;
}
