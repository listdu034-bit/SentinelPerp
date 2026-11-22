import { conditionDisplay, conditionLabel, operator, quadrantNames, reason, relevantConditions, ruleDescription, ruleNames, type Quadrant, type Rule, type RuleCondition, type Verdict } from '../analysis';

export function VerdictChip({ verdict }: { verdict: Verdict }) {
  const tone = verdict === 'TRIGGERED' ? 'hit' : verdict === 'INSUFFICIENT' ? 'warn' : 'miss';
  return <span className={`an-chip an-${tone}`} data-verdict={verdict}>{verdict === 'TRIGGERED' ? '● 触发' : verdict === 'INSUFFICIENT' ? '! 数据不足' : '○ 未触发'}</span>;
}
function Conditions({ rows }: { rows: RuleCondition[] }) {
  return <div className="an-conditions">{rows.map((c, index) => {
    const valid = c.status === 'VALID', tone = valid && c.value !== null && c.key !== 'volume_usd_24h' ? c.value > 0 ? 'sg-up' : c.value < 0 ? 'sg-down' : '' : '';
    return <div className="an-condition" key={`${c.key}-${index}`} data-condition={c.key}>
      <span>{conditionLabel(c)}</span><span className={`sg-number ${tone}`}>{conditionDisplay(c)}</span>
      <span className="sg-number">{operator(c.op)}{c.threshold !== null && ` ${conditionDisplay(c, true)}`}</span>
      <span title={c.status} className={c.status==='NOT_COLLECTED'?'sg-muted':valid ? c.ok ? 'sg-up' : 'sg-muted' : 'an-reason'}>{valid ? c.ok ? '✓' : '✕' : reason(c.status)}</span>
    </div>;
  })}</div>;
}
function Quadrants({ quadrant, title }: { quadrant: Quadrant; title: string }) {
  return <div className="an-quadrant" role="group" aria-label={title}><h3>{title}</h3><div className="an-quad-grid">{[
    ['P+O+', '价涨 · 仓增'], ['P+O-', '价涨 · 仓减'], ['P-O+', '价跌 · 仓增'], ['P-O-', '价跌 · 仓减'],
  ].map(([key, description]) => <div key={key} data-quadrant={key} data-active={quadrant.label === key} className={quadrant.label === key ? 'an-quad-active' : ''}><small>{description}</small><b>{quadrantNames[key]}</b></div>)}</div>
    {quadrant.label === 'neutral' ? <p className="an-neutral">● 中性：价格或持仓变化低于阈值</p> : quadrant.label === null ? <p className="sg-muted">输入不足，未分类</p> : <p className="sg-muted">中性：价格或持仓变化低于阈值</p>}
  </div>;
}
export function RuleCard({ rule }: { rule: Rule }) {
  const number = rule.id === 'quadrant' ? 1 : rule.id === 'crowded_longs' ? 2 : 3;
  return <section className={`sg-panel an-rule an-rule-${rule.id}`} aria-label={`规则 ${number} ${ruleNames[rule.id]}`}>
    <div className="an-card-heading"><div><small className="sg-number">RULE {number}</small><h2>{ruleNames[rule.id]}</h2></div><VerdictChip verdict={rule.verdict}/></div>
    <p className="an-description">{ruleDescription(rule)}</p>
    {rule.id === 'quadrant' && <div className="an-quadrants"><Quadrants quadrant={{ label: rule.label, conditions: rule.conditions }} title="24h（阈值 ±3%）"/>{rule.extra && <Quadrants quadrant={rule.extra.quadrant_1h} title="1h（阈值 ±1%）"/>}</div>}
    <Conditions rows={rule.id === 'quadrant' ? [...rule.conditions, ...(rule.extra?.quadrant_1h.conditions ?? [])] : relevantConditions(rule)}/>
  </section>;
}
