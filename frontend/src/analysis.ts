import { useQuery } from '@tanstack/react-query';
import { isAxiosError } from 'axios';
import { request } from './m2';
import { errorMessage } from './api';

export type Verdict = 'TRIGGERED' | 'NOT_TRIGGERED' | 'INSUFFICIENT';
export interface RuleCondition {
  key: string; label: string; value: number | null; status: string;
  op: string; threshold: number | null; ok: boolean | null;
}
export interface Quadrant { label: string | null; conditions: RuleCondition[] }
export interface Rule {
  id: string; name: string; verdict: Verdict; label: string | null;
  summary_inputs: Record<string, number | string | boolean | null>;
  conditions: RuleCondition[]; extra: { quadrant_1h: Quadrant } | null;
}
export interface AnalysisSnapshot {
  symbol: string; time: string; rules_version: string; rules: Rule[]; fingerprint: string;
  series: { hour: string; price_close: number | null; oi_usd: number | null; delta_usd: number | null }[];
  quality: {
    expected_rows: number; rows: number; final_rows: number; missing_rows: number;
    sources: Record<string, { valid: number; non_valid: number; not_collected?: number; statuses: Record<string, number> }>;
    non_valid_minutes: { time: string; source: string; status: string | null }[];
  };
}
export interface ExplanationRow {
  id: string; symbol: string; time: string; status: 'pending' | 'running' | 'completed' | 'failed';
  provider: string; model: string; rules_version: string; prompt_version: string;
  fingerprint: string; result: { paragraphs: string[]; data_gaps: string[] } | null;
  error: string | null; cached: boolean; created_at: string;
  triggered_count: number; insufficient_count: number; input?: Record<string, unknown>;
}
export const ruleNames: Record<string, string> = { quadrant: '价格 × 持仓 四象限', crowded_longs: '多头拥挤', flow_divergence: '主动买卖背离' };
export const quadrantNames: Record<string, string> = { 'P+O+': '新多入场', 'P+O-': '空头回补', 'P-O+': '新空入场', 'P-O-': '多头离场', neutral: '中性' };
export const sourceNames: Record<string, string> = { trade: '成交', liq: '清算', book: '盘口', oi: '持仓', funding: '资金费率', basis: '基差', account_ls: '散户多空比（人数）', top_account_ls: '大户多空比（人数）', top_position_ls: '大户持仓比（金额）' };
export const reason = (status: string | null) => status === 'NOT_COLLECTED' ? '未采集（参考币不采集成交）' : status === 'INSUFFICIENT_HISTORY' ? '历史不足' : status === 'ZERO' ? '无成交' : status === null || status === 'NULL' ? '未评估' : status.startsWith('ENDPOINT_') ? status.slice(9) : status;
export const signed = (value: number) => `${value >= 0 ? '+' : '−'}${Math.abs(value).toFixed(2)}%`;
export function usd(value: number) {
  const amount = Math.abs(value), sign = value < 0 ? '−' : '';
  for (const [scale, suffix, digits] of [[1e9, 'B', 2], [1e6, 'M', 2], [1e3, 'K', 1]] as const) {
    if (amount >= scale) return `${sign}$${(amount / scale).toFixed(digits)}${suffix}`;
  }
  return `${sign}$${amount.toFixed(2)}`;
}
export function conditionDisplay(c: RuleCondition, threshold = false) {
  const value = threshold ? c.threshold : c.value;
  if (value === null || (!threshold && c.status !== 'VALID')) return '—';
  if (threshold) {
    const percentage = c.key.includes('flow_ratio') || c.key.includes('_pct_');
    const number = c.key.includes('flow_ratio') ? value * 100 : value;
    const amount = String(Number(Math.abs(number).toFixed(2)));
    const sign = percentage && c.op !== 'abs>=' ? number < 0 ? '−' : '+' : '';
    return `${sign}${amount}${percentage ? '%' : ''}`;
  }
  return c.key.includes('flow_ratio') ? signed(value * 100) : c.key.includes('_pct_') ? signed(value) : c.key.includes('_usd_') ? usd(value) : value.toFixed(0);
}
export function conditionLabel(c: RuleCondition) {
  return c.key.includes('price_change') ? `价格 ${c.key.endsWith('1h') ? '1h' : '24h'}` : c.key.includes('oi_change') ? `持仓 ${c.key.endsWith('1h') ? '1h' : '24h'}` : c.key === 'funding_percentile_7d' ? '资金费率 7 日百分位' : c.key.startsWith('flow_ratio') ? '净主动额 / 成交额 24h' : '成交额 24h';
}
const operators: Record<string, string> = { 'abs>=': '|Δ| ≥', '>=': '≥', '<=': '≤', info: '—' };
export const operator = (op: string) => operators[op] ?? op;
export function relevantConditions(rule: Rule) {
  if (rule.id !== 'flow_divergence') return rule.conditions;
  const price = rule.conditions[0]?.value;
  const branch = typeof price === 'number' && price < 0 ? rule.conditions.slice(2, 4) : rule.conditions.slice(0, 2);
  return [...branch, ...rule.conditions.filter(c => c.op === 'info')];
}
export function ruleDescription(rule: Rule) {
  if (rule.verdict === 'INSUFFICIENT') return '尚无有效条件能确定否定结论，但部分输入不可用，给“数据不足”而不是猜测。';
  if (rule.id === 'quadrant') {
    const [p, o] = rule.conditions;
    const short = rule.extra?.quadrant_1h.label;
    const main = rule.label === 'neutral' ? '价格或持仓变化低于 3% 阈值，为中性。' : rule.label ? `24h 价格 ${conditionDisplay(p)}、持仓 ${conditionDisplay(o)}：${quadrantNames[rule.label]}。` : '已有有效条件未达阈值，确定未触发；其他输入仍不可用。';
    return main + (short === 'neutral' ? '1h 变化低于 1% 阈值，为中性。' : short ? `1h 为${quadrantNames[short]}。` : '1h 输入不足，未分类。');
  }
  if (rule.id === 'crowded_longs') return rule.verdict === 'TRIGGERED' ? '持仓增长、价格涨幅有限且资金费率分位偏高，符合多头拥挤。' : '已有有效条件不成立，结论确定为未触发；其他输入暂缺不影响该结论。';
  if (rule.verdict === 'NOT_TRIGGERED') return rule.summary_inputs.no_flow ? '窗口无成交，主动买卖背离确定未触发。' : '价格或主动成交方向未满足背离条件，确定未触发。';
  const conditions = relevantConditions(rule);
  return `价格 24h ${conditionDisplay(conditions[0])}，净主动额占成交额 ${conditionDisplay(conditions[1])}：${rule.label}。`;
}
export const analysisURL = (symbol: string, time: string) => `/feature-analysis?${new URLSearchParams({ symbol, time })}`;
export const utcMinute = (time: string) => Number.isFinite(Date.parse(time)) ? new Date(time).toISOString().slice(5, 16).replace('T', ' ') : '—';
export const utcInput = (time?: string) => time && Number.isFinite(Date.parse(time)) ? new Date(time).toISOString().slice(0, 16) : '';
export function analysisError(error: unknown) {
  return isAxiosError(error) && error.response?.status === 409 ? '该时点尚未最终确定，请选择更早的时间或使用最新最终分钟' : errorMessage(error);
}
export const useRuleSnapshot = (symbol: string, time?: string) => useQuery({
  queryKey: ['analysis-rules', symbol, time],
  queryFn: ({ signal }) => request<AnalysisSnapshot>('get', '/analysis/rules', { symbol, time }, signal),
  retry: false, refetchInterval: false, refetchOnWindowFocus: false,
});
export const createExplanation = (symbol: string, time: string) => request<ExplanationRow>('post', '/analysis/explanations', { symbol, time });
export const readExplanation = (id: string, includeInput = false, signal?: AbortSignal) => request<ExplanationRow>('get', `/analysis/explanations/${encodeURIComponent(id)}`, includeInput ? { include_input: true } : undefined, signal);
