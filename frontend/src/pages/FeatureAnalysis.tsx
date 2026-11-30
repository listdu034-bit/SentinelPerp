import { useEffect, useState, type FormEvent } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import { useAIConfigStatus } from '../aiConfigStatus';
import { analysisError, utcInput, utcMinute, useRuleSnapshot, type ExplanationRow } from '../analysis';
import { demoMode, request } from '../m2';
import { windowLink } from '../signal/library';
import { resolveMarket } from '../signal/marketData';
import { RuleCard } from '../signal/AnalysisRules';
import { AnalysisContext, RecentAnalyses } from '../signal/AnalysisContext';
import { AnalysisExplanation } from '../signal/AnalysisExplanation';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/analysis.css';

export default function FeatureAnalysis() {
  const [params, setParams] = useSearchParams();
  const symbol = params.get('symbol') || 'BTC-USDT-SWAP', time = params.get('time') || undefined;
  const [draftSymbol, setDraftSymbol] = useState(symbol), [draftTime, setDraftTime] = useState(utcInput(time)), [timeTouched, setTimeTouched] = useState(false), [formError, setFormError] = useState('');
  const snapshot = useRuleSnapshot(symbol, time), config = useAIConfigStatus();
  const recent = useQuery({
    queryKey: ['analysis-explanations'],
    queryFn: ({ signal }) => request<ExplanationRow[]>('get', '/analysis/explanations', { limit: 20 }, signal),
    enabled: config.data?.configured === true, retry: 1, refetchInterval: false,
  });
  useEffect(() => { setDraftSymbol(symbol); setDraftTime(utcInput(time)); setTimeTouched(false); setFormError(''); }, [symbol, time]);
  // A prefilled latest minute is not a user edit. Only `timeTouched` pins `time`.
  const shownTime = time || timeTouched ? draftTime : utcInput(snapshot.data?.time);
  function run(event: FormEvent) {
    event.preventDefault();
    const next = resolveMarket(draftSymbol);
    if (!next) { setFormError('请输入有效合约代码，例如 BTC-USDT-SWAP。'); return; }
    const nextTime = timeTouched ? (draftTime ? `${draftTime}:00Z` : undefined) : time;
    if (nextTime && (!Number.isFinite(Date.parse(nextTime)) || Date.parse(nextTime) >= Math.floor(Date.now() / 60000) * 60000)) { setFormError('请选择已过去的 UTC 完整分钟。'); return; }
    const updated = new URLSearchParams({ symbol: next });
    if (nextTime) updated.set('time', nextTime);
    setFormError('');
    if (next === symbol && nextTime === time) void snapshot.refetch();
    setParams(updated);
  }
  const data = snapshot.data;
  const ordered = data ? ['quadrant', 'flow_divergence', 'crowded_longs'].flatMap(id => data.rules.filter(r => r.id === id)) : [];
  return <div className="sg an-page">
    {demoMode && <p className="sg-demo">演示模式 · 所有数据为模拟结果</p>}
    <p className="an-subtitle">规则给结论，AI 只做解读</p>
    {(data || time) && <Link className="sg-button" to={windowLink(symbol, time ?? data?.time)}>保存为案例</Link>}
    <form className="an-request" onSubmit={run}>
      <label>合约<input aria-label="合约" value={draftSymbol} onChange={event => setDraftSymbol(event.target.value.toUpperCase())} placeholder="如 BLUR 或 BLUR-USDT-SWAP"/></label>
      <label>分析时点（UTC）<input aria-label="分析时点（UTC）" type="datetime-local" step="60" value={shownTime} onChange={event => { setTimeTouched(true); setDraftTime(event.target.value); }}/><small>{time ? '历史最终分钟' : `最新最终分钟${data ? ` · ${utcMinute(data.time)} UTC` : ''}`}</small></label>
      <button className="sg-button an-primary" type="submit">运行规则</button>
      {(time || timeTouched) && <button className="sg-button" type="button" onClick={() => { setTimeTouched(false); setDraftTime(''); setFormError(''); setParams(new URLSearchParams({ symbol })); }}>使用最新最终分钟</button>}
      <p className="an-request-note">规则 {data?.rules_version ?? 'v1'} · 回看 24h<br/>只使用已最终确定的分钟</p>
    </form>
    {formError && <p className="an-error" role="alert">{formError}</p>}
    <div className="an-layout"><div className="an-main">
      {snapshot.isPending && <div className="sg-panel an-loading" role="status">读取规则快照…</div>}
      {snapshot.isError && <div className="sg-panel an-error" role="alert">{analysisError(snapshot.error)} <button className="sg-button" onClick={() => void snapshot.refetch()}>重试规则</button></div>}
      {data && <><div className="sg-panel an-summary"><b className="sg-number">{data.symbol.replace('-USDT-SWAP', '')}</b><span className="sg-number">{utcMinute(data.time)} UTC</span>{(['TRIGGERED', 'NOT_TRIGGERED', 'INSUFFICIENT'] as const).map((v, i) => <span key={v}>{data.rules.filter(r => r.verdict === v).length} {['触发', '未触发', '数据不足'][i]}</span>)}<small>结果确定：相同数据 + 规则 {data.rules_version} 必然得到相同结论</small></div><div className="an-rules">{ordered.map(rule => <RuleCard key={rule.id} rule={rule}/>)}</div></>}
      <AnalysisExplanation key={`${symbol}:${time ?? 'latest'}`} snapshot={data}/>
    </div><aside className="an-rail" aria-label="分析上下文">{data && <AnalysisContext snapshot={data}/>}{config.data?.configured && <>{recent.isError ? <div role="alert" className="sg-panel an-error">最近分析读取失败：{analysisError(recent.error)} <button className="sg-button" onClick={() => void recent.refetch()}>重试最近分析</button></div> : recent.isPending ? <p role="status">读取最近分析…</p> : <RecentAnalyses rows={recent.data ?? []}/>}</>}</aside></div>
  </div>;
}
