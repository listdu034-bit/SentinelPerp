import { useEffect, useRef, useState } from 'react';
import { Link } from 'react-router-dom';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { isAxiosError } from 'axios';
import { useAIConfigStatus } from '../aiConfigStatus';
import { analysisError, createExplanation, readExplanation, utcMinute, type AnalysisSnapshot, type ExplanationRow } from '../analysis';

export function AnalysisExplanation({ snapshot }: { snapshot?: AnalysisSnapshot }) {
  const config = useAIConfigStatus(), client = useQueryClient();
  const [row, setRow] = useState<ExplanationRow>(), [showInput, setShowInput] = useState(false);
  const previousFingerprint = useRef<string>();
  const generate = useMutation({
    mutationFn: () => createExplanation(snapshot!.symbol, snapshot!.time),
    onError: error => {
      if (isAxiosError(error) && error.response?.status === 503 && analysisError(error).includes('AI 服务未配置')) client.setQueryData(['ai-config', 'status'], { configured: false });
    },
    onSuccess: value => { client.setQueryData(['rule-explanation', value.id], value); setRow(value); setShowInput(false); void client.invalidateQueries({ queryKey: ['analysis-explanations'] }); },
  });
  useEffect(() => {
    if (snapshot && previousFingerprint.current && previousFingerprint.current !== snapshot.fingerprint) {
      setRow(undefined); setShowInput(false); generate.reset();
    }
    if (snapshot) previousFingerprint.current = snapshot.fingerprint;
  }, [snapshot?.fingerprint]); // URL scope is also isolated by the parent key.
  const detail = useQuery({
    queryKey: ['rule-explanation', row?.id],
    queryFn: ({ signal }) => readExplanation(row!.id, false, signal),
    enabled: !!row && (row.status === 'pending' || row.status === 'running'),
    initialData: row,
    refetchInterval: query => query.state.data?.status === 'pending' || query.state.data?.status === 'running' ? 3000 : false,
    refetchOnWindowFocus: false, retry: false,
  });
  const current = detail.data?.id === row?.id ? detail.data : row;
  const value = current ? { ...current, cached: row?.cached ?? false } : undefined;
  const input = useQuery({
    queryKey: ['rule-explanation-input', value?.id],
    queryFn: ({ signal }) => readExplanation(value!.id, true, signal),
    enabled: showInput && !!value, retry: false, refetchInterval: false,
  });
  const unavailable = config.data?.configured === false || (isAxiosError(generate.error) && generate.error.response?.status === 503 && analysisError(generate.error).includes('AI 服务未配置'));
  const pending = generate.isPending || value?.status === 'pending' || value?.status === 'running';
  const failed = value?.status === 'failed';
  return <section className={`sg-panel an-ai ${unavailable ? 'an-ai-unconfigured' : ''}`} aria-label="AI 解读">
    <div className="an-ai-heading"><div><h2>AI 解读</h2><p>只解释上方规则结论，不改变结论</p></div>{value?.cached && value.status === 'completed' && <span className="an-cached">已存档 · {utcMinute(value.created_at)} UTC 生成 · 相同数据返回此结果</span>}{pending && <span className="an-generating">生成中…</span>}</div>
    {unavailable ? <div><h3>未配置 AI</h3><p>规则结论照常可用；AI 解读需要先在 <Link to="/settings">系统 › AI 设置</Link> 配置。</p><p className="sg-muted">DeepSeek 不提供 Embedding，所以“保存为案例 / 相似案例”不显示。</p></div> : config.isPending ? <p role="status">检查 AI 配置…</p> : <>
      {config.isError && <p className="an-error" role="alert">AI 配置读取失败：{analysisError(config.error)} <button className="sg-button" onClick={() => void config.refetch()}>重试配置</button></p>}
      {generate.isError && <p className="an-error" role="alert">{analysisError(generate.error)}；规则结论不受影响。</p>}
      {pending && <div role="status" aria-label="AI 解读生成中"><div className="an-skeleton"><i/><i/><i/></div><p className="sg-muted">规则结论已在上方给出，解读通常需要 5–40 秒；离开页面不会中断。</p></div>}
      {detail.isError && <p role="alert" className="an-error">解读状态读取失败：{analysisError(detail.error)} <button className="sg-button" onClick={() => void detail.refetch()}>重试状态</button></p>}
      {failed && <p role="alert" className="an-error">{value?.error ?? 'AI 解读失败，请重试'}。规则结论不受影响。</p>}
      {value?.status === 'completed' && value.result && <>
        {snapshot && value.fingerprint !== snapshot.fingerprint && <p className="an-reason">解读与当前规则的数据指纹不同，请重新运行规则核对。</p>}
        <div className="an-paragraphs">{value.result.paragraphs.map((p, i) => <p key={i}>{p}</p>)}</div>
        <div className="an-data-gaps"><b>数据缺口</b>{value.result.data_gaps.length ? <ul>{value.result.data_gaps.map((gap, i) => <li key={i}>{gap}</li>)}</ul> : <p>本次解读未列出数据缺口。</p>}</div>
        <div className="an-meta sg-number">{value.provider} · {value.model} · 温度 0 · 规则 {value.rules_version} · 提示词 {value.prompt_version} · 数据指纹 {value.fingerprint.slice(0, 4)}…{value.fingerprint.slice(-4)}</div>
        <button className="sg-button an-input-toggle" aria-expanded={showInput} onClick={() => setShowInput(v => !v)}>查看给模型的输入</button>
        {showInput && <div>{input.isPending ? <p role="status">读取模型输入…</p> : input.isError ? <p role="alert" className="an-error">{analysisError(input.error)} <button className="sg-button" onClick={() => void input.refetch()}>重试输入</button></p> : <pre className="an-input-json">{JSON.stringify(input.data?.input, null, 2)}</pre>}</div>}
      </>}
      {!pending && value?.status !== 'completed' && <button className="sg-button an-primary" disabled={!snapshot || !config.data?.configured} onClick={() => generate.mutate()}>{failed || generate.isError ? '重试解读' : '生成 AI 解读'}</button>}
    </>}
  </section>;
}
