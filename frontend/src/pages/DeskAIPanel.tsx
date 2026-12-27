import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import {
  beijing,
  type AIProviderStatus,
  type DeskAIStatusData,
} from './deskData';

export function useDeskAIStatus() {
  return useQuery({
    queryKey: ['desk-ai-status'],
    queryFn: async ({ signal }) =>
      (await authHttp.get<DeskAIStatusData>('/api/desk/ai-status', { signal })).data,
    refetchInterval: 30_000,
    refetchIntervalInBackground: false,
    retry: false,
  });
}

function stateTone(state: string): string {
  if (state === 'running' || state === 'configured') return 'is-ok';
  if (state === 'sleeping' || state === 'idle') return 'is-idle';
  if (state === 'rate_limited' || state === 'blocked' || state === 'error') return 'is-warn';
  return 'is-off';
}

function agentDotTone(status: string): string {
  if (status === 'working') return 'is-working';
  if (status === 'idle') return 'is-idle';
  if (status === 'blocked') return 'is-blocked';
  return 'is-offline';
}

function AIProviderRow({ item }: { item: AIProviderStatus }) {
  return (
    <div className="dn-ai-card" data-ai-provider={item.id}>
      <div className="dn-ai-top">
        <span className="dn-ai-name-wrap">
          <span className="dn-ai-name">{item.name}</span>
          <span className="dn-ai-sub">{item.subtitle}</span>
        </span>
        <span className={`dn-ai-badge ${stateTone(item.state)}`}>
          {item.state_label}
        </span>
      </div>

      <div className="dn-ai-roles">
        <span>角色：{item.roles.join(' / ')}</span>
        {item.models.length > 0 && (
          <span className="dn-ai-models">{item.models.join(' · ')}</span>
        )}
      </div>

      <div className="dn-ai-quota">
        <span className="dn-ai-quota-label">额度</span>
        <span className="dn-ai-quota-val">{item.quota_text}</span>
        {item.id === 'claude' && item.calls_today != null && (
          <span className="dn-ai-calls">· 今日调用 {item.calls_today} 次</span>
        )}
      </div>

      {item.id === 'claude' && item.last_limit_at && (
        <div className="dn-ai-meta">
          最近上限 {beijing(item.last_limit_at, true)}
          {item.last_limit_reset ? ` · ${item.last_limit_reset}` : ''}
        </div>
      )}

      {item.id === 'claude' && !item.last_limit_at && item.last_success_at && (
        <div className="dn-ai-meta">
          最近成功 {beijing(item.last_success_at, true)}
        </div>
      )}

      {item.id === 'gemini' && item.agents.length > 0 && (
        <div className="dn-ai-agents" aria-label="Gemini 代理状态">
          {item.agents.map(ag => (
            <span key={ag.name} className={`dn-ai-agent ${agentDotTone(ag.status)}`}>
              <i className="dn-ai-dot" aria-hidden="true" />
              {ag.name}
            </span>
          ))}
        </div>
      )}

      {item.detail && <div className="dn-ai-meta">{item.detail}</div>}
    </div>
  );
}

export default function DeskAIPanel() {
  const query = useDeskAIStatus();
  const providers = query.data?.providers ?? [];

  return (
    <section className="dn-panel dn-ai" aria-label="AI 面板">
      <div className="dn-panel-head">
        <h2>◆ AI 面板</h2>
        <span className="dn-panel-sub">状态 · 额度</span>
      </div>
      <div className="dn-panel-body dn-ai-body">
        {query.isError ? (
          <p className="dn-empty" role="alert">AI 状态加载失败</p>
        ) : !query.data ? (
          <p className="dn-empty" role="status">加载 AI 状态…</p>
        ) : (
          <div className="dn-ai-list">
            {providers.map(item => (
              <AIProviderRow key={item.id} item={item} />
            ))}
          </div>
        )}
      </div>
    </section>
  );
}
