import { useQuery } from '@tanstack/react-query';
import { authHttp } from './auth';
import { demoMode, request } from './m2';

export interface AIConfigStatus {
  configured: boolean;
  provider?: 'openai' | 'claude' | 'deepseek' | null;
  embeddings_enabled?: boolean;
}
export function useAIConfigStatus() {
  return useQuery({
    queryKey: ['ai-config', 'status'],
    queryFn: async ({ signal }) => demoMode
      ? request<AIConfigStatus>('get', '/settings/ai-config/status', undefined, signal)
      : (await authHttp.get<AIConfigStatus>('/api/settings/ai-config/status', { signal })).data,
  });
}
