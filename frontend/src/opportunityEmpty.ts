import type { AIConfigStatus } from './aiConfigStatus';

export const opportunityExplanation = '机会来自"最近 1 小时特征"与已保存案例的相似度匹配；案例在特征分析中保存并标注结果。';
export interface OpportunityEmptyReason {
  message: string;
  explanation?: string;
  link?: { to: string; label: string };
  reset?: boolean;
}
export function opportunityEmptyReason({ aiStatus, aiError, total, visible }: {
  aiStatus?: AIConfigStatus;
  aiError: boolean;
  total: number;
  visible: number;
}): OpportunityEmptyReason | null {
  if (visible > 0) return null;
  if (aiError) return { message: '无法确认 AI 配置状态' };
  if (!aiStatus) return null;
  if (aiStatus.embeddings_enabled !== true) {
    const message = !aiStatus.configured
      ? '机会扫描需要支持向量接口的 AI 服务（OpenAI 协议），当前未配置，扫描已跳过。'
      : aiStatus.provider === 'claude'
        ? '当前 AI 服务为 Claude 协议，不提供向量接口，机会扫描已跳过。'
        : aiStatus.provider === 'deepseek'
          ? '当前 AI 服务为 DeepSeek，不提供向量接口，机会扫描已跳过。'
          : '当前 AI 服务未启用向量接口，机会扫描已跳过。';
    return { message, explanation: opportunityExplanation, link: { to: '/settings', label: '前往 AI 设置' } };
  }
  if (total === 0) return {
    message: '当前没有未过期的机会：最近 1 小时特征与已保存案例的相似度均未达到阈值，或案例库还没有案例。',
    explanation: opportunityExplanation,
    link: { to: '/feature-analysis', label: '去特征分析' },
  };
  return { message: `当前筛选隐藏了 ${total} 条机会`, reset: true };
}
