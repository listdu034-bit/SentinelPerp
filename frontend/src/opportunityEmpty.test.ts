import { expect, it } from 'vitest';
import { opportunityEmptyReason, opportunityExplanation } from './opportunityEmpty';
import { mockRequest } from './m2Mock';
const ready={configured:true,provider:'openai' as const,embeddings_enabled:true};
const input={aiStatus:ready,aiError:false,total:0,visible:0};
it('keeps visible rows and pending status out of the empty state',()=>{
  expect(opportunityEmptyReason({...input,total:1,visible:1})).toBeNull();
  expect(opportunityEmptyReason({...input,aiStatus:undefined})).toBeNull();
});
it('gives status errors precedence without guessing the scanner state',()=>{
  expect(opportunityEmptyReason({...input,aiStatus:{configured:false},aiError:true})).toEqual({message:'无法确认 AI 配置状态'});
});
it('explains unconfigured embeddings, including when stale opportunities are filtered out',()=>{
  const reason=opportunityEmptyReason({...input,aiStatus:{configured:false},total:2});
  expect(reason).toEqual({message:'机会扫描需要支持向量接口的 AI 服务（OpenAI 协议），当前未配置，扫描已跳过。',explanation:opportunityExplanation,link:{to:'/settings',label:'前往 AI 设置'}});
});
it('explains the Claude protocol and configured providers without enabled embeddings',()=>{
  expect(opportunityEmptyReason({...input,aiStatus:{configured:true,provider:'claude',embeddings_enabled:false}})).toMatchObject({message:'当前 AI 服务为 Claude 协议，不提供向量接口，机会扫描已跳过。',link:{to:'/settings'}});
  expect(opportunityEmptyReason({...input,aiStatus:{configured:true,provider:'openai'}})).toMatchObject({message:'当前 AI 服务未启用向量接口，机会扫描已跳过。',link:{to:'/settings'}});
});
it('distinguishes an empty source from rows hidden by filters',()=>{
  expect(opportunityEmptyReason(input)).toEqual({message:'当前没有未过期的机会：最近 1 小时特征与已保存案例的相似度均未达到阈值，或案例库还没有案例。',explanation:opportunityExplanation,link:{to:'/feature-analysis',label:'去特征分析'}});
  expect(opportunityEmptyReason({...input,total:3})).toEqual({message:'当前筛选隐藏了 3 条机会',reset:true});
});
it('provides OpenAI embeddings in demo mode',async()=>{
  expect(await mockRequest('get','/settings/ai-config/status',undefined)).toEqual(ready);
});

it('names DeepSeek explicitly when it has no embedding interface',()=>{
  expect(opportunityEmptyReason({...input,aiStatus:{configured:true,provider:'deepseek',embeddings_enabled:false}})).toMatchObject({message:'当前 AI 服务为 DeepSeek，不提供向量接口，机会扫描已跳过。',link:{to:'/settings'}});
});
