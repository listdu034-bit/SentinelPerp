import {expect,it} from 'vitest';
import {errorMessage} from './api';
import {backendErrorMessages} from './errorMessages';
const responseError=(message:unknown,legacy=false)=>({isAxiosError:true,message:'Request failed with status code 503',response:{data:legacy?{detail:message}:{error:{message}}}});
it('translates each known backend response through the shared errorMessage boundary',()=>{
 for(const [source,expected] of Object.entries(backendErrorMessages)) {
  expect(errorMessage(responseError(source))).toBe(expected);
  expect(errorMessage(responseError(source,true))).toBe(expected);
  expect(errorMessage(new Error(source))).toBe(expected);
 }
 expect(errorMessage(responseError('AI service is not configured'))).toBe('AI 服务未配置，请先在 AI 设置中配置');
});
it('preserves unknown and already translated messages, and safely falls back on malformed responses',()=>{
 for(const text of ['New backend error','用户名或密码错误','constructor','__proto__','Request failed with status code 500']) {
  expect(errorMessage(responseError(text))).toBe(text);
  expect(errorMessage(new Error(text))).toBe(text);
 }
 expect(errorMessage(responseError({unexpected:'shape'}))).toBe('Request failed with status code 503');
 expect(errorMessage(null)).toBe('请求失败');
 expect(errorMessage('未知错误')).toBe('未知错误');
});
