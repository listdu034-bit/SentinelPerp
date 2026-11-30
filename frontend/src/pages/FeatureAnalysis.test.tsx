// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, useLocation, useNavigate } from 'react-router-dom';
import MockAdapter from 'axios-mock-adapter';
import blurFixture from '../../e2e/fixtures/analysis-blur.json';
import aztecFixture from '../../e2e/fixtures/analysis-aztec.json';
import explanationFixture from '../../e2e/fixtures/analysis-explanation.json';
import { m2Http } from '../m2';
import { mockRequest } from '../m2Mock';
import { authHttp } from '../auth';
import type { AnalysisSnapshot, ExplanationRow } from '../analysis';
import { relevantConditions } from '../analysis';
import { Line } from '../signal/AnalysisContext';
import FeatureAnalysis from './FeatureAnalysis';
import Shell from '../signal/Shell';
vi.mock('../components/ConnectionStatus',()=>({default:()=> <span>实时</span>}));

let mock: MockAdapter, config: MockAdapter, data: AnalysisSnapshot;
const clients: QueryClient[] = [];
const explanation = explanationFixture as unknown as ExplanationRow;
function LocationProbe() {
  const location = useLocation(), navigate = useNavigate();
  return <><output data-testid="url">{location.search}</output><button onClick={() => navigate(-1)}>测试后退</button></>;
}
beforeEach(() => {
  data = structuredClone(blurFixture) as unknown as AnalysisSnapshot;
  mock = new MockAdapter(m2Http); config = new MockAdapter(authHttp);
  mock.onGet('/analysis/rules').reply(() => [200, data]);
  mock.onGet('/analysis/explanations').reply(200, [explanation]);
  config.onGet('/api/settings/ai-config/status').reply(200, { configured: true, provider: 'deepseek', embeddings_enabled: false });
  vi.spyOn(Date, 'now').mockReturnValue(Date.parse('2026-11-19T08:00:00Z'));
});
afterEach(() => { cleanup(); clients.forEach(c => c.clear()); clients.length = 0; mock.restore(); config.restore(); vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals(); });
function mount(path = '/feature-analysis?symbol=BLUR-USDT-SWAP&time=2026-11-19T07%3A45%3A00Z', shell = false) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 }, mutations: { retry: false } } }); clients.push(client);
  return render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[path]}><>{shell ? <Shell username="operator" loggingOut={false} logoutError="" onLogout={async()=>{}}><FeatureAnalysis/></Shell> : <FeatureAnalysis/>}<LocationProbe/></></MemoryRouter></QueryClientProvider>);
}
async function show(path?: string) { const view = mount(path); await waitFor(() => expect(view.container.querySelectorAll('.an-rule')).toHaveLength(3)); return view; }
it('renders BLUR verdicts, the active 24h quadrant, neutral 1h, and missing funding without zero', async () => {
  const view = await show();
  expect(view.container.querySelectorAll('.an-chip')).toHaveLength(3);
  expect(view.container.querySelectorAll('.an-chip.an-hit')).toHaveLength(2);
  expect(view.container.querySelectorAll('.an-chip.an-miss')).toHaveLength(1);
  const active = within(screen.getByRole('group', {name:'24h（阈值 ±3%）'})).getByText('空头回补');
  expect(active.parentElement!.getAttribute('data-active')).toBe('true');
  expect(within(screen.getByRole('group', {name:'1h（阈值 ±1%）'})).getByText(/● 中性/)).toBeTruthy();
  const funding = view.container.querySelector('[data-condition=funding_percentile_7d]')!;
  expect(funding.children[1].textContent).toBe('—'); expect(funding.textContent).toContain('历史不足');
  expect(view.container.querySelector('.an-rule-flow_divergence')!.textContent).toContain('−5.43%');
  expect(view.container.querySelectorAll('[data-condition=flow_ratio_down]')).toHaveLength(0);
  expect(mock.history.post).toHaveLength(0);
  expect(screen.queryByRole('button',{name:'保存到特征库'})).toBeNull();
});
it('renders AZTEC as insufficient and uses an amber chip', async () => {
  data = structuredClone(aztecFixture) as unknown as AnalysisSnapshot;
  const view = await show();
  const crowd = view.container.querySelector('.an-rule-crowded_longs')!;
  expect(crowd.querySelector('.an-warn')!.textContent).toContain('数据不足');
  expect(crowd.textContent).toContain('+14.47%');
});
it('never highlights a null quadrant and distinguishes ZERO from a valid numeric zero', async () => {
  data.rules[0].label = null; data.rules[0].extra!.quadrant_1h.label = null;
  data.rules[2].conditions[1] = {...data.rules[2].conditions[1], status:'ZERO', value:0, ok:false};
  data.rules[0].conditions[0].value = 0;
  const view = await show();
  expect(view.container.querySelectorAll('.an-quad-active')).toHaveLength(0);
  const zero = view.container.querySelector('[data-condition=flow_ratio_up]')!;
  expect(zero.children[1].textContent).toBe('—'); expect(zero.textContent).toContain('无成交');
  const validZero = view.container.querySelector('[data-condition=price_change_pct_24h]')!;
  expect(validZero.children[1].textContent).toBe('+0.00%');
  expect(validZero.children[1].classList.contains('sg-up')).toBe(false);
});
it('synchronizes URL and UTC inputs, resolves market-style search, and follows history navigation', async () => {
  await show();
  expect((screen.getByLabelText('合约') as HTMLInputElement).value).toBe('BLUR-USDT-SWAP');
  expect((screen.getByLabelText('分析时点（UTC）') as HTMLInputElement).value).toBe('2026-11-19T07:45');
  fireEvent.change(screen.getByLabelText('合约'),{target:{value:'AZTEC'}});
  fireEvent.change(screen.getByLabelText('分析时点（UTC）'),{target:{value:'2026-11-19T07:30'}});
  fireEvent.click(screen.getByRole('button',{name:'运行规则'}));
  await waitFor(() => expect(mock.history.get.some(r => r.params?.symbol === 'AZTEC-USDT-SWAP' && r.params?.time === '2026-11-19T07:30:00Z')).toBe(true));
  expect(screen.getByTestId('url').textContent).toContain('symbol=AZTEC-USDT-SWAP');
  fireEvent.click(screen.getByRole('button',{name:'测试后退'}));
  await waitFor(() => expect((screen.getByLabelText('合约') as HTMLInputElement).value).toBe('BLUR-USDT-SWAP'));
});
it('defaults to BTC and lets the API choose and display the latest final time', async () => {
  await show('/feature-analysis');
  const call = mock.history.get.find(r=>r.url==='/analysis/rules')!;
  expect(call.params).toEqual({symbol:'BTC-USDT-SWAP',time:undefined});
  expect(screen.getByText(/最新最终分钟 · 11-19 07:45 UTC/)).toBeTruthy();
});
it('shows the latest minute and pins time only after the input is edited', async () => {
  await show('/feature-analysis');
  const input = screen.getByLabelText('分析时点（UTC）') as HTMLInputElement;
  expect(input.value).toBe('2026-11-19T07:45');
  expect(screen.getByText(/最新最终分钟/)).toBeTruthy();
  expect(screen.queryByRole('button', { name: '使用最新最终分钟' })).toBeNull();
  fireEvent.click(screen.getByRole('button', { name: '运行规则' }));
  await waitFor(() => expect(screen.getByTestId('url').textContent).toContain('symbol=BTC-USDT-SWAP'));
  expect(screen.getByTestId('url').textContent).not.toContain('time=');
  let typed = '';
  for (const char of '2026-11-19T07:30') {
    typed += char;
    fireEvent.change(input, { target: { value: typed } });
  }
  expect(screen.getByRole('button', { name: '使用最新最终分钟' })).toBeTruthy();
  fireEvent.click(screen.getByRole('button', { name: '运行规则' }));
  await waitFor(() => expect(decodeURIComponent(screen.getByTestId('url').textContent || '')).toContain('time=2026-11-19T07:30:00Z'));
});
it('returns a pinned minute to latest without keeping the historical param', async () => {
  await show();
  expect(screen.getByRole('button', { name: '使用最新最终分钟' })).toBeTruthy();
  fireEvent.click(screen.getByRole('button', { name: '使用最新最终分钟' }));
  await waitFor(() => expect(screen.getByTestId('url').textContent).not.toContain('time='));
  await waitFor(() => expect((screen.getByLabelText('分析时点（UTC）') as HTMLInputElement).value).toBe('2026-11-19T07:45'));
  expect(screen.getByText(/最新最终分钟/)).toBeTruthy();
  expect(screen.queryByRole('button', { name: '使用最新最终分钟' })).toBeNull();
  fireEvent.click(screen.getByRole('button', { name: '运行规则' }));
  expect(screen.getByTestId('url').textContent).not.toContain('time=');
});
it('shows 409 guidance while leaving the independent AI panel available', async () => {
  mock.onGet('/analysis/rules').reply(409,{error:{code:409,message:'该时点尚未最终确定'}});
  mount();
  expect(await screen.findByText('该时点尚未最终确定，请选择更早的时间或使用最新最终分钟')).toBeTruthy();
  expect(screen.getByRole('region',{name:'AI 解读'})).toBeTruthy();
  expect((await screen.findByRole('button',{name:'生成 AI 解读'})).hasAttribute('disabled')).toBe(true);
});
it('shows configuration guidance and hides recent analyses without hiding rules', async () => {
  config.onGet('/api/settings/ai-config/status').reply(200,{configured:false});
  const view = await show();
  expect(await screen.findByText('未配置 AI')).toBeTruthy();
  expect(screen.getByRole('link',{name:'系统 › AI 设置'}).getAttribute('href')).toBe('/settings');
  expect(screen.queryByRole('region',{name:'最近分析'})).toBeNull();
  expect(view.container.querySelectorAll('.an-rule')).toHaveLength(3);
  expect(mock.history.post).toHaveLength(0);
});
it('generates only on click, polls pending to completed, then stops polling', async () => {
  vi.useFakeTimers(); vi.setSystemTime(new Date('2026-11-19T08:00:00Z'));
  const pending = {...explanation,status:'pending',result:null,cached:false}; let polls = 0;
  mock.onPost('/analysis/explanations').reply(202,pending);
  mock.onGet(`/analysis/explanations/${explanation.id}`).reply(() => [200, ++polls >= 2 ? {...explanation,cached:false} : pending]);
  const view=mount();
  await act(async()=>{await vi.advanceTimersByTimeAsync(50);});
  expect(view.container.querySelectorAll('.an-rule')).toHaveLength(3);
  expect(mock.history.post).toHaveLength(0);
  fireEvent.click(screen.getByRole('button',{name:'生成 AI 解读'}));
  await act(async()=>{await vi.advanceTimersByTimeAsync(50);});
  expect(screen.getByRole('status',{name:'AI 解读生成中'})).toBeTruthy();
  expect(polls).toBe(1);
  await act(async()=>{await vi.advanceTimersByTimeAsync(3100);});
  expect(screen.getByText(explanation.result!.paragraphs[0])).toBeTruthy();
  const after=polls;
  await act(async()=>{await vi.advanceTimersByTimeAsync(6100);});
  expect(polls).toBe(after);
  expect(JSON.parse(mock.history.post[0].data)).toEqual({symbol:data.symbol,time:data.time});
});
it('renders a completed cache hit, version metadata and opt-in exact model input', async () => {
  mock.onPost('/analysis/explanations').reply(200,explanation);
  mock.onGet(`/analysis/explanations/${explanation.id}`).reply(200,explanation);
  const view = await show();
  fireEvent.click(await screen.findByRole('button',{name:'生成 AI 解读'}));
  expect(await screen.findByText(/已存档 · .*相同数据返回此结果/)).toBeTruthy();
  expect(view.container.querySelector('.an-meta')!.textContent).toContain('温度 0 · 规则 v1 · 提示词 v2');
  expect(mock.history.get.some(r=>r.params?.include_input)).toBe(false);
  fireEvent.click(screen.getByRole('button',{name:'查看给模型的输入'}));
  await waitFor(()=>expect(view.container.querySelector('.an-input-json')!.textContent).toBe(JSON.stringify(explanation.input,null,2)));
  expect(mock.history.get.some(r=>r.params?.include_input === true)).toBe(true);
});
it('shows failed explanation and retries without changing rules', async () => {
  mock.onPost('/analysis/explanations').replyOnce(202,{...explanation,status:'failed',result:null,error:'AI 解读失败，请重试',cached:false});
  mock.onPost('/analysis/explanations').reply(200,explanation);
  const view = await show(); fireEvent.click(await screen.findByRole('button',{name:'生成 AI 解读'}));
  fireEvent.click(await screen.findByRole('button',{name:'重试解读'}));
  expect(await screen.findByText(explanation.result!.paragraphs[0])).toBeTruthy();
  expect(mock.history.post).toHaveLength(2); expect(view.container.querySelectorAll('.an-rule')).toHaveLength(3);
});
it('keeps rule results when POST fails and selects only the down branch for negative price', async () => {
  data.rules[2].conditions.filter(c=>c.key==='price_change_pct_24h').forEach(c=>{c.value=-3;});
  mock.onPost('/analysis/explanations').reply(500,{error:{code:500,message:'Dependency unavailable'}});
  const view = await show(); fireEvent.click(await screen.findByRole('button',{name:'生成 AI 解读'}));
  expect(await screen.findByRole('button',{name:'重试解读'})).toBeTruthy();
  expect(view.container.querySelector('[data-condition=flow_ratio_down]')).not.toBeNull();
  expect(view.container.querySelector('[data-condition=flow_ratio_up]')).toBeNull();
  expect(relevantConditions(data.rules[2])).toHaveLength(3);
});
it('breaks line paths at null hours instead of connecting gaps', () => {
  const view=render(<Line values={[1,2,null,3,4]} label="测试曲线" tone="price"/>);
  expect(view.container.querySelectorAll('polyline')).toHaveLength(2);
});
it('uses a single mobile column, shrinkable grids, wrapping JSON and 44px controls at 390', async () => {
  Object.defineProperty(window,'innerWidth',{configurable:true,value:390});
  const view=await show();
  const css=readFileSync(resolve(process.cwd(),'src/signal/analysis.css'),'utf8');
  expect(css).toContain('@media (max-width:768px)');
  expect(css).toContain('.an-layout,.an-rules,.an-quadrants { grid-template-columns:minmax(0,1fr); }');
  expect(css).toContain('.an-request input,.an-page .sg-button { min-height:44px; }');
  expect(css).toContain('white-space:pre-wrap; overflow-wrap:anywhere');
  const layout=view.container.querySelector('.an-layout')!;
  expect(layout.children[0].className).toBe('an-main');expect(layout.children[1].className).toBe('an-rail');
  const main=layout.children[0];expect(main.lastElementChild!.classList.contains('an-ai')).toBe(true);
});

it.each([404,422])('preserves the server message for rule errors %s',async(code)=>{
  const message='指定分析时点不可用';
  mock.onGet('/analysis/rules').reply(code,{error:{code,message}});
  mount();expect(await screen.findByText(message)).toBeTruthy();
  expect(screen.getByRole('region',{name:'AI 解读'})).toBeTruthy();
});
it('opens recent analyses by symbol and minute without buying another explanation',async()=>{
  await show();
  const history=await screen.findByRole('region',{name:'最近分析'});
  const link=within(history).getByRole('link');
  expect(link.getAttribute('href')).toBe('/feature-analysis?symbol=BLUR-USDT-SWAP&time=2026-11-19T07%3A45%3A00Z');
  fireEvent.click(link);
  expect(mock.history.post).toHaveLength(0);
});
it('handles stale configured status when POST reports unconfigured, hiding recent rows',async()=>{
  mock.onPost('/analysis/explanations').reply(503,{error:{code:503,message:'AI 服务未配置'}});
  const view=await show();fireEvent.click(await screen.findByRole('button',{name:'生成 AI 解读'}));
  expect(await screen.findByText('未配置 AI')).toBeTruthy();
  expect(screen.queryByRole('region',{name:'最近分析'})).toBeNull();
  expect(view.container.querySelectorAll('.an-rule')).toHaveLength(3);
});

it('leaves the single page title to Shell and keeps the analysis subtitle',async()=>{
  vi.stubGlobal('matchMedia',()=>({matches:true,addEventListener(){},removeEventListener(){}}));
  const view=mount(undefined,true);
  await waitFor(()=>expect(view.container.querySelectorAll('.an-rule')).toHaveLength(3));
  expect(screen.getAllByRole('heading',{level:1})).toHaveLength(1);
  expect(screen.getByRole('heading',{level:1}).textContent).toBe('特征分析');
  expect(view.container.querySelector('.an-page h1')).toBeNull();
  expect(view.container.querySelector('.an-subtitle')!.textContent).toBe('规则给结论，AI 只做解读');
});
it('enables both primary actions and scopes accent styles above shared button rules',async()=>{
  await show();
  const generate=await screen.findByRole('button',{name:'生成 AI 解读'});
  for(const button of [screen.getByRole('button',{name:'运行规则'}),generate]){
    expect(button.hasAttribute('disabled')).toBe(false);
    expect(button.classList.contains('an-primary')).toBe(true);
  }
  const css=readFileSync(resolve(process.cwd(),'src/signal/analysis.css'),'utf8');
  expect(css).toContain('.an-page .sg-button.an-primary { border:0; background:var(--sg-accent); color:var(--sg-bg); font-weight:600; }');
  expect(css).toContain('.an-page .sg-button.an-primary:hover { background:var(--sg-accent);');
});
it('keeps compact threshold expressions together in a 92px column',async()=>{
  const view=await show();
  const thresholds=(rule:string)=>[...view.container.querySelectorAll(`.an-rule-${rule} .an-condition>span:nth-child(3)`)].map(c=>c.textContent);
  expect(thresholds('quadrant')).toEqual(['|Δ| ≥ 3%','|Δ| ≥ 3%','|Δ| ≥ 1%','|Δ| ≥ 1%']);
  expect(thresholds('crowded_longs')).toEqual(['≥ +12%','< +3%','≥ 90']);
  expect(thresholds('flow_divergence')).toEqual(['≥ +3%','≤ −5%','—']);
  const css=readFileSync(resolve(process.cwd(),'src/signal/analysis.css'),'utf8');
  expect(css).toContain('auto 92px 52px');expect(css).toContain('auto 92px 48px');
  expect(css).toContain('.an-condition>span:nth-child(3) { white-space:nowrap;');
});
it('uses AZTEC flow, one-hour changes and quality without copied BLUR hourly values',async()=>{
  data=structuredClone(aztecFixture) as unknown as AnalysisSnapshot;
  const view=await show();
  const flow=view.container.querySelector('.an-rule-flow_divergence')!;
  expect(flow.textContent).toContain('+2.20%');expect(flow.textContent).toContain('$369.1K');
  expect(flow.textContent).not.toContain('−5.43%');expect(flow.textContent).not.toContain('$2.52M');
  expect(data.rules[2].summary_inputs.delta_usd_24h).toBe(8115.243);
  expect(data.rules[2].conditions[1].ok).toBe(false);
  const quad=view.container.querySelector('.an-rule-quadrant')!;
  expect(quad.textContent).toContain('+0.66%');expect(quad.textContent).toContain('+0.04%');
  expect(data.quality.sources.top_account_ls).toEqual({valid:1437,non_valid:3,statuses:{VALID:1437,STALE:3}});
  expect(data.quality.non_valid_minutes).toHaveLength(4);
  expect(data.series.every(p=>p.price_close===null&&p.oi_usd===null&&p.delta_usd===null)).toBe(true);
});

it('keeps the AZTEC demo model input consistent with its corrected snapshot',async()=>{
  const row=await mockRequest('post','/analysis/explanations',{symbol:'AZTEC-USDT-SWAP',time:data.time}) as unknown as ExplanationRow;
  const archive=await mockRequest('get',`/analysis/explanations/${row.id}`,{include_input:true}) as unknown as ExplanationRow;
  const input=JSON.stringify(archive.input);
  expect(input).toContain('+2.20%');expect(input).toContain('$369.1K');
  expect(input).toContain('+0.66%');expect(input).toContain('+0.04%');
  expect(input).not.toContain('−5.43%');expect(input).not.toContain('$2.52M');
});
