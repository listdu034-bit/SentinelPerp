// @vitest-environment jsdom
import { afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import {http} from './api';
import {authHttp} from './auth';
import {
  cleanup,
  configure,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter } from "react-router-dom";
import MockAdapter from "axios-mock-adapter";
import { analysisWindow, analysisView, m2Http } from "./m2";
import FeatureAnalysis from "./pages/FeatureAnalysis";
import Opportunities from "./pages/Opportunities";
import Rankings from "./pages/Rankings";
import { windowChange } from "./rankingWindow";
vi.mock("./market", () => ({
  useMarket: () => ({
    connected: true,
    data: {
      gainers: [{ symbol: "BTC-USDT-SWAP", change_percent: 5 }],
      losers: [],
    },
  }),
}));
vi.mock("./components/CandleChart", () => ({ default: () => <div>K 线</div> }));
configure({ asyncUtilTimeout: 15000 });
vi.setConfig({ testTimeout: 60000 });
let viewportWidth=1440;
beforeAll(() => {
  Object.defineProperty(window, "matchMedia", {
    writable: true,
    value: (query:string) => ({
      matches: query.includes('min-width')?viewportWidth>=Number(query.match(/min-width:\s*(\d+)/)?.[1]):query.includes('max-width')?viewportWidth<=Number(query.match(/max-width:\s*(\d+)/)?.[1]):false,
      addListener() {},
      removeListener() {},
      addEventListener() {},
      removeEventListener() {},
    }),
  });
  global.ResizeObserver = class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
  Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => viewportWidth });
  const original = window.getComputedStyle;
  // JSDOM has no layout; avoid repeatedly evaluating Ant Design's stylesheet.
  const computedStyle = original(document.body);
  window.getComputedStyle = () => computedStyle;
});
const clients: QueryClient[] = [];
const mock = new MockAdapter(m2Http);
const candleMock = new MockAdapter(http);
const aiStatusMock = new MockAdapter(authHttp);
beforeEach(()=>{
 aiStatusMock.onGet('/api/settings/ai-config/status').reply(200,{configured:true,provider:'openai',embeddings_enabled:true});
 candleMock.onGet(/\/candles\//).reply(200,{items:[],total:0});
 mock.onGet('/features/cross-section').reply(200,[{symbol:'BTC-USDT-SWAP',time:'2026-01-02T00:00:00Z',is_final:true,price_change_pct_1h:5,price_change_pct_1h_status:'VALID'}]);
});
afterEach(() => {
  cleanup();
  clients.forEach((client) => client.clear());
  mock.reset();
  candleMock.reset();
  aiStatusMock.reset();
  viewportWidth=1440;
});
function mount(element: React.ReactNode, path = "/") {
  const client = new QueryClient({
    defaultOptions: {
      queries: { retry: false, refetchInterval: false },
      mutations: { retry: false },
    },
  });
  clients.push(client);
  return render(
    <QueryClientProvider client={client}>
      <MemoryRouter
        initialEntries={[path]}
        future={{ v7_startTransition: true, v7_relativeSplatPath: true }}
      >
        {element}
      </MemoryRouter>
    </QueryClientProvider>,
  );
}
const task = {
  id: "a1",
  symbol: "BTC-USDT-SWAP",
  start_time: "2026-01-01T00:00:00Z",
  end_time: "2026-01-02T00:00:00Z",
  status: "completed",
  error: null,
  updated_at: "2026-01-02T00:00:00Z",
  created_at: "2026-01-01T00:00:00Z",
  result: {
    summary: "突破形态",
    stages: [
      {
        stage: "markup",
        start_time: "2026-01-01T00:00:00Z",
        end_time: "2026-01-02T00:00:00Z",
        confidence: 0.8,
        evidence: "OI 上升",
      },
    ],
    turning_points: [
      { time: "2026-01-01T01:00:00Z", kind: "breakout", reason: "价格突破" },
    ],
  },
};
it("submits an analysis with the selected symbol and timeframe", async () => {
  mock.onGet("/analysis").reply(200, []);
  mock.onPost("/analysis/create").reply(200, task);
  mount(<Rankings />);
  const row = (await screen.findByRole("region", { name: "涨幅榜" })).querySelector("li")! as HTMLElement;
  fireEvent.click(within(row).getByRole("button", { name: "分析" }));
  await waitFor(() => expect(mock.history.post).toHaveLength(1));
  const body = JSON.parse(mock.history.post[0].data);
  expect(body.symbol).toBe("BTC-USDT-SWAP");
  expect(Object.keys(body).sort()).toEqual([
    "end_time",
    "start_time",
    "symbol",
  ]);
  expect(Date.parse(body.end_time) - Date.parse(body.start_time)).toBe(
    3600000,
  );
  expect(body.end_time).toBe("2026-01-02T00:00:00.000Z");
  expect(Date.parse(body.end_time) % 60000).toBe(0);
});
it("loads backend stages and saves only supported case fields", async () => {
  mock.onGet("/analysis").reply(200, [task]);
  mock.onGet("/analysis/a1").reply(200, task);
  mock.onPost("/cases").reply(201, { id: "c1" });
  mount(<FeatureAnalysis />, "/feature-analysis?id=a1");
  expect(await screen.findByText("突破形态")).toBeTruthy();
  fireEvent.click(screen.getByRole("button", { name: "保存到特征库" }));
  await screen.findByRole("button", { name: "已保存" });
  expect(JSON.parse(mock.history.post[0].data)).toEqual({
    task_id: "a1",
    title: "BTC-USDT-SWAP 特征案例",
    outcome: null,
  });
  expect(screen.getByText(/评分和标签待后端支持/)).toBeTruthy();
  expect(candleMock.history.get[0].params).toMatchObject({start_time:task.start_time,end_time:task.end_time,interval:'5m'});
});
it("shows save failures and permits retry", async () => {
  mock.onGet("/analysis").reply(200, [task]);
  mock.onGet("/analysis/a1").reply(200, task);
  mock.onPost("/cases").reply(500);
  mount(<FeatureAnalysis />, "/feature-analysis?id=a1");
  fireEvent.click(await screen.findByRole("button", { name: "保存到特征库" }));
  await screen.findByText("Request failed with status code 500");
  expect(
    screen
      .getByRole("button", { name: "保存到特征库" })
      .hasAttribute("disabled"),
  ).toBe(false);
});
it("filters opportunities and loads detail and similar cases", async () => {
  const opportunity = {
    symbol: "BTC-USDT-SWAP",
    stage: "markup",
    confidence: 0.9,
    historical_success_rate: null,
    labeled_cases: 0,
    similarity: 0.9,
    observed_at: new Date(Math.floor(Date.now() / 60000) * 60000).toISOString(),
    expires_at: new Date(Date.now() + 600000).toISOString(),
    matches: [],
  };
  mock.onGet("/opportunities").reply(200, [opportunity]);
  mock.onGet("/opportunities/BTC-USDT-SWAP").reply(200, opportunity);
  mock.onGet("/cases/search").reply(200, []);
  mock
    .onGet("/features/BTC-USDT-SWAP")
    .reply(200, [
      { symbol: "BTC-USDT-SWAP", time: opportunity.observed_at, oi: 3 },
    ]);
  mount(<Opportunities />);
  await waitFor(()=>expect(mock.history.get.filter(item=>item.url==='/opportunities/BTC-USDT-SWAP')).toHaveLength(1));
  fireEvent.mouseDown(screen.getByRole("combobox", { name: "最低置信度" }));
  fireEvent.click(await screen.findByText("80%"));
  await waitFor(() =>
    expect(
      mock.history.get.some((item) => item.params?.min_confidence === 0),
    ).toBe(true),
  );
  fireEvent.click(await screen.findByRole("row", { name: /BTC.*未标注/ }));
  await screen.findByText("相似历史案例");
  await waitFor(() =>
    expect(
      mock.history.get.some(
        (item) =>
          item.url === "/cases/search" &&
          item.params.symbol === "BTC-USDT-SWAP" &&
          item.params.end_time === opportunity.observed_at &&
          !item.params.opportunity_id,
      ),
    ).toBe(true),
  );
  const position=await screen.findByRole('region',{name:'持仓'});
  expect(within(position).getByText('持仓量（张）')).toBeTruthy();
  expect(within(position).getByText('3.0')).toBeTruthy();
  expect((await screen.findAllByText("未标注")).length).toBeGreaterThan(0);
  const listRequest = mock.history.get.find(
    (item) => item.url === "/opportunities",
  );
  expect(Object.keys(listRequest!.params).sort()).toEqual([
    "limit",
    "min_confidence",
  ]);
  expect(mock.history.get.filter(item=>item.url==='/opportunities/BTC-USDT-SWAP')).toHaveLength(1);
});
it("computes the selected candle window and rejects incomplete history", () => {
  const rows = [0, 1, 2, 3].map((i) => ({
    time: `2026-01-01T0${i}:00:00Z`,
    symbol: "BTC-USDT-SWAP",
    exchange: "OKX",
    interval: "1h",
    open: 100,
    high: 120,
    low: 90,
    close: 110,
    volume: 100,
  }));
  expect(windowChange(rows, 4)).toBeCloseTo(10);
  expect(windowChange(rows.slice(1), 4)).toBeNull();
});

it("aligns analysis bounds to minutes and adapts backend stages without fabricated prices", () => {
  const bounds = analysisWindow(
    "BTC-USDT-SWAP",
    "4h",
    Date.parse("2026-11-01T12:34:56Z"),
  );
  expect(bounds).toEqual({
    symbol: "BTC-USDT-SWAP",
    start_time: "2026-11-01T08:34:00.000Z",
    end_time: "2026-11-01T12:34:00.000Z",
  });
  const view = analysisView({ ...task, status: "completed" as const });
  expect(view.result?.phases[0]).toMatchObject({
    stage: "拉升",
    description: "OI 上升",
  });
  expect(view.result?.turning_points[0]).toMatchObject({
    kind: "breakout",
    description: "价格突破",
  });
  expect(view.result?.turning_points[0]).not.toHaveProperty("price");
});

it('keeps mobile opportunity key columns visible and exposes secondary fields on expansion',async()=>{
 viewportWidth=390;
 const opportunity={symbol:'BTC-USDT-SWAP',stage:'markup',confidence:.9,historical_success_rate:null,labeled_cases:0,similarity:.8,observed_at:new Date().toISOString(),expires_at:new Date(Date.now()+600000).toISOString(),matches:[]};
 mock.onGet('/opportunities').reply(200,[opportunity]);
 mock.onGet('/opportunities/BTC-USDT-SWAP').reply(200,opportunity);
 mock.onGet('/cases/search').reply(200,[]);
 mock.onGet('/features/BTC-USDT-SWAP').reply(200,[]);
 mount(<Opportunities/>);
 await screen.findByText('相似历史案例');
 const table=screen.getByRole('table');
 for(const name of ['合约','阶段','置信度','剩余时间']) expect(within(table).getByRole('columnheader',{name:new RegExp(name)})).toBeTruthy();
 expect(within(table).queryByRole('columnheader',{name:'历史成功率'})).toBeNull();
 expect(within(table).queryByRole('columnheader',{name:'相似度'})).toBeNull();
 expect(within(table).queryByRole('columnheader',{name:'已标注样本'})).toBeNull();
 fireEvent.click(within(table).getByRole('button',{name:/Expand|展开/}));
 expect(within(table).getByText(/历史成功率：未标注/)).toBeTruthy();
});

it.each([
 [503,'Embeddings service is not configured',true,''],
 [503,'Dependency unavailable',false,'依赖服务暂不可用，请稍后重试'],
 [500,'Embeddings service is not configured',false,'向量服务未配置，请先在 AI 设置中配置支持向量的服务'],
] as const)('handles similar-case service status %s (%s) without hiding other data',async(status,message,configurationRequired,translatedMessage)=>{
 const opportunity={symbol:'BTC-USDT-SWAP',stage:'markup',confidence:.9,historical_success_rate:null,labeled_cases:0,similarity:.8,observed_at:new Date().toISOString(),expires_at:new Date(Date.now()+600000).toISOString(),matches:[]};
 mock.onGet('/opportunities').reply(200,[opportunity]);
 mock.onGet('/opportunities/BTC-USDT-SWAP').reply(200,opportunity);
 mock.onGet('/cases/search').reply(status,{error:{code:status,message}});
 mock.onGet('/features/BTC-USDT-SWAP').reply(200,[{symbol:opportunity.symbol,time:opportunity.observed_at,oi:3}]);
 candleMock.resetHandlers();
 candleMock.onGet(/\/candles\//).reply(200,{items:[{symbol:opportunity.symbol,time:opportunity.observed_at,exchange:'OKX',interval:'1m',open:1,high:3,low:1,close:2,volume:10}],total:1});
 mount(<Opportunities/>);
 if(configurationRequired){
   expect(await screen.findByText(/相似案例需要配置支持向量的 AI 服务/)).toBeTruthy();
   expect(screen.getByRole('link',{name:'前往 AI 设置'}).getAttribute('href')).toBe('/settings');
   expect(screen.queryByRole('button',{name:/重\s*试/})).toBeNull();
   expect(screen.queryByText(/没有相似历史案例/)).toBeNull();
   expect(screen.queryByText(message)).toBeNull();
 }else{
   expect(await screen.findByText(translatedMessage)).toBeTruthy();
   fireEvent.click(screen.getByRole('button',{name:/重\s*试/}));
   await waitFor(()=>expect(mock.history.get.filter(item=>item.url==='/cases/search')).toHaveLength(2));
 }
 expect(await screen.findByRole('region',{name:'持仓'})).toBeTruthy();
 expect(await screen.findByText('K 线')).toBeTruthy();
});

it('translates the unconfigured AI response when submitting a ranking analysis',async()=>{
 mock.onGet('/analysis').reply(200,[]);
 mock.onPost('/analysis/create').reply(503,{error:{code:503,message:'AI service is not configured'}});
 mount(<Rankings/>);
 const row=(await screen.findByRole('region',{name:'涨幅榜'})).querySelector('li')! as HTMLElement;
 fireEvent.click(within(row).getByRole('button',{name:'分析'}));
 expect(await screen.findByText('AI 服务未配置，请先在 AI 设置中配置')).toBeTruthy();
 expect(screen.queryByText('AI service is not configured')).toBeNull();
 expect(mock.history.post).toHaveLength(1);
});

it.each([
 ['Analysis failed; retry the request','分析失败'],
 ['Analysis interrupted by service shutdown','分析因服务关闭而中断'],
 ['Model provider unavailable (code: overloaded)','Model provider unavailable (code: overloaded)'],
])('renders failed task reason %s through the translation boundary',async(source,expected)=>{
 const failed={...task,status:'failed',result:null,error:source};
 mock.onGet('/analysis').reply(200,[failed]);
 mock.onGet('/analysis/a1').reply(200,failed);
 mount(<FeatureAnalysis/>,'/feature-analysis?id=a1');
 await waitFor(()=>expect(screen.getByRole('alert').textContent).toContain(`${expected}；请到榜单重新提交分析。`));
 if(source!==expected) {
  expect(screen.getByRole('alert').textContent).not.toContain(source);
  expect(screen.getByRole('alert').textContent).not.toContain('请重试');
 }
});


it.each([['15m',15*60000],['1h',3600000],['4h',4*3600000],['6h',6*3600000],['24h',24*3600000]] as const)('uses the explicit analysis duration for %s',(window,duration)=>{
 const bounds=analysisWindow('BTC-USDT-SWAP',window,Date.parse('2026-11-16T10:42:59Z'));
 expect(Date.parse(bounds.end_time)-Date.parse(bounds.start_time)).toBe(duration);
 expect(bounds.end_time).toBe('2026-11-16T10:42:00.000Z');
});
