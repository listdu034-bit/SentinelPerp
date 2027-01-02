// @vitest-environment jsdom
import { afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import MockAdapter from "axios-mock-adapter";
import App from "./App";
import qualityFixture from "../e2e/fixtures/quality-overview.json";
import pipelineFixture from "../e2e/fixtures/pipeline.json";
import { http } from "./api";
import { authHttp } from "./auth";
import { m2Http } from "./m2";
import { getToken, setToken } from "./session";
vi.mock("./market", () => ({
  useMarket: () => ({
    connected: true,
    reconnecting: false,
    data: {
      time: "2026-01-01T00:00:00Z",
      gainers: [{ symbol: "BTC-USDT-SWAP", change_percent: 5 }],
      losers: [],
    },
  }),
}));
let viewportWidth = 1440;
beforeAll(() => {
  Object.defineProperty(window, "matchMedia", {
    writable: true,
    value: vi.fn().mockImplementation((query: string) => ({
      matches: query.includes('min-width') ? viewportWidth >= Number(query.match(/min-width:\s*(\d+)/)?.[1]) : query.includes('max-width') ? viewportWidth <= Number(query.match(/max-width:\s*(\d+)/)?.[1]) : false,
      addListener: vi.fn(),
      removeListener: vi.fn(),
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
    })),
  });
  global.ResizeObserver = class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
  const original = window.getComputedStyle;
  window.getComputedStyle = (element) => original(element);
});
let authMock: MockAdapter;
let featureMock: MockAdapter;
let modesMock:MockAdapter;
beforeEach(() => {
  modesMock=new MockAdapter(http);
  modesMock.onGet('/collection/modes').reply(200,{time:new Date().toISOString(),reference_symbols:[],history:[]});
  modesMock.onGet('/status').reply(200,{time:'2026-01-01T00:00:00Z',collection:{},redis:{},database:{},quality_score:100});
  modesMock.onGet('/status/pipeline').reply(200,pipelineFixture);
  modesMock.onGet('/quality/overview').reply(200,qualityFixture);
  viewportWidth = 1440;
  setToken("test-token");
  authMock = new MockAdapter(authHttp);
  featureMock = new MockAdapter(m2Http);
  featureMock.onGet("/features/BTC-USDT-SWAP").reply(200, []);
  authMock.onGet("/users/me").reply(200, {
    username: "operator",
    expires_at: Math.floor(Date.now() / 1000) + 3600,
  });
  authMock.onGet("/api/desk").reply(200, {
    generated_at: "2026-12-15T14:35:12Z",
    market_minute_at: "2026-12-15T14:34:00Z",
    slow_cached_at: "2026-12-15T14:34:50Z",
    default_symbol: null,
    header: {
      contracts: 0, latest_final_minute: "2026-12-15T14:32:00Z",
      bot_enabled: false, bot_paused: true,
    },
    stars: [], heat: [], heat_mode: "top_liq", heat_end: "2026-12-15T14:32:00Z",
  });
  authMock.onGet("/api/desk/balance").reply(200, {
    exchange: "all",
    range: "24h",
    status: "未连接交易所",
    configured: false,
    latest: null,
    lo: null,
    hi: null,
    change_usdt: null,
    change_pct: null,
    points: [],
    exchanges: [
      { id: "okx", name: "OKX", configured: false, equity: null, available: null, upl: null, time: null, status: "unconfigured", error: null },
      { id: "binance", name: "币安", configured: false, equity: null, available: null, upl: null, time: null, status: "unconfigured", error: null },
    ],
  });
  authMock.onGet("/api/desk/ai-status").reply(200, {
    as_of: "2026-12-15T14:35:12Z",
    providers: [],
  });
  authMock.onGet("/api/desk/picks").reply(200, {
    as_of: "2026-12-15T14:35:12Z",
    rule_version: 8,
    status: "never_ran",
    stale: false,
    scan_age_seconds: null,
    scan_age_minutes: null,
    latest_scan: null,
    open_trades: [],
    recent_closed: [],
    near_misses: [],
    scorecard: {
      rule_version: 8,
      trades: 0,
      unresolved_funding_count: 0,
      wins: 0,
      losses: 0,
      win_rate_pct: null,
      mean_net_pct: null,
      mean_without_best3_pct: null,
      median_loss_pct: null,
      worst_pct: null,
      excess_over_market_pct: null,
      checkpoint_failed: false,
      verdict_label: "样本积累中",
      checkpoints: [
        { target: 25, status: "pending", label: "0/25", sample_count: 0, reasons: [] },
        { target: 50, status: "pending", label: "0/50", sample_count: 0, reasons: [] },
        { target: 100, status: "pending", label: "0/100", sample_count: 0, reasons: [] },
      ],
      okx_only: {
        trades: 0,
        win_rate_pct: null,
        mean_net_pct: null,
        mean_without_best3_pct: null,
        worst_pct: null,
      },
    },
  });
  authMock.onGet("/api/exchanges/okx/bot/live-auto").reply(200, {
    armed: false, allow_long: false, allow_short: false,
    order_source: "jev", auto_leverage: 1, pct: 0.05, max_positions: 5,
    daily_loss_pct: 0.03, consecutive_errors: 0, disarm_reason: null,
    armed_at: null, disarmed_at: null, last_run: null,
    key_configured: false, jev_key_configured: false,
    open_count: 0, today_realized: 0, unrealized_pnl: 0,
    positions: [], closed_trades: [],
  });
});
afterEach(() => {
  cleanup();
  authMock.restore();
  featureMock.restore();
  modesMock.restore();
  setToken(null);
});
function renderRoute(path: string) {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[path]}>
        <App />
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return client;
}
it("redirects anonymous protected routes to login without requesting session", async () => {
  setToken(null);
  const client = renderRoute("/quality?window=24h");
  expect(await screen.findByText("永续合约市场分析工作台")).toBeTruthy();
  expect(authMock.history.get).toHaveLength(0);
  client.clear();
});
it("restores a session and clears the token after logout", async () => {
  authMock.onPost("/auth/jwt/logout").reply(204);
  const mock = new MockAdapter(http);
  mock.onGet('/collection/modes').reply(200,{time:new Date().toISOString(),reference_symbols:[],history:[]});
  mock.onGet("/quality/overview").reply(200, qualityFixture);
  mock.onGet("/status/pipeline").reply(200, pipelineFixture);
  mock.onGet("/status").reply(200, {
    collection: {}, redis: {}, database: {}, quality_score: 100,
  });
  const client = renderRoute("/status");
  expect(await screen.findByText("operator")).toBeTruthy();
  fireEvent.click(screen.getByRole("button", { name: "账户 operator" }));
  fireEvent.click(await screen.findByRole("button", { name: "退出登录" }));
  expect(await screen.findByText("永续合约市场分析工作台")).toBeTruthy();
  expect(getToken()).toBeNull();
  client.clear();
  mock.restore();
});
it.each([
  [
    "/markets/BTC-USDT-SWAP",
    "BTC-USDT-SWAP",
    "/candles/BTC-USDT-SWAP",
    { items: [], total: 0 },
  ],
])(
  "renders route %s with API contract fixtures",
  async (path, heading, endpoint, response) => {
    const mock = new MockAdapter(http);
  mock.onGet('/collection/modes').reply(200,{time:new Date().toISOString(),reference_symbols:[],history:[]});
    mock.onGet("/quality/overview").reply(200, qualityFixture);
    mock.onGet("/status/pipeline").reply(200, pipelineFixture);
    mock.onGet(endpoint).reply(200, response);
    mock.onGet("/quality/logs").reply(200, { items: [], total: 0 });
    const client = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    try {
      render(
        <QueryClientProvider client={client}>
          <MemoryRouter
            initialEntries={[path]}
            future={{ v7_startTransition: true, v7_relativeSplatPath: true }}
          >
            <App />
          </MemoryRouter>
        </QueryClientProvider>,
      );
      expect(
        await screen.findByRole(
          "heading",
          { name: heading },
          { timeout: 15000 },
        ),
      ).toBeTruthy();
      // The shell title renders before the lazy page; wait for its content.
      await act(async () => { await vi.dynamicImportSettled(); });
    } finally {
      cleanup();
      client.clear();
      mock.restore();
    }
  },
  30000,
);

it.each(["/login", "/quality?window=24h"])("completes fresh login from %s and opens a protected page", async (path) => {
  setToken(null);
  authMock.onPost("/auth/jwt/login").reply(200, { access_token: "new-token" });
  authMock.onGet("/users/me").reply((config) => [
    config.headers?.Authorization === "Bearer new-token" ? 200 : 401,
    { username: "admin", expires_at: Math.floor(Date.now() / 1000) + 3600 },
  ]);
  const mock = new MockAdapter(http);
  mock.onGet('/collection/modes').reply(200,{time:new Date().toISOString(),reference_symbols:[],history:[]});
  mock.onGet("/quality/overview").reply(200, qualityFixture);
  mock.onGet("/status/pipeline").reply(200, pipelineFixture);
  mock.onGet("/status").reply(200, { collection: {}, redis: {}, database: {}, quality_score: 100 });
  mock.onGet("/quality/summary").reply(200, { by_symbol: {}, by_issue_type: {} });
  mock.onGet("/quality/logs").reply(200, { items: [], total: 0 });
  const client = renderRoute(path);
  try {
    fireEvent.change(await screen.findByLabelText("用户名"), { target: { value: "admin" } });
    fireEvent.change(screen.getByLabelText("密码"), { target: { value: "test-password" } });
    fireEvent.click(screen.getByRole("button", { name: "登录" }));
    expect(await screen.findByText("admin")).toBeTruthy();
    expect(getToken()).toBe("new-token");
    expect(await screen.findByRole("heading", { name: "交易台" })).toBeTruthy();
    expect(mock.history.get[0]?.headers?.Authorization).toBe("Bearer new-token");
  } finally {
    client.clear();
    mock.restore();
  }
}, 20000);

it.each([
  [200, "<html>SPA fallback</html>", "无法验证登录会话"],
  [503, {}, "503"],
])("shows profile failures after a successful login (%s)", async (status, profile, message) => {
  setToken(null);
  authMock.onPost("/auth/jwt/login").reply(200, { access_token: "new-token" });
  authMock.onGet("/users/me").reply(status, profile);
  const client = renderRoute("/login");
  fireEvent.change(await screen.findByLabelText("用户名"), { target: { value: "admin" } });
  fireEvent.change(screen.getByLabelText("密码"), { target: { value: "test-password" } });
  fireEvent.click(screen.getByRole("button", { name: "登录" }));
  expect(await screen.findByRole("alert")).toBeTruthy();
  expect(screen.getByRole("alert").textContent).toContain(message);
  expect(getToken()).toBeNull();
  expect(screen.getByLabelText("用户名")).toBeTruthy();
  client.clear();
}, 20000);

it("rejects an HTML login response instead of silently staying on login", async () => {
  setToken(null);
  authMock.onPost("/auth/jwt/login").reply(200, "<html>SPA fallback</html>");
  const client = renderRoute("/login");
  fireEvent.change(await screen.findByLabelText("用户名"), { target: { value: "admin" } });
  fireEvent.change(screen.getByLabelText("密码"), { target: { value: "test-password" } });
  fireEvent.click(screen.getByRole("button", { name: "登录" }));
  expect((await screen.findByRole("alert")).textContent).toContain("登录响应无效");
  expect(getToken()).toBeNull();
  expect(authMock.history.get).toHaveLength(0);
  client.clear();
}, 20000);

it("settings saves, verifies, clears secret and deletes configuration", async () => {
  const endpoint = "/api/settings/ai-config";
  authMock.onGet(`${endpoint}/status`).reply(200, {
    configured: false, masked_api_key: null, ai_enabled: false,
  });
  authMock.onPost(endpoint).reply(200, {
    configured: true, masked_api_key: "sk-***aaa", ai_enabled: true,
    provider: "openai", model: "gpt-4o-mini", base_url: "https://api.openai.com/v1",
  });
  authMock.onPost(`${endpoint}/test`).reply(200, { message: "连接验证成功" });
  authMock.onDelete(endpoint).reply(204);
  const client = renderRoute("/settings");
  const input = await screen.findByLabelText("API Key", {}, { timeout: 30000 });
  await screen.findByText("未配置");
  fireEvent.change(input, { target: { value: "invalid" } });
  fireEvent.click(screen.getByRole("button", { name: /保存配置/ }));
  await screen.findByText("Key 至少 8 位，不能包含空白字符", {}, { timeout: 10000 });
  expect(authMock.history.post).toHaveLength(0);
  const key = "sk-" + "a".repeat(40);
  fireEvent.change(input, { target: { value: key } });
  fireEvent.click(screen.getByRole("button", { name: "测试连接" }));
  await screen.findByText("连接验证成功", {}, { timeout: 10000 });
  expect(JSON.parse(authMock.history.post[0].data).api_key).toBe(key);
  fireEvent.click(screen.getByRole("button", { name: /保存配置/ }));
  await screen.findByText("配置已加密保存，后续 AI 请求将使用此配置。", {}, { timeout: 10000 });
  expect((screen.getByLabelText("API Key") as HTMLInputElement).value).toBe("");
  expect(authMock.history.post.map((entry) => entry.url)).toEqual([`${endpoint}/test`, endpoint]);
  expect(JSON.parse(authMock.history.post[1].data)).toEqual({
    provider: "openai", api_key: key, base_url: "https://api.openai.com/v1", model: "gpt-4o-mini",
  });
  await screen.findByText("sk-***aaa");
  fireEvent.click(screen.getByRole("button", { name: "删除配置" }));
  expect(authMock.history.delete).toHaveLength(0);
  fireEvent.click(await screen.findByRole('button', {name:'确认删除'}));
  await screen.findByText("配置已删除，AI 分析已停用。");
  expect(authMock.history.delete).toHaveLength(1);
  client.clear();
}, 60000);

it('places mobile navigation and account in a drawer and closes it after navigation', async () => {
  viewportWidth = 390;
  authMock.onGet('/api/settings/ai-config/status').reply(200, { configured: false, ai_enabled: false });
  authMock.onGet('/api/exchanges').reply(200, []);
  const mock = new MockAdapter(http);
  mock.onGet('/collection/modes').reply(200,{time:new Date().toISOString(),reference_symbols:[],history:[]});
  mock.onGet("/quality/overview").reply(200, qualityFixture);
  mock.onGet("/status/pipeline").reply(200, pipelineFixture);
  mock.onGet('/quality/summary').reply(200, {by_symbol:{},by_issue_type:{}});
  mock.onGet('/quality/logs').reply(200, {items:[],total:0});
  const client = renderRoute('/status');
  try {
    const menu = await screen.findByRole('button', {name:'打开导航'});
    const header = screen.getByRole('banner');
    expect(within(header).queryByText('operator')).toBeNull();
    expect(within(header).queryByRole('button', {name:'退出登录'})).toBeNull();
    fireEvent.click(menu);
    const drawer = await screen.findByRole('dialog');
    expect(within(drawer).getByText('operator')).toBeTruthy();
    expect(within(drawer).getByRole('button', {name:'退出登录'})).toBeTruthy();
    fireEvent.click(within(drawer).getByRole('link', {name:'设置'}));
    expect(await screen.findByRole('heading', {name:'设置',level:1})).toBeTruthy();
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
  } finally { client.clear(); mock.restore(); }
}, 30000);


it.each([
  '/account',
  '/rankings',
  '/screener',
  '/opportunities',
  '/opportunity-model',
  '/status',
  '/quality',
  '/movers',
  '/picks',
  '/picks/history',
])(
  'redirects removed route %s to /desk with kept primary nav',
  async (oldPath) => {
    const client = renderRoute(oldPath);
    try {
      expect(await screen.findByRole('heading', { name: '交易台', level: 1 }, { timeout: 15000 })).toBeTruthy();
      const nav = screen.getByRole('navigation', { name: '主导航' });
      const links = within(nav).getAllByRole('link');
      expect(links.map(link => link.getAttribute('href'))).toEqual([
        '/desk', '/library', '/settings',
      ]);
      expect(within(nav).queryByRole('link', { name: '账户' })).toBeNull();
      expect(within(nav).queryByRole('link', { name: '选币记录' })).toBeNull();
      expect(within(nav).queryByRole('button', { name: '系统' })).toBeNull();
    } finally { client.clear(); }
  },
  30000,
);

it('renders /library as 特征库 instead of redirecting to /desk', async () => {
  featureMock.onGet('/library/cycles/stats').reply(200, {
    total: 0,
    median_rise_pct: null,
    median_fall_pct: null,
    median_hours_up: null,
    median_hours_down: null,
    round_trip_pct: null,
    by_rise: [
      { bucket: '<50', count: 0, median_fall_pct: null, median_hours_down: null },
      { bucket: '50–100', count: 0, median_fall_pct: null, median_hours_down: null },
      { bucket: '>=100', count: 0, median_fall_pct: null, median_hours_down: null },
    ],
    by_type: [
      { type: 'squeeze', count: 0, median_rise_pct: null, median_fall_pct: null, median_hours_down: null, round_trip_pct: null },
    ],
    open: { total: 0, topped_over_72h: 0 },
    stale: 0,
    as_of: '2026-12-21T12:42:00Z',
  });
  featureMock.onGet('/library/cycles').reply(200, { cycles: [], total: 0 });
  const client = renderRoute('/library');
  try {
    expect(await screen.findByRole('heading', { name: '特征库', level: 1 }, { timeout: 15000 })).toBeTruthy();
    expect(await screen.findByRole('heading', { name: '全部已完成周期' })).toBeTruthy();
    const nav = screen.getByRole('navigation', { name: '主导航' });
    expect(within(nav).getAllByRole('link').map(link => link.getAttribute('href'))).toEqual([
      '/desk', '/library', '/settings',
    ]);
    expect(within(nav).queryByRole('link', { name: '选币记录' })).toBeNull();
  } finally { client.clear(); }
}, 30000);

it('keeps the authenticated session and reports failed logout from the account popover', async () => {
  authMock.onPost('/auth/jwt/logout').reply(503);
  const client = renderRoute('/status');
  fireEvent.click(await screen.findByRole('button', {name:'账户 operator'}));
  fireEvent.click(await screen.findByRole('button', {name:'退出登录'}));
  expect((await screen.findByRole('alert')).textContent).toContain('503');
  expect(getToken()).toBe('test-token');
  expect(screen.getByRole('button', {name:'账户 operator'})).toBeTruthy();
  client.clear();
}, 30000);
