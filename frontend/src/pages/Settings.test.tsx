// @vitest-environment jsdom
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { configure } from "@testing-library/react";
import { ConfigProvider } from "antd";
import MockAdapter from "axios-mock-adapter";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import Settings from "./Settings";
import { authHttp } from "../auth";
import { exchangeList, savedKey } from "../../tests/exchanges";
vi.mock("@ant-design/icons", () => ({ ApiOutlined: () => null, ReloadOutlined: () => null, SaveOutlined: () => null, CheckCircleOutlined:()=>null,ClockCircleOutlined:()=>null,ExclamationCircleFilled:()=>null,WarningOutlined:()=>null }));
vi.setConfig({ testTimeout: 120000 });
configure({ asyncUtilTimeout: 15000, defaultHidden: true });
beforeAll(() => {
    window.matchMedia = vi.fn().mockImplementation(() => ({ matches: false, addListener() { }, removeListener() { }, addEventListener() { }, removeEventListener() { } }));
    global.ResizeObserver = class {
        observe() { }
        unobserve() { }
        disconnect() { }
    };
    const original = window.getComputedStyle;
    window.getComputedStyle = element => original(element);
});
let mock: MockAdapter;
let queryClient: QueryClient;
afterEach(() => { cleanup(); queryClient.clear(); mock.restore(); });
async function start(status: Record<string,unknown> = { configured: false, ai_enabled: false }, exchanges = exchangeList(savedKey)) {
    mock = new MockAdapter(authHttp);
    queryClient = new QueryClient();
    mock.onGet("/api/settings/ai-config/status").reply(200, status);
    mock.onGet("/api/settings/jev-config/status").reply(200, {
        configured: false, masked_api_key: null, base_url: null, model: null,
    });
    mock.onGet("/api/exchanges").reply(200, exchanges);
    mock.onGet("/api/exchanges/okx/bot").reply(200, {
        enabled: false, pct: 0.1, max_positions: 5, daily_loss_pct: 0.03,
        stopped_reason: null, last_run: null, open_count: 0, today_pnl: 0, non_bot_positions: [],
    });
    mock.onGet("/api/exchanges/okx/bot/jev").reply(200, {
        enabled: false, label: "模拟自动下单（未验证）", env: "demo",
        pct: 0.1, max_positions: 2, daily_loss_pct: 0.03, stopped_reason: null,
        last_run: null, open_count: 0, today_pnl: 0,
        key_configured: false, demo_key_configured: true,
        empty_reason: "no_jev_key", last_decision_status: null, last_decision_at: null,
        positions: [], closed_trades: [],
        scoreboard: {
            n: 0, tp10: 0, hit_rate: null, avg_ret_24h: null,
            gate_hit_rate: 0.38, gate_min_n: 30, gate_passed: false,
            random_n: 0, random_hit_rate: null, random_avg_ret_24h: null,
            rule_top2_n: 0, rule_top2_hit_rate: null, rule_top2_avg_ret_24h: null,
        },
    });
    render(<QueryClientProvider client={queryClient}><ConfigProvider theme={{ token: { motion: false } }}><Settings /></ConfigProvider></QueryClientProvider>);
    await waitFor(() => expect((screen.getByRole("button", { name: /保存配置/ }) as HTMLButtonElement).disabled).toBe(false));
}
it("switches protocols, restores defaults, saves and tests a custom model", async () => {
    await start();
    await waitFor(() => expect(mock.history.get.filter(request => request.url === '/api/settings/ai-config/status')).toHaveLength(1));
    fireEvent.click(screen.getByLabelText("Claude 协议"));
    expect((screen.getByRole("textbox", { name: "Base URL" }) as HTMLInputElement).value).toBe("https://api.anthropic.com");
    fireEvent.change(screen.getByRole("textbox", { name: "Base URL" }), { target: { value: "https://proxy.example" } });
    fireEvent.click(screen.getByText("恢复默认"));
    expect((screen.getByRole("textbox", { name: "Base URL" }) as HTMLInputElement).value).toBe("https://api.anthropic.com");
    fireEvent.change(screen.getByPlaceholderText(/输入(?:提供商 API Key| API Key 以修改或测试配置)/), { target: { value: "sk-ant-test-secret" } });
    fireEvent.click(screen.getByLabelText("手动输入"));
    fireEvent.change(screen.getByRole("textbox", { name: "模型名称" }), { target: { value: "my-claude" } });
    mock.onPost("/api/settings/ai-config").reply(config => {
        const body = JSON.parse(config.data);
        expect(body.provider).toBe("claude");
        expect(body.model).toBe("my-claude");
        return [200, { ...body, api_key: undefined, configured: true, ai_enabled: true, masked_api_key: "••••cret" }];
    });
    fireEvent.click(screen.getByRole("button", { name: /保存配置/ }));
    expect(await screen.findByText(/配置已加密保存/)).toBeTruthy();
    expect((screen.getByPlaceholderText(/输入(?:提供商 API Key| API Key 以修改或测试配置)/) as HTMLInputElement).value).toBe("");
    fireEvent.change(screen.getByPlaceholderText(/输入(?:提供商 API Key| API Key 以修改或测试配置)/), { target: { value: "sk-ant-test-secret" } });
    mock.onPost("/api/settings/ai-config/test").reply(200, { message: "模拟连接成功" });
    fireEvent.click(screen.getByRole("button", { name: "测试连接" }));
    expect(await screen.findByText("模拟连接成功")).toBeTruthy();
    mock.onDelete("/api/settings/ai-config").reply(204);
    fireEvent.click(screen.getByRole("button", { name: "删除配置" }));
    expect(mock.history.delete).toHaveLength(0);
    fireEvent.click(await screen.findByRole('button',{name:/^取\s*消$/}));
    expect(mock.history.delete).toHaveLength(0);
    fireEvent.click(screen.getByRole('button',{name:'删除配置'}));
    fireEvent.click(await screen.findByRole('button',{name:'确认删除'}));
    expect(await screen.findByText("配置已删除，AI 分析已停用。")).toBeTruthy();
});
it("shows fallback model warning and keeps manual input available", async () => {
    await start();
    fireEvent.change(screen.getByPlaceholderText(/输入(?:提供商 API Key| API Key 以修改或测试配置)/), { target: { value: "sk-test-secret" } });
    mock.onPost("/api/settings/ai-config/models").reply(200, { models: ["fallback-model"], source: "fallback", warning: "模型服务暂不可用，已降级" });
    fireEvent.click(screen.getByRole("button", { name: /获取模型列表/ }));
    expect(await screen.findByText("模型服务暂不可用，已降级")).toBeTruthy();
    await waitFor(() => expect(screen.getByRole("combobox", { name: "模型名称" }).getAttribute("disabled")).toBeNull());
    fireEvent.mouseDown(screen.getByRole("combobox", { name: "模型名称" }));
    expect(await screen.findByRole("option", { name: "fallback-model" })).toBeTruthy();
});

it("offers DeepSeek defaults and models, saves its provider and explains embedding limits", async () => {
    await start();
    fireEvent.click(screen.getByRole("radio", { name: "DeepSeek" }));
    expect((screen.getByRole("textbox", { name: "Base URL" }) as HTMLInputElement).value).toBe("https://api.deepseek.com/v1");
    expect(screen.getByText("DeepSeek 平台生成的 sk-xxx")).toBeTruthy();
    fireEvent.mouseDown(screen.getByRole("combobox", { name: "模型名称" }));
    expect(await screen.findByRole("option", { name: "deepseek-v4-pro" })).toBeTruthy();
    expect(await screen.findByRole("option", { name: "deepseek-flash" })).toBeTruthy();
    fireEvent.keyDown(screen.getByRole("combobox", { name: "模型名称" }), { key: "Escape", keyCode: 27 });
    fireEvent.change(screen.getByPlaceholderText(/输入(?:提供商 API Key| API Key 以修改或测试配置)/), { target: { value: "test-only-not-a-real-key" } });
    mock.onPost("/api/settings/ai-config").reply(config => {
        const body = JSON.parse(config.data);
        expect(body).toEqual({ provider: "deepseek", api_key: "test-only-not-a-real-key", base_url: "https://api.deepseek.com/v1", model: "deepseek-v4-pro" });
        return [200, { ...body, api_key: undefined, configured: true, ai_enabled: true, embeddings_enabled: false, masked_api_key: "••••-key" }];
    });
    fireEvent.click(screen.getByRole("button", { name: /保存配置/ }));
    expect(await screen.findByText(/配置已加密保存/)).toBeTruthy();
    expect(await screen.findByText("DeepSeek 支持特征分析；它不提供 Embedding，机会扫描和相似案例暂不可用。")).toBeTruthy();
    expect(screen.getByText("当前提供商").closest("tr")!.textContent).toContain("DeepSeek");
    expect((screen.getByPlaceholderText(/输入(?:提供商 API Key| API Key 以修改或测试配置)/) as HTMLInputElement).value).toBe("");
});
it("restores saved DeepSeek settings with its common models and status label", async () => {
    await start({ configured: true, ai_enabled: true, provider: "deepseek", model: "deepseek-flash", base_url: "https://api.deepseek.com/v1", masked_api_key: "••••fake", embeddings_enabled: false });
    expect((screen.getByRole("radio", { name: "DeepSeek" }) as HTMLInputElement).checked).toBe(true);
    expect(screen.getByText("当前提供商").closest("tr")!.textContent).toContain("DeepSeek");
    expect(screen.getByText("DeepSeek 支持特征分析；它不提供 Embedding，机会扫描和相似案例暂不可用。")).toBeTruthy();
    fireEvent.mouseDown(screen.getByRole("combobox", { name: "模型名称" }));
    expect(await screen.findByRole("option", { name: "deepseek-v4-pro" })).toBeTruthy();
    expect(await screen.findByRole("option", { name: "deepseek-flash" })).toBeTruthy();
});

it('validates demo credentials, displays the API error and shows only the masked key after saving', async () => {
    await start(undefined, exchangeList());
    const exchange = within(screen.getByRole('region', { name: '交易所' }));
    const okx = within(await exchange.findByRole('region', { name: 'OKX' }));
    const demo = within(okx.getByRole('region', { name: '模拟盘' }));
    const live = within(okx.getByRole('region', { name: '实盘' }));
    expect(live.getByText('实盘手动交易需要在账户页开启并逐笔确认')).toBeTruthy();
    for (const [label, value] of [['API Key', 'fixture-demo'], ['Secret Key', 'fixture-secret'], ['Passphrase', 'fixture-passphrase']]) {
        const input = await demo.findByLabelText(label);
        expect(input.getAttribute('type')).toBe('password');
        expect(input.getAttribute('autocomplete')).toBe('off');
        fireEvent.change(input, { target: { value } });
    }
    mock.onPut('/api/exchanges/okx/keys/demo').replyOnce(400, { error: { message: 'OKX 拒绝了这个密钥：密钥无效' } });
    mock.onPut('/api/exchanges/okx/keys/demo').reply(config => {
        expect(JSON.parse(config.data)).toEqual({ api_key: 'fixture-demo', secret_key: 'fixture-secret', passphrase: 'fixture-passphrase' });
        return [200, savedKey];
    });
    fireEvent.click(demo.getByRole('button', { name: '验证并保存' }));
    expect((await demo.findByRole('alert')).textContent).toContain('OKX 拒绝了这个密钥：密钥无效');
    fireEvent.click(demo.getByRole('button', { name: '验证并保存' }));
    expect(await demo.findByText('••••demo')).toBeTruthy();
    expect(demo.getByText('读取')).toBeTruthy();
    expect(demo.getByText('交易')).toBeTruthy();
    expect(demo.getByText(/未绑定 IP/)).toBeTruthy();
    expect(demo.queryByLabelText('Passphrase')).toBeNull();
});

it('requires confirmation before deleting the saved demo key', async () => {
    await start(undefined, exchangeList({ ...savedKey, ip_bound: true }));
    expect(await screen.findByText('已绑定')).toBeTruthy();
    mock.onDelete('/api/exchanges/okx/keys/demo').reply(204);
    fireEvent.click(screen.getByRole('button', { name: '删除' }));
    expect(mock.history.delete).toHaveLength(0);
    fireEvent.click(await screen.findByRole('button', { name: '确认删除' }));
    const demo = within(screen.getByRole('region', { name: '模拟盘' }));
    expect(await demo.findByRole('button', { name: '验证并保存' })).toBeTruthy();
    expect(mock.history.delete).toHaveLength(1);
});

it('confirms enabling demo orders and stops new orders immediately', async () => {
    await start();
    const endpoint = '/api/exchanges/okx/bot';
    let data = {
        enabled: false, pct: 0.1, max_positions: 5, daily_loss_pct: 0.03,
        stopped_reason: null as string | null, last_run: null, open_count: 1, today_pnl: -12, non_bot_positions: [],
    };
    mock.onGet(endpoint).reply(() => [200, data]);
    mock.onPut(endpoint).reply(config => {
        expect(config.params).toEqual({ env: 'demo' });
        expect(JSON.parse(config.data)).toEqual({ enabled: true, pct: 0.1, max_positions: 5, daily_loss_pct: 0.03 });
        data = { ...data, enabled: true };
        return [200, data];
    });
    mock.onPost(`${endpoint}/stop`).reply(() => {
        data = { ...data, enabled: false, stopped_reason: 'manual' };
        return [200, data];
    });
    fireEvent.click(await screen.findByRole('switch', { name: '自动交易' }));
    expect(await screen.findByText('将按已启用的共识条件在模拟盘自动下单')).toBeTruthy();
    expect(mock.history.put).toHaveLength(0);
    fireEvent.click(screen.getByRole('button', { name: '确认开启' }));
    await waitFor(() => expect(screen.getByRole('switch', { name: '自动交易' }).getAttribute('aria-checked')).toBe('true'));
    fireEvent.click(screen.getByRole('button', { name: '全部停止' }));
    expect(await screen.findByText('手动停止')).toBeTruthy();
    expect(screen.getByText('当前持仓 1/5')).toBeTruthy();
});

it('shows unsupported cards without credential forms', async () => {
    await start();
    const exchanges = within(screen.getByRole('region', { name: '交易所' }));
    for (const name of ['Binance', 'Bybit', 'Bitget']) {
        const card = within(await exchanges.findByRole('region', { name }));
        expect(card.getByText('暂未支持')).toBeTruthy();
        expect(card.queryByLabelText('API Key')).toBeNull();
        expect(card.queryByRole('button')).toBeNull();
    }
});

it('builds the form from the selected exchange credential fields', async () => {
    const exchanges = exchangeList().map(exchange => exchange.id === 'bybit'
        ? { ...exchange, supported: true, fields: [{ id: 'token', label: 'Connection Token' }] }
        : exchange);
    await start(undefined, exchanges);
    const bybit = within(await screen.findByRole('region', { name: 'Bybit' }));
    expect(bybit.queryByLabelText('API Key')).toBeNull();
    const demo = within(bybit.getByRole('region', { name: '模拟盘' }));
    fireEvent.change(demo.getByLabelText('Connection Token'), { target: { value: 'test-token' } });
    mock.onPut('/api/exchanges/bybit/keys/demo').reply(config => {
        expect(JSON.parse(config.data)).toEqual({ token: 'test-token' });
        return [200, { ...savedKey, masked_api_key: '••••oken' }];
    });
    fireEvent.click(demo.getByRole('button', { name: '验证并保存' }));
    expect(await bybit.findByText('••••oken')).toBeTruthy();
});

it('shows live key rejections, saves a masked key and keeps all bot controls out of the live slot', async () => {
    await start();
    const live = within(await screen.findByRole('region', { name: '实盘' }));
    expect(live.getByText(/查看账户只需勾选"读取"/)).toBeTruthy();
    expect(live.queryByRole('switch')).toBeNull();
    for (const label of ['API Key', 'Secret Key', 'Passphrase']) {
        fireEvent.change(live.getByLabelText(label), { target: { value: `fixture-${label}` } });
    }
    const endpoint = '/api/exchanges/okx/keys/live';
    for (const message of [
        '这个密钥带提现权限，不能保存。',
        '实盘密钥必须绑定服务器出口 IP，请在 OKX 绑定后重试。',
        '读不到这个密钥的权限，无法确认安全，未保存。',
    ]) {
        mock.onPut(endpoint).replyOnce(400, { error: { message } });
        fireEvent.click(live.getByRole('button', { name: '验证并保存' }));
        expect((await live.findByRole('alert')).textContent).toBe(message);
    }
    mock.onPut(endpoint).reply(config => {
        expect(JSON.parse(config.data)).toEqual({
            api_key: 'fixture-API Key', secret_key: 'fixture-Secret Key', passphrase: 'fixture-Passphrase',
        });
        return [200, { ...savedKey, masked_api_key: '••••live', perm: 'read_only,trade', ip_bound: true }];
    });
    fireEvent.click(live.getByRole('button', { name: '验证并保存' }));
    expect(await live.findByText('••••live')).toBeTruthy();
    expect(live.getByText('读取')).toBeTruthy();
    expect(live.getByText('交易')).toBeTruthy();
    expect(live.getByText('交易权限仅用于你确认的手动操作')).toBeTruthy();
    expect(live.queryByRole('switch')).toBeNull();
    expect(live.queryByLabelText('Secret Key')).toBeNull();
    mock.onDelete(endpoint).reply(204);
    fireEvent.click(live.getByRole('button', { name: '删除' }));
    expect(await screen.findByText('删除实盘密钥？')).toBeTruthy();
    expect(mock.history.delete).toHaveLength(0);
    fireEvent.click(screen.getByRole('button', { name: '确认删除' }));
    expect(await live.findByRole('button', { name: '验证并保存' })).toBeTruthy();
    expect(within(screen.getByRole('region', { name: '模拟盘' })).getByText('••••demo')).toBeTruthy();
});

it('saves and clears Jev API key independently and toggles demo-only Jev bot', async () => {
    await start({ configured: true, ai_enabled: true, provider: 'deepseek', model: 'deepseek-v4-pro', base_url: 'https://api.deepseek.com/v1', masked_api_key: '••••deep', embeddings_enabled: false });
    const jevSection = within(screen.getByRole('region', { name: 'Jev 选币与模拟自动下单' }));
    expect(jevSection.getByText('Jev 未接入')).toBeTruthy();

    let botData = {
        enabled: false, label: '模拟自动下单（未验证）', env: 'demo' as const,
        pct: 0.1, max_positions: 2, daily_loss_pct: 0.03, stopped_reason: null,
        last_run: null, open_count: 0, today_pnl: 0,
        key_configured: false, demo_key_configured: true,
        empty_reason: 'no_jev_key' as 'no_jev_key' | 'bot_disabled' | 'below_threshold' | null,
        last_decision_status: null, last_decision_at: null,
        positions: [], closed_trades: [],
        scoreboard: {
            n: 8, tp10: 3, hit_rate: 0.375, avg_ret_24h: 0.02,
            gate_hit_rate: 0.38, gate_min_n: 30, gate_passed: false,
            random_n: 8, random_hit_rate: 0.31, random_avg_ret_24h: 0.005,
            rule_top2_n: 8, rule_top2_hit_rate: 0.34, rule_top2_avg_ret_24h: 0.01,
        },
    };
    mock.onGet('/api/exchanges/okx/bot/jev').reply(() => [200, botData]);
    mock.onPost('/api/settings/jev-config').reply(config => {
        expect(JSON.parse(config.data)).toEqual({ api_key: 'jev-secret-token-9876' });
        botData = { ...botData, key_configured: true, empty_reason: 'bot_disabled' };
        return [200, { configured: true, masked_api_key: '••••9876', base_url: 'https://api.typesafe.ai/v1/systemone', model: 'jev-latest' }];
    });
    mock.onPut('/api/exchanges/okx/bot/jev').reply(config => {
        expect(config.params).toEqual({ env: 'demo' });
        const body = JSON.parse(config.data);
        expect(body.enabled).toBe(true);
        expect(body.max_positions).toBe(2);
        botData = { ...botData, enabled: true };
        return [200, botData];
    });
    mock.onDelete('/api/settings/jev-config').reply(204);

    const keyInput = jevSection.getByLabelText('Jev API Key') as HTMLInputElement;
    fireEvent.change(keyInput, { target: { value: 'jev-secret-token-9876' } });
    fireEvent.click(jevSection.getByRole('button', { name: '保存 Jev Key' }));
    expect(await jevSection.findByText('••••9876')).toBeTruthy();
    expect(keyInput.value).toBe('');
    expect(screen.getByText('••••deep')).toBeTruthy();

    await waitFor(() => {
        expect((jevSection.getByRole('switch', { name: '模拟自动下单（未验证）' }) as HTMLButtonElement).disabled).toBe(false);
    });
    fireEvent.click(jevSection.getByRole('switch', { name: '模拟自动下单（未验证）' }));
    fireEvent.click(await screen.findByRole('button', { name: '确认开启' }));
    await waitFor(() => {
        expect(jevSection.getByRole('switch', { name: '模拟自动下单（未验证）' }).getAttribute('aria-checked')).toBe('true');
    });

    fireEvent.click(jevSection.getByRole('button', { name: '清除 Jev Key' }));
    fireEvent.click(await screen.findByRole('button', { name: '确认清除' }));
    expect(await jevSection.findByText('Jev 未接入')).toBeTruthy();
});
