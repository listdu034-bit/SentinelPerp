// @vitest-environment jsdom
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { configure } from "@testing-library/react";
import { ConfigProvider } from "antd";
import MockAdapter from "axios-mock-adapter";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import Settings from "./Settings";
import { http } from "../api";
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
let apiMock: MockAdapter;
let queryClient: QueryClient;
afterEach(() => { cleanup(); queryClient.clear(); mock.restore(); apiMock.restore(); });
async function start(status: Record<string,unknown> = { configured: false, ai_enabled: false }, exchanges = exchangeList(savedKey)) {
    mock = new MockAdapter(authHttp);
    apiMock = new MockAdapter(http);
    queryClient = new QueryClient();
    mock.onGet("/api/settings/ai-config/status").reply(200, status);
    mock.onGet("/api/exchanges").reply(200, exchanges);
    apiMock.onGet("/collection/modes").reply(200, {
        time: "2026-12-20T00:00:00Z",
        reference_symbols: ["BTC-USDT-SWAP"],
        candles_only_symbols: [],
        current: [{ symbol: "BTC-USDT-SWAP", mode: "reference", valid_from: "2026-11-10T00:00:00Z", valid_to: null, note: null }],
        history: [{ symbol: "BTC-USDT-SWAP", mode: "reference", valid_from: "2026-11-10T00:00:00Z", valid_to: null, note: null }],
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

it('shows unsupported cards without credential forms and Binance read-only key form', async () => {
    await start();
    const exchanges = within(screen.getByRole('region', { name: '交易所' }));
    for (const name of ['Bybit', 'Bitget']) {
        const card = within(await exchanges.findByRole('region', { name }));
        expect(card.getByText('暂未支持')).toBeTruthy();
        expect(card.queryByLabelText('API Key')).toBeNull();
        expect(card.queryByRole('button')).toBeNull();
    }
    const binance = within(await exchanges.findByRole('region', { name: 'Binance' }));
    const bnLive = within(binance.getByRole('region', { name: '实盘' }));
    expect(bnLive.getAllByText('请使用只读 API 密钥（不要开启交易和提现权限）').length).toBeGreaterThan(0);
    expect(bnLive.queryByLabelText('Passphrase')).toBeNull();
    fireEvent.change(bnLive.getByLabelText('API Key'), { target: { value: 'bn-ro-key-1234' } });
    fireEvent.change(bnLive.getByLabelText('Secret Key'), { target: { value: 'bn-ro-sec-5678' } });
    mock.onPut('/api/exchanges/binance/keys/live').reply(config => {
        expect(JSON.parse(config.data)).toEqual({ api_key: 'bn-ro-key-1234', secret_key: 'bn-ro-sec-5678' });
        return [200, { ...savedKey, masked_api_key: '••••1234', perm: 'read_only', ip_bound: false }];
    });
    fireEvent.click(bnLive.getByRole('button', { name: '验证并保存' }));
    expect(await binance.findByText('••••1234')).toBeTruthy();
    expect(binance.getByText('仅用于只读余额快照')).toBeTruthy();
});

it('builds the form from the selected exchange credential fields (live only)', async () => {
    const exchanges = exchangeList().map(exchange => exchange.id === 'bybit'
        ? { ...exchange, supported: true, fields: [{ id: 'token', label: 'Connection Token' }] }
        : exchange);
    await start(undefined, exchanges);
    const bybit = within(await screen.findByRole('region', { name: 'Bybit' }));
    expect(bybit.queryByLabelText('API Key')).toBeNull();
    expect(bybit.queryByRole('region', { name: '模拟盘' })).toBeNull();
    const live = within(bybit.getByRole('region', { name: '实盘' }));
    fireEvent.change(live.getByLabelText('Connection Token'), { target: { value: 'test-token' } });
    mock.onPut('/api/exchanges/bybit/keys/live').reply(config => {
        expect(JSON.parse(config.data)).toEqual({ token: 'test-token' });
        return [200, { ...savedKey, masked_api_key: '••••oken' }];
    });
    fireEvent.click(live.getByRole('button', { name: '验证并保存' }));
    expect(await bybit.findByText('••••oken')).toBeTruthy();
});

it('shows live key rejections, saves/deletes a masked live key, and renders no demo slot or bot switch', async () => {
    await start(undefined, exchangeList());
    const exchange = within(screen.getByRole('region', { name: '交易所' }));
    const okx = within(await exchange.findByRole('region', { name: 'OKX' }));
    expect(okx.queryByRole('region', { name: '模拟盘' })).toBeNull();
    expect(screen.queryByText(/模拟盘/)).toBeNull();
    const live = within(okx.getByRole('region', { name: '实盘' }));
    expect(live.getByText('实盘自动交易需要在账户页确认开启')).toBeTruthy();
    expect(live.getByText(/查看账户只需勾选"读取"/)).toBeTruthy();
    expect(live.queryByRole('switch')).toBeNull();
    for (const label of ['API Key', 'Secret Key', 'Passphrase']) {
        const input = live.getByLabelText(label);
        expect(input.getAttribute('type')).toBe('password');
        expect(input.getAttribute('autocomplete')).toBe('off');
        fireEvent.change(input, { target: { value: `fixture-${label}` } });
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
    expect(live.getByText('已绑定')).toBeTruthy();
    expect(live.getByText('交易权限仅用于已开启的实盘自动下单')).toBeTruthy();
    expect(live.queryByRole('switch')).toBeNull();
    expect(live.queryByLabelText('Secret Key')).toBeNull();
    mock.onDelete(endpoint).reply(204);
    fireEvent.click(live.getByRole('button', { name: '删除' }));
    expect(await screen.findByText('删除实盘密钥？')).toBeTruthy();
    expect(mock.history.delete).toHaveLength(0);
    fireEvent.click(screen.getByRole('button', { name: '确认删除' }));
    expect(await live.findByRole('button', { name: '验证并保存' })).toBeTruthy();
    expect(mock.history.delete).toHaveLength(1);
});

it('omits removed Jev pick-agent settings section', async () => {
    await start({ configured: true, ai_enabled: true, provider: 'deepseek', model: 'deepseek-v4-pro', base_url: 'https://api.deepseek.com/v1', masked_api_key: '••••deep', embeddings_enabled: false });
    expect(screen.queryByRole('region', { name: 'Jev 实盘自动选单配置' })).toBeNull();
    expect(screen.queryByText('Jev API Key')).toBeNull();
});

it('renders CollectionModes control section on the Settings page', async () => {
    await start();
    const section = within(screen.getByRole('region', { name: '采集范围' }));
    expect(await section.findByText('BTC-USDT-SWAP')).toBeTruthy();
    expect(section.getByText('参考模式')).toBeTruthy();
    expect(section.getByRole('button', { name: '恢复采集成交 BTC-USDT-SWAP' })).toBeTruthy();
    expect(section.getByLabelText('加入观察队列')).toBeTruthy();
});
