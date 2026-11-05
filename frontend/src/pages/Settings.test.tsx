// @vitest-environment jsdom
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { configure } from "@testing-library/react";
import { ConfigProvider } from "antd";
import MockAdapter from "axios-mock-adapter";
import Settings from "./Settings";
import { authHttp } from "../auth";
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
afterEach(() => { cleanup(); mock.restore(); });
async function start(status = { configured: false, ai_enabled: false }) {
    mock = new MockAdapter(authHttp);
    mock.onGet("/api/settings/ai-config/status").reply(200, status);
    render(<ConfigProvider theme={{ token: { motion: false } }}><Settings /></ConfigProvider>);
    await waitFor(() => expect((screen.getByRole("button", { name: /保存配置/ }) as HTMLButtonElement).disabled).toBe(false));
}
it("switches protocols, restores defaults, saves and tests a custom model", async () => {
    await start();
    await waitFor(() => expect(mock.history.get).toHaveLength(1));
    fireEvent.click(screen.getByLabelText("Claude 协议"));
    expect((screen.getByRole("textbox", { name: "Base URL" }) as HTMLInputElement).value).toBe("https://api.anthropic.com");
    fireEvent.change(screen.getByRole("textbox", { name: "Base URL" }), { target: { value: "https://proxy.example" } });
    fireEvent.click(screen.getByText("恢复默认"));
    expect((screen.getByRole("textbox", { name: "Base URL" }) as HTMLInputElement).value).toBe("https://api.anthropic.com");
    fireEvent.change(screen.getByLabelText("API Key"), { target: { value: "sk-ant-test-secret" } });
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
    expect((screen.getByLabelText("API Key") as HTMLInputElement).value).toBe("");
    fireEvent.change(screen.getByLabelText("API Key"), { target: { value: "sk-ant-test-secret" } });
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
    fireEvent.change(screen.getByLabelText("API Key"), { target: { value: "sk-test-secret" } });
    mock.onPost("/api/settings/ai-config/models").reply(200, { models: ["fallback-model"], source: "fallback", warning: "模型服务暂不可用，已降级" });
    fireEvent.click(screen.getByRole("button", { name: /获取模型列表/ }));
    expect(await screen.findByText("模型服务暂不可用，已降级")).toBeTruthy();
    await waitFor(() => expect(screen.getByRole("combobox", { name: "模型名称" }).getAttribute("disabled")).toBeNull());
    fireEvent.mouseDown(screen.getByRole("combobox", { name: "模型名称" }));
    expect(await screen.findByRole("option", { name: "fallback-model" })).toBeTruthy();
});
