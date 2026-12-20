import { useEffect, useState } from "react";
import { Alert, Button, Card, Col, Descriptions, Form, Input, Popconfirm, Radio, Row, Select, Skeleton, Space, Typography } from "antd";
import StatusTag from '../components/StatusTag';
import { ReloadOutlined, SaveOutlined } from "@ant-design/icons";
import { AI_SYNC_TIMEOUT_MS } from "../timeouts";
import { authHttp } from "../auth";
import { errorMessage } from "../api";
import ExchangeSettings from "../components/ExchangeSettings";
import JevSettings from "../components/JevSettings";
import { CollectionModes } from "../signal/CollectionModes";
type Provider = "openai" | "claude" | "deepseek";
const defaults = { openai: "https://api.openai.com/v1", claude: "https://api.anthropic.com", deepseek: "https://api.deepseek.com/v1" };
const common = { openai: ["gpt-4o-mini", "gpt-4o", "gpt-4-turbo"], claude: ["claude-3-5-sonnet-20241022", "claude-3-5-haiku-20241022", "claude-3-opus-20240229"], deepseek: ["deepseek-v4-pro", "deepseek-flash"] };
const labels:Record<Provider,string> = { openai:"OpenAI 协议", claude:"Claude 协议", deepseek:"DeepSeek" };
const keyHints:Record<Provider,string> = { openai:"OpenAI 官方通常使用 sk-xxx；兼容服务请填写其提供的 Key。", claude:"Anthropic 官方通常使用 sk-ant-xxx；兼容服务的格式可能不同。", deepseek:"DeepSeek 平台生成的 sk-xxx" };
interface Config {
    provider: Provider;
    api_key: string;
    base_url: string;
    model: string;
}
interface Status {
    configured: boolean;
    ai_enabled: boolean;
    provider: Provider | null;
    model: string | null;
    base_url: string | null;
    masked_api_key: string | null;
    embeddings_enabled?: boolean;
}
const endpoint = "/api/settings/ai-config";
export default function Settings() {
    const [form] = Form.useForm<Config>();
    const provider: Provider = Form.useWatch("provider", form) || "openai";
    const [status, setStatus] = useState<Status>();
    const [models, setModels] = useState<string[]>(common.openai);
    const [manual, setManual] = useState(false);
    const [busy, setBusy] = useState("load");
    const [notice, setNotice] = useState<{
        type: "success" | "error" | "warning";
        text: string;
    }>();
    useEffect(() => {
        let active = true;
        authHttp.get<Status>(endpoint + "/status").then(({ data }) => {
            if (!active)
                return;
            setStatus(data);
            if (data.configured && data.provider) {
                form.setFieldsValue({ provider: data.provider, base_url: data.base_url!, model: data.model!, api_key: "" });
                setModels(Array.from(new Set([data.model!, ...common[data.provider]])));
            }
        }).catch(error => { if (active)
            setNotice({ type: "error", text: errorMessage(error) }); }).finally(() => { if (active)
            setBusy(""); });
        return () => { active = false; };
    }, [form]);
    async function run(action: string) {
        try {
            const config = await form.validateFields();
            setBusy(action);
            setNotice(undefined);
            if (action === "models") {
                const { data } = await authHttp.post(endpoint + "/models", config, { timeout: AI_SYNC_TIMEOUT_MS });
                setModels(Array.from(new Set([config.model, ...data.models])));
                setNotice({ type: data.warning ? "warning" : "success", text: data.warning || `已加载 ${data.models.length} 个模型${data.source === "predefined" ? "（预定义列表）" : ""}` });
            }
            else if (action === "test") {
                const { data } = await authHttp.post(endpoint + "/test", config, { timeout: AI_SYNC_TIMEOUT_MS });
                setNotice({ type: "success", text: data.message });
            }
            else {
                const { data } = await authHttp.post<Status>(endpoint, config);
                setStatus(data);
                form.setFieldValue("api_key", "");
                setNotice({ type: "success", text: "配置已加密保存，后续 AI 请求将使用此配置。" });
            }
        }
        catch (error) {
            if (!(error && typeof error === "object" && "errorFields" in error))
                setNotice({ type: "error", text: errorMessage(error) });
        }
        finally {
            setBusy("");
        }
    }
    return <div className="settings-page">
    <Typography.Paragraph type="secondary">选择 API 协议，连接官方或兼容服务，为市场特征分析配置模型。</Typography.Paragraph>
    {notice && <Alert className="query-error" showIcon type={notice.type==='error'?'warning':notice.type} message={<>{notice.type!=='success'&&<StatusTag value={notice.type}/>}<span>{notice.text}</span></>}/>}
    <Skeleton active loading={busy==='load'}><Row gutter={[10, 10]}>
      <Col xs={24} xl={15}><Card size="small" title="连接配置" extra={<span className="note">加密存储</span>}>
        <Form form={form} layout="vertical" initialValues={{ provider: "openai", api_key: "", base_url: defaults.openai, model: common.openai[0] }} disabled={!!busy}>
          <Form.Item label="提供商协议" name="provider"><Radio.Group onChange={event => {
            const next = event.target.value as Provider;
            form.setFieldsValue({ api_key: "", base_url: defaults[next], model: common[next][0] });
            setModels(common[next]);
            setNotice(undefined);
        }} optionType="button" buttonStyle="solid" options={[{ label: "OpenAI 协议", value: "openai" }, { label: "Claude 协议", value: "claude" }, { label: "DeepSeek", value: "deepseek" }]}/></Form.Item>
          <Form.Item label="API Key" name="api_key" extra={keyHints[provider]} rules={[{ required: true, message: "请输入 API Key" }, { pattern: /^[\x21-\x7e]{8,4096}$/, message: "Key 至少 8 位，不能包含空白字符" }]}><Input.Password autoComplete="new-password" placeholder={status?.configured ? "输入 API Key 以修改或测试配置" : "输入提供商 API Key"}/></Form.Item>
          <Form.Item label="Base URL" extra="留空使用协议默认地址；兼容服务可填写自定义 API 地址。">
            <Space.Compact style={{ width: "100%" }}>
              <Form.Item name="base_url" noStyle rules={[{ validator: async (_, value) => {
                    if (!value)
                        return;
                    try {
                        const url = new URL(value);
                        if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.search || url.hash)
                            throw new Error();
                    }
                    catch {
                        throw new Error("请输入有效的 HTTP(S) URL，不含凭据或查询参数");
                    }
                } }]}><Input aria-label="Base URL" placeholder={defaults[provider]}/></Form.Item>
              <Button onClick={() => form.setFieldValue("base_url", defaults[provider])}>恢复默认</Button>
            </Space.Compact>
          </Form.Item>
          <Form.Item label="模型名称" required extra="从列表选择，或切换为手动输入兼容服务的模型名称。">
            <Space style={{ marginBottom: 8 }}><Radio.Group size="small" value={manual} onChange={e => setManual(e.target.value)} options={[{ label: "下拉选择", value: false }, { label: "手动输入", value: true }]}/></Space>
            <Form.Item name="model" noStyle rules={[{ required: true, whitespace: true, message: "请选择或输入模型名称" }]}>{manual ? <Input aria-label="模型名称"/> : <Select aria-label="模型名称" showSearch options={models.map(value => ({ value, label: value }))}/>}</Form.Item>
          </Form.Item>
          <Space wrap><Button type="primary" icon={<SaveOutlined />} loading={busy === "save"} onClick={() => void run("save")}>保存配置</Button><Button loading={busy === "test"} onClick={() => void run("test")}>测试连接</Button><Button icon={<ReloadOutlined />} loading={busy === "models"} onClick={() => void run("models")}>获取模型列表</Button></Space>
        </Form>
      </Card></Col>
      <Col xs={24} xl={9}><Card size="small" title="当前配置" extra={<StatusTag value={status?.configured?'completed':'unknown'} label={status?.configured?'已配置':'未配置'}/>}>
        <Descriptions size="small" column={1} layout="horizontal" items={[
            { key: "provider", label: "当前提供商", children: status?.provider ? labels[status.provider] : "—" },
            { key: "model", label: "当前模型", children: status?.model || "—" },
            { key: "url", label: "Base URL", children: <span style={{ overflowWrap: "anywhere" }}>{status?.base_url || "—"}</span> },
            { key: "key", label: "API Key", children: status?.masked_api_key || "—" },
            { key: "ai", label: "AI 功能状态", children: status?.ai_enabled ? "已配置 · 可发起分析（连接需测试）" : "未启用" },
        ]}/>
        {status?.provider === "claude" && <Alert type="info" showIcon message="Claude 支持特征分析；案例向量检索仍需要 OpenAI 兼容的 Embedding 服务。" style={{ marginBottom: 16 }}/>}
        {status?.provider === "deepseek" && <Alert type="info" showIcon message="DeepSeek 支持特征分析；它不提供 Embedding，机会扫描和相似案例暂不可用。" style={{ marginBottom: 16 }}/>}
        <Popconfirm title="删除已保存的配置？" description="删除后将停用 AI 分析。" okText="确认删除" cancelText="取消" disabled={!status?.configured || !!busy} onConfirm={async () => {
            setBusy("delete");
            try {
                await authHttp.delete(endpoint);
                setStatus({ configured: false, ai_enabled: false, provider: null, model: null, base_url: null, masked_api_key: null });
                form.resetFields();
                setModels(common.openai);
                setNotice({ type: "success", text: "配置已删除，AI 分析已停用。" });
            }
            catch (error) {
                setNotice({ type: "error", text: errorMessage(error) });
            }
            finally {
                setBusy("");
            }
        }}><Button disabled={!status?.configured || !!busy} loading={busy === "delete"}>删除配置</Button></Popconfirm>
      </Card><Typography.Paragraph type="secondary" style={{ marginTop: 16 }}>左侧为编辑草稿，右侧显示已保存配置。测试连接会调用所选模型，可能产生少量 API 费用。</Typography.Paragraph></Col>
    </Row></Skeleton>
    <ExchangeSettings />
    <JevSettings />
    <div className="sg">
      <CollectionModes />
    </div>
  </div>;
}
