import { useEffect, useRef, useState } from "react";
import { Alert, Button, Card, Popconfirm, Space, Tag, Typography } from "antd";
import { ProForm, ProFormText, type ProFormInstance } from "@ant-design/pro-components";
import { authHttp } from "../auth";
import { errorMessage } from "../api";

interface KeyStatus {
  configured: boolean;
  masked_key: string | null;
  ai_enabled: boolean;
  restart_required: boolean;
}
const endpoint = "/api/settings/openai-key";
export default function Settings() {
  const form = useRef<ProFormInstance>();
  const [status, setStatus] = useState<KeyStatus>();
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState("");
  const [error, setError] = useState("");
  async function refresh() {
    setStatus((await authHttp.get<KeyStatus>(`${endpoint}/status`)).data);
  }
  useEffect(() => {
    void refresh().catch((cause) => setError(errorMessage(cause)));
  }, []);
  async function test(key?: string) {
    await authHttp.post(`${endpoint}/test`, key ? { key } : undefined);
  }
  async function run(action: () => Promise<void>) {
    setBusy(true);
    setError("");
    setNotice("");
    try { await action(); }
    catch (cause) { setError(errorMessage(cause)); }
    finally { form.current?.resetFields(); setBusy(false); }
  }
  return (
    <Card title="设置">
      <Typography.Paragraph>
        OpenAI API Key 用于 AI 市场分析和案例向量匹配，调用可能产生费用。
        请输入 sk- 开头的完整密钥，不含空格。密钥加密保存，不会回显。
        生产环境请通过 HTTPS 访问。
      </Typography.Paragraph>
      <Space wrap style={{ marginBottom: 16 }}>
        <Tag>{status ? (status.configured ? "已配置" : "未配置") : "正在读取配置"}</Tag>
        {status?.masked_key && <Typography.Text>{status.masked_key}</Typography.Text>}
        {status && <Tag color={status.ai_enabled ? "green" : "default"}>
          {status.ai_enabled ? "AI 功能已启用" : "AI 功能未启用"}
        </Tag>}
      </Space>
      {status?.restart_required && <Alert type="warning" showIcon message="配置已变更，请重启 backend API 服务后生效。" />}
      {notice && <Alert type="success" showIcon message={notice} />}
      {error && <Alert type="error" showIcon message={error} />}
      <ProForm<{ key: string }>
        formRef={form}
        submitter={false}
        onFinish={async ({ key }) => {
          await run(async () => {
            const result = await authHttp.post<KeyStatus>(endpoint, { key });
            form.current?.resetFields();
            setStatus(result.data);
            setNotice("保存成功，正在验证连接；重启 backend API 服务后生效。");
            await test();
            setNotice("保存成功，连接验证成功；重启 backend API 服务后生效。");
          });
          return true;
        }}
      >
        <ProFormText.Password name="key" label="OpenAI API Key"
          fieldProps={{ autoComplete: "new-password", disabled: busy }}
          rules={[{ required: true, message: "请输入 API Key" },
            { pattern: /^sk-[A-Za-z0-9_-]{20,250}$/, message: "请输入有效的 sk- 开头密钥（不含空格）" }]}
        />
        <Space wrap>
          <Button type="primary" htmlType="submit" loading={busy} disabled={!status}>保存</Button>
          <Button disabled={busy || !status} onClick={() => void run(async () => {
            const key = form.current?.getFieldValue("key");
            if (key) await form.current?.validateFields();
            await test(key);
            setNotice("连接验证成功（验证模型访问权限，实际分析还需账户额度及模型权限）。");
          })}>测试连接</Button>
          <Popconfirm okText="确定" cancelText="取消" title="确认删除密钥？重启后 AI 功能将停用。" onConfirm={() => run(async () => {
            setStatus((await authHttp.delete<KeyStatus>(endpoint)).data);
            setNotice("密钥已删除；请重启 backend API 服务以停用 AI。");
          })}>
            <Button danger disabled={busy || !status?.configured}>删除</Button>
          </Popconfirm>
        </Space>
      </ProForm>
    </Card>
  );
}
