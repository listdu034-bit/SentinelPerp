import { useEffect, useState } from "react";
import { Alert, Button, Card, Form, Input, Typography } from "antd";
import { LockOutlined, SafetyCertificateOutlined, UserOutlined } from "@ant-design/icons";
import { Navigate, useLocation } from "react-router-dom";
import { useAuth } from "../auth";
import { errorMessage } from "../api";
import StatusTag from '../components/StatusTag';

export default function Login() {
  const { user, login } = useAuth();
  const location = useLocation();
  const [error, setError] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const from = location.state?.from;
  const target =
    typeof from === "string" && from.startsWith("/") &&
    !from.startsWith("//") && !from.includes("\\") && !from.startsWith("/login")
      ? from : "/status";
  useEffect(() => {
    if (user) console.log("[auth] Redirecting to", target);
  }, [user, target]);
  if (user) return <Navigate to={target} replace />;
  return (
    <main className="login-page">
      <Card className="login-card">
        <div className="login-heading">
          <SafetyCertificateOutlined className="login-logo" />
          <Typography.Title level={2}>SentinelPerp</Typography.Title>
          <Typography.Paragraph type="secondary">登录您的市场分析工作台</Typography.Paragraph>
        </div>
        <Form<{ username: string; password: string }>
          layout="vertical"
          size="large"
          requiredMark={false}
          onFinish={async ({ username, password }) => {
            setError("");
            setSubmitting(true);
            try {
              await login(username, password);
            } catch (cause) {
              console.log("[auth] Login failed");
              setError(errorMessage(cause));
            } finally {
              setSubmitting(false);
            }
          }}
        >
          {error && <Alert type="warning" showIcon message={<><StatusTag value="error"/> {error}</>} className="login-error" />}
          <Form.Item name="username" label="用户名" rules={[{ required: true, message: "请输入用户名" }]}>
            <Input prefix={<UserOutlined />} autoComplete="username" placeholder="请输入用户名" />
          </Form.Item>
          <Form.Item name="password" label="密码" rules={[{ required: true, message: "请输入密码" }]}>
            <Input.Password prefix={<LockOutlined />} autoComplete="current-password" placeholder="请输入密码" />
          </Form.Item>
          <Button type="primary" htmlType="submit" block loading={submitting}>登录工作台</Button>
        </Form>
        <Typography.Paragraph type="secondary" className="login-footnote">
          <LockOutlined /> 仅限授权用户访问
        </Typography.Paragraph>
      </Card>
    </main>
  );
}
