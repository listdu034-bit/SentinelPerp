import { Suspense, lazy, useState } from "react";
import { Alert, Button, Drawer, Grid, Layout, Menu, Result, Skeleton, Typography } from "antd";
import {
  SettingOutlined,
  TableOutlined,
  DashboardOutlined,
  FundOutlined,
  LineChartOutlined,
  SafetyCertificateOutlined,
  ExperimentOutlined,
  RadarChartOutlined,
  MenuOutlined,
} from "@ant-design/icons";
import { Link, Navigate, Route, Routes, useLocation } from "react-router-dom";
import { AuthProvider, useAuth } from "./auth";
import { errorMessage } from "./api";
import Login from "./pages/Login";
import ConnectionStatus from "./components/ConnectionStatus";
import StatusTag from './components/StatusTag';
const Screener = lazy(() => import("./pages/Screener"));
const FeatureAnalysis = lazy(() => import("./pages/FeatureAnalysis"));
const Opportunities = lazy(() => import("./pages/Opportunities"));
const Settings = lazy(() => import("./pages/Settings"));
const Status = lazy(() => import("./pages/Status"));
const Rankings = lazy(() => import("./pages/Rankings"));
const Market = lazy(() => import("./pages/Market"));
const Quality = lazy(() => import("./pages/Quality"));
const items = [
  ["/screener", "市场截面", <TableOutlined />],
  ["/rankings", "涨跌幅榜单", <FundOutlined />],
  ["/markets/BTC-USDT-SWAP", "市场详情", <LineChartOutlined />],
  ["/feature-analysis", "特征分析", <ExperimentOutlined />],
  ["/opportunities", "机会发现", <RadarChartOutlined />],
  ["/status", "系统状态", <DashboardOutlined />],
  ["/quality", "数据质量", <SafetyCertificateOutlined />],
  ["/settings", "AI 设置", <SettingOutlined />],
] as const;
const menuItems = [
  { label: "市场", entries: items.slice(0, 3) },
  { label: "分析", entries: items.slice(3, 5) },
  { label: "系统", entries: items.slice(5) },
].map(({ label, entries }) => ({
  type: "group" as const,
  label,
  children: entries.map(([key, title, icon]) => ({
    key, icon, label: <Link to={key}>{title}</Link>,
  })),
}));
export default function App() {
  return (
    <AuthProvider>
      <AuthenticatedApp />
    </AuthProvider>
  );
}
function AuthenticatedApp() {
  const { user, loading, logout } = useAuth();
  const location = useLocation();
  const { pathname } = location;
  const [logoutError, setLogoutError] = useState("");
  const [loggingOut, setLoggingOut] = useState(false);
  const [drawerOpen, setDrawerOpen] = useState(false);
  const screens = Grid.useBreakpoint();
  const mobile = screens.lg === false;
  if (loading) return <Skeleton active />;
  if (pathname === "/login") return <Login />;
  if (!user) {
    return (
      <Navigate
        to="/login"
        replace
        state={{ from: pathname + location.search + location.hash }}
      />
    );
  }
  const active = pathname.startsWith("/markets")
    ? "/markets/BTC-USDT-SWAP"
    : pathname;
  const navigation = <Menu theme="dark" mode="inline" selectedKeys={[active]}
    items={menuItems} onClick={() => setDrawerOpen(false)} />;
  const account = <div className="account">
    <Typography.Text>{user.username}</Typography.Text>
    <Button loading={loggingOut} onClick={async () => {
      setLogoutError("");
      setLoggingOut(true);
      try { await logout(); }
      catch (cause) { setLogoutError(errorMessage(cause)); }
      finally { setLoggingOut(false); }
    }}>退出登录</Button>
  </div>;
  return (
    <Layout style={{ minHeight: "100vh" }}>
      {!mobile && <Layout.Sider width={176} trigger={null}>
        <div className="brand">
          <SafetyCertificateOutlined /> SentinelPerp
        </div>
        {navigation}
      </Layout.Sider>}
      {mobile && <Drawer title="SentinelPerp" placement="left" width={240}
        open={drawerOpen} onClose={() => setDrawerOpen(false)}>
        {navigation}{account}
      </Drawer>}
      <Layout>
        <Layout.Header className="header">
          {mobile && <Button type="text" icon={<MenuOutlined />} aria-label="打开导航菜单"
            onClick={() => setDrawerOpen(true)} />}
          <h1>{items.find(([key]) => key === active)?.[1] ?? 'SentinelPerp'}</h1>
          <ConnectionStatus showClock={!mobile} />
          {!mobile && account}
        </Layout.Header>
        <Layout.Content className="content">
          {logoutError && <Alert type="warning" showIcon message={<><StatusTag value="error"/> {logoutError}</>} />}
          <Suspense fallback={<Skeleton active />}>
            <Routes>
              <Route path="/" element={<Navigate to="/status" replace />} />
              <Route path="/settings" element={<Settings />} />
              <Route path="/status" element={<Status />} />
              <Route path="/screener" element={<Screener />} />
              <Route path="/rankings" element={<Rankings />} />
              <Route
                path="/markets"
                element={<Navigate to="/markets/BTC-USDT-SWAP" replace />}
              />
              <Route path="/markets/:symbol" element={<Market />} />
              <Route path="/feature-analysis" element={<FeatureAnalysis />} />
              <Route path="/opportunities" element={<Opportunities />} />
              <Route path="/quality" element={<Quality />} />
              <Route
                path="*"
                element={
                  <Result
                    status="404"
                    title="页面不存在"
                    extra={<Link to="/status">返回系统状态</Link>}
                  />
                }
              />
            </Routes>
          </Suspense>
        </Layout.Content>
      </Layout>
    </Layout>
  );
}
