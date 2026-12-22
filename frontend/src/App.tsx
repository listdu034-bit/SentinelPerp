import { Suspense, lazy, useState } from "react";
import { Navigate, Route, Routes, useLocation, useSearchParams } from "react-router-dom";
import { AuthProvider, useAuth } from "./auth";
import { errorMessage } from "./api";
import Login from "./pages/Login";
import Shell, { MissingPage, ShellSkeleton } from "./signal/Shell";
import { resolveMarket } from "./signal/marketData";

const Desk = lazy(() => import("./pages/Desk"));
const Settings = lazy(() => import("./pages/Settings"));
const Account = lazy(() => import("./pages/Account"));
const Market = lazy(() => import("./pages/Market"));

export default function App() {
  return <AuthProvider><AuthenticatedApp /></AuthProvider>;
}

function AuthenticatedApp() {
  const { user, loading, logout } = useAuth();
  const location = useLocation();
  const [logoutError, setLogoutError] = useState("");
  const [loggingOut, setLoggingOut] = useState(false);
  if (loading) return <ShellSkeleton />;
  if (location.pathname === "/login") return <Login />;
  if (!user) return <Navigate to="/login" replace state={{ from: location.pathname + location.search + location.hash }} />;
  const signOut = async () => {
    setLogoutError(""); setLoggingOut(true);
    try { await logout(); }
    catch (cause) { setLogoutError(errorMessage(cause)); }
    finally { setLoggingOut(false); }
  };
  return <Shell username={user.username} loggingOut={loggingOut} logoutError={logoutError} onLogout={signOut}>
          <Suspense fallback={<ShellSkeleton />}>
            <Routes>
              <Route path="/" element={<Navigate to="/desk" replace />} />
              <Route path="/desk" element={<Desk />} />
              <Route path="/settings" element={<Settings />} />
              <Route path="/account" element={<Account />} />
              <Route path="/status" element={<Navigate to="/desk" replace />} />
              <Route path="/screener" element={<Navigate to="/desk" replace />} />
              <Route path="/rankings" element={<Navigate to="/desk" replace />} />
              <Route path="/movers" element={<Navigate to="/desk" replace />} />
              <Route path="/picks" element={<Navigate to="/desk" replace />} />
              <Route path="/picks/*" element={<Navigate to="/desk" replace />} />
              <Route
                path="/markets"
                element={<Navigate to="/markets/BTC-USDT-SWAP" replace />}
              />
              <Route path="/markets/:symbol" element={<Market />} />
              <Route path="/feature-analysis" element={<LegacyFeatureAnalysisRedirect />} />
              <Route path="/library" element={<Navigate to="/desk" replace />} />
              <Route path="/library/*" element={<Navigate to="/desk" replace />} />
              <Route path="/opportunities" element={<Navigate to="/desk" replace />} />
              <Route path="/opportunity-model" element={<Navigate to="/desk" replace />} />
              <Route path="/quality" element={<Navigate to="/desk" replace />} />
              <Route
                path="*"
                element={
                  <MissingPage />
                }
              />
            </Routes>
          </Suspense>
  </Shell>;
}

export function LegacyFeatureAnalysisRedirect() {
  const [params] = useSearchParams();
  const symbol = resolveMarket(params.get("symbol") ?? "") ?? "BTC-USDT-SWAP";
  return <Navigate to={`/markets/${encodeURIComponent(symbol)}`} replace />;
}
