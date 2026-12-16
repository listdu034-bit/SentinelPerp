import { useQuery } from "@tanstack/react-query";
import { m2Http } from "./m2";
import { Suspense, lazy, useState } from "react";
import { Navigate, Route, Routes, useLocation, useParams, useSearchParams } from "react-router-dom";
import { AuthProvider, useAuth } from "./auth";
import { errorMessage } from "./api";
import Login from "./pages/Login";
import Shell, { MissingPage, ShellSkeleton } from "./signal/Shell";
const Desk = lazy(() => import("./pages/Desk"));
const Picks = lazy(() => import("./pages/Picks"));
const Screener = lazy(() => import("./pages/Screener"));
import { resolveMarket } from "./signal/marketData";
const Settings = lazy(() => import("./pages/Settings"));
const Account = lazy(() => import("./pages/Account"));
const Status = lazy(() => import("./pages/Status"));
const Rankings = lazy(() => import("./pages/Rankings"));
const Movers = lazy(() => import("./pages/Movers"));
const Market = lazy(() => import("./pages/Market"));
const DirectionalCycles = lazy(() => import("./pages/DirectionalCycles"));
const DirectionalCycleDetail = lazy(() => import("./pages/DirectionalCycleDetail"));
const Quality = lazy(() => import("./pages/Quality"));
const OpportunityModel = lazy(() => import("./pages/OpportunityModel"));
const Opportunities = lazy(() => import("./pages/Opportunities"));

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
              <Route path="/picks" element={<Picks />} />
              <Route path="/settings" element={<Settings />} />
              <Route path="/account" element={<Account />} />
              <Route path="/status" element={<Status />} />
              <Route path="/screener" element={<Screener />} />
              <Route path="/rankings" element={<Rankings />} />
              <Route path="/movers" element={<Movers />} />
              <Route
                path="/markets"
                element={<Navigate to="/markets/BTC-USDT-SWAP" replace />}
              />
              <Route path="/markets/:symbol" element={<Market />} />
              <Route path="/feature-analysis" element={<LegacyFeatureAnalysisRedirect />} />
              <Route path="/library" element={<DirectionalCycles />} />
              <Route path="/library/cycles/:id" element={<DirectionalCycleDetail />} />
              <Route path="/library/cases" element={<Navigate to="/library" replace />} />
              <Route path="/library/cases/new" element={<Navigate to="/library" replace />} />
              <Route path="/library/cases/:id" element={<LegacyCaseRedirect />} />
              <Route path="/library/new" element={<Navigate to="/library" replace />} />
              <Route path="/library/:id" element={<LegacyCaseRedirect />} />
              <Route path="/opportunities" element={<Opportunities />} />
              <Route path="/opportunity-model" element={<OpportunityModel />} />
              <Route path="/quality" element={<Quality />} />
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

export function LegacyCaseRedirect() {
  const { id } = useParams();
  const valid = !!id && /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(id);
  const lookup = useQuery({
    queryKey: ["library-cycle-by-case", id],
    queryFn: async ({ signal }) =>
      (await m2Http.get<{ id: number }>(`/library/cycles/by-case/${id}`, { signal })).data,
    enabled: valid,
    retry: false,
  });
  if (valid && lookup.isPending) return <p role="status">读取关联周期…</p>;
  return <Navigate to={lookup.data ? `/library/cycles/${lookup.data.id}` : "/library"} replace />;
}
