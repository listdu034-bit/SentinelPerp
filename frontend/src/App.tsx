import { Suspense, lazy, useState } from "react";
import { Navigate, Route, Routes, useLocation, useParams } from "react-router-dom";
import { AuthProvider, useAuth } from "./auth";
import { errorMessage } from "./api";
import Login from "./pages/Login";
import Shell, { MissingPage, ShellSkeleton } from "./signal/Shell";
const Desk = lazy(() => import("./pages/Desk"));
const Screener = lazy(() => import("./pages/Screener"));
const FeatureAnalysis = lazy(() => import("./pages/FeatureAnalysis"));
const Settings = lazy(() => import("./pages/Settings"));
const Account = lazy(() => import("./pages/Account"));
const Status = lazy(() => import("./pages/Status"));
const Rankings = lazy(() => import("./pages/Rankings"));
const Movers = lazy(() => import("./pages/Movers"));
const Market = lazy(() => import("./pages/Market"));
const DirectionalCycles = lazy(() => import("./pages/DirectionalCycles"));
const DirectionalCycleDetail = lazy(() => import("./pages/DirectionalCycleDetail"));
const LibraryList = lazy(() => import("./pages/Library").then(module => ({ default: module.LibraryList })));
const LibraryNew = lazy(() => import("./pages/Library").then(module => ({ default: module.LibraryNew })));
const LibraryDetail = lazy(() => import("./pages/Library").then(module => ({ default: module.LibraryDetail })));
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
              <Route path="/feature-analysis" element={<FeatureAnalysis />} />
              <Route path="/library" element={<DirectionalCycles />} />
              <Route path="/library/cycles/:id" element={<DirectionalCycleDetail />} />
              <Route path="/library/cases" element={<LibraryList />} />
              <Route path="/library/cases/new" element={<LibraryNew />} />
              <Route path="/library/cases/:id" element={<LibraryDetail />} />
              <Route path="/library/new" element={<LegacyCaseRedirect />} />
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

export function LegacyCaseRedirect() {
  const { id = "new" } = useParams();
  const { search, hash } = useLocation();
  return <Navigate to={{ pathname: `/library/cases/${encodeURIComponent(id)}`, search, hash }} replace />;
}
