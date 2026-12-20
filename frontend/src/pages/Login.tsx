import { useEffect, useRef, useState, type FormEvent } from "react";
import { Navigate, useLocation } from "react-router-dom";
import { useAuth } from "../auth";
import { errorMessage } from "../api";
import '../signal/tokens.css';
import '../signal/login.css';

export default function Login() {
  const { user, login } = useAuth();
  const location = useLocation();
  const [error, setError] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [visible, setVisible] = useState(false);
  const [invalid, setInvalid] = useState({ username: false, password: false });
  const usernameRef = useRef<HTMLInputElement>(null);
  const passwordRef = useRef<HTMLInputElement>(null);
  const pending = useRef(false);
  const from = location.state?.from;
  const target =
    typeof from === "string" && from.startsWith("/") &&
    !from.startsWith("//") && !from.includes("\\") && !from.startsWith("/login")
      ? from : "/status";
  useEffect(() => {
    if (user) console.log("[auth] Redirecting to", target);
  }, [user, target]);
  if (user) return <Navigate to={target} replace />;
  const submit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (pending.current) return;
    setError("");
    const errors = { username: username.length === 0, password: password.length === 0 };
    setInvalid(errors);
    if (errors.username || errors.password) {
      (errors.username ? usernameRef : passwordRef).current?.focus();
      return;
    }
    pending.current = true;
    setSubmitting(true);
    try {
      await login(username, password);
    } catch (cause) {
      console.log("[auth] Login failed");
      setError(errorMessage(cause));
    } finally {
      pending.current = false;
      setSubmitting(false);
    }
  };
  return (
    <main className="sg sl-page">
      <section className="sl-panel" aria-labelledby="login-title">
        <div className="sl-wordmark" aria-label="SENTINEL/PERP"><img src="/brand/mark-128.png" alt="" width={22} height={22} className="sl-brand-mark" />SENTINEL<span>/PERP</span></div>
        <h1 id="login-title">登录</h1>
        <p className="sl-subtitle">永续合约市场分析工作台</p>
        {error && <div className="sl-error" role="alert"><span className="sl-error-marker" aria-hidden="true">!</span><span>{error}</span></div>}
        <form aria-label="登录表单" onSubmit={submit} noValidate>
          <div className="sl-field">
            <label htmlFor="login-username">用户名</label>
            <div className={'sl-control'+(invalid.username?' sl-invalid':'')}>
              <input id="login-username" ref={usernameRef} value={username} onChange={event=>{setUsername(event.target.value);setInvalid(current=>({...current,username:false}));}} autoComplete="username" placeholder="请输入用户名" required aria-invalid={invalid.username||undefined} aria-describedby={invalid.username?'login-username-hint':undefined} autoFocus/>
            </div>
            {invalid.username && <p className="sl-hint" id="login-username-hint">请输入用户名</p>}
          </div>
          <div className="sl-field">
            <label htmlFor="login-password">密码</label>
            <div className={'sl-control sl-password'+(invalid.password?' sl-invalid':'')}>
              <input id="login-password" ref={passwordRef} type={visible?'text':'password'} value={password} onChange={event=>{setPassword(event.target.value);setInvalid(current=>({...current,password:false}));}} autoComplete="current-password" placeholder="请输入密码" required aria-invalid={invalid.password||undefined} aria-describedby={invalid.password?'login-password-hint':undefined}/>
              <button className="sl-toggle" type="button" aria-pressed={visible} aria-label={visible?'隐藏密码':'显示密码'} onClick={()=>setVisible(current=>!current)}>{visible?'隐藏':'显示'}</button>
            </div>
            {invalid.password && <p className="sl-hint" id="login-password-hint">请输入密码</p>}
          </div>
          <button className="sl-submit" type="submit" disabled={submitting} aria-busy={submitting}>{submitting&&<span className="sl-spinner" aria-hidden="true"/>}{submitting?'登录中…':'登录'}</button>
        </form>
        <div className="sl-footnote">仅限授权用户访问</div>
      </section>
    </main>
  );
}
