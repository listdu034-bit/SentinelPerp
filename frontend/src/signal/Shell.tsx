import { useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from 'react';
import * as Dialog from '@radix-ui/react-dialog';
import * as Popover from '@radix-ui/react-popover';
import { Link, useLocation } from 'react-router-dom';
import ConnectionStatus from '../components/ConnectionStatus';
import './tokens.css';
import './shell.css';

const groups = [
  { label: '市场', items: [
    { path: '/desk', label: '交易台', title: '交易台' },
    { path: '/picks', label: '选币记录', title: '选币记录' },
    { path: '/screener', label: '截面', title: '市场截面' },
    { path: '/rankings', label: '榜单', title: '榜单' },
    { path: '/movers', label: '异动', title: '异动记录' },
    { path: '/markets/BTC-USDT-SWAP', label: '合约', title: '市场详情' },
  ] },
  { label: '分析', items: [
    { path: '/library', label: '特征库', title: '特征库' },
    { path: '/opportunities', label: '机会', title: '机会' },
    { path: '/opportunity-model', label: '回测', title: '机会模型 · 回测与实测' },
  ] },
  { label: '交易', items: [
    { path: '/account', label: '账户', title: '账户' },
  ] },
  { label: '系统', items: [
    { path: '/status', label: '系统状态', title: '系统状态' },
    { path: '/quality', label: '数据质量', title: '数据质量' },
    { path: '/settings', label: '设置', title: '设置' },
  ] },
];
const primary = groups.slice(0, -1).flatMap(group => group.items);
const system = groups[groups.length - 1].items;
const activePath = (path: string, pathname: string) => path.startsWith('/markets/') ? pathname === '/markets' || pathname.startsWith('/markets/') : path === pathname || (path === '/library' && pathname.startsWith('/library/'));
const subscribe = (listener: () => void) => {
  const media = window.matchMedia('(min-width: 900px)');
  media.addEventListener('change', listener);
  return () => media.removeEventListener('change', listener);
};
const getWide = () => window.matchMedia('(min-width: 900px)').matches;

export function ShellSkeleton() {
  return <div className="shell-loading" role="status" aria-label="加载页面"><span className="shell-sr-only">加载中</span><i /><i /><i /></div>;
}
export function MissingPage() {
  return <section className="shell-missing"><h2>页面不存在</h2><Link to="/status">返回系统状态</Link></section>;
}
function Wordmark({ navigate }: { navigate?: () => void }) {
  return <Link to="/desk" className="shell-wordmark" aria-label="SENTINEL/PERP" onClick={navigate}>SENTINEL<span>/PERP</span></Link>;
}
export default function Shell({ username, loggingOut, logoutError, onLogout, children }: {
  username: string; loggingOut: boolean; logoutError: string; onLogout: () => Promise<void>; children: ReactNode;
}) {
  const { pathname } = useLocation();
  const wide = useSyncExternalStore(subscribe, getWide, () => true);
  const [menuOpen, setMenuOpen] = useState(false), [systemOpen, setSystemOpen] = useState(false), [accountOpen, setAccountOpen] = useState(false);
  const systemRef = useRef<HTMLDivElement>(null), focusLast = useRef(false);
  useEffect(() => { setMenuOpen(false); setSystemOpen(false); setAccountOpen(false); }, [pathname]);
  useEffect(() => { if (wide) setMenuOpen(false); }, [wide]);
  const current = groups.flatMap(group => group.items).find(item => activePath(item.path, pathname));
  const systemActive = system.some(item => item.path === pathname);
  const closeNavigation = () => { setMenuOpen(false); setSystemOpen(false); };
  const navLink = (item: typeof primary[number], full = false, menuItem = false) => <Link key={item.path} to={item.path} role={menuItem ? 'menuitem' : undefined} aria-current={activePath(item.path, pathname) ? 'page' : undefined} onClick={closeNavigation} className={full ? 'shell-sheet-link' : 'shell-nav-link'}>{full ? item.title : item.label}</Link>;
  const logoutButton = <button className="shell-action" aria-label="退出登录" aria-busy={loggingOut} disabled={loggingOut} onClick={() => void onLogout()}>{loggingOut ? '退出中…' : '退出登录'}</button>;
  const error = logoutError ? <div className="shell-logout-error" role="alert"><strong>退出登录失败</strong><span>{logoutError}</span></div> : null;
  return <div className="sg-shell">
    <header className="shell-bar"><div className="shell-bar-inner">
      <Wordmark navigate={closeNavigation} />
      {wide && <nav className="shell-primary" aria-label="主导航">{primary.map(item => navLink(item))}
        <Popover.Root open={systemOpen} onOpenChange={setSystemOpen}><Popover.Trigger asChild><button className={`shell-nav-link ${systemActive ? 'is-active' : ''}`} aria-label="系统" aria-current={systemActive ? 'page' : undefined} onKeyDown={event => { if (event.key === 'ArrowDown' || event.key === 'ArrowUp') { event.preventDefault(); focusLast.current = event.key === 'ArrowUp'; setSystemOpen(true); } }}>系统 <span aria-hidden="true">▾</span></button></Popover.Trigger><Popover.Portal><Popover.Content role="menu" aria-label="系统导航" className="shell-popover shell-system-menu" ref={systemRef} sideOffset={0} align="start"
          onOpenAutoFocus={event => { event.preventDefault(); const links = systemRef.current?.querySelectorAll<HTMLAnchorElement>('[role="menuitem"]'); links?.[focusLast.current ? links.length - 1 : 0]?.focus(); focusLast.current = false; }}
          onKeyDown={event => { const links = [...(systemRef.current?.querySelectorAll<HTMLAnchorElement>('[role="menuitem"]') ?? [])]; const index = links.indexOf(document.activeElement as HTMLAnchorElement); if (['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(event.key)) { event.preventDefault(); const next = event.key === 'Home' ? 0 : event.key === 'End' ? links.length - 1 : (index + (event.key === 'ArrowDown' ? 1 : -1) + links.length) % links.length; links[next]?.focus(); } }}>
          {system.map(item => navLink(item, false, true))}
        </Popover.Content></Popover.Portal></Popover.Root>
      </nav>}
      <div className="shell-right"><ConnectionStatus showClock={wide} compact={!wide} />
        {wide ? <Popover.Root open={accountOpen} onOpenChange={setAccountOpen}><Popover.Trigger asChild><button className="shell-account-pill" aria-label={`账户 ${username}`} title={username}><span>{username}</span></button></Popover.Trigger><Popover.Portal><Popover.Content className="shell-popover shell-account-popover" sideOffset={8} align="end">{logoutButton}</Popover.Content></Popover.Portal></Popover.Root> : <button className="shell-menu-button" aria-label="打开导航" aria-expanded={menuOpen} onClick={() => setMenuOpen(true)}><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.5" aria-hidden="true"><path d="M4 6h16M4 12h16M4 18h16" /></svg></button>}
      </div>
    </div></header>
    <main className="shell-content">
      {current?.path !== '/desk' && current?.path !== '/picks' && current?.path !== '/screener' && current?.path !== '/rankings' && current?.path !== '/movers' && current?.path !== '/status' && current?.path !== '/quality' && current?.path !== '/opportunity-model' && current?.path !== '/opportunities' && current?.path !== '/account' && !pathname.startsWith('/markets/') && <div className="shell-title-row"><h1>{current?.title ?? 'SentinelPerp'}</h1></div>}
      {!menuOpen && error}
      {children}
    </main>
    <Dialog.Root open={!wide && menuOpen} onOpenChange={setMenuOpen}><Dialog.Portal><Dialog.Overlay className="shell-sheet-overlay" /><Dialog.Content className="shell-sheet"><Dialog.Title className="shell-sr-only">导航</Dialog.Title><Dialog.Description className="shell-sr-only">市场、分析、交易和系统页面导航</Dialog.Description><div className="shell-sheet-heading"><Wordmark navigate={closeNavigation} /><Dialog.Close asChild><button className="shell-menu-button" aria-label="关闭导航">×</button></Dialog.Close></div><nav className="shell-sheet-nav" aria-label="移动导航">{groups.map(group => <section key={group.label}><h2>{group.label}</h2>{group.items.map(item => navLink(item, true))}</section>)}</nav><div className="shell-sheet-account"><span>{username}</span>{error}{logoutButton}</div></Dialog.Content></Dialog.Portal></Dialog.Root>
  </div>;
}
