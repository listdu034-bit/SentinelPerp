import { useEffect, useRef, useState } from 'react';
import * as Tooltip from '@radix-ui/react-tooltip';
import * as Dialog from '@radix-ui/react-dialog';
import { isAxiosError } from 'axios';
import { Link, useNavigate } from 'react-router-dom';
import { demoMode } from '../m2';
import { errorMessage } from '../api';
import { compareRows, metrics, p95, useCrossSection, type CrossSectionRow, type FocusWindow } from '../screener';
import { Inspector } from '../signal/Inspector';
import { Pulse } from '../signal/Pulse';
import { TimeControl, Windows, SortControl } from '../signal/Controls';
import { SignalTable, type Sort } from '../signal/Table';
import { Icon, SymbolLink, Value, Unavailable } from '../signal/Value';
import { localMinute } from '../signal/data';
import { layoutForWidth, useContainerWidth } from '../signal/layout';
import '@fontsource/inter/latin-400.css';
import '@fontsource/inter/latin-500.css';
import '@fontsource/inter/latin-600.css';
import '@fontsource/jetbrains-mono/latin-400.css';
import '@fontsource/jetbrains-mono/latin-500.css';
import '@fontsource/jetbrains-mono/latin-600.css';
import '../signal/signal.css';

export const unavailableSums = '24h/72h 成交与清算窗口和需第二步小时汇总，暂不提供';
export default function Screener() {
  const { containerRef, width } = useContainerWidth();
  const layout = width === null ? 'measuring' : layoutForWidth(width);
  const phone = layout === 'phone', inline = layout === 'inline';
  const navigate = useNavigate();
  const [focus, setFocus] = useState<FocusWindow>('1h'), [time, setTime] = useState<string>();
  const [search, setSearch] = useState(''), [searchOpen, setSearchOpen] = useState(false);
  const [sort, setSort] = useState<Sort>({ id: 'price', order: 'descend' });
  const [selectedSymbol, setSelectedSymbol] = useState<string>(), [sheetOpen, setSheetOpen] = useState(false), [limit, setLimit] = useState(60);
  const searchRef = useRef<HTMLInputElement>(null);
  const query = useCrossSection(time, focus);
  const all = query.data ?? [];
  const fields = metrics(focus), sortMetric = fields.find(metric => metric.id === sort.id) ?? fields[0];
  const rows = all.filter(row => row.symbol.toLowerCase().includes(search.trim().toLowerCase())).sort((a, b) => compareRows(a, b, sortMetric, sort.order));
  const selected = rows.find(row => row.symbol === selectedSymbol) ?? rows.find(row => row.symbol === 'BTC-USDT-SWAP') ?? rows[0];
  const pointTime = selected?.time;
  const sheetVisible = width !== null && !inline && sheetOpen && !!selected && !query.isPending && !query.isError;
  const scales = Object.fromEntries(fields.filter(metric => metric.bar).map(metric => [metric.id, p95(all, metric)]));
  useEffect(() => { if (searchOpen) searchRef.current?.focus(); }, [searchOpen]);
  useEffect(() => {
    const shortcut = (event: KeyboardEvent) => {
      if (event.key !== '/' || event.ctrlKey || event.metaKey || event.altKey || sheetVisible || (event.target instanceof HTMLElement && event.target.closest('input,textarea,select,[contenteditable="true"]'))) return;
      event.preventDefault(); setSearchOpen(true); searchRef.current?.focus();
    };
    globalThis.window.addEventListener('keydown', shortcut);
    return () => globalThis.window.removeEventListener('keydown', shortcut);
  }, [sheetVisible]);
  const choose = (row: CrossSectionRow, open = true) => { setSelectedSymbol(row.symbol); if (!inline && open) setSheetOpen(true); };
  const openMarket = (row: CrossSectionRow) => navigate(`/markets/${encodeURIComponent(row.symbol)}`);
  const pinnedTime = (next?: string) => { setTime(next); setSheetOpen(false); setLimit(60); };
  const notFound = query.isError && isAxiosError(query.error) && query.error.response?.status === 404;
  const searchInput = <label className="sg-search"><Icon kind="search" /><input ref={searchRef} aria-label="搜索合约" placeholder="搜索合约 /" value={search} onChange={event => { setSearch(event.target.value); setLimit(60); }} /></label>;
  return <Tooltip.Provider delayDuration={180}><div className={`sg sg-page sg-layout-${layout}`} ref={containerRef} data-layout={layout}>
    {demoMode && <p className="sg-demo" role="status">演示模式 · 所有数据为模拟结果</p>}
    <header className="sg-title-row"><div className="sg-title"><h1>市场截面</h1><p>OKX USDT 永续 · 每分钟最终结果 · <span className="sg-number">{localMinute(all[0]?.time ?? time)}</span>（本地时间）</p></div><div className="sg-title-controls">{!phone && <Windows value={focus} onChange={value => { setFocus(value); setSort({ id: 'price', order: 'descend' }); setLimit(60); }} />}<TimeControl time={time} onChange={pinnedTime} />{!phone && searchInput}</div></header>
    {phone && <Windows value={focus} onChange={value => { setFocus(value); setSort({ id: 'price', order: 'descend' }); setLimit(60); }} />}
    {query.isPending || width === null ? <div className="sg-page-skeleton sg-panel" role="status" aria-label="加载市场截面"><i /><i /><i /></div> : <>
      {query.isError ? <div className="sg-inline-error sg-panel" role="alert"><p>{notFound ? '最近 30 分钟没有已 final 的特征分钟，采集或计算可能中断' : errorMessage(query.error)}</p>{notFound ? <Link to="/status">系统状态</Link> : <button className="sg-button" onClick={() => void query.refetch()}>重试</button>}</div> : <>
        <Pulse rows={all} window={focus} phone={phone} />
        {phone && <><div className="sg-phone-controls"><SortControl sort={sort} onChange={setSort} window={focus} /><button className="sg-button sg-search-toggle" aria-label={searchOpen ? '关闭搜索' : '打开搜索'} aria-expanded={searchOpen} onClick={() => { setSearchOpen(value => !value); if (searchOpen) setSearch(''); }}><Icon kind="search" /></button></div>{searchOpen && searchInput}</>}
        <div className="sg-workspace">
          {phone ? <section className="sg-cards" aria-label="市场截面列表">{rows.slice(0, limit).map(row => <article className="sg-card" key={row.symbol} data-symbol={row.symbol} onClick={() => choose(row)}>
            <div className="sg-card-main"><SymbolLink row={row} /><span className="sg-card-price"><Value row={row} metric={fields[0]} heat phone scale={scales.price} /></span></div>
            <button className="sg-card-grid" aria-label={`查看 ${row.symbol} 合约透视`}>{[['oi', 'OI'], ['acceleration', '加速度'], ['volume', '成交'], ['delta', '净流入']].map(([id, label]) => { const metric = fields.find(metric => metric.id === id); return <span key={id}><small>{label}</small>{metric ? <Value row={row} metric={metric} focusable={false} /> : <Unavailable focusable={false} />}</span>; })}</button>
          </article>)}{!rows.length && <div className="sg-panel sg-empty">该分钟没有特征数据</div>}{rows.length > limit && <button className="sg-button sg-more" onClick={() => setLimit(value => value + 60)}>显示更多（剩余 {rows.length - limit}）</button>}<p className="sg-list-note">按{sortMetric.title}{sort.order === 'descend' ? '降' : '升'}序 · {Math.min(limit, rows.length)}/{all.length} · 非有效值始终排在末尾</p></section> : <SignalTable rows={rows} window={focus} priority={layout === 'priority'} selected={selected?.symbol} onSelect={choose} onEnter={row => inline ? openMarket(row) : choose(row)} sort={sort} onSort={setSort} scales={scales} total={all.length} />}
          {inline && selected && pointTime && <aside className="sg-panel sg-inspector-panel"><Inspector selected={selected} time={pointTime} window={focus} /></aside>}
        </div>
      </>}
    </>}
    <Dialog.Root open={sheetVisible} onOpenChange={setSheetOpen}><Dialog.Portal><Dialog.Overlay className="sg sg-sheet-overlay" /><Dialog.Content className={`sg sg-sheet ${phone ? 'sg-sheet-phone' : ''}`} onKeyDown={event => { if (event.key === 'Enter' && selected && !(event.target as HTMLElement).closest('a,button,input')) { event.preventDefault(); openMarket(selected); } }}><Dialog.Title className="sg-sr-only">合约透视</Dialog.Title><Dialog.Description className="sg-sr-only">查看所有窗口、资金费率分位及隐藏指标</Dialog.Description><Dialog.Close asChild><button className="sg-button sg-sheet-close" aria-label="关闭合约透视"><Icon kind="close" /></button></Dialog.Close>{selected && pointTime && <Inspector selected={selected} time={pointTime} window={focus} />}</Dialog.Content></Dialog.Portal></Dialog.Root>
  </div></Tooltip.Provider>;
}
