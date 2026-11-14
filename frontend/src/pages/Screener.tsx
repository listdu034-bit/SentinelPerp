import { useState } from 'react';
import { Alert, Button, ConfigProvider, DatePicker, Empty, Grid, Input, List, Segmented, Select, Skeleton, Table, Tooltip } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import dayjs from 'dayjs';
import { isAxiosError } from 'axios';
import { Link } from 'react-router-dom';
import ContractName from '../components/ContractName';
import FeatureValue from '../components/FeatureValue';
import M2Notice from '../components/M2Notice';
import QueryNotice from '../components/QueryNotice';
import { percent, shortTime } from '../format';
import { useTableHeight } from '../useTableHeight';
import { compareRows, focusWindows, metrics, minuteIso, minutes, p95, summary, useCrossSection, type CrossSectionRow, type FocusWindow, type Metric } from '../screener';

export const unavailableSums = '24h/72h 成交与清算窗口和需第二步小时汇总，暂不提供';
export default function Screener() {
  // Local breakpoint tokens match this page's approved 700 / 1100px boundaries.
  return <ConfigProvider theme={{ token: { screenSMMax: 699, screenMD: 700, screenMDMin: 700, screenLGMax: 1099, screenXL: 1100, screenXLMin: 1100 } }}><ScreenerView /></ConfigProvider>;
}
export function ScreenerView() {
  const screens = Grid.useBreakpoint();
  const { tableRef, tableHeight } = useTableHeight();
  const phone = screens.md === false, tablet = !phone && screens.xl === false;
  const [w, setW] = useState<FocusWindow>('1h');
  const [time, setTime] = useState<string>();
  const [search, setSearch] = useState('');
  const [sort, setSort] = useState<{ id: string; order: 'ascend' | 'descend' }>({ id: 'price', order: 'descend' });
  const [limit, setLimit] = useState(60);
  const [expanded, setExpanded] = useState<string[]>([]);
  const query = useCrossSection(time, w);
  const fields = metrics(w), short = minutes[w] <= 360;
  const rows = (query.data ?? []).filter(row => row.symbol.toLowerCase().includes(search.trim().toLowerCase()));
  const sorted = [...rows].sort((a, b) => compareRows(a, b, fields.find(m => m.id === sort.id) ?? fields[0], sort.order));
  const stats = summary(rows, w);
  const scales = Object.fromEntries(fields.filter(m => m.bar).map(m => [m.id, p95(rows, m)]));
  const countLabel = (count: number) => count === rows.length ? '' : `（有效 ${count}）`;
  const value = (row: CrossSectionRow, m: Metric) => <FeatureValue row={row} metric={m} scale={scales[m.id]} />;
  const contract = (row: CrossSectionRow) => <span className="screener-contract"><Link aria-label={row.symbol} to={`/markets/${encodeURIComponent(row.symbol)}`}><ContractName symbol={row.symbol} compactOnMobile /></Link>{!row.is_final && <Tooltip title="该分钟尚未 final，数值可能修订"><span className="screener-final-dot" role="img" aria-label="该分钟尚未 final，数值可能修订" /></Tooltip>}</span>;
  const details = (row: CrossSectionRow) => <div className="screener-details">{fields.filter(m => m.hidden).map(m => <div key={m.id}><span>{m.title}</span>{value(row, m)}</div>)}</div>;
  const columns: ColumnsType<CrossSectionRow> = [
    { title: '合约', key: 'symbol', width: tablet ? 132 : 162, fixed: 'left', render: (_, row) => contract(row) },
    ...fields.filter(m => !tablet || !m.hidden).map(m => ({
      title: m.title, key: m.id, width: m.id === 'acceleration' ? 155 : tablet ? 105 : 132,
      align: 'right' as const, className: 'numeric', sorter: true,
      sortOrder: sort.id === m.id ? sort.order : null,
      render: (_: unknown, row: CrossSectionRow) => value(row, m),
    })),
  ];
  const changeTime = (next?: string) => { setTime(next); setExpanded([]); setLimit(60); };
  const notFound = query.isError && isAxiosError(query.error) && query.error.response?.status === 404;
  const totalText = (stat: { count: number; value: number | undefined }, id: string) => stat.value === undefined ? '—' : fields.find(m => m.id === id)!.format(stat.value);
  return <div className={`screener-page ${phone ? 'screener-phone' : ''}`}>
    <M2Notice />
    <div className="toolbar screener-toolbar">
      <div className="screener-windows"><Segmented aria-label="截面窗口" value={w} options={[...focusWindows]} onChange={next => { setW(next as FocusWindow); setSort({ id: 'price', order: 'descend' }); setLimit(60); setExpanded([]); }} /></div>
      <span className="note">{time ? '历史分钟' : '跟随最新'}</span>
      <DatePicker aria-label="历史分钟" className="screener-date" value={time ? dayjs(time) : null} placeholder="选择历史分钟" showTime={{ format: 'HH:mm' }} format="YYYY-MM-DD HH:mm" showNow={false}
        disabledDate={date => date.startOf('day').isAfter(dayjs().startOf('day'))}
        disabledTime={date => date?.isSame(dayjs(), 'day') ? { disabledHours: () => Array.from({ length: 24 }, (_, i) => i).filter(i => i > dayjs().hour()), disabledMinutes: hour => hour === dayjs().hour() ? Array.from({ length: 60 }, (_, i) => i).filter(i => i > dayjs().minute()) : [] } : {}}
        onChange={date => { if (!date) changeTime(); else if (date.startOf('minute').valueOf() <= Date.now()) changeTime(minuteIso(date.toDate())); }} />
      {time && <Button onClick={() => changeTime()}>回到最新</Button>}
      <Input.Search aria-label="搜索合约" className="screener-search" placeholder="搜索合约" value={search} allowClear onChange={e => { setSearch(e.target.value); setLimit(60); }} />
      {phone && <div className="screener-sort"><label htmlFor="screener-sort">排序</label><Select id="screener-sort" aria-label="排序" value={sort.id} options={fields.map(m => ({ value: m.id, label: m.title }))} onChange={id => setSort({ ...sort, id })} /><Button aria-label={sort.order === 'descend' ? '切换为升序' : '切换为降序'} onClick={() => setSort({ ...sort, order: sort.order === 'descend' ? 'ascend' : 'descend' })}>{sort.order === 'descend' ? '降序 ↓' : '升序 ↑'}</Button></div>}
      <span className="note screener-snapshot">{shortTime(query.data?.[0]?.time ?? time)}（本地时间） · {rows.length} 合约 · {rows.filter(r => r.is_final).length} 已 final{!time && ' · 每分钟刷新'}</span>
      {!short && <span className="note">{unavailableSums}</span>}
    </div>
    <p className="note">缺失 · 不全 n/W · 过期 · 无效 · 基期0 — 非有效值不参与排序与统计，始终排在末尾</p>
    {notFound ? <Alert type="warning" showIcon message="最近 30 分钟没有已 final 的特征分钟，采集或计算可能中断" description={<Link to="/status">系统状态</Link>} /> : <QueryNotice query={query} />}
    {query.isPending ? <Skeleton active /> : !query.isError && <>
      <div className="metric-strip" aria-label="截面统计">
        <div><span>上涨 / 下跌{countLabel(stats.priceCount)}</span><b className="numeric"><span className="up">{stats.up}</span> / <span className="down">{stats.down}</span></b></div>
        <div><span>中位涨跌{countLabel(stats.priceCount)}</span><b className="numeric">{percent(stats.median)}</b></div>
        <div><span>OI 增加{countLabel(stats.oiCount)}</span><b className="numeric">{stats.oiUp}</b></div>
        {short && ([['volume', '成交额', stats.volume], ['longLiq', '多头清算', stats.longLiq], ['shortLiq', '空头清算', stats.shortLiq]] as const).map(([id, label, stat]) => <div key={id}><span>{label}{countLabel(stat.count)}</span><b className="numeric">{totalText(stat, id)}</b></div>)}
      </div>
      {phone ? <List className="panel screener-list" locale={{ emptyText: '该分钟没有特征数据' }} dataSource={sorted.slice(0, limit)} rowKey="symbol" renderItem={row => <List.Item data-symbol={row.symbol}>
        <div className="screener-card-main">{contract(row)}<strong>{value(row, fields[0])}</strong></div>
        <div className="screener-card-metrics">{fields.filter(m => ['oi', 'acceleration', 'volume', 'delta'].includes(m.id)).map(m => <span key={m.id}><small>{({ oi: 'OI', acceleration: '加速度', volume: '成交', delta: '净流入' } as Record<string, string>)[m.id]}</small>{value(row, m)}</span>)}</div>
        <Button type="text" className="screener-expand" aria-expanded={expanded.includes(row.symbol)} aria-label={`${expanded.includes(row.symbol) ? '收起' : '展开'} ${row.symbol} 深度与清算`} onClick={() => setExpanded(prev => prev.includes(row.symbol) ? prev.filter(s => s !== row.symbol) : [...prev, row.symbol])}>{expanded.includes(row.symbol) ? '收起' : '深度与清算'} {expanded.includes(row.symbol) ? '−' : '+'}</Button>
        {expanded.includes(row.symbol) && details(row)}
      </List.Item>} footer={sorted.length > limit ? <Button block onClick={() => setLimit(v => v + 60)}>显示更多（剩余 {sorted.length - limit}）</Button> : undefined} /> : <section className="panel" ref={tableRef}><Table<CrossSectionRow> size="small" virtual sticky rowKey="symbol" pagination={false} dataSource={sorted} columns={columns}
        scroll={{ x: tablet ? short ? 750 : 600 : short ? 1380 : 1000, y: tableHeight }} locale={{ emptyText: <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="该分钟没有特征数据" /> }}
        expandable={tablet ? { expandedRowRender: details, expandedRowKeys: expanded, onExpandedRowsChange: keys => setExpanded(keys as string[]), columnWidth: 36 } : undefined}
        onChange={(_, __, sorter) => { const s = Array.isArray(sorter) ? sorter[0] : sorter; setSort({ id: s.order ? String(s.columnKey) : 'price', order: s.order ?? 'descend' }); }} /></section>}
    </>}
  </div>;
}
