import { useEffect, useMemo, useState } from 'react';
import * as Dialog from '@radix-ui/react-dialog';
import { flexRender, getCoreRowModel, useReactTable, type ColumnDef } from '@tanstack/react-table';
import { MarketCell, clockMinute } from './marketCells';
import type { MinuteRow } from './marketData';

function minuteFields(unit: '张' | '币') {
  return [
    ['time','时间'],['price_close','收盘'],['volume_usd','成交额'],['delta_usd','净流入'],
    ['oi',`持仓（${unit}）`],['obi_10bps','OBI 10bps'],['spread_bps','点差 bps'],
    ['liquidations','清算 多 / 空'],['basis_mark_index_bps','基差 bps'],['quality','质量'],
  ] as const;
}
const priority = new Set(['time','price_close','volume_usd','delta_usd','quality']);
export function MarketMinutes({rows,phone,unit='张'}:{rows:MinuteRow[];phone:boolean;unit?:'张'|'币'}) {
  const [limit,setLimit] = useState(60),[selected,setSelected] = useState<MinuteRow>();
  // Reset on prop transitions only. Even same-value passive setters enqueue
  // DefaultLane work in React 18, which a later sync parent render can replay.
  useEffect(()=>{
    if(limit!==60)setLimit(60);
    if(selected!==undefined)setSelected(undefined);
  },[rows[0]?.symbol]);
  useEffect(()=>{if(!phone&&selected!==undefined)setSelected(undefined);},[phone]);
  const fields=useMemo(()=>minuteFields(unit),[unit]);
  const columns=useMemo<ColumnDef<MinuteRow>[]>(()=>fields.filter(([id])=>!phone||priority.has(id)).map(([id,label])=>({
    id,header:label,cell:({row})=><MarketCell row={row.original} field={id} phone={phone}/>,
  })),[fields,phone]);
  const data=useMemo(()=>rows.slice(0,limit),[rows,limit]);
  // This table has no pagination; internal resets must not schedule renders.
  const table=useReactTable({data,columns,autoResetPageIndex:false,getCoreRowModel:getCoreRowModel()});
  return <section className="sg-panel mk-minutes" aria-label="分钟结果"><header className="mk-card-heading"><h2>分钟结果</h2><span>market_features_1m · 最新在上 · 只展示 final 与待定行，状态不混为 0</span></header>
    <div className="mk-table-scroll"><table className="mk-minute-table"><thead>{table.getHeaderGroups().map(group=><tr key={group.id}>{group.headers.map(header=><th key={header.id} scope="col">{flexRender(header.column.columnDef.header,header.getContext())}</th>)}</tr>)}</thead>
      <tbody>{table.getRowModel().rows.map(row=><tr key={row.original.time} data-minute={row.original.time} tabIndex={phone?0:undefined} onClick={()=>phone&&setSelected(row.original)} onKeyDown={event=>{if(phone&&event.target===event.currentTarget&&(event.key==='Enter'||event.key===' ')){event.preventDefault();setSelected(row.original);}}} aria-label={phone?'查看 '+clockMinute(row.original.time)+' 分钟全部字段':undefined}>{row.getVisibleCells().map(cell=><td key={cell.id}>{flexRender(cell.column.columnDef.cell,cell.getContext())}</td>)}</tr>)}</tbody>
    </table></div>
    {!rows.length && <p className="mk-empty">暂无分钟结果</p>}
    {rows.length>limit && <button className="sg-button mk-more" onClick={()=>setLimit(value=>value+60)}>显示更多（剩余 {rows.length-limit}）</button>}
    <Dialog.Root open={phone&&!!selected} onOpenChange={open=>{if(!open)setSelected(undefined);}}><Dialog.Portal><Dialog.Overlay className="sg mk-sheet-overlay"/><Dialog.Content className="sg mk-minute-sheet"><Dialog.Title>分钟结果 {selected?clockMinute(selected.time):''}</Dialog.Title><Dialog.Description>{selected?.symbol} · {selected?.time} · 全部字段</Dialog.Description><Dialog.Close asChild><button className="sg-button mk-sheet-close" aria-label="关闭分钟结果">×</button></Dialog.Close>
      {selected && <dl className="mk-all-fields">{Object.keys(selected).map(field=><div key={field}><dt>{fields.find(([id])=>id===field)?.[1]??field}</dt><dd><MarketCell row={selected} field={field}/></dd></div>)}</dl>}
    </Dialog.Content></Dialog.Portal></Dialog.Root>
  </section>;
}
