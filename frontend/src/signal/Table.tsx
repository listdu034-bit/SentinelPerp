import { useMemo, useRef, type ReactNode } from 'react';
import { flexRender, getCoreRowModel, useReactTable, type ColumnDef, type SortingState } from '@tanstack/react-table';
import { useVirtualizer } from '@tanstack/react-virtual';
import { metrics, validValue, type CrossSectionRow, type FocusWindow } from '../screener';
import { useTableHeight } from '../useTableHeight';
import { FinalRing, SymbolLink, Value } from './Value';
import { tableGrid } from './layout';

export interface Sort { id: string; order: 'ascend' | 'descend' }
export function SignalTable({ rows, window, priority, selected, onSelect, onEnter, sort, onSort, scales, total, empty }: {
  rows: CrossSectionRow[]; window: FocusWindow; priority: boolean; selected?: string;
  onSelect: (row: CrossSectionRow, open?: boolean) => void; onEnter: (row: CrossSectionRow) => void;
  sort: Sort; onSort: (sort: Sort) => void; scales: Record<string, number>; total: number; empty?: ReactNode;
}) {
  const scrollRef = useRef<HTMLDivElement>(null);
  const { tableRef, tableHeight } = useTableHeight('.sg-table-head', '.sg-table-footer');
  const fields = useMemo(()=>metrics(window).filter(metric => !priority || !metric.hidden),[window,priority]);
  const columns = useMemo<ColumnDef<CrossSectionRow>[]>(()=>[
    { id: 'rank', header: '#', size: 44, minSize: 44, maxSize: 44, enableSorting: false, cell: cell => String(cell.row.index + 1).padStart(3, '0') },
    { id: 'symbol', header: '合约', minSize: 150, enableSorting: false, cell: cell => <SymbolLink row={cell.row.original} tabIndex={-1} /> },
    ...fields.map(metric => ({ id: metric.id, header: metric.title, minSize: metric.id === 'acceleration' ? 112 : 88, accessorFn: (row: CrossSectionRow) => validValue(row, metric), enableSorting: true, cell: (cell: { row: { original: CrossSectionRow } }) => <Value row={cell.row.original} metric={metric} heat={!!metric.bar} scale={scales[metric.id]} focusable={false} /> })),
  ],[fields,scales]);
  const sorting = useMemo<SortingState>(()=>[{ id: sort.id, desc: sort.order === 'descend' }],[sort.id,sort.order]);
  const state = useMemo(()=>({sorting}),[sorting]);
  // Sorting is manual and there is no pagination to reset on data changes.
  const table = useReactTable({ data: rows, columns, getCoreRowModel: getCoreRowModel(), manualSorting: true, autoResetPageIndex: false, enableMultiSort: false, state, enableSortingRemoval: false, sortDescFirst: true,
    onSortingChange: update => { const next = (typeof update === 'function' ? update(sorting) : update)[0]; onSort({ id: next?.id ?? 'price', order: next?.desc === false ? 'ascend' : 'descend' }); },
  });
  const model = table.getRowModel().rows;
  const virtual = useVirtualizer({ count: model.length, getScrollElement: () => scrollRef.current, estimateSize: () => 38, overscan: 10, scrollMargin: 36, initialRect: { width: 1000, height: tableHeight + 36 } });
  const items = virtual.getVirtualItems();
  const { template: grid, minWidth } = tableGrid(table.getAllLeafColumns().map(column => column.id));
  const selectedIndex = rows.findIndex(row => row.symbol === selected);
  return <section className="sg-panel sg-table-panel" ref={tableRef} aria-label="截面排名">
    <div className="sg-table-scroll" ref={scrollRef} role="grid" tabIndex={0} aria-label="市场截面表格，上下键选择，Enter打开合约" aria-rowcount={rows.length + 1} aria-colcount={columns.length}
      aria-activedescendant={items.some(item => item.index === selectedIndex) ? `sg-row-${selectedIndex}` : undefined}
      style={{ height: tableHeight + 36 }}
      onKeyDown={event => {
        if ((event.target as HTMLElement).closest('a,button')) return;
        if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
          event.preventDefault();
          const index = Math.max(0, Math.min(rows.length - 1, selectedIndex + (event.key === 'ArrowDown' ? 1 : -1)));
          if (rows[index]) { onSelect(rows[index], false); virtual.scrollToIndex(index, { align: 'auto' }); }
        } else if (event.key === 'Enter' && rows[selectedIndex]) { event.preventDefault(); onEnter(rows[selectedIndex]); }
      }}>
      <div className="sg-table-head" role="rowgroup" style={{ width: '100%', minWidth }}><div role="row" className="sg-grid-row" style={{ gridTemplateColumns: grid }}>
        {table.getHeaderGroups()[0].headers.map(header => <div key={header.id} role="columnheader" className={`sg-table-th ${header.id === 'rank' || header.id === 'symbol' ? `sg-sticky sg-col-${header.id}` : ''} ${header.column.getIsSorted() ? 'sg-current' : ''}`} aria-sort={header.column.getIsSorted() === 'asc' ? 'ascending' : header.column.getIsSorted() === 'desc' ? 'descending' : 'none'}>
          {header.column.getCanSort() ? <button tabIndex={-1} onClick={header.column.getToggleSortingHandler()}>{flexRender(header.column.columnDef.header, header.getContext())}{header.column.getIsSorted() ? header.column.getIsSorted() === 'desc' ? ' ▾' : ' ▴' : ''}</button> : flexRender(header.column.columnDef.header, header.getContext())}
        </div>)}
      </div></div>
      <div role="rowgroup" className="sg-table-body" style={{ height: virtual.getTotalSize(), width: '100%', minWidth }}>
        {items.map(item => { const row = model[item.index]; return <div key={row.original.symbol} role="row" aria-rowindex={item.index + 2} aria-selected={selected === row.original.symbol} id={`sg-row-${item.index}`} data-symbol={row.original.symbol} className={`sg-grid-row sg-data-row ${selected === row.original.symbol ? 'sg-row-selected' : ''}`} style={{ gridTemplateColumns: grid, transform: `translateY(${item.start - 36}px)` }} onClick={() => onSelect(row.original, true)}>
          {row.getVisibleCells().map(cell => <div role="gridcell" key={cell.id} className={`sg-table-cell ${cell.column.id === 'rank' || cell.column.id === 'symbol' ? `sg-sticky sg-col-${cell.column.id}` : 'sg-numeric-cell'}`}>{flexRender(cell.column.columnDef.cell, cell.getContext())}</div>)}
        </div>; })}
      </div>
      {!rows.length && empty}
    </div>
    <footer className="sg-table-footer"><div className="sg-legend"><span className="sg-tag">缺失</span><span className="sg-tag">不全 n/W</span><span className="sg-tag sg-tag-warning">过期</span><span className="sg-tag sg-tag-warning">无效</span><span className="sg-tag sg-tag-warning">基期0</span><span>非有效值不参与排序与统计，始终排在末尾</span><span className="sg-ring-legend"><FinalRing final={false} />尚未 final</span></div><div className="sg-table-count">按{metrics(window).find(m => m.id === sort.id)?.title}{sort.order === 'descend' ? '降' : '升'}序 · {rows.length}/{total}</div></footer>
  </section>;
}
