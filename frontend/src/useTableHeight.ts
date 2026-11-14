import { useLayoutEffect, useState } from 'react';

/** Numeric body height for antd virtual tables, below their actual page offset. */
export function useTableHeight() {
  const [tableElement, tableRef] = useState<HTMLElement | null>(null);
  const [tableHeight, setTableHeight] = useState(360);
  useLayoutEffect(() => {
    if (!tableElement) return;
    const measure = () => {
      const top = Math.max(0, tableElement.getBoundingClientRect().top);
      const header = tableElement.querySelector('.ant-table-thead');
      const headerHeight = header?.getBoundingClientRect().height || 32;
      // Leave room for the horizontal scrollbar and the content's bottom padding.
      setTableHeight(Math.max(360, Math.floor(window.innerHeight - top - headerHeight - 24)));
    };
    measure();
    window.addEventListener('resize', measure);
    // Toolbar/summary wrapping and conditional notices can move the table too.
    const observer = new ResizeObserver(measure);
    observer.observe(tableElement.parentElement ?? tableElement);
    return () => {
      window.removeEventListener('resize', measure);
      observer.disconnect();
    };
  }, [tableElement]);
  return { tableRef, tableHeight };
}
