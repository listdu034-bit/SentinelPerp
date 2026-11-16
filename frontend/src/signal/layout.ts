import { useLayoutEffect, useState } from 'react';

export type SignalLayout = 'inline' | 'full' | 'priority' | 'phone';
export const layoutForWidth = (width: number): SignalLayout => width >= 1440 ? 'inline' : width >= 1040 ? 'full' : width >= 700 ? 'priority' : 'phone';

export function tableGrid(columns: string[]) {
  return {
    template: columns.map(id => id === 'rank' ? '44px' : id === 'symbol' ? 'minmax(150px,1.3fr)' : id === 'acceleration' ? 'minmax(112px,1fr)' : 'minmax(88px,1fr)').join(' '),
    minWidth: columns.reduce((sum, id) => sum + (id === 'rank' ? 44 : id === 'symbol' ? 150 : id === 'acceleration' ? 112 : 88), 0),
  };
}

/** Measure the page content box: shell sidebar/padding never count as table space. */
export function useContainerWidth() {
  const [element, containerRef] = useState<HTMLDivElement | null>(null);
  const [width, setWidth] = useState<number | null>(null);
  useLayoutEffect(() => {
    if (!element) return;
    const padding = getComputedStyle(element);
    const horizontalPadding = (parseFloat(padding.paddingLeft) || 0) + (parseFloat(padding.paddingRight) || 0);
    setWidth(Math.max(0, element.clientWidth - horizontalPadding));
    const observer = new ResizeObserver(entries => {
      const entry = entries.find(entry => entry.target === element);
      if (entry) setWidth(Math.max(0, entry.contentRect.width));
    });
    observer.observe(element, { box: 'content-box' });
    return () => observer.disconnect();
  }, [element]);
  return { containerRef, width };
}

/** Shared content-width tiers for compact board grids. */
export const boardLayoutForWidth = (width: number) => width >= 1200 ? 'wide' : width >= 700 ? 'medium' : 'phone';
