// @vitest-environment jsdom
import { act, cleanup, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { useTableHeight } from './useTableHeight';

const originalHeight = window.innerHeight;
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  Object.defineProperty(window, 'innerHeight', { configurable: true, value: originalHeight });
});
function Fixture() {
  const { tableRef, tableHeight } = useTableHeight();
  return <div><section ref={tableRef}><div className="ant-table-thead" /><output aria-label="table height">{tableHeight}</output></section></div>;
}
it('uses the real top/header offsets, grows and shrinks on resize, and clamps at 360', () => {
  let top = 200;
  let resized: ResizeObserverCallback;
  const disconnect = vi.fn();
  vi.stubGlobal('ResizeObserver', class {
    constructor(callback: ResizeObserverCallback) { resized = callback; }
    observe() {}
    disconnect = disconnect;
  });
  vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockImplementation(function (this: HTMLElement) {
    return { top, height: this.classList.contains('ant-table-thead') ? 30 : 0 } as DOMRect;
  });
  Object.defineProperty(window, 'innerHeight', { configurable: true, value: 900 });
  const view = render(<Fixture />);
  expect(screen.getByLabelText('table height').textContent).toBe('646');
  act(() => { Object.defineProperty(window, 'innerHeight', { value: 1200 }); window.dispatchEvent(new Event('resize')); });
  expect(screen.getByLabelText('table height').textContent).toBe('946');
  // Extra toolbar wrapping changes the actual table top, without a window resize.
  act(() => { top = 250; resized!([], {} as ResizeObserver); });
  expect(screen.getByLabelText('table height').textContent).toBe('896');
  act(() => { Object.defineProperty(window, 'innerHeight', { value: 500 }); window.dispatchEvent(new Event('resize')); });
  expect(screen.getByLabelText('table height').textContent).toBe('360');
  const remove = vi.spyOn(window, 'removeEventListener');
  view.unmount();
  expect(disconnect).toHaveBeenCalledOnce();
  expect(remove).toHaveBeenCalledWith('resize', expect.any(Function));
});

it('supports Signal header/footer selectors and reserves their measured height', () => {
  vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} });
  vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockImplementation(function (this: HTMLElement) {
    return { top: 200, height: this.classList.contains('sg-table-head') ? 36 : this.classList.contains('sg-table-footer') ? 64 : 0 } as DOMRect;
  });
  Object.defineProperty(window, 'innerHeight', { configurable: true, value: 900 });
  function SignalFixture() {
    const { tableRef, tableHeight } = useTableHeight('.sg-table-head', '.sg-table-footer');
    return <section ref={tableRef}><div className="sg-table-head" /><output>{tableHeight}</output><div className="sg-table-footer" /></section>;
  }
  render(<SignalFixture />);
  expect(screen.getByRole('status').textContent).toBe('576');
});
