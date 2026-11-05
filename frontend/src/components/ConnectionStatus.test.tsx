// @vitest-environment jsdom
import { act, cleanup, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
const state = vi.hoisted(() => ({ connected: true, reconnecting: false, lastMarketAt: 0 }));
vi.mock('../market', () => ({ useMarket: () => state }));
import ConnectionStatus from './ConnectionStatus';
afterEach(() => { cleanup(); vi.useRealTimers(); state.connected = true; state.reconnecting = false; state.lastMarketAt = 0; });
it('shows live push age, becomes stale after 60 seconds and labels reconnects', () => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date('2026-01-01T00:00:00Z'));
  state.lastMarketAt = Date.now();
  const view = render(<ConnectionStatus />);
  expect(screen.getByRole('status').textContent).toBe('实时 · 0 秒前');
  act(() => vi.advanceTimersByTime(60000));
  expect(screen.getByRole('status').textContent).toBe('实时 · 60 秒前');
  act(() => vi.advanceTimersByTime(1000));
  expect(screen.getByRole('status').textContent).toBe('数据滞后 · 61 秒前');
  state.reconnecting = true;
  view.rerender(<ConnectionStatus />);
  expect(screen.getByRole('status').textContent).toContain('重连中');
  state.reconnecting = false;
  state.connected = false;
  view.rerender(<ConnectionStatus />);
  expect(screen.getByRole('status').textContent).toContain('重连中');
});
it('does not call an HTTP snapshot a fresh market push', () => {
  render(<ConnectionStatus />);
  expect(screen.getByRole('status').textContent).toBe('数据滞后');
});
