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
  expect(screen.getByRole('status').classList.contains('live')).toBe(true);
  expect(screen.getByRole('status').querySelector('i')).toBeTruthy();
  act(() => vi.advanceTimersByTime(60000));
  expect(screen.getByRole('status').textContent).toBe('实时 · 60 秒前');
  act(() => vi.advanceTimersByTime(1000));
  expect(screen.getByRole('status').textContent).toBe('数据滞后 · 61 秒前');
  expect(screen.getByRole('status').classList.contains('stale')).toBe(true);
  state.reconnecting = true;
  view.rerender(<ConnectionStatus />);
  expect(screen.getByRole('status').textContent).toContain('数据滞后');
  expect(screen.getByRole('status').textContent).not.toContain('重连中');
  act(() => vi.advanceTimersByTime(3000));
  expect(screen.getByRole('status').textContent).not.toContain('重连中');
  act(() => vi.advanceTimersByTime(1));
  expect(screen.getByRole('status').textContent).toContain('重连中');
  state.reconnecting = false;
  state.connected = false;
  view.rerender(<ConnectionStatus />);
  expect(screen.getByRole('status').textContent).toContain('重连中');
});
it('keeps the previous label through a reconnect blip shorter than 3 seconds', () => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date('2026-01-01T00:00:00Z'));
  state.connected = true;
  state.lastMarketAt = Date.now();
  const view = render(<ConnectionStatus />);
  expect(screen.getByRole('status').textContent).toContain('实时');
  state.connected = false;
  view.rerender(<ConnectionStatus />);
  act(() => vi.advanceTimersByTime(2000));
  expect(screen.getByRole('status').textContent).toContain('实时');
  expect(screen.getByRole('status').textContent).not.toContain('重连中');
  expect(screen.getByRole('status').classList.contains('live')).toBe(true);
  state.connected = true;
  view.rerender(<ConnectionStatus />);
  expect(screen.getByRole('status').textContent).toContain('实时');
});
it('does not call an HTTP snapshot a fresh market push', () => {
  render(<ConnectionStatus />);
  expect(screen.getByRole('status').textContent).toBe('数据滞后');
});

it('shows a local HH:mm:ss clock on desktop and a short label without a clock when compact', () => {
  const view = render(<ConnectionStatus showClock />);
  expect(screen.getByLabelText('本地时间').textContent).toMatch(/^\d{2}:\d{2}:\d{2}$/);
  view.rerender(<ConnectionStatus compact showClock={false} />);
  expect(screen.queryByLabelText('本地时间')).toBeNull();
  expect(screen.getByRole('status').textContent).toBe('数据滞后');
});
