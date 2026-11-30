// @vitest-environment jsdom
import { act, cleanup, renderHook } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { useSustainedFlag } from "./useSustainedFlag";

afterEach(() => { cleanup(); vi.useRealTimers(); });

it("stays false until the condition has lasted more than 3 seconds", () => {
  vi.useFakeTimers();
  const hook = renderHook(({ active }) => useSustainedFlag(active), { initialProps: { active: true } });
  expect(hook.result.current).toBe(false);
  act(() => vi.advanceTimersByTime(3000));
  expect(hook.result.current).toBe(false);
  act(() => vi.advanceTimersByTime(1));
  expect(hook.result.current).toBe(true);
});

it("clears immediately and ignores a blip shorter than the hold", () => {
  vi.useFakeTimers();
  const hook = renderHook(({ active }) => useSustainedFlag(active), { initialProps: { active: false } });
  hook.rerender({ active: true });
  act(() => vi.advanceTimersByTime(2000));
  hook.rerender({ active: false });
  expect(hook.result.current).toBe(false);
  act(() => vi.advanceTimersByTime(5000));
  expect(hook.result.current).toBe(false);
  hook.rerender({ active: true });
  act(() => vi.advanceTimersByTime(3001));
  expect(hook.result.current).toBe(true);
  hook.rerender({ active: false });
  expect(hook.result.current).toBe(false);
});
