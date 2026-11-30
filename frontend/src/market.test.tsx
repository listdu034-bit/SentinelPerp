// @vitest-environment jsdom
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { act, cleanup, renderHook, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { PropsWithChildren } from "react";
const socket = vi.hoisted(() => ({
  message: null as Record<string, unknown> | null,
  send: vi.fn(),
  connect: vi.fn(),
}));
vi.mock("react-use-websocket", () => ({
  default: (url: unknown, options: unknown) => {
    socket.connect(url, options);
    return ({
    lastJsonMessage: socket.message,
    readyState: 1,
    sendJsonMessage: socket.send,
  }); },
  ReadyState: { OPEN: 1 },
}));
vi.mock("./api", () => ({ get: vi.fn(() => new Promise(() => {})) }));
import { get } from "./api";
import { useMarket } from "./market";
import { setToken } from "./session";
beforeEach(() => { setToken("market-test-token"); socket.connect.mockClear(); vi.mocked(get).mockImplementation(() => new Promise(() => {})); });
afterEach(() => {
  cleanup();
  socket.message = null;
  socket.send.mockClear();
});
function setup() {
  const client = new QueryClient();
  return {
    client,
    wrapper: ({ children }: PropsWithChildren) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    ),
  };
}
it("responds to server heartbeat inside onMessage, not from the rendered message", () => {
  socket.message = { type: "ping" };
  const { client, wrapper } = setup();
  renderHook(() => useMarket(), { wrapper });
  expect(socket.send).not.toHaveBeenCalledWith({ type: "pong" });
  const options = socket.connect.mock.lastCall![1];
  act(() => options.onMessage({ data: JSON.stringify({ type: "ping" }) }));
  expect(socket.send).toHaveBeenCalledWith({ type: "pong" });
  client.clear();
});
it("sends one pong when a ping is followed immediately by a market message", () => {
  const { client, wrapper } = setup();
  const hook = renderHook(() => useMarket(), { wrapper });
  const options = socket.connect.mock.lastCall![1];
  expect(options.share).toBe(true);
  act(() => options.onClose({ code: 1006 }));
  expect(hook.result.current.reconnecting).toBe(true);
  const market = { type: "market", time: "2026-01-01T00:00:00Z", gainers: [], losers: [], status: {} };
  act(() => {
    options.onMessage({ data: JSON.stringify({ type: "ping" }) });
    options.onMessage({ data: JSON.stringify(market) });
    options.onMessage({ data: "{" });
    options.onMessage({ data: JSON.stringify(null) });
    options.onMessage({ data: JSON.stringify(["ping"]) });
    options.onMessage({ data: 1 });
  });
  expect(socket.send.mock.calls.filter(([payload]) => payload?.type === "pong")).toHaveLength(1);
  expect(hook.result.current.reconnecting).toBe(false);
  client.clear();
});
it("shares pushed market and system snapshots through Query cache", async () => {
  const status = { quality_score: 99 };
  socket.message = {
    type: "market",
    time: "2026-01-01T00:00:00Z",
    gainers: [],
    losers: [],
    status,
  };
  const { client, wrapper } = setup();
  const hook = renderHook(() => useMarket(), { wrapper });
  await waitFor(() =>
    expect(hook.result.current.data?.time).toBe("2026-01-01T00:00:00Z"),
  );
  expect(client.getQueryData(["status"])).toEqual(status);
  expect(hook.result.current.connected).toBe(true);
  client.clear();
});

it("loads rankings over HTTP before the socket sends data", async () => {
  const snapshot = { type: "market", time: "2026-01-01T00:00:00Z",
    gainers: [{symbol: "BTC-USDT-SWAP", change_percent: 5, ranking: "gainer"}],
    losers: [], status: {} };
  vi.mocked(get).mockResolvedValueOnce(snapshot);
  const {client, wrapper} = setup();
  const hook = renderHook(() => useMarket(), {wrapper});
  await waitFor(() => expect(hook.result.current.data?.gainers[0].change_percent).toBe(5));
  expect(get).toHaveBeenCalledWith("/market", expect.any(AbortSignal));
  client.clear();
});

it("authenticates immediately on open without putting the token in the URL", () => {
  const { client, wrapper } = setup();
  renderHook(() => useMarket(), { wrapper });
  const [url, options] = socket.connect.mock.lastCall!;
  expect(url).not.toContain("market-test-token");
  options.onOpen();
  expect(socket.send).toHaveBeenCalledWith({ type: "authenticate", token: "market-test-token" });
  client.clear();
});
it("does not connect without a session token", () => {
  setToken(null);
  const { client, wrapper } = setup();
  renderHook(() => useMarket(), { wrapper });
  expect(socket.connect.mock.lastCall![0]).toBeNull();
  client.clear();
});
it("stops reconnecting after 1008 and resumes after a new login", () => {
  const { client, wrapper } = setup();
  renderHook(() => useMarket(), { wrapper });
  const options = socket.connect.mock.lastCall![1];
  expect(options.shouldReconnect({ code: 1008 })).toBe(false);
  expect(options.shouldReconnect({ code: 1006 })).toBe(true);
  act(() => options.onClose({ code: 1008 }));
  expect(socket.connect.mock.lastCall![0]).toBeNull();
  act(() => setToken("new-login-token"));
  expect(socket.connect.mock.lastCall![0]).toContain("/ws/market");
  client.clear();
});

it("reconnects after 1013 without rejecting the current token", () => {
  const { client, wrapper } = setup();
  const hook = renderHook(() => useMarket(), { wrapper });
  const [url, options] = socket.connect.mock.lastCall!;
  expect(options.shouldReconnect({ code: 1013 })).toBe(true);
  act(() => options.onClose({ code: 1013 }));
  expect(hook.result.current.reconnecting).toBe(true);
  expect(socket.connect.mock.lastCall![0]).toBe(url);
  act(() => socket.connect.mock.lastCall![1].onOpen());
  expect(socket.send).toHaveBeenCalledWith({
    type: "authenticate", token: "market-test-token",
  });
  expect(hook.result.current.reconnecting).toBe(false);
  client.clear();
});

it("shares one socket and retains market receipt age across heartbeats", async () => {
  const { client, wrapper } = setup();
  const hook = renderHook(() => useMarket(), { wrapper });
  expect(socket.connect.mock.lastCall![1].share).toBe(true);
  socket.message = { type: "market", time: "2026-01-01T00:00:00Z", gainers: [], losers: [], status: {} };
  hook.rerender();
  await waitFor(() => expect(hook.result.current.lastMarketAt).toBeGreaterThan(0));
  const received = hook.result.current.lastMarketAt;
  socket.message = { type: "ping" };
  hook.rerender();
  expect(hook.result.current.lastMarketAt).toBe(received);
  client.clear();
});
