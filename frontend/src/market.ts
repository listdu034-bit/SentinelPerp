import { useEffect, useState, useSyncExternalStore } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import useWebSocket, { ReadyState } from "react-use-websocket";
import { get } from "./api";
import { getToken, subscribeSession } from "./session";
import type { MarketSnapshot } from "./types";
const authenticatedOpens = new WeakSet<Event>();
export function socketMessage(data: unknown): Record<string, unknown> | null {
  if (typeof data !== "string") return null;
  try {
    const parsed: unknown = JSON.parse(data);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    return parsed as Record<string, unknown>;
  } catch {
    return null;
  }
}
export function marketSocketUrl() {
  if (import.meta.env.VITE_WS_BASE_URL)
    return `${import.meta.env.VITE_WS_BASE_URL.replace(/\/$/, "")}/ws/market`;
  const url = new URL(
    import.meta.env.VITE_API_BASE_URL || "/",
    window.location.origin,
  );
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.pathname = "/ws/market";
  url.search = "";
  url.hash = "";
  return url.toString();
}
export function useMarket() {
  const client = useQueryClient();
  const token = useSyncExternalStore(subscribeSession, getToken);
  const [rejectedToken, setRejectedToken] = useState<string | null>(null);
  const [lastMarketAt, setLastMarketAt] = useState(0);
  const [reconnecting, setReconnecting] = useState(false);
  const { lastJsonMessage, readyState, sendJsonMessage } = useWebSocket<
    Record<string, unknown>
  >(token && token !== rejectedToken ? marketSocketUrl() : null, {
    share: true,
    onOpen: (event) => {
      const duplicate = Boolean(event && authenticatedOpens.has(event));
      if (event && !duplicate) authenticatedOpens.add(event);
      if (!duplicate) {
        const current = getToken();
        if (current) sendJsonMessage({ type: "authenticate", token: current });
      }
      setReconnecting(false);
    },
    onMessage: (event) => {
      const message = socketMessage(event?.data);
      const type = message?.type;
      if (type === "ping") sendJsonMessage({ type: "pong" });
      else if (type === "market") setReconnecting(false);
      else if (type === "reconnecting") setReconnecting(true);
    },
    onClose: (event) => {
      setReconnecting(true);
      if (event.code === 1008) setRejectedToken(token);
    },
    shouldReconnect: (event) => event.code !== 1008,
    reconnectAttempts: Infinity,
    reconnectInterval: (attempt) => Math.min(1000 * 2 ** attempt, 30000),
    retryOnError: false,
  });
  const query = useQuery<MarketSnapshot>({
    queryKey: ["market"],
    queryFn: ({ signal }) => get<MarketSnapshot>("/market", signal),
    refetchInterval: 30000,
  });
  useEffect(() => {
    if (lastJsonMessage?.type === "market") {
      setLastMarketAt(Date.now());
      setReconnecting(false);
      const snapshot = lastJsonMessage as unknown as MarketSnapshot;
      client.setQueryData(["market"], snapshot);
      client.setQueryData(["status"], snapshot.status);
    }
    if (lastJsonMessage?.type === "reconnecting") setReconnecting(true);
  }, [lastJsonMessage, client]);
  return {
    ...query,
    connected: readyState === ReadyState.OPEN,
    reconnecting,
    lastMarketAt,
  };
}
