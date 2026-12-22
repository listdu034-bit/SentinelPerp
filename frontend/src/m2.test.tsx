import { expect, it } from "vitest";
import { windowChange } from "./rankingWindow";

it("computes the selected candle window and rejects incomplete history", () => {
  const rows = [0, 1, 2, 3].map((i) => ({
    time: `2026-01-01T0${i}:00:00Z`,
    symbol: "BTC-USDT-SWAP",
    exchange: "OKX",
    interval: "1h",
    open: 100,
    high: 120,
    low: 90,
    close: 110,
    volume: 100,
  }));
  expect(windowChange(rows, 4)).toBeCloseTo(10);
  expect(windowChange(rows.slice(1), 4)).toBeNull();
});
