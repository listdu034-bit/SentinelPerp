import { expect, it } from "vitest";
import { analysisWindow, analysisView } from "./m2";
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

const task = {
  id: "a1",
  symbol: "BTC-USDT-SWAP",
  start_time: "2026-01-01T00:00:00Z",
  end_time: "2026-01-02T00:00:00Z",
  status: "completed",
  error: null,
  updated_at: "2026-01-02T00:00:00Z",
  created_at: "2026-01-01T00:00:00Z",
  result: {
    summary: "突破形态",
    stages: [
      {
        stage: "markup",
        start_time: "2026-01-01T00:00:00Z",
        end_time: "2026-01-02T00:00:00Z",
        confidence: 0.8,
        evidence: "OI 上升",
      },
    ],
    turning_points: [
      { time: "2026-01-01T01:00:00Z", kind: "breakout", reason: "价格突破" },
    ],
  },
};

it("aligns analysis bounds to minutes and adapts backend stages without fabricated prices", () => {
  const bounds = analysisWindow(
    "BTC-USDT-SWAP",
    "4h",
    Date.parse("2026-11-01T12:34:56Z"),
  );
  expect(bounds).toEqual({
    symbol: "BTC-USDT-SWAP",
    start_time: "2026-11-01T08:34:00.000Z",
    end_time: "2026-11-01T12:34:00.000Z",
  });
  const view = analysisView({ ...task, status: "completed" as const });
  expect(view.result?.phases[0]).toMatchObject({
    stage: "拉升",
    description: "OI 上升",
  });
  expect(view.result?.turning_points[0]).toMatchObject({
    kind: "breakout",
    description: "价格突破",
  });
  expect(view.result?.turning_points[0]).not.toHaveProperty("price");
});

it.each([
  ["15m", 15 * 60000],
  ["1h", 3600000],
  ["4h", 4 * 3600000],
  ["6h", 6 * 3600000],
  ["24h", 24 * 3600000],
] as const)("uses the explicit analysis duration for %s", (window, duration) => {
  const bounds = analysisWindow(
    "BTC-USDT-SWAP",
    window,
    Date.parse("2026-11-16T10:42:59Z"),
  );
  expect(Date.parse(bounds.end_time) - Date.parse(bounds.start_time)).toBe(
    duration,
  );
  expect(bounds.end_time).toBe("2026-11-16T10:42:00.000Z");
});
