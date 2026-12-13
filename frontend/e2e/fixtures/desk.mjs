import { phaseBySymbol } from './phase.mjs';

const symbol = coin => `${coin}-USDT-SWAP`;
export const deskTime = '2026-12-13T06:30:00Z';
const stamp = offset => new Date(Date.parse(deskTime) + offset).toISOString();
const watch = [
  ['AT', 'lit', 3.97, .15336, 1.28, .52, .92, 1.56, .00005, 3.2],
  ['EDEN', 'watch', 3.15, .09524, .55, .26, 1.20, 1.785, -.000038, 4.2],
  ['PIEVERSE', 'watch', 2.75, 4.5684, .58, .505, 1.10, 1.119, .00005, 21.5],
  ['RIVER', 'watch', 2.59, 1.1518, .85, .763, 1.01, 1.054, .000362, 6.0],
  ['ACT', 'watch', 2.08, .01277, 1.37, 1.057, 1.01, 1.154, .00005, .9],
  ['TRUST', 'watch', 2.07, .07774, .44, .361, 1.17, 1.391, .000276, .7],
  ['PONS', 'watch', 2.02, .14947, 1.29, .915, .91, 1.123, .00005, 5.4],
].map(([name, band, multiple, price, ls, ls_min, tp, tp_max, funding, oi]) =>
  ({ symbol: symbol(name), band, multiple, ls_min, tp_max, low30: price / multiple,
    stats: { price, ls, tp, funding, oi: oi * 1e6 } }));
const up = ['DATA', 'BARD', 'EDEN', 'SHELL', 'UB', 'PIEVERSE', 'UMA', 'XDP'].map((name, index) => {
  const existing = watch.find(row => row.symbol === symbol(name));
  return {
    symbol: symbol(name), rank: index + 1, multiple: existing?.multiple ?? null,
    stats: existing?.stats ?? {
      price: .12 + index / 9, ls: 1.68 - index * .09, tp: .71 + index * .03,
      funding: -.001377 + index * .00013, oi: 1_400_000 + index * 100_000,
    },
  };
});
const active = new Set(watch.map(row => row.symbol));
const radar = [
  ...watch.map(row => ({ symbol: row.symbol, band: row.band, score: row.band === 'lit' ? 1 : .38 })),
  ...up.filter(row => !active.has(row.symbol)).map(row => ({ symbol: row.symbol, band: 'up', score: 1 - row.rank / 10 })),
];
const radarOthers = Array.from({ length: 287 - radar.length }, (_, i) =>
  ({ symbol: symbol(`M${(i * 117 + 29).toString(36).toUpperCase()}`), band: 'other', score: (i * 17 % 101) / 100 }));

const log = [
  ['NEO', 'closed', '', 'time', -.018, -5.75],
  ['WET', 'skipped', 'no_instrument', 'tp', .099, null],
  ['SHELL', 'failed', '下单失败', 'time', .016, null],
  ['TRUST', 'skipped', 'no_instrument', 'sl', -.051, null],
  ['EDEN', 'skipped', 'no_instrument', 'tp', .099, null],
  ['AT', 'open', '', null, null, null],
  ['ZETA', 'closed', '', 'sl', -.053, -6.24],
].map(([name, status, reason, kind, ret, pnl], index) => ({
  id: 8 - index, symbol: symbol(name), status, reason, pnl_usdt: pnl,
  time: stamp(-(index * 3 + 1) * 3_600_000), side: index % 2 === 0 ? 'long' : 'short',
  entry_px: index === 6 ? .03154 : 1.3628, exit_px: index === 6 ? .03136 : 1.349,
  exit_reason: index === 6 ? 'tp' : 'time', trigger_kind: index === 6 ? 'tp' : null,
  tp_px: 1.503, sl_px: 1.297, real_kind: status === 'closed' ? kind : null,
  real_ret: status === 'closed' ? ret : null,
  sig_trade_kind: status === 'skipped' || status === 'failed' ? kind : null,
  sig_trade_ret: status === 'skipped' || status === 'failed' ? ret : null,
}));

const withPhase = row => {
  const phase = phaseBySymbol.get(row.symbol);
  return { ...row, phase: phase ? { ...phase, live: { ...phase.live, at: stamp(-60_000) } } : null };
};

export const deskFixture = {
  header: { contracts: 287, latest_final_minute: stamp(-60_000), bot_enabled: true, pipeline: {
    time: deskTime, latest_final_minute: stamp(-60_000), expected_symbols: 287,
    window_rows: 287 * 60, window: { minutes: 60 }, collector: { heartbeat_age_seconds: 5 },
    sources: {}, degraded: false,
  } },
  watch: watch.map(withPhase), up: up.map(withPhase), up_hour: '2026-12-13T05:00:00Z',
  radar: [...radar, ...radarOthers].map(withPhase),
  backtest: { rate: .12, base: .021 },
  bot: { signals: { n: 6, avg_ret: .0162 }, total_pnl: -11.99, ordered: 3, skipped: 3, failed: 1 },
  log,
  coins: log.filter(row => (row.real_ret ?? row.sig_trade_ret) != null).map(row =>
    ({ symbol: row.symbol, real_ret: row.real_ret ?? row.sig_trade_ret })),
  curve: [0, -.053, .046, -.005, .011, .11, .0972],
};
export function deskChartFixture(symbol, bar) {
  const row = watch.find(item => item.symbol === symbol) ?? up.find(item => item.symbol === symbol);
  const price = row?.stats.price ?? 1;
  const step = (bar === '1D' ? 24 : bar === '4H' ? 4 : 1) * 3_600_000;
  const end = Math.floor(Date.parse(deskTime) / step) * step;
  const buckets = Array.from({ length: 56 }, (_, index) => {
    const trend = i => price * (.26 + .74 * Math.max(0, i - 24) / 31 + .04 * Math.sin(i * 2.7));
    const open = trend(index - 1);
    const close = index === 55 ? price : trend(index);
    const time = new Date(end - (55 - index) * step).toISOString();
    return { time, open, close, high: Math.max(open, close) * 1.03, low: Math.min(open, close) * .97,
      ls: index === 29 ? null : .65 + .45 * index / 55 + .04 * Math.sin(index),
      tp: 1.53 - .51 * index / 55 + .05 * Math.cos(index),
      oi: (2.4 + .77 * index / 55 + .1 * Math.cos(index)) * 1e6 };
  });
  return { symbol, bar, buckets, watch_line: active.has(symbol) ? row.low30 * 2 : null,
    markers: symbol === 'AT-USDT-SWAP' ? [
      { kind: 'entry', time: buckets[38].time, price: buckets[38].close, side: 'long', real_kind: null },
      { kind: 'exit', time: buckets[51].time, price: buckets[51].close, side: 'long', real_kind: 'tp' },
    ] : [] };
}
