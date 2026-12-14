const time = hour => new Date(Date.UTC(2026, 11, 4, hour)).toISOString();
const names = ['pre', 'rise1', 'rise2', 'top', 'after', 'fall'];
const samples = [-8, 0, 5, 10, 11, 12, 20];
export const directionalCycles = ['BLUR', 'DOGE', 'SOL', 'RIVER', 'AZTEC', 'ETH'].map((symbol, i) => ({
  id: i + 1, symbol: `${symbol}-USDT-SWAP`, direction: i % 3 === 1 ? 'down' : 'up',
  kind: i % 2 ? 'fast' : 'multi', status: i % 2 ? 'open' : 'closed',
  start_at: time(-i * 24), trigger_at: time(3 - i * 24), extreme_at: time(11 - i * 24),
  end_at: i % 2 ? null : time(20 - i * 24), end_reason: i % 2 ? null : i === 2 ? 'stale' : 'retrace',
  move_pct: i % 3 === 1 ? -31.8 : 36.2 + i * 8.5, sources: [i % 2 ? 'legacy' : 'detector'],
  peers_6h: i % 2 ? 3 : 20 - i, market_wide: i % 2 === 0,
  btc_move_pct: i % 2 ? -0.84 : 8.41, eth_move_pct: i % 2 ? null : 7.21,
}));
const profile = Object.fromEntries(names.map((name, i) => [name, {
  snapshot_minutes: i === 5 ? 0 : 240, hourly_minutes: i === 5 ? 360 : 0,
  price_change_pct: 2.56 + i * 4.2, volume_per_minute: 13440 * (1 + i), volume_x_pre: 1 + i,
  buy_sell_ratio: i === 5 ? null : 1.03 + i * .09, oi_change_pct: 7.5 * i,
  funding_bps: -1.3 + i * .9, basis_bps: 4.8, retail_ls_mean: 1.39 - i * .1,
  retail_ls_last: 1.44 - i * .11, top_account_ls_mean: 1.2 + i * .09, top_position_ls_mean: 1.16 + i * .15,
  obi_10bps_mean: .12 - i * .03, long_liq_per_minute: 1500 * i, short_liq_per_minute: 2400 * i,
  btc_price_change_pct: 1.12 * i, eth_price_change_pct: 1.30 * i,
}]));
export const directionalDetail = {
  ...directionalCycles[0], profile,
  segments: Object.fromEntries(names.map((name, i) => [name, [time(i === 5 ? 11 : samples[i]), time(samples[i + 1])]])),
  hourly: Array.from({ length: 29 }, (_, i) => {
    const step = Math.max(0, i - 8);
    const gain = Math.max(0, Math.min(step, 24 - step));
    return {
      hour: time(i - 8), close: .110 + gain * .004 + .002 * Math.sin(i),
      volume_usd: 421000 + gain * 220000 + 200000 * Math.cos(i * 1.6),
      oi_usd: 1800000 + gain * 240000, funding_avg: -.00024 + step * .000025,
      account_ls_last: 1.42 - gain * .05, top_position_ls_last: 1.05 + gain * .04,
      long_liq_usd: i > 20 ? 60000 * (1 + Math.sin(i * 1.4)) : 1000,
      short_liq_usd: gain > 5 ? 21000 * (1 + Math.sin(i * 2.3)) : 3000,
    };
  }),
};
export const directionalSummary = {
  cycles: 124,
  segments: Object.fromEntries(names.map((name, i) => [name, {
    medians: profile[name],
    vs_pre: i ? {
      price_change_pct: { higher_share: i < 4 ? .61 + i * .08 : .18, n: 121 },
      volume_per_minute: { higher_share: .86, n: 124 },
      buy_sell_ratio: { higher_share: .75, n: 15 },
      retail_ls_mean: { higher_share: i === 3 ? .22 : .49, n: 120 },
    } : undefined,
  }])),
};
