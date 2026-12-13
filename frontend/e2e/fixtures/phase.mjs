const day = 86_400_000;
const end = Date.parse('2026-12-12T16:00:00Z');
const date = offset => new Date(end - offset * day).toISOString();

export function phaseRow(symbol, phase, offset = 0, timing = {}) {
  const cycle = ['launch', 'rally', 'pullback', 'decline'].includes(phase);
  const dayInCycle = timing.dayInCycle ?? (phase === 'launch' ? 1 : phase === 'rally' ? 3 : phase === 'pullback' ? 4 : 5);
  const sincePeak = timing.sincePeak ?? (phase === 'decline' ? 2 : phase === 'pullback' ? 1 : 0);
  const multiple = phase === 'launch' ? 1.4 : phase === 'rally' ? 2.1 : phase === 'pullback' ? 1.7 : 1.3;
  return {
    symbol, bar_open: date(offset), status: phase ? 'ready' : 'insufficient', phase,
    close: cycle ? multiple : 1.1, base: cycle ? 1 : null, price_x: cycle ? multiple : null,
    launch_bar: cycle ? date(offset + dayInCycle - 1) : null,
    day_in_cycle: cycle ? dayInCycle : null, peak_bar: cycle ? date(offset + sincePeak) : null,
    peak_close: cycle ? phase === 'launch' ? 1.4 : 2.1 : null,
    days_since_peak: cycle ? sincePeak : null,
    drawdown: cycle ? sincePeak ? multiple / 2.1 - 1 : 0 : null,
    doubled: cycle ? phase !== 'launch' : null, vol_x: cycle ? 26 : null,
    range30: cycle || !phase ? null : phase === 'quiet' ? .38 : .61,
    vshrink: cycle || !phase ? null : .4, oi30: cycle || !phase ? null : -.22,
    oi_usd: phase ? 1_930_000 : null, oi_vs_launch: cycle ? .93 : null,
    oi_vs_peak: cycle ? sincePeak ? -.4 : 0 : null, ls: phase ? cycle ? .6 : 1.9 : null,
    ls_pre: cycle ? 1.9 : null, tp: phase ? cycle ? 1.4 : .66 : null,
    tp_pre: cycle ? .7 : null, fund_1d: phase ? -.0005 : null, fund_14d: phase ? -.0049 : null,
  };
}

const fromCoin = (coin, phase, timing) => phaseRow(`${coin}-USDT-SWAP`, phase, 0, timing);
const rows = [
  fromCoin('BICO', 'quiet'), fromCoin('UMA', 'range'), fromCoin('DATA', 'launch'),
  fromCoin('EDEN', 'rally'), fromCoin('AT', 'pullback', { dayInCycle: 6, sincePeak: 3 }),
  fromCoin('ACT', 'decline', { dayInCycle: 7, sincePeak: 4 }),
  fromCoin('ZK', 'pullback'), fromCoin('WOO', 'decline'),
  fromCoin('XDP', null), fromCoin('RIVER', 'rally', { dayInCycle: 2 }),
  fromCoin('PIEVERSE', 'rally', { dayInCycle: 6 }),
  fromCoin('TRUST', 'range'), fromCoin('PONS', 'quiet'), fromCoin('BARD', 'range'),
  fromCoin('SHELL', 'launch'), fromCoin('UB', 'quiet'),
];
export const phaseBySymbol = new Map(rows.map(row => [row.symbol, row]));
export const phasesFixture = {
  bar_open: date(0),
  run: {
    bar_open: date(0), status: 'ok', started_at: '2026-12-13T16:25:00Z',
    finished_at: '2026-12-13T16:34:00Z',
  },
  counts: Object.fromEntries(['quiet', 'range', 'launch', 'rally', 'pullback', 'decline', 'insufficient']
    .map(key => [key, rows.filter(row => (row.phase ?? 'insufficient') === key).length])),
  rows,
};
export function phaseHistoryFixture(symbol) {
  return { symbol, rows: symbol !== 'BICO-USDT-SWAP' ? [] : Array.from({ length: 90 }, (_, offset) => {
    const phase = offset < 29 ? 'quiet' : offset < 44 ? 'range' : offset < 49 ? 'decline' :
      offset < 55 ? 'pullback' : offset < 64 ? 'rally' : offset === 64 ? 'launch' :
      offset < 81 ? 'quiet' : null;
    return phaseRow(symbol, phase, offset);
  }) };
}
