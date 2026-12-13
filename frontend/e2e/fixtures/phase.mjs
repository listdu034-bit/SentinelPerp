const day = 86_400_000;
const end = Date.parse('2026-11-08T15:00:00Z');
const hour = 3_600_000;
const latestHour = '2026-11-09T10:00:00Z';
const minute = '2026-11-09T11:59:00Z';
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
    day_in_cycle: cycle ? dayInCycle : null, hour_in_cycle: cycle ? (dayInCycle - 1) * 24 + 1 : null, peak_bar: cycle ? date(offset + sincePeak) : null,
    peak_close: cycle ? phase === 'launch' ? 1.4 : 2.1 : null,
    days_since_peak: cycle ? sincePeak : null, hours_since_peak: cycle ? sincePeak * 24 : null,
    drawdown: cycle ? sincePeak ? multiple / 2.1 - 1 : 0 : null,
    doubled: cycle ? phase !== 'launch' : null, vol_x: cycle ? 26 : null,
    range30: null, vshrink: null, oi30: null,
    oi_usd: phase ? 1_930_000 : null, oi_vs_launch: cycle ? .93 : null,
    oi_vs_peak: cycle ? sincePeak ? -.4 : 0 : null, ls: phase ? cycle ? .6 : 1.9 : null,
    ls_pre: cycle ? 1.9 : null, tp: phase ? cycle ? 1.4 : .66 : null,
    tp_pre: cycle ? .7 : null, fund_1d: phase ? -.00005 : null, fund_14d: phase ? -.000035 : null,
  };
}

const fromCoin = (coin, phase, timing) => phaseRow(`${coin}-USDT-SWAP`, phase, 0, timing);
const rows = [
  fromCoin('BICO', 'range'), fromCoin('UMA', 'range'), fromCoin('DATA', 'launch'),
  fromCoin('EDEN', 'rally'), fromCoin('AT', 'rally', { dayInCycle: 6, sincePeak: 3 }),
  fromCoin('ACT', 'decline', { dayInCycle: 7, sincePeak: 4 }),
  fromCoin('ZK', 'pullback'), fromCoin('WOO', 'decline'),
  fromCoin('XDP', null), fromCoin('RIVER', 'rally', { dayInCycle: 2 }),
  fromCoin('PIEVERSE', 'rally', { dayInCycle: 6 }),
  fromCoin('TRUST', 'range'), fromCoin('PONS', 'range'), fromCoin('BARD', 'range'),
  fromCoin('SHELL', 'range'), fromCoin('UB', 'range'),
].map(row => {
  const phase = row.symbol === 'AT-USDT-SWAP' ? 'ended' :
    row.symbol === 'SHELL-USDT-SWAP' ? 'launch' : row.phase === 'launch' ? 'rally' : row.phase ?? 'unknown';
  const x = phase === 'ended' ? .903 : phase === 'launch' ? 1.35 : row.price_x ?? 1.1;
  return { ...row, bar_open: latestHour, live: {
    phase, price: phase === 'unknown' ? null : x, drawdown: phase === 'ended' ? -.57 : row.drawdown,
    x: phase === 'unknown' ? null : x, changed: phase !== 'unknown' && phase !== row.phase,
    at: phase === 'unknown' ? null : minute,
  } };
});
export const phaseBySymbol = new Map(rows.map(row => [row.symbol, row]));
export const phasesFixture = {
  bar_open: latestHour,
  run: {
    bar_open: latestHour, status: 'ok', started_at: '2026-11-09T11:14:10Z',
    finished_at: '2026-11-09T11:14:14Z',
  },
  counts: Object.fromEntries(['range', 'launch', 'rally', 'pullback', 'decline', 'ended', 'unknown']
    .map(key => [key, rows.filter(row => row.live.phase === key).length])),
  confirmed_counts: Object.fromEntries(['range', 'launch', 'rally', 'pullback', 'decline', 'insufficient']
    .map(key => [key, rows.filter(row => (row.phase ?? 'insufficient') === key).length])),
  rows,
};
export function phaseHistoryFixture(symbol) {
  return { symbol, rows: symbol !== 'BICO-USDT-SWAP' ? [] : Array.from({ length: 60 }, (_, offset) => {
    const phase = offset < 22 ? 'range' : offset < 27 ? 'decline' :
      offset < 31 ? 'pullback' : offset < 40 ? 'rally' : offset === 40 ? 'launch' :
      offset < 51 ? 'range' : null;
    return offset === 0 ? phaseBySymbol.get(symbol) : phaseRow(symbol, phase, offset - 1);
  }) };
}

const closedCycle = {
  symbol: 'ACT-USDT-SWAP', launch_bar: date(54), base: 1, peak_bar: date(49),
  peak_close: 3.1, peak_x: 3.1, days_to_peak: 5, hours_to_peak: 120, first_pullback_bar: date(47),
  first_decline_bar: date(42), max_drawdown: -.62, end_bar: date(19),
  end_reason: 'time', status: 'closed', doubled: true, days: 35, hours: 35 * 24,
  l_vol_x: 26, l_oi_vs_launch: .93, l_ls: .6, l_ls_pre: 1.9, l_tp: 1.4, l_tp_pre: .7, l_fund_1d: -.00005,
  p_price_x: 3.1, p_oi_vs_launch: 2.04, p_vol_x: 19, p_ls: .34, p_tp: 1.48, p_fund_1d: -.00007,
  d_drawdown: -.32, d_oi_vs_peak: -.24, d_ls: .58, d_tp: 1.22,
};
const cycleRows = [
  { ...closedCycle, symbol: 'AT-USDT-SWAP', launch_bar: date(5), peak_bar: date(0),
    peak_close: 1.85, peak_x: 1.85, days_to_peak: 5, max_drawdown: -.08, days: 6, hours: 5 * 24 + 1,
    first_pullback_bar: null, first_decline_bar: null, end_bar: null, end_reason: null,
    status: 'open', live: phaseBySymbol.get('AT-USDT-SWAP').live, doubled: false, p_price_x: 1.85, d_drawdown: null,
    d_oi_vs_peak: null, d_ls: null, d_tp: null },
  { ...closedCycle, symbol: 'UMA-USDT-SWAP', launch_bar: new Date(Date.parse(date(13)) - 9 * hour).toISOString(), peak_bar: date(13),
    peak_close: 1.38, peak_x: 1.38, days_to_peak: 0, hours_to_peak: 9, max_drawdown: -.19, days: 4, hours: 81,
    first_pullback_bar: date(10), first_decline_bar: null, end_bar: date(9), end_reason: 'base',
    doubled: false, p_price_x: 1.38, d_drawdown: null, d_oi_vs_peak: null, d_ls: null, d_tp: null },
  closedCycle,
];

export function cyclesFixture(params) {
  const rows = cycleRows.filter(row => (!params.has('status') || row.status === params.get('status')) &&
    (!params.has('doubled') || String(row.doubled) === params.get('doubled')));
  const median = key => {
    const values = rows.map(row => row[key]).sort((a, b) => a - b);
    const mid = Math.floor(values.length / 2);
    return values.length % 2 ? values[mid] : (values[mid - 1] + values[mid]) / 2;
  };
  return { rows, summary: {
    count: rows.length, open: rows.filter(row => row.status === 'open').length,
    doubled: rows.filter(row => row.doubled).length,
    median_days_to_peak: median('days_to_peak'), median_peak_x: median('peak_x'),
    history_from: date(59),
  } };
}

export function cycleHistoryFixture(symbol) {
  const cycle = cycleRows.find(row => row.symbol === symbol);
  if (!cycle) return { symbol, rows: [] };
  return { symbol, rows: Array.from({ length: 60 }, (_, offset) => {
    const stamp = date(offset);
    const phase = stamp < cycle.launch_bar ? 'range' : stamp === cycle.launch_bar ? 'launch' :
      cycle.end_bar && stamp >= cycle.end_bar ? 'range' :
      cycle.first_decline_bar && stamp >= cycle.first_decline_bar ? 'decline' :
      cycle.first_pullback_bar && stamp >= cycle.first_pullback_bar ? 'pullback' : 'rally';
    return phaseRow(symbol, phase, offset);
  }) };
}
