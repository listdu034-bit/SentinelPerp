import { expect, it } from 'vitest';
import { dailyQuote } from './Market';
import type { CandleResponse } from '../types';
const candles: CandleResponse[] = Array.from({length:24},(_,i) => ({ symbol:'BTC-USDT-SWAP', exchange:'OKX', interval:'1h', time:new Date(Date.UTC(2026,0,1,i)).toISOString(), open:100, high:110+i, low:90-i, close:105, volume:10 }));
it('requires a complete consecutive 24 hour window', () => {
  expect(dailyQuote(candles.slice(1))).toBeNull();
  expect(dailyQuote([...candles.slice(0,23),candles[22]])).toBeNull();
  expect(dailyQuote([...candles.slice(0,23),{...candles[23],volume:NaN}])).toBeNull();
  expect(dailyQuote([...candles].reverse())).toEqual({open:100,high:133,low:67,volume:240,change:expect.closeTo(5)});
});
