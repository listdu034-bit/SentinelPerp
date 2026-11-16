import { expect, it } from 'vitest';
import { marketTier, minuteOptions, newestFinal, newestFirst, resolveMarket, type MinuteRow } from './marketData';
const now=Date.parse('2026-11-14T12:00:00Z');
const row=(age:number,final=true):MinuteRow=>({symbol:'BTC-USDT-SWAP',time:new Date(now-age*60000).toISOString(),is_final:final});
it('selects newest final strictly inside (now−30m,now], excluding future and provisional rows',()=>{
  expect(newestFinal([row(8),row(0,false),row(2),row(-1)],now)).toEqual(row(2));
  expect(newestFinal([row(30),row(31),row(0,false)],now)).toBeUndefined();
  expect(newestFinal([row(0)],now)).toEqual(row(0));
  expect(newestFirst([row(8),row(2)])[0]).toEqual(row(2));
});
it('uses measured content tiers and normalizes only valid contract searches',()=>{
  expect([1440,1200,1199,1000,700,699,390].map(marketTier)).toEqual(['wide','wide','medium','medium','medium','phone','phone']);
  expect(resolveMarket(' eth ')).toBe('ETH-USDT-SWAP');
  expect(resolveMarket('eth-usdt-swap')).toBe('ETH-USDT-SWAP');
  expect(resolveMarket('ETH/USDT')).toBeUndefined();expect(resolveMarket('')).toBeUndefined();
});
it('polls per symbol without replacing data with another symbol',()=>{
  expect(minuteOptions('BTC-USDT-SWAP')).toMatchObject({queryKey:['market-feature','BTC-USDT-SWAP'],refetchInterval:60000,enabled:true});
  expect(minuteOptions('bad').enabled).toBe(false);
  expect(minuteOptions('ETH-USDT-SWAP').queryKey).not.toEqual(minuteOptions('BTC-USDT-SWAP').queryKey);
});
