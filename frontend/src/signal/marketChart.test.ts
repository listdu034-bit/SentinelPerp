import { expect, it } from 'vitest';
import { minuteVolumes, stripColor, tooltipPosition, translucent, visibleVolumeMaximum } from './marketChart';
import type { MinuteRow } from './marketData';
const palette={complete:'#112233',warn:'#ff9900',pending:'#667788',upVolume:'#00ff00',downVolume:'#ff0000'};
const row:MinuteRow={symbol:'BTC-USDT-SWAP',time:'2026-11-14T12:00:00Z',is_final:true,trade_status:'VALID',book_status:'VALID',oi_status:'VALID',basis_status:'VALID',volume_usd:12};
it('draws constant-height strip colors with finality and missing taking priority',()=>{
  expect(stripColor(row,palette)).toBe(palette.complete);
  expect(stripColor({...row,trade_status:'ZERO'},palette)).toBe(palette.complete);
  for(const field of ['trade_status','book_status','oi_status','basis_status']) {
    for(const status of ['PARTIAL','STALE']) expect(stripColor({...row,[field]:status},palette)).toBe(translucent(palette.warn,.45));
    for(const status of ['MISSING','INVALID','UNKNOWN',null]) expect(stripColor({...row,[field]:status},palette)).toBe(palette.warn);
  }
  expect(stripColor({...row,trade_status:'PARTIAL',basis_status:null},palette)).toBe(palette.warn);
  expect(stripColor({...row,is_final:false,trade_status:'MISSING'},palette)).toBe(translucent(palette.pending,.5));
  expect(stripColor(undefined,palette)).toBe(palette.warn);
});
it('distinguishes missing volume from confirmed zero and uses minute USD volume',()=>{
  const candle={symbol:row.symbol,exchange:'OKX',interval:'1m',time:row.time,open:1,high:3,low:1,close:2,volume:999};
  expect(minuteVolumes([candle],[row],palette)[0]).toMatchObject({value:12,color:palette.upVolume});
  expect(minuteVolumes([{...candle,close:.5}],[row],palette)[0].color).toBe(palette.downVolume);
  expect(minuteVolumes([candle],[{...row,trade_status:'PARTIAL'}],palette)[0].color).toBe(translucent(palette.warn,.45));
  expect(minuteVolumes([candle],[{...row,trade_status:'ZERO',volume_usd:null}],palette)[0].value).toBe(0);
  for(const status of ['MISSING','UNKNOWN','INVALID']) expect(minuteVolumes([candle],[{...row,trade_status:status}],palette)[0]).not.toHaveProperty('value');
  expect(minuteVolumes([candle],[],palette)[0]).not.toHaveProperty('value');
});
it('flips tooltip left near the right edge',()=>{
  expect(tooltipPosition(580,100,600,400).left).toBe(352);
  expect(tooltipPosition(20,10,600,400).left).toBe(36);
});

it('volume axis maximum follows visible bars and distinguishes absent data from zero',()=>{
  const bars=[{time:1,value:32640000},{time:2,value:100},{time:3},{time:4,value:0}];
  expect(visibleVolumeMaximum(bars,{from:1,to:4})).toBe(32640000);
  expect(visibleVolumeMaximum(bars,{from:2,to:3})).toBe(100);
  expect(visibleVolumeMaximum(bars,{from:3,to:3})).toBeUndefined();
  expect(visibleVolumeMaximum(bars,{from:4,to:4})).toBe(0);
  expect(visibleVolumeMaximum(bars,null)).toBeUndefined();
});

it('reference minutes have a complete quality strip and no volume bar',()=>{
  const reference={...row,trade_status:'NOT_COLLECTED',volume_usd:null};
  expect(stripColor(reference,palette)).toBe(palette.complete);
  expect(stripColor({...reference,book_status:'MISSING'},palette)).toBe(palette.warn);
  expect(stripColor({...reference,oi_status:'STALE'},palette)).toBe(translucent(palette.warn,.45));
  expect(stripColor({...reference,is_final:false},palette)).toBe(translucent(palette.pending,.5));
  const candle={symbol:row.symbol,exchange:'OKX',interval:'1m',time:row.time,open:1,high:3,low:1,close:2,volume:999};
  expect(minuteVolumes([candle],[reference],palette)[0]).not.toHaveProperty('value');
});
