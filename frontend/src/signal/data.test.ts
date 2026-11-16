import { expect, it } from 'vitest';
import { layoutForWidth, tableGrid } from './layout';
import { metrics } from '../screener';
import { heatAlpha, heatColor, histogram, rollingPointOptions } from './data';
import { readFileSync, readdirSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
it('bins finite prices into 48 quarter-percent buckets, clamps extremes, and marks the median', () => {
  const result = histogram([-100,-6,-.01,0,.1,6,100,NaN,Infinity]);
  expect(result.count).toBe(7);
  expect(result.bins).toHaveLength(48);
  expect(result.bins[0].count).toBe(2);
  expect(result.bins[47].count).toBe(2);
  expect(result.bins[23].center).toBe(-.125);
  expect(result.bins[24].center).toBe(.125);
  expect(result.bins[23].count).toBe(1);
  expect(result.bins[24].count).toBe(2);
  expect(result.median).toBe(0);
  expect(result.medianPosition).toBe(.5);
  expect(histogram([100]).medianPosition).toBe(1);
  expect(histogram([-100]).medianPosition).toBe(0);
  expect(histogram([]).medianPosition).toBeUndefined();
});
it('uses separate table and phone alpha formulas, caps the outlier, and never tints zero', () => {
  expect(heatAlpha(1,2)).toBeCloseTo(.135);
  expect(heatAlpha(100,2)).toBeCloseTo(.235);
  expect(heatAlpha(1,2,true)).toBeCloseTo(.19);
  expect(heatAlpha(100,2,true)).toBeCloseTo(.30);
  expect(heatAlpha(1,0)).toBeCloseTo(.235);
  expect(heatColor(0,2)).toBeUndefined();
  expect(heatColor(-0,2,true)).toBeUndefined();
  expect(heatColor(undefined,2)).toBeUndefined();
  expect(heatColor(-1,2)).toContain('255,107,107');
});
it('caches rolling points independently of the selected window without polling', () => {
  const options=rollingPointOptions('BTC-USDT-SWAP','2026-11-14T05:00:00Z');
  expect(options.queryKey).toEqual(['rolling-point','BTC-USDT-SWAP','2026-11-14T05:00:00Z']);
  expect(options.staleTime).toBe(Infinity);
  expect(options.refetchInterval).toBe(false);
  expect(options.enabled).toBe(true);
  expect(rollingPointOptions().enabled).toBe(false);
});
it('has no antd/dayjs presentation imports in the signal foundation or screener', () => {
  const directory=fileURLToPath(new URL('.',import.meta.url));
  const files=readdirSync(directory).filter(file=>/\.(tsx?|css)$/.test(file));
  const sources=[...files.map(file=>readFileSync(directory+file,'utf8')),readFileSync(new URL('../pages/Screener.tsx',import.meta.url),'utf8')];
  for(const source of sources) expect(source).not.toMatch(/from\s+['"](?:antd(?:\/[^'"]*)?|dayjs)['"]/);
});

it('uses the exact flexible column minima and explicit container bands',()=>{
  const fields=metrics('1h');
  expect(tableGrid(['rank','symbol',...fields.map(field=>field.id)]).minWidth).toBe(1010);
  expect(tableGrid(['rank','symbol',...fields.filter(field=>!field.hidden).map(field=>field.id)]).minWidth).toBe(658);
  expect(tableGrid(['rank','symbol','price','acceleration']).template).toBe('44px minmax(150px,1.3fr) minmax(88px,1fr) minmax(112px,1fr)');
  expect(layoutForWidth(1439.9)).toBe('full');expect(layoutForWidth(1440)).toBe('inline');
  expect(layoutForWidth(1039.9)).toBe('priority');expect(layoutForWidth(1040)).toBe('full');
  expect(layoutForWidth(699.9)).toBe('phone');expect(layoutForWidth(700)).toBe('priority');
});

it('keeps every long-window metric in the same flexible column layout',()=>{
  for(const window of ['24h','72h'] as const){
    const fields=metrics(window);
    expect(fields.map(field=>field.id)).toEqual(['price','oi','acceleration','bid','ask','volume','delta','longLiq','shortLiq']);
    expect(tableGrid(['rank','symbol',...fields.map(field=>field.id)]).minWidth).toBe(1010);
    expect(tableGrid(['rank','symbol',...fields.filter(field=>!field.hidden).map(field=>field.id)]).minWidth).toBe(658);
  }
});
