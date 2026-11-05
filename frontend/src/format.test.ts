import { expect, it } from 'vitest';
import { compact, percent, price } from './format';
it('formats prices with four significant digits without exponents', () => {
  expect(price(70204.6446)).toBe('70,204.6');
  expect(price(171.82)).toBe('171.8');
  expect(price(.00001182)).toBe('0.00001182');
  expect(price(.0000001182)).toBe('0.0000001182');
  expect(price(1)).toBe('1.000');
  for (const value of [null, undefined, NaN, Infinity]) expect(price(value)).toBe('—');
});
it('formats signed percent and compact contract quantities', () => {
  expect(percent(2.1)).toBe('+2.10%');
  expect(percent(-2.1)).toBe('-2.10%');
  expect(percent(0)).toBe('+0.00%');
  expect(percent(null)).toBe('—');
  expect(compact(1234)).toBe('1.23K');
  expect(compact(1200000)).toBe('1.2M');
  expect(compact(912400000000)).toBe('912.4B');
  expect(compact(null)).toBe('—');
});

it('formats ratios, spreads and funding with their own precision', async () => {
  const {decimal, fundingPercent, chartTime} = await import('./format');
  expect(decimal(1.270)).toBe('1.27');
  expect(decimal(1.400)).toBe('1.4');
  expect(decimal(2.314)).toBe('2.31');
  expect(fundingPercent(.00012)).toBe('+0.0120%');
  expect(fundingPercent(-.00012)).toBe('-0.0120%');
  for (const value of [null, undefined, NaN, Infinity]) {
    expect(decimal(value)).toBe('—');
    expect(fundingPercent(value)).toBe('—');
  }
  expect(chartTime(Date.parse('2026-11-04T11:23:00Z')/1000,'UTC')).toBe('11-04 11:23');
});
it('uses browser local time and handles time zone day and year boundaries',async()=>{
  const {chartTime,shortTime}=await import('./format');
  const t=Date.parse('2026-12-31T18:30:00Z')/1000;
  expect(chartTime(t,'Asia/Shanghai')).toBe('01-01 02:30');
  expect(chartTime(t,'America/Los_Angeles')).toBe('12-31 10:30');
  expect(chartTime(t)).toBe(chartTime(t,Intl.DateTimeFormat().resolvedOptions().timeZone));
  expect(chartTime(t)).toBe(shortTime(new Date(t*1000).toISOString()));
  const summer=Date.parse('2026-07-01T06:30:00Z')/1000;
  expect(chartTime(summer,'America/Los_Angeles')).toBe('06-30 23:30');
});
