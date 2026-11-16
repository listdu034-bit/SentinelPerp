// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import * as Tooltip from '@radix-ui/react-tooltip';
import { MemoryRouter } from 'react-router-dom';
import { afterAll, afterEach, beforeAll, expect, it, vi } from 'vitest';
import { cellState, compareRows, metrics, p95, validValue, type CrossSectionRow } from '../screener';
import { heatColor, histogram } from './data';
import { Value } from './Value';
import { RollingCard } from './MarketCards';
import { Inspector } from './Inspector';
const query=vi.hoisted(()=>({point:{} as CrossSectionRow}));
vi.mock('./data',async importOriginal=>({...await importOriginal<typeof import('./data')>(),useRollingPoint:()=>({data:[query.point],isPending:false,isError:false})}));
beforeAll(()=>vi.stubGlobal('ResizeObserver',class { observe() {} unobserve() {} disconnect() {} }));
afterAll(()=>vi.unstubAllGlobals());
afterEach(cleanup);
const bid=metrics('1h').find(metric=>metric.id==='bid')!;
const base:CrossSectionRow={symbol:'BTC-USDT-SWAP',time:'2026-11-14T12:00:00Z',is_final:true};
const reason='T−W 端点 10bps 深度低于 $1,000，百分比无意义';
const thin={...base,[bid.key]:null,[bid.status]:'LOW_BASE'};
it.each(['cell','inspector','market'] as const)('labels LOW_BASE and explains it in the %s',async surface=>{
  query.point=thin;
  render(<MemoryRouter><Tooltip.Provider delayDuration={0}>{
    surface==='cell'?<Value row={thin} metric={bid} heat scale={1}/>:
    surface==='inspector'?<Inspector selected={thin} time={base.time} window="1h"/>:
    <RollingCard symbol={base.symbol} time={base.time} phone={false}/>
  }</Tooltip.Provider></MemoryRouter>);
  const tag=screen.getByText('基数小');
  expect(tag.classList.contains('sg-tag-warning')).toBe(true);
  expect(tag.style.backgroundColor).toBe('');
  fireEvent.focus(tag);
  expect((await screen.findByRole('tooltip')).textContent).toBe(reason);
});
it.each(['ascend','descend'] as const)('excludes LOW_BASE from statistics, heat and ranking in %s',order=>{
  // Even a malformed payload carrying a number must remain unusable.
  const low={...thin,symbol:'LOW',[bid.key]:1e12};
  const zero={...base,symbol:'ZERO',[bid.key]:0,[bid.status]:'VALID'};
  const valid={...base,symbol:'VALID',[bid.key]:10,[bid.status]:'VALID'};
  const rows=[low,valid,zero];
  expect(validValue(low,bid)).toBeUndefined();
  expect(cellState(low,bid)).toMatchObject({text:'基数小',reason,tone:'warning'});
  expect(cellState(low,bid,{compact:true})).toMatchObject({text:'基数小',reason});
  expect(rows.sort((a,b)=>compareRows(a,b,bid,order)).map(row=>row.symbol)).toEqual(
    [...(order==='ascend'?['ZERO','VALID']:['VALID','ZERO']),'LOW']
  );
  expect(p95(rows,bid)).toBe(10);
  expect(heatColor(validValue(low,bid),10)).toBeUndefined();
  expect(histogram(rows.flatMap(row=>{const value=validValue(row,bid);return value===undefined?[]:[value];}))).toMatchObject({count:2,median:5});
});
