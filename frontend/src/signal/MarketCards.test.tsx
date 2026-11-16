// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import * as Tooltip from '@radix-ui/react-tooltip';
import { afterEach, expect, it, vi } from 'vitest';
import { cellState, focusWindows, metrics, type CrossSectionRow } from '../screener';
const query=vi.hoisted(()=>({point:{} as CrossSectionRow}));
vi.mock('./data',async importOriginal=>({...await importOriginal<typeof import('./data')>(),useRollingPoint:()=>({data:[query.point],isPending:false,isError:false})}));
import { RollingCard } from './MarketCards';
const base:CrossSectionRow={symbol:'BTC-USDT-SWAP',time:'2026-11-14T12:00:00Z',is_final:true};
afterEach(cleanup);
it('compact incomplete group has one fraction, its sibling a dash, missing endpoints a tag, valid zero neutral',()=>{
  const point={...base,volume_usd_72h:null,delta_usd_72h:null,trade_status_72h:'INCOMPLETE',trade_valid_minutes_72h:1853,price_change_pct_72h:null,price_change_pct_72h_status:'ENDPOINT_MISSING',long_liq_usd_72h:0,short_liq_usd_72h:0,liq_status_72h:'VALID'};
  const metric=(id:string)=>metrics('72h').find(m=>m.id===id)!;
  expect(cellState(point,metric('volume'),{compact:true})).toMatchObject({text:'1853/4320',tone:'warning'});
  expect(cellState(point,metric('delta'),{compact:true}).text).toBe('—');
  expect(cellState(point,metric('volume')).text).toBe('不全 1853/4320');
  expect(cellState(point,metric('price'),{compact:true}).text).toBe('缺失');
  expect(cellState(point,metric('longLiq'),{compact:true})).toMatchObject({text:'$0',tone:''});
  query.point=point;
  render(<Tooltip.Provider><RollingCard symbol={base.symbol} time={base.time} phone={false}/></Tooltip.Provider>);
  expect(screen.getAllByText('1853/4320')).toHaveLength(1);
  expect(screen.getByText('缺失')).toBeTruthy();
  expect(screen.getByRole('table').querySelectorAll('tbody tr')).toHaveLength(8);
  expect(screen.getAllByText('$0').every(node=>!node.classList.contains('sg-up')&&!node.classList.contains('sg-down'))).toBe(true);
});
it('compact liquidation fractions appear on long only; phone uses eight rows and five window options',()=>{
  const point={...base,long_liq_usd_72h:null,short_liq_usd_72h:null,liq_status_72h:'INCOMPLETE',liq_valid_minutes_72h:1853};
  expect(cellState(point,metrics('72h').find(m=>m.id==='longLiq')!,{compact:true}).text).toBe('1853/4320');
  expect(cellState(point,metrics('72h').find(m=>m.id==='shortLiq')!,{compact:true}).text).toBe('—');
  query.point=point;
  const view=render(<Tooltip.Provider><RollingCard symbol={base.symbol} time={base.time} phone/></Tooltip.Provider>);
  expect(view.container.querySelectorAll('.mk-window-list>div')).toHaveLength(8);
  const controls=screen.getByRole('radiogroup',{name:'滚动窗口选择'});
  for(const w of focusWindows) expect(within(controls).getByRole('radio',{name:w})).toBeTruthy();
  fireEvent.click(within(controls).getByRole('radio',{name:'72h'}));
  expect(within(controls).getByRole('radio',{name:'72h'}).getAttribute('aria-checked')).toBe('true');
  expect(screen.queryByRole('table')).toBeNull();
});
it('explains absence of a recent final instead of rendering a matrix',()=>{
  render(<Tooltip.Provider><RollingCard symbol={base.symbol} phone={false}/></Tooltip.Provider>);
  expect(screen.getByText('暂无 final 分钟')).toBeTruthy();expect(screen.queryByRole('table')).toBeNull();
});
