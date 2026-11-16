// @vitest-environment jsdom
import {cleanup,render,screen} from '@testing-library/react';
import {afterEach,expect,it} from 'vitest';
import {Pulse} from './Pulse';
import type {CrossSectionRow,FocusWindow} from '../screener';

afterEach(cleanup);
const base=(symbol:string):CrossSectionRow=>({symbol,time:'2026-11-14T05:00:00Z',is_final:true});
function payload(symbol:string,w:FocusWindow,status:string,volume:number,delta:number,long:number,short:number):CrossSectionRow{
  return {...base(symbol),['trade_status_'+w]:status,['liq_status_'+w]:status,
    ['volume_usd_'+w]:volume,['delta_usd_'+w]:delta,
    ['long_liq_usd_'+w]:long,['short_liq_usd_'+w]:short,
    ['trade_valid_minutes_'+w]:status==='VALID'?(w==='24h'?1440:4320):status==='INCOMPLETE'?696:0,
    ['liq_valid_minutes_'+w]:status==='VALID'?(w==='24h'?1440:4320):status==='INCOMPLETE'?696:0};
}
it.each(['24h','72h'] as const)('totals only VALID long-window values and exposes incomplete counts for %s',window=>{
  const rows=[payload('ZERO',window,'VALID',0,0,0,0),
    payload('FULL',window,'VALID',125,-25,20,30),
    payload('PARTIAL',window,'INCOMPLETE',1e9,1e9,1e9,1e9),
    payload('MISSING',window,'MISSING',1e9,1e9,1e9,1e9),base('OLD-API')];
  render(<Pulse rows={rows} window={window} phone={false}/>);
  const volume=screen.getByText('成交额 · '+window).parentElement!;
  expect(volume.textContent).toContain('$125');
  expect(volume.textContent).toContain('−$25');
  expect(volume.textContent).toContain('有效 2/5 · 1 个窗口不全');
  const liquidation=screen.getByText('清算 · '+window).parentElement!;
  expect(liquidation.textContent).toContain('$20');
  expect(liquidation.textContent).toContain('$30');
  expect(liquidation.textContent).toContain('有效 2/5 · 1 个窗口不全');
});
it.each(['24h','72h'] as const)('shows long-window phone totals and their coverage note for %s',window=>{
  render(<Pulse rows={[payload('FULL',window,'VALID',125,0,20,30),payload('PARTIAL',window,'INCOMPLETE',1e9,1e9,1e9,1e9)]} window={window} phone/>);
  const pulse=screen.getByLabelText('市场脉搏');
  expect(pulse.textContent).toContain('$125');
  expect(pulse.textContent).toContain('$20');
  expect(pulse.textContent).toContain('$30');
  expect(pulse.textContent).toContain('成交 有效 1/2 · 1 个窗口不全');
  expect(pulse.textContent).toContain('清算 有效 1/2 · 1 个窗口不全');
});
it.each([false,true])('handles old API fields without inventing Pulse totals (phone=%s)',phone=>{
  render(<Pulse rows={[base('OLD-API')]} window="72h" phone={phone}/>);
  const pulse=screen.getByLabelText('市场脉搏');
  expect(pulse.textContent).toContain('有效 0/1 · 0 个窗口不全');
  expect(pulse.textContent).not.toContain('$0');
  expect(pulse.textContent).not.toContain('NaN');
  expect(pulse.textContent).not.toContain('undefined');
});
