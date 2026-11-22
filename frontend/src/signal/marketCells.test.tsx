// @vitest-environment jsdom
import { cleanup, render, screen, fireEvent, within } from '@testing-library/react';
import * as Tooltip from '@radix-ui/react-tooltip';
import { afterAll, afterEach, beforeAll, expect, it, vi } from 'vitest';
import { MarketCell, partialTradeReason } from './marketCells';
import { MarketMinutes } from './MarketMinutes';
import type { MinuteRow } from './marketData';
// Radix measures tooltip content. jsdom supplies no ResizeObserver.
beforeAll(()=>{
  vi.stubGlobal('ResizeObserver',class {
    observe() {}
    unobserve() {}
    disconnect() {}
  });
});
afterAll(()=>vi.unstubAllGlobals());
const row:MinuteRow={symbol:'BTC-USDT-SWAP',time:'2026-11-14T12:00:00Z',is_final:true,volume_usd:120,delta_usd:-20,trade_status:'VALID',oi_status:'VALID',oi:999,liq_status:'OBSERVED',long_liq_usd:12,short_liq_usd:0};
const show=(field:string,changes:Partial<MinuteRow>={})=>render(<Tooltip.Provider delayDuration={0}><MarketCell row={{...row,...changes}} field={field}/></Tooltip.Provider>);
afterEach(cleanup);
it('renders valid values, colors nonzero delta and keeps confirmed zeros neutral',()=>{
  let view=show('delta_usd');expect(view.container.querySelector('.sg-down')).not.toBeNull();view.unmount();
  view=show('delta_usd',{delta_usd:0});expect(view.container.textContent).toBe('$0');expect(view.container.querySelector('.sg-up,.sg-down')).toBeNull();view.unmount();
  view=show('volume_usd',{trade_status:'ZERO',volume_usd:null});expect(view.container.textContent).toBe('$0');
});
it('shows observed partial volume with tag but suppresses partial delta',()=>{
  const view=show('volume_usd',{trade_status:'PARTIAL'});expect(screen.getByText('不全')).toBeTruthy();expect(view.container.querySelector('.sg-muted')?.textContent).toContain('120');view.unmount();
  const delta=show('delta_usd',{trade_status:'PARTIAL'});expect(delta.container.textContent).toBe('—');
});
it.each([['MISSING','缺失'],['UNKNOWN','未知'],['INVALID','无效']])('never fabricates zero for %s',(state,label)=>{
  const view=show('volume_usd',{trade_status:state,volume_usd:0});expect(view.container.textContent).toBe(label);
});
it('does not turn unobserved liquidations into zero',()=>{
  const view=show('liquidations',{liq_status:'NONE_OBSERVED'});expect(view.container.textContent).toBe('未见');view.unmount();
  const observed=show('liquidations');expect(observed.container.textContent).toContain('$0');expect(observed.container.textContent).toContain('12');
});
it.each<[string,Partial<MinuteRow>,string]>([['oi',{oi_status:'STALE'},'过期'],['obi_10bps',{book_status:'VALID',obi_10bps_status:'UNCOVERED'},'未覆盖'],['basis_mark_index_bps',{basis_status:'INVALID'},'无效']])('gates %s by source status',(field,changes,label)=>{
  expect(show(field,changes).container.textContent).toBe(label);
});
it('warns on subunit quality and gives tags a reason tooltip',async()=>{
  const view=show('quality',{quality:.75});expect(view.container.querySelector('.sg-warning')?.textContent).toBe('75%');view.unmount();
  show('oi',{oi_status:'STALE'});fireEvent.focus(screen.getByText('过期'));
  expect((await screen.findAllByText('oi来源已过期')).length).toBeGreaterThan(0);
});

it.each(['PARTIAL','INCOMPLETE'])('phone %s amount keeps all digits and an accessible amber marker',state=>{
  const rows=[{...row,trade_status:state,volume_usd:250000}];
  const view=render(<Tooltip.Provider><div className="sg mk-phone"><MarketMinutes rows={rows} phone/></div></Tooltip.Provider>);
  const minute=screen.getAllByRole('row')[1];
  const amount=within(minute).getAllByRole('cell')[2];
  expect(amount.textContent).toBe('$250.0K');
  expect(within(amount).queryByText('不全')).toBeNull();
  const marker=within(amount).getByRole('img',{name:partialTradeReason});
  expect(marker.getAttribute('title')).toBe(partialTradeReason);
  expect(marker.classList.contains('mk-incomplete-dot')).toBe(true);
  const delta=within(minute).getAllByRole('cell')[3];
  expect(delta.textContent).toBe('—');
  expect(within(delta).getByRole('img').getAttribute('aria-label')).toContain('不给净流入');
  view.rerender(<Tooltip.Provider><div className="sg"><MarketMinutes rows={rows} phone={false}/></div></Tooltip.Provider>);
  const desktopAmount=within(screen.getAllByRole('row')[1]).getAllByRole('cell')[2];
  expect(within(desktopAmount).getByText('不全')).toBeTruthy();
  expect(desktopAmount.textContent).toContain('$250.0K');
});

it('shows reference trade status as muted, never a warning or an invented zero',()=>{
  const view=show('volume_usd',{trade_status:'NOT_COLLECTED',volume_usd:null});
  const tag=screen.getByText('未采集');
  expect(tag.classList.contains('sg-muted')).toBe(true);
  expect(tag.classList.contains('sg-tag-warning')).toBe(false);
  expect(view.container.textContent).not.toContain('$0');
});
