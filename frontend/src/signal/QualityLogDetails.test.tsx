// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, expect, it } from 'vitest';
import { MemoryRouter } from 'react-router-dom';
import QualityLogDetails from './QualityLogDetails';
import type { QualityLogResponse } from '../types';
afterEach(cleanup);
const row=(patch:Partial<QualityLogResponse>):QualityLogResponse=>({time:'2026-11-18T03:00:00Z',event_id:'detail-test',symbol:'__system__',exchange:'OKX',data_type:'integrity',issue_type:'integrity_missing_candles',severity:'error',details:{count:1234,start:'2026-11-18T00:00:00Z',end:'2026-11-18T02:00:00Z',symbols:['BTC-USDT-SWAP','ETH-USDT-SWAP']},...patch});
function show(value:QualityLogResponse){return render(<MemoryRouter><QualityLogDetails row={value}/></MemoryRouter>);}
it('labels findings and links every contract, keeping raw JSON collapsed until toggled',()=>{
  const view=show(row({}));
  for(const label of ['检查','区间','数量','合约'])expect(screen.getByText(label)).toBeTruthy();
  expect(screen.getByText('缺 1,234 行 K 线')).toBeTruthy();expect(screen.getByText(/不含结束分钟/)).toBeTruthy();
  expect(screen.getByRole('link',{name:/BTC/}).getAttribute('href')).toBe('/markets/BTC-USDT-SWAP');
  expect(screen.getAllByRole('link')).toHaveLength(2);expect(view.container.querySelector('.q-json')).toBeNull();
  const toggle=screen.getByRole('button',{name:'原始 JSON ▸'});expect(toggle.getAttribute('aria-expanded')).toBe('false');
  fireEvent.click(toggle);expect(toggle.getAttribute('aria-expanded')).toBe('true');expect(view.container.querySelector('.q-json')!.textContent).toContain('"count": 1234');
  fireEvent.click(toggle);expect(view.container.querySelector('.q-json')).toBeNull();
});
it('explains timeout as no conclusion rather than a finding',()=>{
  show(row({details:{check_error:'TimeoutError'}}));expect(screen.getByText('结果')).toBeTruthy();expect(screen.getByText('超过 20 秒期限，本轮没有结论；不代表发现了问题')).toBeTruthy();expect(screen.queryByText('数量')).toBeNull();
});
it('explains a collector page cap with minute, reason and durable handling',()=>{
  show(row({data_type:'trade',issue_type:'trade_gap_unrepaired',details:{minute:'2026-11-18T01:00:00Z',error:'trade history page limit exceeded (1000 pages)'}}));
  for(const label of ['分钟','原因','处理'])expect(screen.getByText(label)).toBeTruthy();
  expect(screen.getByText('OKX 成交历史超过 1000 页上限，无法补拉')).toBeTruthy();expect(screen.getByText('已记为不可修复，采集器重启后不再重试')).toBeTruthy();
});
it('renders the oldest marker instead of a count, and notes the symbol cap',()=>{
  show(row({issue_type:'integrity_oldest_invalidation',details:{oldest_pending:'2026-11-18T01:00:00Z',symbols:Array.from({length:20},(_,i)=>`S${i}-USDT-SWAP`)}}));
  expect(screen.getByText('最早标记')).toBeTruthy();expect(screen.getByText(/检查时已等 2.0 小时/)).toBeTruthy();expect(screen.getByText('最多列出 20 个')).toBeTruthy();expect(screen.getAllByRole('link')).toHaveLength(20);
});
it('translates generic keys and formats durations and numbers',()=>{
  show(row({data_type:'trade',issue_type:'latency',details:{latency_ms:2000,aggregate_count:10,note:'example',future:true}}));
  for(const text of ['延迟','2.0 秒','聚合条数','10','说明','example','future','true'])expect(screen.getByText(text)).toBeTruthy();
});
