// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import { http } from '../api';
import { CollectionModes, ReferenceNote, type ModeSnapshot } from './CollectionModes';

const mocks:MockAdapter[]=[],clients:QueryClient[]=[];
afterEach(()=>{cleanup();mocks.forEach(m=>m.restore());mocks.length=0;clients.forEach(c=>c.clear());clients.length=0;vi.useRealTimers();vi.restoreAllMocks();});
const snapshot:ModeSnapshot={time:'2026-11-22T09:00:00Z',reference_symbols:['BTC-USDT-SWAP','ETH-USDT-SWAP'],candles_only_symbols:[],history:[{symbol:'BTC-USDT-SWAP',mode:'reference',valid_from:'2026-11-01T00:00:00Z',valid_to:null,note:null}]};
function show(failed=false,data=snapshot){const mock=new MockAdapter(http);mocks.push(mock);mock.onGet('/collection/modes').reply(failed?503:200,failed?{}:data);const client=new QueryClient({defaultOptions:{queries:{retry:false,refetchInterval:30000}}});clients.push(client);return {mock,...render(<QueryClientProvider client={client}><CollectionModes/><ReferenceNote/></QueryClientProvider>)};}
it('lists reference modes and requires confirmation before resuming trades',async()=>{
  const {mock}=show();mock.onPut('/collection/modes/BTC-USDT-SWAP').reply(200,{effective_minute:'2026-11-22T09:03:00Z'});
  expect(await screen.findByText('BTC、ETH 为参考币，不参与排名')).toBeTruthy();
  fireEvent.click(await screen.findByRole('button',{name:'恢复采集成交 BTC-USDT-SWAP'}));
  expect(screen.getByRole('dialog').textContent).toContain('首个分钟可能需要修复');
  expect(screen.getAllByText('参考模式')).toHaveLength(2);
  expect(screen.getByText('11-01 00:00 UTC 起')).toBeTruthy();
  expect(screen.queryByRole('button',{name:'参考'})).toBeNull();
  expect(mock.history.put).toHaveLength(0);
  fireEvent.click(screen.getByRole('button',{name:'确认切换'}));
  await waitFor(()=>expect(mock.history.put).toHaveLength(1));
  expect(JSON.parse(mock.history.put[0].data)).toEqual({mode:'full'});
  expect(await screen.findByText(/将于 09:03 UTC 生效/)).toBeTruthy();
  await waitFor(()=>expect(mock.history.get).toHaveLength(2));
});
it('normalizes an added market and explains irreversible trade omission',async()=>{
  const {mock}=show();await screen.findByRole('button',{name:'恢复采集成交 BTC-USDT-SWAP'});
  fireEvent.change(screen.getByRole('textbox',{name:'加入观察队列'}),{target:{value:'sol'}});
  fireEvent.click(screen.getByRole('button',{name:'设为参考币'}));
  expect(screen.getByRole('dialog').textContent).toContain('SOL-USDT-SWAP');
  expect(screen.getByRole('dialog').textContent).toContain('期间的成交之后无法补回');
  fireEvent.click(screen.getByRole('button',{name:'取消'}));expect(mock.history.put).toHaveLength(0);
});
it('keeps failed mode reads unknown instead of claiming every symbol is full',async()=>{
  show(true);
  expect(await screen.findByRole('alert')).toBeTruthy();
  expect(screen.queryByText('暂无参考币，所有合约均采集成交')).toBeNull();
});

it('reads on mount without inheriting the global 30-second poll',async()=>{
  vi.useFakeTimers();
  const {mock}=show();
  await act(async()=>{await vi.advanceTimersByTimeAsync(1);});
  expect(mock.history.get).toHaveLength(1);
  await act(async()=>{await vi.advanceTimersByTimeAsync(120000);});
  expect(mock.history.get).toHaveLength(1);
});

it('formats pending reference switches in UTC without raw mode names',async()=>{
  vi.spyOn(Date,'now').mockReturnValue(Date.parse(snapshot.time));
  show(false,{...snapshot,history:[{...snapshot.history[0],valid_from:'2026-11-22T09:03:00Z'}]});
  expect(await screen.findByText('BTC-USDT-SWAP · 切换参考模式 · 将于 09:03 UTC 生效')).toBeTruthy();
});

it('formats a pending trade resumption with the same UTC receipt wording',async()=>{
  vi.spyOn(Date,'now').mockReturnValue(Date.parse(snapshot.time));
  show(false,{...snapshot,history:[{...snapshot.history[0],valid_to:'2026-11-22T09:04:00Z'}]});
  expect(await screen.findByText('BTC-USDT-SWAP · 恢复采集成交 · 将于 09:04 UTC 生效')).toBeTruthy();
});

it('labels candles-only symbols and does not claim the other sources stay on',async()=>{
  const interval={symbol:'BTC-USDT-SWAP',mode:'candles_only' as const,valid_from:'2026-11-01T00:00:00Z',valid_to:null,note:null};
  const {mock}=show(false,{...snapshot,candles_only_symbols:['BTC-USDT-SWAP'],current:[interval],history:[interval]});
  mock.onPut('/collection/modes/ETH-USDT-SWAP').reply(200,{effective_minute:'2026-11-22T09:03:00Z'});
  expect(await screen.findByText('仅 K 线')).toBeTruthy();
  expect(screen.getByRole('button',{name:'改为参考模式 BTC-USDT-SWAP'})).toBeTruthy();
  fireEvent.click(screen.getByRole('button',{name:'恢复全部采集 BTC-USDT-SWAP'}));
  const leaveDialog=screen.getByRole('dialog');
  expect(leaveDialog.textContent).toContain('恢复 BTC-USDT-SWAP 的全部数据采集');
  expect(leaveDialog.textContent).toContain('停采期间的数据仍为空');
  expect(leaveDialog.textContent).not.toContain('其他数据源保持采集');
  fireEvent.click(screen.getByRole('button',{name:'取消'}));
  fireEvent.change(screen.getByRole('textbox',{name:'加入观察队列'}),{target:{value:'eth'}});
  fireEvent.click(screen.getByRole('button',{name:'设为仅 K 线'}));
  const dialog=screen.getByRole('dialog');
  expect(dialog.textContent).toContain('ETH-USDT-SWAP');
  expect(dialog.textContent).toContain('1 分钟 K 线');
  expect(dialog.textContent).not.toContain('其他数据源保持采集');
  fireEvent.click(screen.getByRole('button',{name:'确认切换'}));
  await waitFor(()=>expect(mock.history.put).toHaveLength(1));
  expect(JSON.parse(mock.history.put[0].data)).toEqual({mode:'candles_only'});
});

it('formats a pending candles-only switch and its close in UTC',async()=>{
  vi.spyOn(Date,'now').mockReturnValue(Date.parse(snapshot.time));
  const opening={symbol:'ETH-USDT-SWAP',mode:'candles_only' as const,valid_from:'2026-11-22T09:03:00Z',valid_to:null,note:null};
  const closing={symbol:'BTC-USDT-SWAP',mode:'candles_only' as const,valid_from:'2026-11-01T00:00:00Z',valid_to:'2026-11-22T09:04:00Z',note:null};
  show(false,{...snapshot,history:[opening,closing]});
  expect(await screen.findByText('ETH-USDT-SWAP · 切换仅 K 线 · 将于 09:03 UTC 生效')).toBeTruthy();
  expect(screen.getByText('BTC-USDT-SWAP · 结束仅 K 线 · 将于 09:04 UTC 生效')).toBeTruthy();
});

it('defaults form submission to candles_only and shows OKX + Binance observation copy', async () => {
  const { mock } = show();
  mock.onPut('/collection/modes/HYPE-USDT-SWAP').reply(200, { effective_minute: '2026-11-22T09:03:00Z' });
  expect(
    await screen.findByText(
      '“仅 K 线”的币只保留 1 分钟 K 线，其他数据暂停采集，停采期间的数据补不回来；“参考模式”只停 OKX 逐笔成交。对 OKX 和币安同时生效。',
    ),
  ).toBeTruthy();
  const input = await screen.findByRole('textbox', { name: '加入观察队列' });
  expect(input.getAttribute('placeholder')).toBe('输入币名，如 HYPE');
  fireEvent.change(input, { target: { value: 'hype' } });
  fireEvent.submit(input.closest('form')!);
  const dialog = screen.getByRole('dialog');
  expect(dialog.textContent).toContain('HYPE-USDT-SWAP');
  expect(dialog.textContent).toContain('1 分钟 K 线');
  fireEvent.click(screen.getByRole('button', { name: '确认切换' }));
  await waitFor(() => expect(mock.history.put).toHaveLength(1));
  expect(JSON.parse(mock.history.put[0].data)).toEqual({ mode: 'candles_only' });
});
