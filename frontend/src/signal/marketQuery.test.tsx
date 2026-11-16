// @vitest-environment jsdom
import { act, cleanup, renderHook, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import MockAdapter from 'axios-mock-adapter';
import { expect, it } from 'vitest';
import { m2Http } from '../m2';
import { minuteOptions, useMinuteRows, type MinuteRow } from './marketData';
it('requests 500 minute rows and keeps successful same-key data during background refetch',async()=>{
  const mock=new MockAdapter(m2Http),client=new QueryClient({defaultOptions:{queries:{retry:false,gcTime:0}}});
  const rows:MinuteRow[]=[{symbol:'BTC-USDT-SWAP',time:'2026-11-14T12:00:00Z',is_final:true}];
  let finish:((value:[number,MinuteRow[]])=>void)|undefined;
  mock.onGet('/features/BTC-USDT-SWAP').replyOnce(200,rows);
  mock.onGet('/features/BTC-USDT-SWAP').reply(()=>new Promise<[number,MinuteRow[]]>(resolve=>{finish=resolve;}));
  const wrapper=({children}:{children:ReactNode})=><QueryClientProvider client={client}>{children}</QueryClientProvider>;
  try {
    const hook=renderHook(()=>useMinuteRows('BTC-USDT-SWAP'),{wrapper});
    await waitFor(()=>expect(hook.result.current.data).toEqual(rows));
    expect(mock.history.get[0].params).toEqual({limit:500});
    act(()=>{void hook.result.current.refetch();});
    await waitFor(()=>expect(hook.result.current.isFetching).toBe(true));
    expect(hook.result.current.data).toEqual(rows);expect(hook.result.current.isPending).toBe(false);
    await waitFor(()=>expect(finish).toBeTypeOf('function'));
    await act(async()=>{finish?.([200,rows]);});
    expect(minuteOptions('BTC-USDT-SWAP').refetchInterval).toBe(60000);
  } finally {cleanup();client.clear();mock.restore();}
});
