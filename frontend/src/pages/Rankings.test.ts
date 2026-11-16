import { expect, it } from 'vitest';
import { rankingBoards, liquidationBar, rankingTask, secondaryText } from '../signal/rankings';
import type { CrossSectionRow } from '../screener';
import { analysisView, type AnalysisTask } from '../m2';
export function fixture(symbol:string,price=1,volume=100,delta=10,oi=2,long=30,short=10,w='1h'):CrossSectionRow {
  return {symbol,time:'2026-11-16T10:42:00Z',is_final:true,
    [`price_change_pct_${w}`]:price,[`price_change_pct_${w}_status`]:'VALID',
    [`oi_change_pct_${w}`]:oi,[`oi_change_pct_${w}_status`]:'VALID',
    [`volume_usd_${w}`]:volume,[`delta_usd_${w}`]:delta,[`trade_status_${w}`]:'VALID',
    [`long_liq_usd_${w}`]:long,[`short_liq_usd_${w}`]:short,[`liq_status_${w}`]:'VALID'};
}
it('orders and filters all six boards independently, never counting sign exclusions as invalid',()=>{
  const rows=[fixture('A',5,100,-1,0,20,10),fixture('B',-4,300,50,8,0,0),fixture('C',0,0,0,-1,30,40),fixture('D',2,200,10,3,4,6)];
  const boards=rankingBoards(rows,'1h');
  const symbols=(id:string)=>boards.find(board=>board.id===id)!.top.map(item=>item.row.symbol);
  expect(symbols('gain')).toEqual(['A','D']);expect(symbols('loss')).toEqual(['B']);
  expect(symbols('volume')).toEqual(['B','D','A','C']);expect(symbols('delta')).toEqual(['B','D']);
  expect(symbols('oi')).toEqual(['B','D']);expect(symbols('liq')).toEqual(['C','A','D']);
  expect(boards.every(board=>board.excluded===0&&board.participants===4)).toBe(true);
  expect(boards.find(board=>board.id==='volume')!.top.at(-1)!.value).toBe(0);
});
it('takes ten per board with deterministic symbol tie breaks',()=>{
  const rows=Array.from({length:20},(_,i)=>fixture(`S${String(i).padStart(2,'0')}`,i+1));
  const gain=rankingBoards(rows,'1h')[0];
  expect(gain.top).toHaveLength(10);expect(gain.top[0].row.symbol).toBe('S19');expect(gain.top.at(-1)!.row.symbol).toBe('S10');
  expect(rankingBoards([fixture('B'),fixture('A')],'1h')[0].top.map(item=>item.row.symbol)).toEqual(['A','B']);
});
it('excludes null, absent, non-finite and non-VALID payloads without manufacturing zero',()=>{
  const invalid={...fixture('INVALID',999,999,999,999),price_change_pct_1h_status:'ENDPOINT_STALE',oi_change_pct_1h_status:'ENDPOINT_INVALID',trade_status_1h:'INCOMPLETE',liq_status_1h:'MISSING'};
  const broken={...fixture('BROKEN'),price_change_pct_1h:NaN,oi_change_pct_1h:Infinity,volume_usd_1h:null,delta_usd_1h:undefined,long_liq_usd_1h:null};
  for(const board of rankingBoards([fixture('GOOD'),invalid,broken],'1h')){
    expect(board.excluded).toBe(2);expect(board.participants).toBe(1);
    expect(board.top.every(item=>item.row.symbol==='GOOD')).toBe(true);
  }
});
it('counts 289 incomplete 72h rows and distinguishes no positive values',()=>{
  const rows=Array.from({length:289},(_,i)=>({...fixture(String(i),1,100,10,2,3,1,'72h'),price_change_pct_72h:null,price_change_pct_72h_status:'ENDPOINT_MISSING',oi_change_pct_72h:null,oi_change_pct_72h_status:'ENDPOINT_MISSING',trade_status_72h:'INCOMPLETE',liq_status_72h:'INCOMPLETE'}));
  for(const board of rankingBoards(rows,'72h')){
    expect(board.top).toEqual([]);expect(board.excluded).toBe(289);
    expect(board.empty).toBe('289 个合约 72h 状态不全，未参与排名');
  }
  const flat=rankingBoards([fixture('FLAT',0,0,0,0,0,0)],'1h');
  expect(flat[0].empty).toBe('本窗口没有符合条件的合约');expect(flat[0].excluded).toBe(0);
});
it('gates secondary values by their own status and scales liquidation segments to the board max',()=>{
  const boards=rankingBoards([{...fixture('A'),trade_status_1h:'INCOMPLETE'},fixture('B',2)],'1h');
  const gain=boards[0],thin=gain.top.find(item=>item.row.symbol==='A')!;
  expect(secondaryText(thin,gain.secondaryMetric!)).toBe('—');
  expect(liquidationBar({row:fixture('A'),value:40,long:30,short:10},80)).toEqual({long:37.5,short:12.5});
  expect(liquidationBar({row:fixture('A'),value:0,long:0,short:0},0)).toEqual({long:0,short:0});
});
it('finds analysis by symbol and actual duration, independent of timeframe label',()=>{
  const task=analysisView({id:'a',symbol:'BTC-USDT-SWAP',start_time:'2026-11-16T09:42:00Z',end_time:'2026-11-16T10:42:00Z',status:'completed',result:null,error:null,created_at:'',updated_at:''} as AnalysisTask);
  task.timeframe='legacy label';
  expect(rankingTask([task],'BTC-USDT-SWAP','1h')).toBe(task);
  expect(rankingTask([task],'BTC-USDT-SWAP','15m')).toBeUndefined();
  expect(rankingTask([task],'ETH-USDT-SWAP','1h')).toBeUndefined();
  expect(rankingTask([task],'BTC-USDT-SWAP','72h')).toBeUndefined();
});
