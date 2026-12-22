import { expect, it } from 'vitest';
import { sourceNames as analysisSourceNames } from '../analysis';
import { sourceNames as librarySourceNames } from './library';
import fixture from '../../e2e/fixtures/pipeline.json';
import { finalLag, healthCell, pipelineNumber, pipelineSources, pipelineVerdict, referenceBaseNames, sourceNonValid, statusOrder, statusPresentation, storageRowCount, type PipelineStatus } from './pipeline';
const NOW=Date.parse(fixture.time);
function clean(){
  const data=structuredClone(fixture) as PipelineStatus;
  data.sources!.book={VALID:17340};for(const minute of data.minutes!)minute.non_valid.book=0;
  return data;
}
it('is ok for the intended seven-minute final lag, valid zeros and unobserved liquidations',()=>{
  const data=clean();expect(finalLag(data,NOW)).toBeCloseTo(7.6333,3);
  expect(pipelineVerdict(data,NOW).level).toBe('ok');
  expect(sourceNonValid('trade',{VALID:1,ZERO:2})).toBe(0);
  expect(sourceNonValid('obi',{VALID:1,ZERO:2})).toBe(0);
  expect(sourceNonValid('liq',{OBSERVED:1,NONE_OBSERVED:2})).toBe(0);
  expect(sourceNonValid('book',{VALID:1,NULL:2})).toBe(2);
});
it.each(['collector','heartbeat-missing','heartbeat-old','no-final','late-final','paused','critical-source','missing-rows'])('detects bad trigger %s',trigger=>{
  const data=clean();
  if(trigger==='collector')data.collector=null;
  if(trigger==='heartbeat-missing')data.collector!.heartbeat_age_seconds=null;
  if(trigger==='heartbeat-old')data.collector!.heartbeat_age_seconds=121;
  if(trigger==='no-final')data.latest_final_minute=null;
  if(trigger==='late-final')data.latest_final_minute=new Date(NOW-16*60000).toISOString();
  if(trigger==='paused')data.collector!.write!.paused=true;
  if(trigger==='critical-source')data.sources!.book={VALID:16473,MISSING:867};
  if(trigger==='missing-rows')data.window_rows=16473;
  expect(pipelineVerdict(data,NOW).level).toBe('bad');
});
it.each(['late','non-valid','missing','heartbeat','stream','degraded'])('detects warn trigger %s',trigger=>{
  const data=clean();
  if(trigger==='late')data.latest_final_minute=new Date(NOW-11*60000).toISOString();
  if(trigger==='non-valid')data.sources!.oi={VALID:17339,NULL:1};
  if(trigger==='missing')data.window_rows=17339;
  if(trigger==='heartbeat')data.collector!.heartbeat_age_seconds=31;
  if(trigger==='stream')data.collector!.streams!.trade=NOW/1000-121;
  if(trigger==='degraded')data.degraded=true;
  expect(pipelineVerdict(data,NOW).level).toBe('warn');
});
it('ignores liquidation silence and keeps all reasons with bad precedence',()=>{
  const data=clean();data.collector!.streams!.liquidation=NOW/1000-10000;
  expect(pipelineVerdict(data,NOW).level).toBe('ok');
  data.collector!.write!.paused=true;data.degraded=true;
  expect(pipelineVerdict(data,NOW)).toMatchObject({level:'bad'});
  expect(pipelineVerdict(data,NOW).reasons).toContain('部分统计超时');
});
it('uses snapshot heartbeat age and strict lag/heartbeat boundaries',()=>{
  const data=clean();data.collector!.heartbeat_age_seconds=30;
  expect(pipelineVerdict(data,NOW).level).toBe('ok');
  expect(pipelineVerdict(data,NOW+1000).level).toBe('ok');
  data.collector!.heartbeat_age_seconds=120;expect(pipelineVerdict(data,NOW).level).toBe('warn');
  data.latest_final_minute=new Date(NOW-15*60000).toISOString();expect(pipelineVerdict(data,NOW).level).toBe('warn');
  expect(pipelineVerdict(data,NOW+1000).level).toBe('bad');
});
it('labels and colours all statuses without merging zero with missing',()=>{
  for(const [status,label,className] of [
    ['VALID','有效','good'],['OBSERVED','有清算','good'],['NONE_OBSERVED','未见清算','zero'],['STALE','过期','degraded'],['PARTIAL','不全','degraded'],['MISSING','缺失','bad'],['INVALID','无效','bad'],['UNKNOWN','无K线','bad'],['NULL','未评估','null'],['FUTURE_STATUS','FUTURE_STATUS','bad'],
  ])expect(statusPresentation(status)).toEqual({label,className});
  expect(statusPresentation('ZERO','trade').label).toBe('无成交');expect(statusPresentation('ZERO','obi').label).toBe('零失衡');expect(statusPresentation('ZERO','book').label).toBe('零值');
  expect(pipelineSources).toHaveLength(10);
});
it('labels and counts the top trader position ratio source',()=>{
  const label='大户持仓比（金额）';
  expect(pipelineSources.find(source=>source.key==='tps')).toEqual({
    key:'tps',name:label,column:'top_position_ls_status',valid:['VALID'],
  });
  expect(analysisSourceNames.top_position_ls).toBe(label);
  expect(librarySourceNames.top_position_ls_status).toBe(label);
  expect(sourceNonValid('tps',{VALID:1,STALE:1,NULL:1})).toBe(2);
});
it('uses 5% strip and 1% heatmap boundaries, without treating null as zero',()=>{
  expect(healthCell(0,289)).toBe('clean');expect(healthCell(14,289)).toBe('warn');expect(healthCell(15,289)).toBe('bad');
  expect(healthCell(173,17340,.01)).toBe('warn');expect(healthCell(174,17340,.01)).toBe('bad');
  expect(healthCell(1,17340,.01,true)).toBe('provisional');expect(healthCell(0,17340,.01,true)).toBe('clean');
  expect(healthCell(null,289)).toBe('unknown');expect(healthCell(1,null)).toBe('unknown');
  expect(pipelineNumber(null)).toBe('—');expect(pipelineNumber(undefined)).toBe('—');expect(pipelineNumber(0)).toBe('0');
  expect(pipelineVerdict(fixture as PipelineStatus,NOW).level).toBe('warn');
});

it.each([
  [null,'—'],[undefined,'—'],[0,'0 行'],[12,'12 行'],[999,'999 行'],
  [1000,'1.0K 行'],[12000,'12.0K 行'],[12345,'12.3K 行'],
  [999999,'1000.0K 行'],[1000000,'1.0M 行'],[148723488,'148.7M 行'],
  [999999999,'1000.0M 行'],[1000000000,'1.0B 行'],[1234000000,'1.2B 行'],
] as const)('formats storage count %s as %s without erasing small nonzero counts',(value,expected)=>{
  expect(storageRowCount(value)).toBe(expected);
});

it('keeps deliberately uncollected trades outside the failure count',()=>{
  expect(sourceNonValid('trade',{VALID:2,NOT_COLLECTED:3})).toBe(0);
  expect(sourceNonValid('oi',{NOT_COLLECTED:10,MISSING:0})).toBe(0);
  expect(sourceNonValid('oi',{NOT_COLLECTED:10,MISSING:2})).toBe(2);
  expect(statusPresentation('NOT_COLLECTED','trade')).toEqual({label:'未采集（参考币，按设计）',className:'null',unit:'合约分钟'});
  expect(referenceBaseNames(['BTC-USDT-SWAP','ETH-USDT-SWAP'])).toBe('BTC、ETH');
  expect(referenceBaseNames([])).toBe('');
});

it('reports ok for Binance pipeline payloads without OKX trade_shards and with tls NOT_COLLECTED',()=>{
  const data=clean();
  data.venue='binance';
  data.expected_symbols=512;
  data.window_rows=512*60;
  data.window_final_rows=512*60;
  data.sources!.tls={NOT_COLLECTED:512*60};
  data.collector={
    heartbeat_age_seconds:4,
    instruments:512,
    streams:{kline:NOW/1000-5,mark:NOW/1000-5},
    write:null,
    loop:null,
    book_rest:null,
    mark_index:null,
    long_short:null,
    completeness:null,
  };
  expect(pipelineVerdict(data,NOW).level).toBe('ok');
});

it('treats SOURCE_GAP as non-error grey status without triggering pipeline warnings',()=>{
  expect(statusOrder.indexOf('SOURCE_GAP')).toBe(statusOrder.indexOf('NOT_COLLECTED')+1);
  expect(sourceNonValid('als',{VALID:10,SOURCE_GAP:2})).toBe(0);
  expect(sourceNonValid('tps',{VALID:10,SOURCE_GAP:2,STALE:1})).toBe(1);
  expect(statusPresentation('SOURCE_GAP','als')).toEqual({label:'币安未提供',className:'null',unit:'合约分钟'});

  const data=clean();
  data.venue='binance';
  data.sources!.als={VALID:17338,SOURCE_GAP:2};
  data.sources!.tps={VALID:17337,SOURCE_GAP:3};
  const verdict=pipelineVerdict(data,NOW);
  expect(verdict.level).toBe('ok');
  expect(verdict.reasons.some(reason=>reason.includes('存在非有效行'))).toBe(false);
});
