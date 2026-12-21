import { describe, expect, it } from 'vitest';
import fixture from '../../e2e/fixtures/quality-overview.json';
import burstFixture from '../../e2e/fixtures/quality-queue-bursts.json';
import pipelineFixture from '../../e2e/fixtures/quality-pipeline.json';
import { checks, checkState, checkSummary, detail, dur, eventMeaning, finalImpact, isSilence, logParams, qualityVerdict, queueHistory, queueWait, queueWaitText, runSlots, sortEventGroups, type EventGroup, type QualityOverview } from './quality';
import type { PipelineStatus } from './pipeline';
const now=Date.parse(fixture.time);
const fresh=()=>structuredClone(fixture) as unknown as QualityOverview;
function clean(){const data=fresh();data.integrity.latest!.failures={};data.integrity.latest!.errors={};data.integrity.runs=[data.integrity.latest!];return data;}
describe('quality verdict',()=>{
  it('covers unavailable and empty histories without calling them healthy',()=>{
    expect(qualityVerdict(undefined,now).level).toBe('warn');
    const data=fresh();data.integrity.runs=null;expect(qualityVerdict(data,now).reasons).toContain('完整性检查记录暂不可用');
    data.integrity={runs:[],latest:null};expect(qualityVerdict(data,now).reasons[0]).toContain('下次检查在 :00/:15/:30/:45');
  });
  it('prioritizes failures and stale nonempty history over timeouts and degraded data',()=>{
    const result=qualityVerdict(fresh(),now);expect(result.level).toBe('bad');expect(result.reasons.join(' · ')).toContain('缺失 K 线：JCT-USDT-SWAP');expect(result.reasons.join(' · ')).toContain('重算积压 141 个合约');
    const data=clean();data.integrity.latest!.time=new Date(now-21*60000).toISOString();expect(qualityVerdict(data,now).level).toBe('bad');
  });
  it('covers errors, degraded and healthy including the exact 20 minute boundary',()=>{
    const data=clean();expect(qualityVerdict(data,now).level).toBe('ok');
    data.integrity.latest!.errors={outside_crypto_scope:'TimeoutError'};expect(qualityVerdict(data,now).level).toBe('warn');
    data.integrity.latest!.errors={};data.degraded=true;expect(qualityVerdict(data,now).level).toBe('warn');
    data.degraded=false;data.integrity.latest!.time=new Date(now-20*60000).toISOString();expect(qualityVerdict(data,now).level).toBe('ok');
  });
});
it('draws recorded fail, timeout and pass slots, leaving missing slots unrun',()=>{
  const data=clean(),run=data.integrity.latest!;run.time=new Date(Math.floor(now/900000)*900000).toISOString();run.failures={missing_candles:{count:1,symbols:[]}};run.errors={outside_crypto_scope:'TimeoutError'};
  expect(runSlots([run],'missing_candles',now).at(-1)!.state).toBe('fail');
  expect(runSlots([run],'outside_crypto_scope',now).at(-1)!.state).toBe('timeout');
  expect(runSlots([run],'bad_ohlc',now).at(-1)!.state).toBe('pass');
  expect(runSlots([run],'bad_ohlc',now).slice(0,-1).every(slot=>slot.state==='not-run')).toBe(true);
  expect(checkSummary([run],'bad_ohlc',now)?.pass).toBe(1);expect(checkSummary(null,'bad_ohlc',now)).toBeNull();
  expect(checkState(run,'unknown')).toBe('not-run');expect(checks).toHaveLength(8);
});
describe('queue snapshot history',()=>{
  const burst=()=>structuredClone(burstFixture) as unknown as QualityOverview;
  const clock=Date.parse(burstFixture.time);
  it('keeps the real burst shape neutral, with 96 slots and missing slots distinct from zero',()=>{
    const result=queueHistory(burst().integrity.runs,clock);
    expect(result.slots).toHaveLength(96);expect(result.peak).toBe(229);
    expect(result.slots.filter(slot=>slot.minutes!==null).map(slot=>slot.minutes)).toEqual([141,1,0,12,0,229]);
    expect(result.slots.every(slot=>!slot.warn)).toBe(true);
    expect(result.maxWait).toEqual({wait:9,time:'2026-11-22T09:15:00+00:00'});
    expect(result).toMatchObject({overCount:0,checkCount:6});
    const data=burst();data.integrity.runs![5].queue=null;
    expect(queueHistory(data.integrity.runs,clock).slots.at(-1)!.minutes).toBeNull();
  });
  it('uses snapshot time, the strict 15 minute boundary, and actual check attempts',()=>{
    const data=burst(),runs=data.integrity.runs!;
    runs[0].queue!.feature.oldest_pending_since='2026-11-22T07:15:00Z';
    runs[1].queue!.feature.oldest_pending_since='2026-11-22T07:45:00Z';
    runs[0].failures.oldest_invalidation={count:1,symbols:[]};
    runs[2].checks=[];runs[3].errors.oldest_invalidation='TimeoutError';
    const result=queueHistory(runs,clock),recorded=result.slots.filter(slot=>slot.minutes!==null);
    expect(result.maxWait).toEqual({wait:30,time:runs[0].time});
    expect(result).toMatchObject({overCount:1,checkCount:5});
    expect(recorded[0].warn).toBe(true);expect(recorded[1].warn).toBe(false);
    // A recorded failure is authoritative even without a known wait.
    runs[1].queue!.feature.oldest_pending_since=null;runs[1].failures.oldest_invalidation={count:1,symbols:[]};
    expect(queueHistory(runs,clock).slots.filter(slot=>slot.minutes!==null)[1].warn).toBe(true);
  });
  it('preserves unknown histories and null queues, and reports known empty snapshots as zero',()=>{
    for(const runs of [null,[]])expect(queueHistory(runs,clock)).toMatchObject({maxWait:null,peak:null,overCount:null,checkCount:null});
    const data=burst(),run=data.integrity.runs![0];run.queue=null;
    expect(queueHistory([run],clock).maxWait).toBeNull();expect(queueWait(null,clock)).toBeNull();
    run.queue=structuredClone(data.queue);run.queue!.feature.oldest_pending_since='not-a-time';
    expect(queueWait(run.queue,clock)).toBeNull();expect(queueWaitText(null)).toBe('—');expect(queueWaitText(0)).toBe('0 分');expect(queueWaitText(90)).toBe('1.5 小时');
    run.queue=structuredClone(data.integrity.runs![2].queue);
    expect(queueHistory([run],clock).maxWait).toEqual({time:run.time,wait:0});
  });
  it('bounds records to the 96 slots, excludes future records and selects the latest per slot',()=>{
    const data=burst(),run=data.integrity.runs!.at(-1)!;
    const future={...run,time:new Date(clock+30000).toISOString()};
    const old={...run,time:new Date(Math.floor(clock/900000)*900000-96*900000).toISOString()};
    const earlier={...run,queue:null},later={...run,time:new Date(clock+10000).toISOString()};
    const result=queueHistory([future,old,earlier,later],clock+20000);
    expect(result.slots.at(-1)!.minutes).toBe(229);expect(result.checkCount).toBe(2);
    expect(result.slots.filter(slot=>slot.minutes!==null)).toHaveLength(1);
  });
});
it('places silence last, explains it, and keeps unknown groups and unavailable impact explicit',()=>{
  const data=fresh(),groups=sortEventGroups(data.events!.groups);expect(isSilence(groups.at(-1)!)).toBe(true);expect(eventMeaning(groups.at(-1)!).meaning).toContain('无成交为有效零');
  const unknown={...groups[0],data_type:'future',issue_type:'new',kind:null} as EventGroup;
  expect(eventMeaning(unknown)).toMatchObject({label:'future/new',meaning:''});expect(finalImpact(unknown,pipelineFixture as PipelineStatus)).toBeNull();expect(finalImpact(groups[0])).toBeNull();
  for(const [type,key] of [['trade','trade'],['orderbook','book'],['open_interest','oi'],['liquidation','liq'],['mark_index','basis'],['funding','funding']] as const){
    const expected=pipelineFixture.hours.reduce((sum,hour)=>sum+hour.non_valid[key],0);
    expect(finalImpact({...groups[0],data_type:type},pipelineFixture as PipelineStatus)).toBe(expected);
  }
  const pipeline=structuredClone(pipelineFixture) as PipelineStatus;pipeline.hours=null;expect(finalImpact(groups[0],pipeline)).toBeNull();
});
it.each([
  [{latency_ms:11043},'延迟 11.0 秒'],[{age_seconds:180},'迟到 3 分钟'],[{silence_seconds:3600},'静默 1.0 小时'],
  [{mark_price:'101',index_price:'100'},'标记 101 / 指数 100 · 100 bps'],[{previous:300,current:120},'早于上一条 3 分钟'],
  [{missing:12},'ID 跳 12（非丢失证明）'],[{unknown:true},'unknown: true'],[{latency_ms:null},'延迟 —'],
])('formats detail %j',(details,expected)=>expect(detail({details})).toBe(expected));
it('bounds fallback text and formats the duration boundaries without null zeros',()=>{
  expect(Array.from(detail({details:{long:'字'.repeat(100)}}))).toHaveLength(60);
  expect(dur(119)).toBe('119.0 秒');expect(dur(120)).toBe('2 分钟');expect(dur(3600)).toBe('1.0 小时');expect(dur(null)).toBe('—');
});
it('bounds logs to 24h and forwards filters, paging and normalized contracts',()=>{
  expect(logParams({hide_trade_silence:true,data_type:'trade',symbol:'btc'},2,now)).toMatchObject({data_type:'trade',hide_trade_silence:true,symbol:'BTC-USDT-SWAP',page:2,size:20,start_time:new Date(now-86400000).toISOString(),end_time:new Date(now).toISOString()});
  expect(logParams({hide_trade_silence:false,symbol:'__system__'},1,now).symbol).toBe('__system__');
});

const integrity=(key:string,details:Record<string,unknown>)=>({data_type:'integrity',issue_type:'integrity_'+key,time:'2026-11-18T03:00:00Z',details});
it.each([
  ['missing_candles','缺 1,234 行 K 线'],['trade_gap_unrepaired','1,234 根 K 线成交不足'],
  ['missing_features','缺 1,234 行特征'],['trade_volume_over','1,234 根 K 线成交超量'],
  ['bad_ohlc','1,234 根 K 线异常'],['duplicate_liquidations','1,234 组重复清算'],
  ['outside_crypto_scope','1,234 处（表 × 合约）'],['future','发现 1,234'],
])('uses the precise integrity unit for %s',(key,text)=>expect(detail(integrity(key,{count:1234}))).toBe(text));
it.each([[0,''],[1,' · S0'],[2,' · S0、S1'],[4,' · S0、S1 等 4 个'],[20,' · S0、S1 等 ≥20 个']] as const)('summarizes %s contracts',(size,suffix)=>{
  const symbols=Array.from({length:size},(_,i)=>`S${i}-USDT-SWAP`);
  expect(detail(integrity('missing_candles',{count:1,symbols}))).toBe('缺 1 行 K 线'+suffix);
});
it('uses the check timestamp for queue wait and distinguishes an error from findings',()=>{
  expect(detail(integrity('oldest_invalidation',{oldest_pending:'2026-11-18T01:30:00Z'}))).toBe('最早标记已等 1.5 小时');
  expect(detail(integrity('bad_ohlc',{check_error:'TimeoutError'}))).toBe('检查超时 · 本轮无结论');
  expect(detail(integrity('bad_ohlc',{check_error:'PostgresError'}))).toBe('检查出错 · PostgresError');
});
it('explains collector repair failures with local minute and bounded unknown errors',()=>{
  const row={data_type:'trade',issue_type:'trade_gap_unrepaired',details:{minute:'2026-11-18T02:00:00Z',error:'trade history page limit exceeded (1000 pages)'}};
  const date=new Date(row.details.minute),local=`${String(date.getMonth()+1).padStart(2,'0')}-${String(date.getDate()).padStart(2,'0')} ${String(date.getHours()).padStart(2,'0')}:${String(date.getMinutes()).padStart(2,'0')}`;
  expect(detail(row)).toBe(local+' 无法补拉 · 超过 1000 页上限');
  row.details.error='字'.repeat(50);expect(detail(row)).toBe(local+' 无法补拉 · '+'字'.repeat(40));
});
it('appends suppressed counts and never wraps fallback objects in JSON braces',()=>{
  expect(detail({details:{latency_ms:1000,suppressed:1234}})).toBe('延迟 1.0 秒 +1,234 限流');
  expect(detail({details:{future:{count:2},suppressed:0}})).toBe('future: count: 2');
});
it('keeps impact unknown when any hourly count is unavailable',()=>{
  const pipeline=structuredClone(pipelineFixture) as PipelineStatus;
  pipeline.hours![0].non_valid=null;
  expect(finalImpact(fresh().events!.groups[0],pipeline)).toBeNull();
});

it('describes liquidation latency with Binance push copy',()=>{
  const liqGroup={...fresh().events!.groups[0],data_type:'liquidation',issue_type:'latency',kind:null} as EventGroup;
  expect(eventMeaning(liqGroup)).toEqual({label:'延迟 > 5 秒',meaning:'清算推送延迟（币安推送）',level:'warn'});
});
