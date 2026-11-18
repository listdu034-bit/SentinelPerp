import { describe, expect, it } from 'vitest';
import fixture from '../../e2e/fixtures/quality-overview.json';
import pipelineFixture from '../../e2e/fixtures/quality-pipeline.json';
import { checks, checkState, checkSummary, detail, dur, eventMeaning, finalImpact, isSilence, logParams, qualityVerdict, queueProgress, runSlots, sortEventGroups, type EventGroup, type QualityOverview } from './quality';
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
it('computes queue velocity from real elapsed time, with unknown and not shrinking cases',()=>{
  const data=fresh(),result=queueProgress(data.integrity.runs,data.queue);
  expect(result.speed).toBeCloseTo(33.6);expect(result.etaSeconds).toBeCloseTo(287926/33.6*60);expect(result.shrinking).toBe(true);
  const latest=data.integrity.latest!;
  expect(queueProgress([latest],data.queue)).toMatchObject({speed:null,etaSeconds:null,shrinking:null});
  expect(queueProgress(null,data.queue).speed).toBeNull();expect(queueProgress(data.integrity.runs,null).etaSeconds).toBeNull();
  const previous=structuredClone(latest);previous.time=new Date(Date.parse(latest.time)-10*60000).toISOString();previous.queue!.feature.minutes=latest.queue!.feature.minutes;
  expect(queueProgress([latest,previous],data.queue)).toMatchObject({speed:0,etaSeconds:null,shrinking:false});
  previous.queue!.feature.minutes-=10;expect(queueProgress([latest,previous],data.queue).speed).toBe(-1);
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
