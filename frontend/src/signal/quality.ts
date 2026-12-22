import type { QualityLogResponse } from '../types';
import { clockTime, shortTime } from '../format';
import { finiteNumber, type HealthLevel, type PipelineStatus, type SourceKey } from './pipeline';

export interface CheckSpec {
  readonly key: string;
  readonly title: string;
  readonly meaning: string;
}

export const checks = [
  {key:'missing_candles',title:'缺失 1m K 线',meaning:'最近 2 小时，每个在架合约每分钟都应有已确认 K 线'},
  {key:'trade_gap_unrepaired',title:'成交缺口未修复',meaning:'2 小时前的分钟，逐笔成交量仍少于 K 线量'},
  {key:'missing_features',title:'缺少特征行',meaning:'有 K 线的分钟却没有 market_features_1m 行'},
  {key:'oldest_invalidation',title:'重算积压',meaning:'重算标记超过 15 分钟仍未处理'},
  {key:'trade_volume_over',title:'成交量超过 K 线',meaning:'逐笔成交量之和大于 K 线量'},
  {key:'bad_ohlc',title:'K 线数值异常',meaning:'开高低收或成交量不合法'},
  {key:'duplicate_liquidations',title:'重复清算',meaning:'同一清算事件写入多次'},
  {key:'outside_crypto_scope',title:'范围外合约',meaning:'采集表出现不在加密合约范围内的合约'},
] as const;

export const binanceChecks = [
  {key:'missing_candles',title:'缺失 1m K 线',meaning:'最近 2 小时，每个在架合约每分钟都应有已确认 K 线'},
  {key:'missing_features',title:'缺少特征行',meaning:'有 K 线的分钟却没有币安 market_features_1m 行'},
  {key:'bad_ohlc',title:'K 线数值异常',meaning:'开高低收或成交量不合法'},
  {key:'late_final',title:'定稿过晚',meaning:'超过 10 分钟前的数据仍未定稿'},
  {key:'missing_book',title:'缺盘口',meaning:'最近 2 小时，采集盘口的合约每分钟都应有盘口快照'},
  {key:'missing_oi',title:'缺持仓量',meaning:'最近 2 小时，采集持仓量的合约每分钟都应有持仓量数据'},
  {key:'missing_ratio',title:'缺多空比',meaning:'20 分钟前、最近 2 小时内，采集多空比的合约每 5 分钟都应有多空比数据'},
  {key:'recompute',title:'重算不一致',meaning:'抽查已定稿分钟重算结果与存库值不一致'},
] as const;

export const BINANCE_INTEGRITY_STALE_MS = 35 * 60_000;
export const BINANCE_SOFT_GAP_CHECKS: ReadonlySet<string> = new Set([
  'missing_book',
  'missing_oi',
  'missing_ratio',
]);
export const BINANCE_SOFT_GAP_MAX_MINUTES = 2;
export const BINANCE_SOFT_GAP_MAX_ROWS = 20;

export const checksForVenue = (venue?: string | null): readonly CheckSpec[] =>
  venue === 'binance' ? binanceChecks : checks;

export const checkTitle = (key: string, venue?: string | null): string =>
  checksForVenue(venue).find(check => check.key === key)?.title
  ?? checks.find(check => check.key === key)?.title
  ?? key;
export interface RecomputeQueue {
  feature:{symbols:number;minutes:number;oldest_minute:string|null;oldest_pending_since:string|null;recent?:{symbols:number;minutes:number;oldest_minute:string|null}|null};
  basis:{rows:number;oldest:string|null};cvd:{rows:number;oldest_day:string|null};
  liquidation?:{rows:number;oldest_pending_since:string|null};
}
export interface IntegrityFailure {
  count: number;
  minute_count?: number;
  symbols: string[];
  minutes?: string[];
  [key: string]: unknown;
}
export interface IntegritySourceGaps {
  count: number;
  examples?: { symbol: string; time: string }[];
}
export interface IntegrityRun {
  time:string;finished:string;failures:Record<string,IntegrityFailure>;
  errors:Record<string,string>;durations_ms:Record<string,number>;checks:string[];queue:RecomputeQueue|null;
  recompute_minute?:string|null;recompute_rows?:number|null;
  source_gaps?:IntegritySourceGaps|number|null;
}
export function integritySourceGapCount(run: IntegrityRun | null | undefined): number {
  const raw = run?.source_gaps;
  const count = typeof raw === 'number' ? raw : raw?.count;
  return typeof count === 'number' && Number.isFinite(count) && count > 0
    ? Math.trunc(count)
    : 0;
}
export type BinanceIntegrityRowLevel = HealthLevel | 'unknown';
export interface BinanceIntegritySummary {
  chipLevel: HealthLevel;
  rowLevel: BinanceIntegrityRowLevel;
  value: string;
  sub?: string;
  chipReason: string | null;
}

function localHm(iso: string | null | undefined): string {
  if (!iso) return '—';
  const full = clockTime(iso);
  return full === '—' ? '—' : full.slice(0, 5);
}

export function failureMinuteCount(failure: IntegrityFailure | undefined): number | null {
  if (!failure) return null;
  if (typeof failure.minute_count === 'number' && Number.isFinite(failure.minute_count)) {
    return failure.minute_count;
  }
  if (Array.isArray(failure.minutes)) {
    return failure.minutes.length;
  }
  return null;
}

export function binanceFailureSeverity(
  key: string,
  failure: IntegrityFailure | undefined,
): 'warn' | 'bad' {
  if (!BINANCE_SOFT_GAP_CHECKS.has(key) || !failure) return 'bad';
  const minutes = failureMinuteCount(failure);
  if (minutes !== null && minutes <= BINANCE_SOFT_GAP_MAX_MINUTES) return 'warn';
  if (Number.isFinite(failure.count) && failure.count <= BINANCE_SOFT_GAP_MAX_ROWS) return 'warn';
  return 'bad';
}

function formatSoftGapItem(key: string, failure: IntegrityFailure | undefined): string {
  const title = checkTitle(key, 'binance');
  const minutes = failureMinuteCount(failure);
  if (minutes !== null && minutes > 0) return `${title} ${minutes} 分钟`;
  if (failure && Number.isFinite(failure.count)) return `${title} ${failure.count} 行`;
  return title;
}

export function summarizeBinanceIntegrity(
  latest: IntegrityRun | null | undefined,
  nowMs: number,
): BinanceIntegritySummary {
  if (!latest) {
    return {
      chipLevel: 'ok',
      rowLevel: 'unknown',
      value: '等待首次检查',
      chipReason: null,
    };
  }
  const hm = localHm(latest.time);
  if (nowMs - Date.parse(latest.time) > BINANCE_INTEGRITY_STALE_MS) {
    return {
      chipLevel: 'bad',
      rowLevel: 'bad',
      value: '体检已停',
      sub: `最近一次 ${hm}`,
      chipReason: '体检已停',
    };
  }
  const failKeys = Object.keys(latest.failures);
  const errKeys = Object.keys(latest.errors);
  if (failKeys.length > 0) {
    const hasRed = failKeys.some(k => binanceFailureSeverity(k, latest.failures[k]) === 'bad');
    if (hasRed) {
      const names = failKeys.map(k => checkTitle(k, 'binance')).join('、');
      return {
        chipLevel: 'bad',
        rowLevel: 'bad',
        value: `${hm} · ${failKeys.length} 项异常`,
        sub: names,
        chipReason: names,
      };
    }
    const gapText = failKeys.map(k => formatSoftGapItem(k, latest.failures[k])).join('、');
    const errText = errKeys.length > 0
      ? `${errKeys.map(k => checkTitle(k, 'binance')).join('、')}检查超时`
      : '';
    const sub = errText ? `${gapText}；${errText}` : gapText;
    return {
      chipLevel: 'warn',
      rowLevel: 'warn',
      value: `${hm} · 小缺口`,
      sub,
      chipReason: sub,
    };
  }
  if (errKeys.length > 0) {
    const names = errKeys.map(k => checkTitle(k, 'binance')).join('、');
    return {
      chipLevel: 'warn',
      rowLevel: 'warn',
      value: `${hm} · ${errKeys.length} 项超时`,
      sub: names,
      chipReason: `${names}检查超时`,
    };
  }
  return {
    chipLevel: 'ok',
    rowLevel: 'ok',
    value: `${hm} · 通过`,
    chipReason: null,
  };
}
export interface EventGroup {
  data_type:string;issue_type:string;kind:'silence'|'late'|null;severity:string;
  count:number;suppressed:number;symbols:number;last_time:string;hours:number[];
}
export interface QualityOverview {
  trade_not_collected?:number|null;
  time:string;integrity:{runs:IntegrityRun[]|null;latest:IntegrityRun|null};queue:RecomputeQueue|null;
  events:{start:string;end:string;groups:EventGroup[]}|null;degraded:boolean;
}
export const sourceMap:Record<string,{label:string;pipeline:SourceKey}>={
  trade:{label:'成交',pipeline:'trade'},orderbook:{label:'盘口',pipeline:'book'},open_interest:{label:'持仓',pipeline:'oi'},
  liquidation:{label:'清算',pipeline:'liq'},mark_index:{label:'标记/指数',pipeline:'basis'},funding:{label:'资金费率',pipeline:'funding'},
};
const meanings:Record<string,[string,string,'info'|'warn']>={
  'trade/staleness/silence':['静默 > 15 秒','该合约 15 秒没有成交。冷门合约常态，不是故障；分钟结果由 K 线确认，无成交为有效零。','info'],
  'trade/staleness/late':['迟到 > 15 秒','成交到达时间比成交时间晚 15 秒以上','warn'],
  'trade/latency/':['延迟 > 5 秒','成交推送延迟超过 5 秒','warn'],
  'trade/gap/':['ID 不连续','成交 ID 跳号，不等于丢成交；按 K 线量对账修复','warn'],
  'trade/trade_gap_unrepaired/':['缺口修复失败','与 K 线对账后补拉成交失败','warn'],
  'liquidation/latency/':['延迟 > 5 秒','清算推送延迟（币安推送）','warn'],
  'liquidation/out_of_order/':['乱序','清算事件时间早于上一条','warn'],
  'liquidation/staleness/':['迟到 > 15 秒','清算事件到达明显晚于发生时间','warn'],
  'mark_index/large_basis/':['基差过大','标记价与指数价偏离超过阈值；只提示，不改数据','warn'],
  'open_interest/latency/':['延迟 > 5 秒','持仓推送延迟','warn'],
  'open_interest/staleness/':['迟到 > 15 秒','持仓数据到达明显晚于发生时间','warn'],
  'orderbook/staleness/':['静默 > 120 秒','REST 盘口超过 120 秒没有更新','warn'],
};
export const issueWords:Record<string,string>={latency:'延迟',staleness:'迟到',out_of_order:'乱序',large_basis:'基差过大',gap:'ID 不连续',trade_gap_unrepaired:'缺口修复失败'};
export const sourceName=(source:string)=>source==='integrity'?'完整性':sourceMap[source]?.label??source;
export const logIssueName=(issue:string)=>issueWords[issue]??checks.find(check=>'integrity_'+check.key===issue)?.title??binanceChecks.find(check=>'integrity_'+check.key===issue)?.title??issue;
export const isSilence=(group:Pick<EventGroup,'data_type'|'issue_type'|'kind'>)=>group.data_type==='trade'&&group.issue_type==='staleness'&&group.kind==='silence';
export const eventKey=(group:Pick<EventGroup,'data_type'|'issue_type'|'kind'|'severity'>)=>[group.data_type,group.issue_type,group.kind??'',group.severity].join('/');
export function eventMeaning(group:EventGroup){
  const [label,meaning,level]=meanings[[group.data_type,group.issue_type,group.kind??''].join('/')]??[group.data_type+'/'+group.issue_type,'','warn'];
  return {label,meaning,level};
}
export const sortEventGroups=(groups:EventGroup[])=>[...groups].sort((a,b)=>Number(isSilence(a))-Number(isSilence(b))||b.count-a.count||eventKey(a).localeCompare(eventKey(b)));
export function finalImpact(group:EventGroup,pipeline?:PipelineStatus){
  const source=sourceMap[group.data_type]?.pipeline;
  if(!source||!pipeline?.hours?.length)return null;
  const counts=pipeline.hours.map(hour=>hour.non_valid?.[source]);
  return counts.every(finiteNumber)?counts.reduce((sum,count)=>sum+count,0):null;
}
export type CheckState='pass'|'fail'|'timeout'|'not-run';
export function checkState(run:IntegrityRun|undefined|null,key:string):CheckState{
  if(run?.failures[key])return 'fail';
  if(run?.errors[key])return 'timeout';
  return run?.checks.includes(key)?'pass':'not-run';
}
export function runSlots(runs:IntegrityRun[]|null,key:string,now:number):{time:number;state:CheckState}[]{
  const end=Math.floor(now/900000)*900000;
  return Array.from({length:96},(_,i)=>{
    const time=end-(95-i)*900000;
    const run=runs?.filter(run=>Math.floor(Date.parse(run.time)/900000)*900000===time).sort((a,b)=>Date.parse(b.time)-Date.parse(a.time))[0];
    return {time,state:checkState(run,key)};
  });
}
export function checkSummary(runs:IntegrityRun[]|null,key:string,now:number){
  if(runs===null)return null;
  const states=runs.filter(run=>Date.parse(run.time)>=now-86400000&&Date.parse(run.time)<=now).map(run=>checkState(run,key));
  return {fail:states.filter(state=>state==='fail').length,timeout:states.filter(state=>state==='timeout').length,pass:states.filter(state=>state==='pass').length};
}
export function qualityVerdict(data:QualityOverview|undefined,now:number):{level:HealthLevel;reasons:string[]}{
  if(!data||data.integrity.runs===null)return {level:'warn',reasons:['完整性检查记录暂不可用',...(data?.degraded?['部分统计超时']:[])]};
  if(!data.integrity.runs.length)return {level:'warn',reasons:['部署或 Redis 重启后尚无检查记录，下次检查在 :00/:15/:30/:45',...(data.degraded?['部分统计超时']:[])]};
  const latest=data.integrity.latest??data.integrity.runs[0];
  const bad=Object.entries(latest.failures).map(([key,failure])=>key==='oldest_invalidation'&&data.queue?`重算积压 ${data.queue.feature.symbols} 个合约`:`${key==='missing_candles'?'缺失 K 线':checks.find(check=>check.key===key)?.title??key}：${failure.symbols?.join('、')||'发现 '+failure.count}`);
  if(now-Date.parse(latest.time)>20*60000)bad.push('超过 20 分钟没有完整性检查记录');
  const warn=Object.keys(latest.errors).map(key=>(checks.find(check=>check.key===key)?.title??key)+'检查超时');
  if(data.degraded)warn.push('部分统计超时');
  return {level:bad.length?'bad':warn.length?'warn':'ok',reasons:[...bad,...warn].length?[...bad,...warn]:['最近一次完整性检查全部通过']};
}
// A missing timestamp is unknown, except an explicitly empty feature queue.
export function queueWait(queue:RecomputeQueue|null|undefined,now:number):number|null{
  if(!queue)return null;
  if(queue.feature.minutes===0)return 0;
  const since=Date.parse(queue.feature.oldest_pending_since??'');
  return Number.isFinite(since)?Math.max(0,(now-since)/60000):null;
}
export function queueWaitText(minutes:number|null){
  return minutes===null?'—':minutes>=60?dur(minutes*60):Math.round(minutes)+' 分';
}
export function queueHistory(runs:IntegrityRun[]|null,now:number){
  const end=Math.floor(now/900000)*900000,start=end-95*900000;
  const history=(runs??[]).filter(run=>Date.parse(run.time)>=start&&Date.parse(run.time)<=now);
  const snapshots=history.filter(run=>finiteNumber(run.queue?.feature.minutes));
  const waits=snapshots.map(run=>({time:run.time,wait:queueWait(run.queue,Date.parse(run.time))}));
  const maxWait=waits.reduce<{time:string;wait:number}|null>((max,item)=>item.wait!==null&&(!max||item.wait>max.wait)?{time:item.time,wait:item.wait}:max,null);
  const slots=Array.from({length:96},(_,i)=>{
    const time=start+i*900000;
    const run=history.filter(run=>Math.floor(Date.parse(run.time)/900000)*900000===time).sort((a,b)=>Date.parse(b.time)-Date.parse(a.time))[0];
    const minutes=finiteNumber(run?.queue?.feature.minutes)?run.queue!.feature.minutes:null;
    const wait=queueWait(run?.queue,Date.parse(run?.time??''));
    return {time,minutes,wait,warn:!!run?.failures.oldest_invalidation||(wait!==null&&wait>15)};
  });
  const attempted=history.filter(run=>checkState(run,'oldest_invalidation')!=='not-run');
  return {slots,maxWait,peak:snapshots.length?Math.max(...snapshots.map(run=>run.queue!.feature.minutes)):null,
    overCount:history.length?history.filter(run=>!!run.failures.oldest_invalidation).length:null,
    checkCount:history.length?attempted.length:null};
}
function numeric(value:unknown){return value===null||value===undefined||value===''?null:Number.isFinite(Number(value))?Number(value):null;}
function roundEven(value:number){const floor=Math.floor(value);return value-floor===.5?(floor%2===0?floor:floor+1):Math.round(value);}
export function dur(value:unknown){
  const seconds=numeric(value);if(seconds===null)return '—';
  if(seconds>=3600)return (seconds/3600).toFixed(1)+' 小时';
  if(seconds>=120)return roundEven(seconds/60)+' 分钟';
  return seconds.toFixed(1)+' 秒';
}
export function general(value:number){
  if(value===0)return '0';
  const exponent=Math.floor(Math.log10(Math.abs(value)));
  if(exponent>=-4&&exponent<6)return Number(value.toPrecision(6)).toString();
  const [mantissa,exp]=value.toExponential(5).split('e');
  return Number(mantissa)+'e'+(Number(exp)>=0?'+':'-')+Math.abs(Number(exp)).toString().padStart(2,'0');
}
export type DetailRow=Pick<QualityLogResponse,'details'>&Partial<Pick<QualityLogResponse,'data_type'|'issue_type'|'time'>>;
const units:Record<string,string>={missing_candles:'缺 {n} 行 K 线',trade_gap_unrepaired:'{n} 根 K 线成交不足',missing_features:'缺 {n} 行特征',trade_volume_over:'{n} 根 K 线成交超量',bad_ohlc:'{n} 根 K 线异常',duplicate_liquidations:'{n} 组重复清算',outside_crypto_scope:'{n} 处（表 × 合约）',late_final:'{n} 行未定稿',missing_book:'缺 {n} 行盘口',missing_oi:'缺 {n} 行持仓量',missing_ratio:'缺 {n} 行多空比',recompute:'{n} 处重算不一致'};
export const integrityKey=(row:DetailRow)=>(row.issue_type??'').replace(/^integrity_/, '');
export const detailSymbols=(d:Record<string,unknown>)=>Array.isArray(d.symbols)?d.symbols.filter((value):value is string=>typeof value==='string'):[];
export function symbolSummary(symbols:string[]){
  const head=symbols.slice(0,2).map(symbol=>symbol.split('-')[0]).join('、');
  return symbols.length>=20?head+' 等 ≥20 个':symbols.length>2?`${head} 等 ${symbols.length} 个`:head;
}
export const pageLimit=(error:unknown)=>typeof error==='string'?error.match(/page limit exceeded \((\d+) pages\)/)?.[1]:undefined;
export function integrityWait(row:DetailRow){
  const end=Date.parse(row.time??''),start=Date.parse(String(row.details.oldest_pending??''));
  return Number.isFinite(end)&&Number.isFinite(start)?Math.max(0,(end-start)/1000):null;
}
export function integrityQuantity(row:DetailRow){
  const key=integrityKey(row);
  if(key==='oldest_invalidation')return '最早标记已等 '+dur(integrityWait(row));
  const value=numeric(row.details.count),count=value===null?'—':value.toLocaleString('en-US');
  return (units[key]??'发现 {n}').replace('{n}',count);
}
function rawValue(value:unknown):string{
  if(value===null||value===undefined)return '—';
  if(Array.isArray(value))return value.map(rawValue).join('、');
  return typeof value==='object'?Object.entries(value).map(([key,item])=>key+': '+rawValue(item)).join(' · '):String(value);
}
function collapsedDetail(row:DetailRow){
  const d=row.details;
  if(row.data_type==='integrity'){
    if('check_error' in d)return d.check_error==='TimeoutError'?'检查超时 · 本轮无结论':'检查出错 · '+rawValue(d.check_error);
    const symbols=symbolSummary(detailSymbols(d));
    return integrityQuantity(row)+(symbols?' · '+symbols:'');
  }
  if(row.data_type==='trade'&&row.issue_type==='trade_gap_unrepaired'){
    const limit=pageLimit(d.error),why=limit?`超过 ${limit} 页上限`:Array.from(rawValue(d.error)).slice(0,40).join('');
    return `${shortTime(typeof d.minute==='string'?d.minute:undefined)} 无法补拉 · ${why}`;
  }
  if('latency_ms' in d){const value=numeric(d.latency_ms);return '延迟 '+dur(value===null?null:value/1000);}
  if('age_seconds' in d)return '迟到 '+dur(d.age_seconds);
  if('silence_seconds' in d)return '静默 '+dur(d.silence_seconds);
  if('mark_price' in d){const mark=numeric(d.mark_price),index=numeric(d.index_price);return `标记 ${mark===null?'—':general(mark)} / 指数 ${index===null?'—':general(index)} · ${mark===null||index===null||index===0?'—':roundEven(Math.abs(mark-index)/index*1e4)} bps`;}
  if('previous' in d){const previous=numeric(d.previous),current=numeric(d.current);return '早于上一条 '+dur(previous===null||current===null?null:previous-current);}
  if('missing' in d)return `ID 跳 ${d.missing??'—'}（非丢失证明）`;
  return Array.from(Object.entries(d).filter(([key])=>key!=='suppressed').map(([key,value])=>`${key}: ${rawValue(value)}`).join(' · ')).slice(0,60).join('');
}
export function detail(row:DetailRow){
  const suppressed=numeric(row.details.suppressed);
  return collapsedDetail(row)+(suppressed!==null&&suppressed>0?' +'+suppressed.toLocaleString('en-US')+' 限流':'');
}
export const detailLabels:Record<string,string>={latency_ms:'延迟',age_seconds:'迟到',silence_seconds:'静默',suppressed:'同类限流',mark_price:'标记价',index_price:'指数价',missing:'ID 跳号',last_trade_id:'上一 ID',current_trade_id:'当前 ID',aggregate_count:'聚合条数',previous:'上一条时间',current:'本条时间',note:'说明'};
export function detailValue(key:string,value:unknown){
  const number=numeric(value);
  if(key==='latency_ms')return dur(number===null?null:number/1000);
  if(key==='age_seconds'||key==='silence_seconds')return dur(number);
  if(key==='previous'||key==='current'){const date=new Date((number??NaN)*1000);return Number.isFinite(date.getTime())?clockTime(date.toISOString())+' 本地':'—';}
  if((key==='mark_price'||key==='index_price')&&number!==null)return general(number);
  if(typeof value==='number')return Number.isFinite(value)?general(value):'—';
  return rawValue(value);
}
export function utcDetailTime(value:unknown,withDate=false){
  const stamp=Date.parse(typeof value==='string'?value:'');
  if(!Number.isFinite(stamp))return '—';
  const iso=new Date(stamp).toISOString();
  return withDate?iso.slice(5,10)+' '+iso.slice(11,16):iso.slice(11,16);
}
export interface LogFilters {data_type?:string;issue_type?:string;severity?:string;symbol?:string;hide_trade_silence:boolean}
export function logParams(filters:LogFilters,page:number,now:number){
  const raw=filters.symbol?.trim();
  const symbol=raw?(raw==='__system__'?raw:/^[a-z0-9]+$/i.test(raw)?raw.toUpperCase()+'-USDT-SWAP':raw.toUpperCase()):undefined;
  return {...filters,symbol,page,size:20,start_time:new Date(now-86400000).toISOString(),end_time:new Date(now).toISOString()};
}
