export const pipelineSources = [
  {key:'trade',name:'成交',column:'trade_status',valid:['VALID','ZERO']},
  {key:'book',name:'盘口',column:'book_status',valid:['VALID']},
  {key:'obi',name:'OBI 10bps',column:'obi_10bps_status',valid:['VALID','ZERO']},
  {key:'oi',name:'持仓',column:'oi_status',valid:['VALID']},
  {key:'funding',name:'资金费率',column:'funding_status',valid:['VALID']},
  {key:'basis',name:'基差',column:'basis_status',valid:['VALID']},
  {key:'liq',name:'清算',column:'liq_status',valid:['OBSERVED','NONE_OBSERVED']},
  {key:'als',name:'散户多空比（人数）',column:'account_ls_status',valid:['VALID']},
  {key:'tls',name:'大户多空比（人数）',column:'top_account_ls_status',valid:['VALID']},
  {key:'tps',name:'大户持仓比（金额）',column:'top_position_ls_status',valid:['VALID']},
] as const;
export const statusOrder=['VALID','OBSERVED','ZERO','NONE_OBSERVED','NOT_COLLECTED','SOURCE_GAP','STALE','PARTIAL','MISSING','INVALID','UNKNOWN','NULL'];
export type SourceKey=typeof pipelineSources[number]['key'];
export interface PipelineMinute {time:string;rows:number;non_valid:Partial<Record<SourceKey,number>>}
export interface PipelineHour {hour:string;rows:number|null;expected_rows:number|null;provisional:number|null;non_valid:Partial<Record<SourceKey,number>>|null}
export interface CollectorLoop {
  process_cpu_percent:number|null;
  lag_p95_seconds:number|null;
  lag_max_seconds:number|null;
}
export interface BookProcess {
  mode:'inline'|'separate';
  heartbeat_age_seconds:number|null;
  owner:boolean|null;
  symbols_state:'ok'|'waiting_symbols'|'symbols_stale'|null;
  loop:CollectorLoop|null;
}
export interface TradeShardStatus {
  shard_index:number;
  event_loop?:'asyncio'|'uvloop'|null;
  heartbeat_age_seconds:number|null;
  stale:boolean;
  symbols_count:number|null;
  loop:CollectorLoop|null;
  write:{pending_writes:number|null;queue_size:number|null;queue_capacity:number|null;pause_count:number|null}|null;
  below_max_inserted:number|null;
  last_trade:number|null;
}
export interface PipelineCollector {
  event_loop?:'asyncio'|'uvloop'|null;
  trade_ingest_mode?:'legacy'|'batch'|null;
  trade_process?:'inline'|'separate'|null;
  trade_shards?:TradeShardStatus[]|null;
  heartbeat_age_seconds:number|null;instruments:number|null;streams:Record<string,number|null>|null;
  write:{paused:boolean|null;pause_count:number|null;queue_size:number|null;queue_capacity:number|null;pending_writes:number|null}|null;
  loop:CollectorLoop|null;
  book_process?:BookProcess|null;
  book_rest:{last_sweep_seconds:number|null;minutes_missed:number|null;not_reached:number|null;rate_limits:number|null;failures:number|null;forgiven_count?:number|null;forgiven_seconds?:number|null}|null;
  mark_index:{last_pass_seconds:number|null;skipped_slots:number|null;late_passes:number|null;failures:number|null}|null;
  long_short:{last_round_seconds:number|null;failures:number|null;rate_limits:number|null}|null;
  completeness:{missing_candle_minutes_recent:number|null;trade_repair_failures:number|null}|null;
}
export interface PipelineStatus {
  venue?: 'okx' | 'binance' | string;
  time:string;expected_symbols:number|null;latest_minute:string|null;latest_final_minute:string|null;provisional_rows:number|null;
  window:{start:string;end:string;minutes:number}|null;window_rows:number|null;window_final_rows:number|null;quality_avg:number|null;
  sources:Partial<Record<SourceKey,Record<string,number>>>|null;minutes:PipelineMinute[]|null;hours:PipelineHour[]|null;collector:PipelineCollector|null;degraded:boolean;
}
export type HealthLevel='ok'|'warn'|'bad';
export const healthWords={ok:'正常',warn:'注意',bad:'异常'};
export const finiteNumber=(value:unknown):value is number=>typeof value==='number'&&Number.isFinite(value);
export const pipelineNumber=(value:number|null|undefined,digits?:number)=>!finiteNumber(value)?'—':value.toLocaleString('en-US',digits===undefined?{maximumFractionDigits:0}:{minimumFractionDigits:digits,maximumFractionDigits:digits});
export function sourceNonValid(source:SourceKey,distribution:Record<string,number>|undefined|null) {
  if(!distribution)return null;
  const valid:readonly string[]=pipelineSources.find(item=>item.key===source)!.valid;
  return Object.entries(distribution).reduce((total,[status,count])=>total+(valid.includes(status)||status==='NOT_COLLECTED'||status==='SOURCE_GAP'?0:count),0);
}
export const expectedWindowRows=(data:PipelineStatus)=>data.expected_symbols===null||data.window===null?null:data.expected_symbols*data.window.minutes;
export const missingRows=(expected:number|null,rows:number|null)=>expected===null||rows===null?null:Math.max(expected-rows,0);
export function healthCell(count:number|null|undefined,expected:number|null,threshold:number=.05,provisional=false) {
  if(!finiteNumber(count))return 'unknown';
  if(count===0)return 'clean';
  if(provisional)return 'provisional';
  if(!finiteNumber(expected)||expected<=0)return 'unknown';
  return count/expected>=threshold?'bad':'warn';
}
export function statusPresentation(status:string,source?:SourceKey) {
  const names:Record<string,string>={NOT_COLLECTED:'未采集（参考币，按设计）',SOURCE_GAP:'币安未提供',VALID:'有效',OBSERVED:'有清算',ZERO:source==='trade'?'无成交':source==='obi'?'零失衡':'零值',NONE_OBSERVED:'未见清算',STALE:'过期',PARTIAL:'不全',MISSING:'缺失',INVALID:'无效',UNKNOWN:'无K线',NULL:'未评估'};
  const classes:Record<string,string>={NOT_COLLECTED:'null',SOURCE_GAP:'null',VALID:'good',OBSERVED:'good',ZERO:'zero',NONE_OBSERVED:'zero',STALE:'degraded',PARTIAL:'degraded',MISSING:'bad',INVALID:'bad',UNKNOWN:'bad',NULL:'null'};
  const label=names[status]??status,className=classes[status]??'bad';
  return status==='NOT_COLLECTED'||status==='SOURCE_GAP'?{label,className,unit:'合约分钟'}:{label,className};
}
export function referenceBaseNames(symbols:readonly string[]|undefined|null){
  if(!symbols?.length)return '';
  return symbols.map(symbol=>symbol.replace(/-USDT-SWAP$/i,'')).filter(Boolean).join('、');
}
export const finalLag=(data:PipelineStatus,now:number)=>data.latest_final_minute===null?null:(now-Date.parse(data.latest_final_minute))/60000;
export const lagLevel=(lag:number|null):HealthLevel=>lag===null||lag>15?'bad':lag>10?'warn':'ok';
export const booksHeartbeatLevel=(process?:BookProcess|null):HealthLevel=>{
  if(process?.mode!=='separate')return 'ok';
  const age=process.heartbeat_age_seconds;
  return !finiteNumber(age)||age>120?'bad':age>30?'warn':'ok';
};
export function pipelineVerdict(data:PipelineStatus|undefined,now:number):{level:HealthLevel;reasons:string[]} {
  if(!data)return {level:'warn',reasons:['统计暂不可用']};
  const bad:string[]=[],warn:string[]=[];
  const collector=data.collector;
  const heartbeat=collector?.heartbeat_age_seconds;
  const heartbeatAge=finiteNumber(heartbeat)?heartbeat:null;
  if(heartbeatAge===null||heartbeatAge>120)bad.push('采集器无心跳');else if(heartbeatAge>30)warn.push('采集器心跳超过 30 秒');
  const booksHeartbeat=booksHeartbeatLevel(collector?.book_process);
  if(booksHeartbeat==='bad')bad.push('盘口进程无心跳');else if(booksHeartbeat==='warn')warn.push('盘口进程心跳超过 30 秒');
  const lag=finalLag(data,now);
  if(lag===null)bad.push('最近 30 分钟没有最终分钟');else if(lag>15)bad.push('最终分钟落后超过 15 分钟');else if(lag>10)warn.push('最终分钟落后超过 10 分钟');
  if(collector?.write?.paused===true)bad.push('采集写入已暂停');
  const expected=expectedWindowRows(data),missing=missingRows(expected,data.window_rows);
  if(missing!==null&&missing>0){if(expected!==null&&expected>0&&missing/expected>=.05)bad.push('最近 60 分钟缺行达到 5%');else warn.push('最近 60 分钟存在缺行');}
  if(data.sources&&data.window_rows!==null){
    for(const source of pipelineSources){
      const distribution=data.sources[source.key];
      const critical=['MISSING','INVALID','UNKNOWN'].reduce((sum,status)=>sum+(distribution?.[status]??0),0);
      if(data.window_rows>0&&critical/data.window_rows>=.05)bad.push(`${source.name}缺失/无效/无K线达到 5%`);
      else if((sourceNonValid(source.key,distribution)??0)>0)warn.push(`${source.name}存在非有效行`);
    }
  }else warn.push('60 分钟来源统计暂不可用');
  if(missing===null)warn.push('应有行数暂不可用');
  if(collector?.streams)for(const [stream,stamp] of Object.entries(collector.streams)){
    if(stream!=='liquidation'&&finiteNumber(stamp)&&(Date.parse(data.time)/1000-stamp)>120)warn.push(`${stream} 数据流超过 120 秒未更新`);
  }
  if(data.degraded)warn.push('部分统计超时');
  return {level:bad.length?'bad':warn.length?'warn':'ok',reasons:[...bad,...warn].length?[...bad,...warn]:[`最近 60 分钟 ${pipelineSources.length} 个来源全部有效 · 行数齐全`]};
}

export function storageRowCount(value:number|null|undefined) {
  if(!finiteNumber(value))return '—';
  if(value===0)return '0 行';
  const unit=([[1e9,'B'],[1e6,'M'],[1e3,'K']] as const).find(([minimum])=>value>=minimum);
  return unit?`${(value/unit[0]).toFixed(1)}${unit[1]} 行`:`${pipelineNumber(value)} 行`;
}
