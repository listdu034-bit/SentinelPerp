import { compact, fundingPercent, price, timestamp } from '../format';
import { FinalRing, Tip } from './Value';
import { numeric, sourceState, type MinuteRow } from './marketData';

const labels: Record<string,string> = {NOT_COLLECTED:'未采集',INCOMPLETE_DAY:'日累计不完整',VALID:'有效',ZERO:'有效',PARTIAL:'不全',INCOMPLETE:'不全',MISSING:'缺失',UNKNOWN:'未知',INVALID:'无效',STALE:'过期',UNCOVERED:'未覆盖',NO_BAND:'缺失',NONE_OBSERVED:'未见',OBSERVED:'有效'};
export const money = (value: number, signed = false) => value === 0 ? '$0' : (value < 0 ? '−' : signed ? '+' : '') + '$' + compact(Math.abs(value));
export const partialTradeReason = '本分钟成交不完整，数值仅为已观测部分，不给净流入';
export const clockMinute = (time: string) => timestamp(time).slice(11,16);
export function StateTag({state,label='来源'}:{state: string | null;label?: string}) {
  const text = state ? labels[state] ?? '未知' : '缺失';
  const reason = state === 'NOT_COLLECTED' ? '参考币不采集成交' : state === 'INCOMPLETE_DAY' ? '当日含未采集分钟，不能显示完整日 CVD' : state === 'NONE_OBSERVED' ? '公开频道未见清算记录，不代表清算金额为零' :
    state === 'PARTIAL' || state === 'INCOMPLETE' ? partialTradeReason :
    state === 'STALE' ? label+'来源已过期' :
    state === 'UNCOVERED' ? '盘口未覆盖所需价格带' :
    state === 'NO_BAND' ? '该盘口没有价格带深度数据' :
    state === 'ZERO' ? '本分钟已确认零成交' :
    state === 'VALID' || state === 'OBSERVED' ? label+'来源有效' :
    state === 'INVALID' ? label+'来源状态或数值无效' :
    state === 'UNKNOWN' ? label+'来源未知' : label+'缺失或尚未评估';
  const warning = !['VALID','ZERO','OBSERVED','NONE_OBSERVED','NOT_COLLECTED','INCOMPLETE_DAY'].includes(state ?? '');
  return <Tip reason={reason}><span tabIndex={0} className={'sg-tag'+(warning?' sg-tag-warning':state==='NOT_COLLECTED'||state==='INCOMPLETE_DAY'?' sg-muted':'')}>{text}</span></Tip>;
}
const tradeMoney = new Set(['volume_usd','buy_volume_usd','sell_volume_usd','delta_usd']);
const tradeFields = new Set([...tradeMoney,'trade_count','buy_sell_ratio','avg_trade_size_usd']);
const oiFields = new Set(['oi','oi_usd','oi_delta','oi_change_pct','oi_volume_ratio']);
const bookFields = new Set(['bid_depth_10','ask_depth_10','obi','spread_bps']);
const bandFields = new Set(['bid_depth_10bps_usd','ask_depth_10bps_usd','obi_10bps']);
const basisFields = new Set(['mark_close','index_close','basis_mark_index_bps']);
const signClass = (v: number) => v > 0 ? ' sg-up' : v < 0 ? ' sg-down' : '';
export function MarketCell({row,field,showStatus=true,phone=false}:{row: MinuteRow;field:string;showStatus?:boolean;phone?:boolean}) {
  const value = numeric(row,field);
  const unavailable = (state: string | null,label=field) => showStatus ?
    <StateTag state={state} label={label}/> : <Tip reason={label+'没有有效值'}><span className="sg-muted">—</span></Tip>;
  if (field === 'cvd' && row.cvd_status) return unavailable(sourceState(row,'cvd_status'),'CVD');
  if (field === 'time') return <span className="mk-minute-time"><FinalRing final={row.is_final}/>{row.is_final && <i className="mk-final-dot" aria-label="final"/>}<time dateTime={row.time} title={timestamp(row.time)}>{clockMinute(row.time)}</time></span>;
  if (field === 'liquidations') {
    const state = sourceState(row,'liq_status');
    return state === 'OBSERVED' ? <span><MarketCell row={row} field="long_liq_usd" showStatus={showStatus}/> / <MarketCell row={row} field="short_liq_usd" showStatus={showStatus}/></span> :
      state === 'NONE_OBSERVED' ? <Tip reason="公开频道未见清算记录，不代表金额为零"><span className="sg-muted">未见</span></Tip> : unavailable(state,'清算');
  }
  if (field === 'quality') return value === undefined ? unavailable(null,'质量') : <span className={'sg-number'+(value<1?' sg-warning':'')}>{Math.round(value*100)}%</span>;
  if (field === 'price_close' || field === 'price_open' || field === 'price_high' || field === 'price_low') return <span className="sg-number">{price(value)}</span>;
  if (tradeFields.has(field)) {
    const state = sourceState(row,'trade_status');
    if (state === 'ZERO') return <span className="sg-number">{tradeMoney.has(field)?'$0':field==='trade_count'?'0':'—'}</span>;
    if (state === 'PARTIAL' || state === 'INCOMPLETE') {
      if (phone && (field === 'volume_usd' || field === 'delta_usd')) {
        const reason = field === 'delta_usd' ? '本分钟成交不全，不给净流入' : partialTradeReason;
        return <span className="mk-partial mk-partial-phone">
          {showStatus && <Tip reason={reason}><span className="mk-incomplete-dot" role="img" aria-label={reason} title={reason} tabIndex={0}/></Tip>}
          <span className="sg-muted sg-number">{field === 'delta_usd' || value === undefined ? '—' : money(value)}</span>
        </span>;
      }
      if (field === 'delta_usd') return <Tip reason="本分钟成交不全，不给净流入"><span className="sg-muted">—</span></Tip>;
      return <span className="mk-partial">{showStatus && <StateTag state={state} label="成交"/>}<span className="sg-muted sg-number">{value === undefined?'—':tradeMoney.has(field)?money(value):compact(value)}</span></span>;
    }
    if (state !== 'VALID') return unavailable(state,'成交');
    if (value === undefined) return unavailable('MISSING','成交数值');
    return <span className={'sg-number'+(field==='delta_usd'?signClass(value):'')}>{tradeMoney.has(field)?money(value,field==='delta_usd'):compact(value)}</span>;
  }
  if (field === 'long_liq_usd' || field === 'short_liq_usd') {
    const state = sourceState(row,'liq_status');
    if (state === 'NONE_OBSERVED') return <Tip reason="公开频道未见，不代表金额为零"><span className="sg-muted">未见</span></Tip>;
    if (state !== 'OBSERVED') return unavailable(state,'清算');
    return value === undefined ? unavailable('MISSING','清算数值') : <span className={'sg-number'+(value===0?'':field==='long_liq_usd'?' sg-down':' sg-up')}>{money(value)}</span>;
  }
  let state: string | null | undefined;
  if (oiFields.has(field)) state = sourceState(row,'oi_status');
  else if (field === 'funding_rate' || field === 'funding_trend') state = sourceState(row,'funding_status');
  else if (bookFields.has(field)) state = sourceState(row,'book_status');
  else if (bandFields.has(field)) state = sourceState(row,'book_status') === 'VALID' ? sourceState(row,'obi_10bps_status') : sourceState(row,'book_status');
  else if (basisFields.has(field)) state = sourceState(row,'basis_status');
  if (state !== undefined) {
    if (state !== 'VALID') return unavailable(state,field);
    if (value === undefined) return unavailable('MISSING',field);
    const text = field==='funding_rate' || field==='funding_trend' ? fundingPercent(value) :
      field==='obi' || field==='obi_10bps' ? (value>0?'+':'')+(value*100).toFixed(1)+'%' :
      field==='spread_bps' ? value.toFixed(3) :
      field==='basis_mark_index_bps' ? (value>0?'+':'')+value.toFixed(2) :
      field.endsWith('_usd') || field.startsWith('bid_depth') || field.startsWith('ask_depth') ? money(value) : compact(value);
    return <span className={'sg-number'+(field==='obi_10bps'?signClass(value):'')}>{text}</span>;
  }
  if (field.endsWith('_status')) return <StateTag state={sourceState(row,field)} label={field}/>;
  const raw = row[field];
  return <span className="sg-number">{raw == null?'—':typeof raw==='boolean'?raw?'是':'否':typeof raw==='number'?Number.isFinite(raw)?String(raw):'—':String(raw)}</span>;
}
