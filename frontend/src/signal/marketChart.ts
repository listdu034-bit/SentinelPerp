import type { CandleResponse } from '../types';
import { color } from '../colors';
import { numeric, sourceState, type MinuteRow } from './marketData';

export interface QualityPalette {complete:string;warn:string;pending:string;upVolume:string;downVolume:string}
export const qualityPalette = (): QualityPalette => ({
  complete:color('line-2'),warn:color('warn'),pending:color('tx-3'),
  upVolume:color('up-volume'),downVolume:color('down-volume'),
});
export const translucent = (hex:string,alpha:number) => {
  const value = hex.replace('#','');
  return 'rgba('+[0,2,4].map(i=>parseInt(value.slice(i,i+2),16)||0).join(',')+','+alpha+')';
};
export function stripColor(row: MinuteRow | undefined,palette:QualityPalette) {
  if (row?.is_final === false) return translucent(palette.pending,.5);
  const states = ['trade_status','book_status','oi_status','basis_status'].map(key=>sourceState(row,key));
  if (states.some(state=>state==null || ['MISSING','INVALID','UNKNOWN'].includes(state))) return palette.warn;
  if (states.some(state=>state==='PARTIAL' || state==='STALE')) return translucent(palette.warn,.45);
  if (['VALID','ZERO'].includes(states[0] ?? '') && states.slice(1).every(state=>state==='VALID')) return palette.complete;
  if (states[0]==='NOT_COLLECTED' && states.slice(1).every(state=>state==='VALID')) return palette.complete;
  return palette.warn;
}
export function minuteVolumes(rows:CandleResponse[],quality:MinuteRow[],palette:QualityPalette) {
  const features = new Map(quality.map(row=>[Date.parse(row.time)/1000,row]));
  return rows.map(candle=>{
    const time = Math.floor(Date.parse(candle.time)/1000);
    const row = features.get(time), state=sourceState(row,'trade_status'), value=numeric(row,'volume_usd');
    if (state==='ZERO') return {time,value:0,color:palette.complete};
    if (!['VALID','PARTIAL'].includes(state ?? '') || value===undefined || value<0) return {time};
    return {time,value,color:state==='PARTIAL'?translucent(palette.warn,.45):candle.close>=candle.open?palette.upVolume:palette.downVolume};
  });
}
export function tooltipPosition(x:number,y:number,width:number,height:number) {
  const tipWidth=Math.min(212,Math.max(0,width-16));
  return {left:Math.max(8,x+16+tipWidth>width?x-tipWidth-16:x+16),top:Math.max(8,Math.min(y+12,height-226))};
}

/** Only finite, actually observed USD bars in the visible time range contribute. */
export function visibleVolumeMaximum(
  bars: {time:number;value?:number}[],
  range: {from:number;to:number} | null,
) {
  if (!range) return undefined;
  let maximum: number | undefined;
  for (const bar of bars) {
    if (bar.time < range.from || bar.time > range.to || bar.value === undefined || !Number.isFinite(bar.value)) continue;
    maximum = maximum === undefined ? bar.value : Math.max(maximum,bar.value);
  }
  return maximum;
}
