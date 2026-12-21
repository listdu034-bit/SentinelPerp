import {compact,decimal,percent} from '../format';
import type {Feature} from '../m2';

export default function FeatureGroups({feature,unit='张'}:{feature:Feature;unit?:'张'|'币'}) {
  const value=(key:string)=>typeof feature[key]==='number'&&Number.isFinite(feature[key])?feature[key] as number:null;
  const ratio=(key:string)=>{const n=value(key);return percent(n==null?null:n*100);};
  const usd=(key:string,signed=false)=>{const n=value(key);return n==null?'—':`${n<0?'-':signed?'+':''}$${compact(Math.abs(n))}`;};
  const groups=[
    ['资金流',[['净流入',usd('delta_usd',true)],['买卖比',decimal(value('buy_sell_ratio'))]]],
    ['持仓',[[`持仓量（${unit}）`,compact(value('oi'))],['持仓变化',percent(value('oi_change_pct'))],['持仓 / 成交量',decimal(value('oi_volume_ratio'))]]],
    ['盘口',[['买卖失衡',ratio('obi')],['点差',value('spread_bps')==null?'—':`${decimal(value('spread_bps'))} bps`]]],
    ['清算',[['多头',usd('long_liq_usd')],['空头',usd('short_liq_usd')]]],
  ] as const;
  return <div className="feature-groups">{groups.map(([title,fields])=><section key={title} aria-label={title}><h3>{title}</h3>{fields.map(([label,text])=><div className="feature-row" key={label}><span>{label}</span><b className={`numeric ${text.startsWith('+')?'up':text.startsWith('-')?'down':''}`}>{text}</b></div>)}</section>)}</div>;
}
