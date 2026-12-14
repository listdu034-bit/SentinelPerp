import { Fragment, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Link, useParams } from 'react-router-dom';
import CycleChart from '../signal/CycleChart';
import { duration, groups, percent, segmentLabels, segmentNames, value, type CycleDetail } from '../signal/cycles';
import { useContainerWidth } from '../signal/layout';
import { libraryGet } from '../signal/library';
import { cycleTime, DirectionBadge, endLabel, kindLabel, MarketFlag, statusLabel } from './DirectionalCycles';

export function CycleProfile({ cycle, names }: { cycle: CycleDetail; names: string[] }) {
  const { containerRef, width } = useContainerWidth();
  const phone = width !== null && width < 700;
  const [selection, setSelection] = useState<string>();
  const selected = selection && names.includes(selection) ? selection : names[3];
  const visibleNames = phone ? [names[0], selected] : names;
  return <section className="sg-panel cycle-panel">
    <h2>分段指标</h2>
    <div ref={containerRef} className={phone ? 'cycle-profile-phone' : undefined}>
      {phone && <div className="cycle-segment-picker" role="group" aria-label="对比分段">
        {names.slice(1).map(name => <button type="button" key={name} className="sg-button"
          aria-pressed={selected === name} onClick={() => setSelection(name)}>{segmentLabels[name]}</button>)}
      </div>}
      <div className="lib-table cycle-matrix"><table aria-label="分段指标">
        <thead><tr><th scope="col">指标</th>{visibleNames.map(name => <th scope="col" key={name}>
          <strong>{segmentLabels[name]}</strong>
          {cycle.segments[name]?.map((time, i) => <small key={i}>{cycleTime(time)}</small>)}
        </th>)}</tr></thead>
        <tbody>
          <tr><th scope="row">数据覆盖</th>{visibleNames.map(name => {
            const profile = cycle.profile?.[name];
            return <td key={name}><small>快照 {profile?.snapshot_minutes ?? '—'} 分钟</small><small>小时 {profile?.hourly_minutes ?? '—'} 分钟</small></td>;
          })}</tr>
          {groups.map(group => <Fragment key={group.label}>
            <tr className="cycle-group"><th colSpan={visibleNames.length + 1}>{group.label}</th></tr>
            {group.metrics.map(([key, label, format]) => <tr key={key}><th scope="row">{label}</th>
              {visibleNames.map(name => {
                const profile = cycle.profile?.[name];
                return <td key={name}>
                  <span className="sg-number">{value(profile?.[key], format)}</span>
                  {key === 'buy_sell_ratio' && profile?.snapshot_minutes === 0 && !!profile.hourly_minutes && <small>仅分钟快照</small>}
                </td>;
              })}
            </tr>)}
          </Fragment>)}
        </tbody>
      </table></div>
    </div>
  </section>;
}

export default function DirectionalCycleDetail() {
  const { id } = useParams();
  const query = useQuery({
    queryKey: ['library', 'cycles', id],
    queryFn: ({ signal }) => libraryGet<CycleDetail>(`/cycles/${encodeURIComponent(id ?? '')}`, signal),
  });
  const cycle = query.data;
  const names = cycle ? segmentNames(cycle.direction) : [];
  const timeline = cycle ? [
    ['起点', cycle.start_at], ['触发', cycle.trigger_at], ['极值', cycle.extreme_at], ['结束', cycle.end_at],
  ] : [];
  return <div className="sg lib-page directional-cycles">
    <Link to="/library">‹ 返回周期库</Link>
    {query.isPending ? <p role="status">读取周期…</p> : query.isError || !cycle ? <p role="alert">周期详情暂时不可用</p> : <>
      <header className="sg-panel cycle-panel">
        <div className="cycle-detail-heading">
          <h2><Link to={`/markets/${encodeURIComponent(cycle.symbol)}`}>{cycle.symbol}</Link></h2>
          <DirectionBadge direction={cycle.direction} />
          <strong className={`sg-number cycle-${cycle.direction}`}>{value(cycle.move_pct, percent)}</strong>
          <span className="sg-tag">{kindLabel(cycle.kind)}</span><span className="sg-tag">{statusLabel(cycle.status)}</span>
          {cycle.market_wide && <MarketFlag />}
        </div>
        <p className="cycle-detail-context">
          <span>同期周期 {cycle.peers_6h}</span><span>BTC {value(cycle.btc_move_pct, percent)}</span>
          <span>ETH {value(cycle.eth_move_pct, percent)}</span>{cycle.end_reason && <span>{endLabel(cycle)}</span>}
        </p>
        <ol className="cycle-timeline" aria-label="周期时间线">{timeline.map(([label, time], index) =>
          <li key={label}><strong>{label}</strong><span className="sg-number">{cycleTime(time)}</span>
            {index > 0 && time && <small>间隔 {duration(timeline[index - 1][1], time)}</small>}
          </li>)}</ol>
      </header>
      <CycleChart key={cycle.id} cycle={cycle} names={names} />
      <CycleProfile key={cycle.id} cycle={cycle} names={names} />
    </>}
  </div>;
}
