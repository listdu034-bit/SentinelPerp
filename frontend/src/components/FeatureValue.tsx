import { Tooltip } from 'antd';
import { barWidth, cellState, type CrossSectionRow, type Metric } from '../screener';
export default function FeatureValue({ row, metric, scale }: { row: CrossSectionRow; metric: Metric; scale?: number }) {
  const state = cellState(row, metric);
  return state.value !== undefined ? <span className={`numeric ${state.tone}`}>
    {metric.bar && scale !== undefined && <span className="change-bar" aria-hidden="true"><span style={{ width: `${barWidth(state.value, scale) * 100}%` }} /></span>}
    {state.text}
  </span> : <Tooltip title={state.reason} trigger={['hover', 'focus']}><span tabIndex={0} className={`screener-${state.tone}`}>{state.text}</span></Tooltip>;
}
