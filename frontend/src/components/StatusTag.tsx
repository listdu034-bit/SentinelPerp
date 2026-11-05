import { CheckCircleOutlined, ClockCircleOutlined, ExclamationCircleFilled, WarningOutlined } from '@ant-design/icons';
import { phaseLabel, severityLabel, taskLabel } from '../labels';
export default function StatusTag({value, label}: {value:string; label?:string}) {
  const error = value === 'error' || value === 'failed';
  const warning = value === 'warning';
  const complete = value === 'completed' || value === 'success';
  const phase = ['accumulation','markup','distribution','markdown','unknown','吸筹','拉升','派发','下跌','未知'].includes(value);
  if (phase) return <span className={`status-tag phase-tag ${['markup','拉升'].includes(value)?'phase-accent':['distribution','派发'].includes(value)?'status-warning':'status-neutral'}`}>{label??phaseLabel(value)}</span>;
  return <span className={`status-tag ${error ? 'status-error' : warning ? 'status-warning' : complete ? 'status-complete' : 'status-neutral'}`}>
    {error ? <ExclamationCircleFilled /> : warning ? <WarningOutlined /> : complete ? <CheckCircleOutlined /> : <ClockCircleOutlined />}
    {label ?? taskLabel(severityLabel(value))}
  </span>;
}
