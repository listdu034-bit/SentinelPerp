import type { Analysis } from '../m2';
import StatusTag from './StatusTag';
export default function AnalysisProgress({task}: {task:Analysis}) {
  const active = task.status === 'pending' || task.status === 'running';
  return <span className="analysis-status"><StatusTag value={task.status} />{active && <span className="indeterminate" role="progressbar" aria-label="等待任务完成，无百分比数据" />}</span>;
}
