import { Link } from 'react-router-dom';
import type { ScreenerEmpty } from './screenerEmpty';

export function ScreenerEmptyState({ state, onClear }: { state: ScreenerEmpty; onClear: () => void }) {
  const several = state.groups.length > 1;
  return <div className="sg-panel sg-empty">
    <p className="sg-empty-title">{state.title}</p>
    {state.detail && <p className="sg-muted">{state.detail}</p>}
    {(state.groups.length > 0 || state.clear) && <div className="sg-empty-actions">
      {state.groups.map(group => <span key={group.base || group.links[0]?.to}>
        {several && group.base && <span className="sg-muted">{group.base}</span>}
        {group.links.map(link => <Link key={link.to} to={link.to}>{link.label}</Link>)}
      </span>)}
      {state.clear && <button type="button" className="sg-button" onClick={onClear}>清除搜索</button>}
    </div>}
  </div>;
}
