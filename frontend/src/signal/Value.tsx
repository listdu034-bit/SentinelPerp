import * as Tooltip from '@radix-ui/react-tooltip';
import type { ReactNode } from 'react';
import { Link } from 'react-router-dom';
import { cellState, validValue, type CrossSectionRow, type Metric } from '../screener';
import ContractName from '../components/ContractName';
import { heatColor } from './data';

export function Tip({ reason, children }: { reason: string; children: ReactNode }) {
  return <Tooltip.Root><Tooltip.Trigger asChild>{children}</Tooltip.Trigger><Tooltip.Portal><Tooltip.Content className="sg sg-tooltip" sideOffset={6}>{reason}<Tooltip.Arrow className="sg-tooltip-arrow" /></Tooltip.Content></Tooltip.Portal></Tooltip.Root>;
}
export function Value({ row, metric, scale = 0, heat = false, phone = false, focusable = true }: { row: CrossSectionRow; metric: Metric; scale?: number; heat?: boolean; phone?: boolean; focusable?: boolean }) {
  const state = cellState(row, metric);
  return state.value !== undefined ? <span className={`sg-number sg-value ${state.tone ? `sg-${state.tone}` : ''}`} style={heat ? { backgroundColor: heatColor(state.value, scale, phone) } : undefined}>{state.text}</span> : <Tip reason={state.reason!}><span tabIndex={focusable ? 0 : -1} className={`sg-tag ${state.tone === 'warning' ? 'sg-tag-warning' : ''}`}>{state.text}</span></Tip>;
}
export function Unavailable({ reason = '24h/72h窗口和需第二步小时汇总，不代表0', focusable = true }: { reason?: string; focusable?: boolean }) {
  return <Tip reason={reason}><span className="sg-muted" tabIndex={focusable ? 0 : -1}>—</span></Tip>;
}
export function FinalRing({ final }: { final: boolean }) {
  return final === false ? <Tip reason="该分钟尚未 final，数值可能修订"><span className="sg-final-ring" role="img" aria-label="该分钟尚未 final，数值可能修订" /></Tip> : null;
}
export function SymbolLink({ row, tabIndex }: { row: CrossSectionRow; tabIndex?: number }) {
  return <span className="sg-contract"><Link tabIndex={tabIndex} aria-label={row.symbol} to={`/markets/${encodeURIComponent(row.symbol)}`} onClick={event => event.stopPropagation()}><ContractName symbol={row.symbol} /></Link><FinalRing final={row.is_final} /></span>;
}
export function Icon({ kind }: { kind: 'search' | 'clock' | 'close' }) {
  return <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.6" aria-hidden="true">{kind === 'search' ? <><circle cx="10.5" cy="10.5" r="6.5" /><path d="m16 16 5 5" /></> : kind === 'clock' ? <><circle cx="12" cy="12" r="9" /><path d="M12 6v6l4 2" /></> : <path d="m6 6 12 12M18 6 6 18" />}</svg>;
}
