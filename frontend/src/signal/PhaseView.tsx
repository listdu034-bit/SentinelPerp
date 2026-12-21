import { useQuery } from '@tanstack/react-query';
import { m2Http } from '../m2';
import { confirmedPhase, livePhaseLabels, phaseDay, phaseHistoryNote, phaseKeys, phaseLabels, phaseLine, type PhaseKey, type PhaseRow } from './phase';
import './phase.css';

export function PhaseChip({ value }: { value?: PhaseRow | null }) {
  if (!value?.live) {
    const key = value?.phase ?? 'insufficient';
    return <span className="phase-chip" data-phase={key}>{phaseLabels[key]}</span>;
  }
  const { phase, changed } = value.live;
  return <span className="phase-chip-group">
    <span className="phase-chip" data-phase={phase}>
      {livePhaseLabels[phase]}{changed && phase !== 'launch' && <small className="phase-intraday">盘中</small>}
    </span>
    {changed && <small className="phase-confirmed">{confirmedPhase(value)}</small>}
  </span>;
}

export function PhaseDetails({ row }: { row: PhaseRow }) {
  const note = phaseHistoryNote(row.phase);
  return <div className="phase-details">
    {(row.live || row.phase) && <p>{phaseLine(row)}</p>}
    {note && <small>{note}</small>}
  </div>;
}

export const dayMs = 86_400_000;
export const hourMs = 3_600_000;
export const beijingDayStart = (stamp: number) => Date.parse(`${phaseDay.format(stamp)}T00:00:00+08:00`);

export function PhaseLegend() {
  return <div className="phase-legend" aria-label="阶段图例">{phaseKeys.map(key =>
    <span className="phase-chip" key={key} data-phase={key}>{phaseLabels[key]}</span>,
  )}</div>;
}

export function PhaseStripCells({ rows, start, end, mini = false, today }: {
  rows: PhaseRow[];
  start: number;
  end: number;
  mini?: boolean;
  today?: number;
}) {
  const byDay = new Map<number, PhaseRow>();
  for (const row of rows) {
    const time = Date.parse(row.bar_open);
    const day = beijingDayStart(time);
    const previous = byDay.get(day);
    if (!previous || Date.parse(previous.bar_open) < time) byDay.set(day, row);
  }
  start = beijingDayStart(start);
  end = beijingDayStart(end);
  const length = Math.max(0, Math.round((end - start) / dayMs) + 1);
  return <ol className={mini ? 'phase-strip cycle-strip' : 'phase-strip'} aria-label="阶段走势">
    {Array.from({ length }, (_, index) => {
      const stamp = start + index * dayMs;
      if (stamp === today) {
        const row = rows[0];
        const key = row?.live?.phase ?? 'unknown';
        const label = [phaseDay.format(stamp), '实时', row?.live ? phaseLine(row) : livePhaseLabels[key]].join(' · ');
        return <li key={stamp} data-phase={key} data-live title={label} aria-label={label}><span className="sg-sr-only">{label}</span></li>;
      }
      const row = byDay.get(stamp);
      const key: PhaseKey = row?.phase ?? 'insufficient';
      const detail = row?.phase ? phaseLine({ ...row, live: null }) : '';
      const parts = key === 'range' ? [detail] : [phaseLabels[key], detail];
      const label = [phaseDay.format(stamp), ...parts].filter(Boolean).join(' · ');
      return <li key={stamp} data-phase={key} title={label} aria-label={label}><span className="sg-sr-only">{label}</span></li>;
    })}
  </ol>;
}

export function PhaseStrip({ symbol }: { symbol: string }) {
  const query = useQuery({
    queryKey: ['phase-history', symbol],
    refetchInterval: 60_000,
    enabled: /^[A-Z0-9]+-USDT-SWAP$/.test(symbol),
    queryFn: async ({ signal }) => {
      const { data } = await m2Http.get<{ symbol: string; rows: PhaseRow[] }>(
        `/opportunity-model/phases/${encodeURIComponent(symbol)}`, { signal },
      );
      return data;
    },
    retry: (count, error) => {
      const status = (error as { response?: { status?: number } }).response?.status;
      return status !== 404 && count < 2;
    },
  });
  const rows = query.data?.rows ?? [];
  const today = beijingDayStart(Date.now());
  const status = (query.error as { response?: { status?: number } } | null)?.response?.status;
  return <section className="sg-panel phase-history" aria-label="60 天阶段">
    <h2>60 天阶段</h2>
    {query.isLoading ? <p role="status">读取阶段历史…</p> :
      query.isError && status !== 404 ? <p role="alert">阶段历史暂时不可用 <button className="sg-button" onClick={() => void query.refetch()}>重试</button></p> :
      rows.length === 0 ? <p className="sg-muted">数据积累中，暂无阶段历史</p> : <>
        <div className="phase-dates"><time>{phaseDay.format(today - 59 * dayMs)}</time><time>{phaseDay.format(today)}</time></div>
        <PhaseStripCells rows={rows} start={today - 59 * dayMs} end={today} today={today} />
        <PhaseLegend />
      </>}
  </section>;
}
