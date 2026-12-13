import { useQuery } from '@tanstack/react-query';
import { m2Http } from '../m2';
import { phaseDay, phaseHistoryNote, phaseKeys, phaseLabels, phaseLine, type PhaseKey, type PhaseRow } from './phase';
import './phase.css';

export function PhaseChip({ value }: { value?: PhaseRow | null }) {
  const key = value?.phase ?? 'insufficient';
  return <span className="phase-chip" data-phase={key}>{phaseLabels[key]}</span>;
}

export function PhaseDetails({ row }: { row: PhaseRow }) {
  const note = phaseHistoryNote(row.phase);
  return <div className="phase-details">
    {row.phase && <p>{phaseLine(row)}</p>}
    {note && <small>{note}</small>}
  </div>;
}

const dayMs = 86_400_000;

export function PhaseStrip({ symbol }: { symbol: string }) {
  const query = useQuery({
    queryKey: ['phase-history', symbol],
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
  const byDay = new Map(rows.map(row => [Date.parse(row.bar_open), row]));
  const last = Date.parse(rows[0]?.bar_open ?? '');
  const status = (query.error as { response?: { status?: number } } | null)?.response?.status;
  return <section className="sg-panel phase-history" aria-label="90 天阶段">
    <h2>90 天阶段</h2>
    {query.isLoading ? <p role="status">读取阶段历史…</p> :
      query.isError && status !== 404 ? <p role="alert">阶段历史暂时不可用 <button className="sg-button" onClick={() => void query.refetch()}>重试</button></p> :
      rows.length === 0 ? <p>暂无阶段历史</p> : <>
        <div className="phase-dates"><time>{phaseDay.format(last - 89 * dayMs)}</time><time>{phaseDay.format(last)}</time></div>
        <ol className="phase-strip">{Array.from({ length: 90 }, (_, index) => {
          const stamp = last - (89 - index) * dayMs;
          const row = byDay.get(stamp);
          const key: PhaseKey = row?.phase ?? 'insufficient';
          const detail = row?.phase ? phaseLine(row) : '';
          const label = [phaseDay.format(stamp), phaseLabels[key], detail].filter(Boolean).join(' · ');
          return <li key={stamp} data-phase={key} title={label} aria-label={label}><span className="sg-sr-only">{label}</span></li>;
        })}</ol>
        <div className="phase-legend" aria-label="阶段图例">{phaseKeys.map(key =>
          <span className="phase-chip" key={key} data-phase={key}>{phaseLabels[key]}</span>,
        )}</div>
      </>}
  </section>;
}
