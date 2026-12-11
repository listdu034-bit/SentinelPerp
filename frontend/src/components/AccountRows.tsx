import type { ReactNode } from 'react';

export type Column<T> = { label: string; render: (row: T) => ReactNode };

export default function AccountRows<T>({ title, empty, rows, columns, cards, children }: {
  title: string;
  empty: string;
  rows: T[];
  columns: Column<T>[];
  cards: boolean;
  children?: ReactNode;
}) {
  return <section className="sg-panel account-section" aria-label={title}>
    <h2>{title}</h2>
    {children}
    {rows.length === 0 ? <p className="account-table-empty">{empty}</p> : cards ? (
      <ul className="account-cards">
        {rows.map((row, index) => <li className="account-card" key={index}>
          <h3>{columns[0].render(row) ?? '—'}</h3>
          <dl>{columns.slice(1).map(column => <div key={column.label}>
            <dt>{column.label}</dt><dd>{column.render(row) ?? '—'}</dd>
          </div>)}</dl>
        </li>)}
      </ul>
    ) : (
      <div className="account-table-wrap"><table className="account-table" aria-label={title}>
        <thead><tr>{columns.map(column => <th key={column.label} scope="col">{column.label}</th>)}</tr></thead>
        <tbody>{rows.map((row, index) => <tr key={index}>
          {columns.map(column => <td key={column.label}>{column.render(row) ?? '—'}</td>)}
        </tr>)}</tbody>
      </table></div>
    )}
  </section>;
}

