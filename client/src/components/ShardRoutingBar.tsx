import { predictShards } from '../api/railwayApi';
import type { ShardName } from '../types/railway';

interface ShardRoutingBarProps {
  startDate: string;
  endDate: string;
  shardsUsed: ShardName[];
  totalRecords: number | null;
  limit: number;
  loading: boolean;
}

const MONTHS = [
  { label: 'Jan', start: '2023-01-01', end: '2023-01-31', half: 'h1' },
  { label: 'Feb', start: '2023-02-01', end: '2023-02-28', half: 'h1' },
  { label: 'Mar', start: '2023-03-01', end: '2023-03-31', half: 'h1' },
  { label: 'Apr', start: '2023-04-01', end: '2023-04-30', half: 'h1' },
  { label: 'May', start: '2023-05-01', end: '2023-05-31', half: 'h1' },
  { label: 'Jun', start: '2023-06-01', end: '2023-06-30', half: 'h1' },
  { label: 'Jul', start: '2023-07-01', end: '2023-07-31', half: 'h2' },
  { label: 'Aug', start: '2023-08-01', end: '2023-08-31', half: 'h2' },
  { label: 'Sep', start: '2023-09-01', end: '2023-09-30', half: 'h2' },
  { label: 'Oct', start: '2023-10-01', end: '2023-10-31', half: 'h2' },
  { label: 'Nov', start: '2023-11-01', end: '2023-11-30', half: 'h2' },
  { label: 'Dec', start: '2023-12-01', end: '2023-12-31', half: 'h2' },
] as const;

export function ShardRoutingBar({
  startDate,
  endDate,
  shardsUsed,
  totalRecords,
  limit,
  loading,
}: ShardRoutingBarProps) {
  const isFullYear = startDate === '2023-01-01' && endDate === '2023-12-31';
  const displayedShards = shardsUsed.length > 0 ? shardsUsed : predictShards(startDate, endDate);

  return (
    <section className="shard-panel" aria-label="Shard routing visualization">
      <div className="shard-panel-top">
        <div className="shard-route-label">
          <span>Routed Shards:</span>
          {displayedShards.length > 0 ? (
            displayedShards.map((shard) => (
              <span key={shard} className={`shard-badge ${shard.toLowerCase()}`}>
                {shard}
                {shard === 'Hera' ? ' (Central)' : shard === 'Artemis' ? ' (H1)' : ' (H2)'}
              </span>
            ))
          ) : (
            <span className="shard-meta">Invalid date span</span>
          )}
        </div>
        <div className="shard-meta">
          {loading
            ? 'Querying distributed nodes...'
            : totalRecords !== null
              ? `${totalRecords.toLocaleString()} matching records · ${limit} / page`
              : `${limit} rows / page`}
        </div>
      </div>

      <div className="month-track" aria-hidden="true">
        {MONTHS.map((m) => {
          const overlaps = Boolean(startDate && endDate && startDate <= m.end && endDate >= m.start);
          const modeClass = isFullYear ? 'is-hera' : m.half === 'h1' ? 'is-h1' : 'is-h2';
          return (
            <div
              key={m.label}
              className={`month-cell ${modeClass}${overlaps ? ' is-selected' : ''}`}
            >
              {m.label}
            </div>
          );
        })}
      </div>
    </section>
  );
}
